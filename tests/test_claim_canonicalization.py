import pytest
from worker.services.claim_canonicalization import canonicalize


def row(id,work='work'):
    return ('design',{'id':id,'kind':'research','after':id,'scope':'scope',
        'evidence':[{'originator':work}]},{'stage':'stable'})


@pytest.mark.asyncio
async def test_more_specific_question_wins_without_union_of_evidence():
    async def chat(*args):return {'relation':'right_more_specific','reason':'Same question with a supported restriction'}
    result,audit=await canonicalize([row('a'),row('b')],None,chat)
    assert len(result)==1 and result[0][1]['id']=='b'
    assert result[0][1]['canonicalization']['aliases']==['a','b']
    assert result[0][1]['evidence']==row('b')[1]['evidence']


@pytest.mark.asyncio
async def test_same_papers_with_different_questions_stay_separate():
    async def chat(*args):return {'relation':'different','reason':'Different measured object'}
    result,_=await canonicalize([row('a'),row('b')],None,chat)
    assert len(result)==2


@pytest.mark.asyncio
async def test_equivalence_cannot_chain_across_different_endpoints():
    async def chat(client,system,payload,tokens):
        pair=payload['left']['after']+payload['right']['after']
        return {'relation':'different' if pair=='ac' else 'equivalent','reason':'fixture'}
    result,_=await canonicalize([row('a'),row('b'),row('c')],None,chat)
    assert len(result)==2


@pytest.mark.asyncio
async def test_different_work_sets_are_not_deduplicated():
    async def chat(*args):raise AssertionError('No semantic merge across work sets')
    result,_=await canonicalize([row('a','x'),row('b','y')],None,chat)
    assert len(result)==2


@pytest.mark.asyncio
async def test_new_third_work_replaces_subset_without_duplicate_or_lost_evidence():
    a=row('a');b=row('b')
    a[1]['evidence']=[{'originator':w} for w in ['A','B']]
    b[1]['evidence']=[{'originator':w} for w in ['A','B','C']]
    async def chat(*args):return {'relation':'equivalent','reason':'Same exact question'}
    result,_=await canonicalize([a,b],None,chat,existing_ids={('design','a'):'published-direction'})
    assert len(result)==1 and result[0][1]['id']=='b'
    assert {e['originator'] for e in result[0][1]['evidence']}=={'A','B','C'}
    assert result[0][1]['canonicalization']['canonical_id']=='published-direction'


@pytest.mark.asyncio
@pytest.mark.parametrize('relation',['different','unknown'])
async def test_split_old_aliases_never_reuse_one_published_id_twice(relation):
    async def chat(*args):return {'relation':relation,'reason':'New audit separates the questions'}
    result,_=await canonicalize([row('a'),row('b')],None,chat,
        existing_ids={('design','a'):'old',('design','b'):'old'})
    keys=[c['canonicalization']['canonical_id'] for _,c,_ in result]
    assert len(set(keys))==2
    assert {c['id'] for _,c,_ in result}=={'a','b'}
