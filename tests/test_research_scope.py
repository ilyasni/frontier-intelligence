import asyncio
import pytest
from worker.services.research_scope import check_research_scope, PROFILE, MATCH, COMPONENTS, SUPPORT, SELECT, TARGET


def document(i, content='We tested belief change. Beliefs changed.'):
    return {'id':i,'title':i,'url':'https://arxiv.org/abs/2610.0000'+i,
            'content':content}


def study():
    return {'question':'Does dialogue change beliefs?', 'task':'dialogue',
            'construct':'belief change','comparison':'before / after',
            'result':'beliefs changed','unknowns':[],
            'study_passages':['p0'],'result_passages':['p0']}


def candidate():
    return {'after':'dialogue changes beliefs','scope':'dialogue',
            'research_relation':'question_convergence',
            'evidence':[{'doc_id':'1'},{'doc_id':'2'}]}


def fake(mode='same_specific_question'):
    async def chat(client, system, payload, max_tokens):
        if system==PROFILE:
            assert 'claim' not in payload
            s=study();s['finding_ids']=[payload['finding_spans'][-1]['id']]
            return {'studies':[s]}
        if system==COMPONENTS:return {'specific_question':True,'restrictions':[],'reason':'Concrete property','components':['belief change']}
        if system==TARGET:return {'relation':'direct','requested_target':'domain opinion',
            'measured_target':'domain opinion','study_ids':['s0'],
            'finding_ids':list(payload['profile']['studies'][0]['findings']),'reason':'directly measured'}
        if system==SUPPORT:return {'support':[{'component':0,'supported':True,'study_ids':['s0'],'reason':'measured'}]}
        assert system==MATCH
        return {'verdict':mode,'reason':'specific measured construct',
                'members':[{'doc_id':p['doc_id'],'study_ids':[p['studies'][0]['id']],
                            'supports_entire_claim':mode=='same_specific_question',
                            'reason':'direct outcome','differences':'different intervention'}
                           for p in payload['profiles']]}
    return chat


def test_independent_profiles_then_one_fixed_group_scope():
    result=asyncio.run(check_research_scope(candidate(),[document('1'),document('2')],None,fake()))
    assert result['status']=='confirmed'
    assert len(result['profiles'])==2
    assert result['profiles'][0]['studies'][0]['study_quotes']==['We tested belief change. Beliefs changed.']


def test_uncertain_is_not_error_or_confirmation():
    result=asyncio.run(check_research_scope(candidate(),[document('1'),document('2')],None,fake('uncertain')))
    assert result['status']=='uncertain'


def test_profile_cannot_cite_a_passage_from_another_chunk():
    async def invalid(client,system,payload,max_tokens):
        s=study();s['study_passages']=['p99']
        return {'studies':[s]}
    with pytest.raises(ValueError,match='profile_reference'):
        asyncio.run(check_research_scope(candidate(),[document('1'),document('2')],None,invalid))


def test_matching_requires_all_members_and_the_whole_claim():
    async def missing(client,system,payload,max_tokens):
        result=await fake()(client,system,payload,max_tokens)
        if system==MATCH:result['members'].pop()
        return result
    with pytest.raises(ValueError,match='scope_coverage'):
        asyncio.run(check_research_scope(candidate(),[document('1'),document('2')],None,missing))


def test_full_text_coverage_not_just_opening_window():
    seen=[]
    async def record(client,system,payload,max_tokens):
        if system==SELECT:
            ids=[p['id'] for p in payload['passages']]
            return {'reviewed_passages':ids,'selected_passages':ids}
        if system==PROFILE:
            seen.extend(p['text'] for p in payload['passages'])
            return {'studies':[]}
        return await fake()(client,system,payload,max_tokens)
    result=asyncio.run(check_research_scope(candidate(),[document('1','a'*18000+'FINAL EXPERIMENT'),document('2')],None,record))
    assert any('FINAL EXPERIMENT' in s for s in seen)
    assert result['status']=='uncertain'


def test_union_cannot_pass_when_each_paper_supports_only_its_half():
    from worker.services.research_scope import COMPONENTS, SUPPORT
    async def union(client,system,payload,max_tokens):
        if system==COMPONENTS:
            return {'specific_question':True,'restrictions':[],'reason':'Concrete properties','components':['relational risks','belief influence']}
        if system==SUPPORT:
            return {'support':[{'component':i,'supported':i==0,'study_ids':['s0'] if i==0 else [],
                               'reason':'only one construct tested'} for i in range(2)]}
        return await fake()(client,system,payload,max_tokens)
    result=asyncio.run(check_research_scope(candidate(),[document('1'),document('2')],None,union))
    assert result['status']=='different'


def test_long_paper_combines_distant_method_and_result_passages():
    from worker.services.research_scope import SELECT
    async def distant(client,system,payload,max_tokens):
        if system==SELECT:
            ids=[p['id'] for p in payload['passages']]
            return {'reviewed_passages':ids,'selected_passages':ids}
        if system==PROFILE:
            ids=[p['id'] for p in payload['passages']]
            s=study();s['study_passages']=[ids[0]];s['result_passages']=[ids[-1]];s['finding_ids']=[payload['finding_spans'][-1]['id']]
            assert any('FINAL EXPERIMENT' in p['text'] for p in payload['passages'])
            return {'studies':[s]}
        return await fake()(client,system,payload,max_tokens)
    result=asyncio.run(check_research_scope(candidate(),[document('1','a'*18000+'FINAL EXPERIMENT'),document('2','FINAL EXPERIMENT')],None,distant))
    assert result['status']=='confirmed'


def test_scope_matching_receives_study_facts_not_background_passages():
    async def inspect(client,system,payload,max_tokens):
        if system==SUPPORT:
            assert 'study_quotes' not in payload['profile']['studies'][0]
            assert 'result_quotes' not in payload['profile']['studies'][0]
        if system==MATCH:
            assert all('study_quotes' not in s for p in payload['profiles'] for s in p['studies'])
        return await fake()(client,system,payload,max_tokens)
    assert asyncio.run(check_research_scope(candidate(),[document('1'),document('2')],None,inspect))['status']=='confirmed'


def test_duplicate_passage_references_are_rejected():
    async def duplicates(client,system,payload,max_tokens):
        s=study();s['study_passages']=['p0']*100
        return {'studies':[s]}
    with pytest.raises(ValueError,match='profile_reference'):
        asyncio.run(check_research_scope(candidate(),[document('1'),document('2')],None,duplicates))


def test_oversized_scope_payload_fails_without_truncation():
    async def large(client,system,payload,max_tokens):
        if system==PROFILE:
            s=study();s['result']='x'*71000;s['finding_ids']=[payload['finding_spans'][0]['id']]
            return {'studies':[s]}
        return await fake()(client,system,payload,max_tokens)
    with pytest.raises(ValueError,match='scope_payload_budget_exceeded'):
        asyncio.run(check_research_scope(candidate(),[document('1'),document('2')],None,large))


def test_proposed_question_is_not_automatically_verified():
    from worker.services.research_scope import propose_research_question, PROPOSE
    async def proposing(client,system,payload,max_tokens):
        if system==PROPOSE:
            assert 'claim' not in payload
            return {'question':'Does dialogue change beliefs?','scope':'human dialogue','reason':'common measured construct'}
        return await fake()(client,system,payload,max_tokens)
    c=candidate();c['status']='insufficient'
    revised=asyncio.run(propose_research_question(c,[document('1'),document('2')],None,proposing))
    assert revised['status']=='insufficient'
    assert revised['after']=='Does dialogue change beliefs?'
    assert revised['evidence']==c['evidence']


def test_visible_regions_do_not_fill_unselected_gaps():
    from worker.services.research_scope import supplied_regions
    content='a'*700+'PRIVATE_GAP'+'b'*1000
    passages=[{'id':'p0','text':content[:700]},{'id':'p2','text':content[1200:1900]}]
    regions=supplied_regions(content,passages)
    assert len(regions)==2
    assert not any('PRIVATE_GAP' in r for r in regions)


def test_finding_span_ids_preserve_exact_original_and_offsets():
    from worker.services.research_scope import finding_spans
    body='First result.\nSecond result: 21% (not 20%). '+('long clause '*100)
    spans=finding_spans([body])
    assert ''.join(s['text'] for s in spans)==body
    assert len({s['id'] for s in spans})==len(spans)
    assert all(s['text']==body[s['start']:s['end']] for s in spans)


def test_profile_uses_selected_span_text_instead_of_model_quote():
    from worker.services.research_scope import build_profiles
    async def select(client,system,payload,max_tokens):
        s=study();s['finding_ids']=[payload['finding_spans'][-1]['id']]
        s['findings']=['invented ... paraphrase']
        return {'studies':[s]}
    profiles=asyncio.run(build_profiles(candidate(),[document('1'),document('2')],None,select))
    assert profiles[0]['studies'][0]['findings']==['Beliefs changed.']


def test_profile_rejects_unknown_finding_id_without_retry():
    from worker.services.research_scope import build_profiles
    calls=[]
    async def select(client,system,payload,max_tokens):
        calls.append(1);s=study();s['finding_ids']=['f999'];return {'studies':[s]}
    with pytest.raises(ValueError,match='profile_finding_reference'):
        asyncio.run(build_profiles(candidate(),[document('1'),document('2')],None,select))
    assert len(calls)==1


def test_related_construct_is_excluded_without_losing_compatible_documents():
    async def distinct(client,system,payload,max_tokens):
        response=await fake()(client,system,payload,max_tokens)
        if system==TARGET and payload['profile']['doc_id']=='2':
            response.update(relation='different',measured_target='system trust',reason='not domain opinion')
        return response
    result=asyncio.run(check_research_scope(candidate(),[document('1'),document('2')],None,distinct))
    assert result['status']=='different'
    assert result['compatible_document_ids']==['1']


def test_model_cannot_override_measurement_document_id():
    async def spoof(client,system,payload,max_tokens):
        response=await fake()(client,system,payload,max_tokens)
        if system==TARGET:
            response['doc_id']='2'
            if payload['profile']['doc_id']=='2':response['relation']='different'
        return response
    result=asyncio.run(check_research_scope(candidate(),[document('1'),document('2')],None,spoof))
    assert result['compatible_document_ids']==['1']


def test_actual_profile_request_budget_includes_span_metadata():
    async def select(client,system,payload,max_tokens):
        if system==SELECT:
            ids=[p['id'] for p in payload['passages']]
            return {'reviewed_passages':ids,'selected_passages':ids}
        assert system!=PROFILE, 'oversized payload must not reach the provider'
        return await fake()(client,system,payload,max_tokens)
    with pytest.raises(ValueError,match='profile_evidence_budget_exceeded'):
        asyncio.run(check_research_scope(candidate(),[document('1','Result measured. '*3500),document('2')],None,select))


@pytest.mark.parametrize('shared,expected',[(False,'different'),(True,'confirmed')])
def test_disjunction_needs_same_supported_branch_across_works(shared,expected):
    async def alternatives(client,system,payload,max_tokens):
        if system==COMPONENTS:
            return {'specific_question':True,'restrictions':[],'reason':'Concrete relation','components':['common relation'],
                    'alternatives':[{'options':['task completion evaluation','fixed specification evaluation']}]}
        if system==SUPPORT:
            first=payload['profile']['doc_id']=='1'
            return {'support':[{'component':i,'supported':i==0 or (i==1 if shared or first else i==2),
                    'study_ids':['s0'],'reason':'explicitly investigated'} for i in range(3)]}
        return await fake()(client,system,payload,max_tokens)
    result=asyncio.run(check_research_scope(candidate(),[document('1'),document('2')],None,alternatives))
    assert result['status']==expected


def test_single_option_is_equivalent_to_a_required_component():
    async def single(client,system,payload,max_tokens):
        if system==COMPONENTS:return {'specific_question':True,'restrictions':[],'reason':'Concrete property','components':['same question'],'alternatives':[{'options':['belief change']}]}
        if system==SUPPORT:return {'support':[{'component':i,'supported':True,'study_ids':['s0'],'reason':'measured'} for i in range(2)]}
        return await fake()(client,system,payload,max_tokens)
    assert asyncio.run(check_research_scope(candidate(),[document('1'),document('2')],None,single))['status']=='confirmed'


def test_generic_effects_cannot_be_confirmed_by_different_measured_properties():
    async def generic(client,system,payload,max_tokens):
        if system==COMPONENTS:
            return {'specific_question':False,'reason':'No measured property is specified',
                    'components':[],'alternatives':[]}
        assert system not in {TARGET,SUPPORT,MATCH}
        return await fake()(client,system,payload,max_tokens)
    result=asyncio.run(check_research_scope(candidate(),[document('1'),document('2')],None,generic))
    assert result['status']=='different'
    assert result['reason']=='research_question_underspecified'


def test_explicit_restriction_is_checked_separately_from_shared_main_task():
    async def restricted(client,system,payload,max_tokens):
        if system==COMPONENTS:
            return {'specific_question':True,'reason':'Concrete question','components':['same question'],
                    'restrictions':['Adult participants'],'alternatives':[]}
        if system==SUPPORT:
            return {'support':[{'component':i,'supported':True if i==0 else None,
                'study_ids':['s0'] if i==0 else [],'reason':'Task known; age not reported'} for i in range(2)]}
        return await fake()(client,system,payload,max_tokens)
    claim=candidate();claim['scope']='Adult participants'
    result=asyncio.run(check_research_scope(claim,[document('1'),document('2')],None,restricted))
    assert result['status']=='uncertain'
    assert result['reason']=='not_every_work_supports_every_component'


def test_restriction_cannot_invent_unspecified_context():
    async def invented(client,system,payload,max_tokens):
        if system==COMPONENTS:
            return {'specific_question':True,'reason':'Concrete question','components':['same question'],
                    'restrictions':['unspecified listening environment'],'alternatives':[]}
        return await fake()(client,system,payload,max_tokens)
    with pytest.raises(ValueError,match='scope_restriction_not_in_question'):
        asyncio.run(check_research_scope(candidate(),[document('1'),document('2')],None,invented))
