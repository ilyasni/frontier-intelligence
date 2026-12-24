"""Проверки точности и полного обхода исходников."""
import pytest
from worker.services.claim_verification import document_batches, validate_facets, validate_scan


def test_facet_reference_assigns_exact_observation_without_model_quote_expansion():
    from worker.services.claim_verification import bind_facet_quotes
    claim={'facets':['belief influence'],'support_ids':['a'],
        'evidence':[{'id':'a','doc_id':'d','change_quote':'concerns about belief influence.'}]}
    rows=[{'observation_id':'a','facet_index':0,'doc_id':'d','quote_ref':'a',
        'quote':'As interactions grow, concerns about belief influence.','entailed':True}]
    bound=bind_facet_quotes(rows,claim)
    assert bound[0]['quote']=='concerns about belief influence.'


def test_facet_reference_cannot_borrow_another_observation_in_same_document():
    from worker.services.claim_verification import bind_facet_quotes
    claim={'facets':['adoption'],'support_ids':['a','b'],
        'evidence':[{'id':i,'doc_id':'d','change_quote':i} for i in ['a','b']]}
    rows=[{'observation_id':i,'facet_index':0,'doc_id':'d','quote_ref':'a','entailed':True} for i in ['a','b']]
    bound=bind_facet_quotes(rows,claim)
    assert [r['quote'] for r in bound]==['a','b']
    rows[1]['observation_id']='unknown'
    with pytest.raises(ValueError,match='facet_reference_schema'):bind_facet_quotes(rows,claim)


def test_negative_entailment_is_valid_protocol_without_becoming_confirmation():
    from worker.services.claim_verification import bind_facet_quotes
    claim={'facets':['adopted'],'support_ids':['a'],
        'evidence':[{'id':'a','doc_id':'d','change_quote':'Only planned.'}]}
    rows=[{'observation_id':'a','facet_index':0,'doc_id':'d','quote_ref':'a','entailed':False}]
    bound=bind_facet_quotes(rows,claim)
    assert not validate_facets(bound,claim,{'d':{'content':'Only planned.'}},{'a':'d'})


def test_absent_shared_baseline_is_semantic_refusal_not_schema_failure():
    import asyncio
    from worker.services.claim_verification import refine_and_scan
    async def chat(*args):
        return {'before':None,'scope':'vehicle OS','facets':['using vehicle OS'],
                'reason':'Different prior workflows','research_relation':None}
    revised,docs,scans=asyncio.run(refine_and_scan({'kind':'practice'},[],None,chat,
        workspace_id='auto',max_verify_chars=96000))
    assert revised is None


def test_refinement_cannot_upgrade_shared_question_to_replicated_finding():
    import asyncio
    from worker.services.claim_verification import refine_and_scan
    async def chat(*args):
        return {'before':'','scope':'task','facets':['some finding'],'reason':'shared',
                'research_relation':'finding_replication'}
    with pytest.raises(ValueError,match='research_relation_changed'):
        asyncio.run(refine_and_scan({'kind':'research','research_relation':'question_convergence','before':'','after':'question','scope':'task'},
            [],None,chat,workspace_id='design',max_verify_chars=96000))

def test_large_cluster_is_covered_without_clipping():
    docs=[{'id':'a','content':'x'*120000},{'id':'b','content':'TAIL'}]
    batches=list(document_batches(docs,limit=24000))
    assert len(batches)>1
    assert all(sum(len(d['content']) for d in batch)<=24000 for batch in batches)
    assert any(d['content']=='TAIL' for batch in batches for d in batch)
    assert sum(len(d['content']) for batch in batches for d in batch if d['id']=='a')>=120000

def test_extra_attribute_without_support_from_each_team_fails():
    claim={'facets':['comments','tasks'],'support_ids':['a','b']}
    docs={'d':{'content':'comments tasks'}}
    rows=[{'observation_id':o,'facet_index':i,'entailed':True,'quote':q,'doc_id':'d'}
          for o,i,q in [('a',0,'comments'),('a',1,'tasks'),('b',0,'comments')]]
    assert not validate_facets(rows,claim,docs,{'a':'d','b':'d'})
    rows.append({'observation_id':'b','facet_index':1,'entailed':False,'quote':'comments','doc_id':'d'})
    assert not validate_facets(rows,claim,docs,{'a':'d','b':'d'})

def test_matrix_requires_grounded_quote_for_every_facet_and_team():
    claim={'facets':['comments'],'support_ids':['a','b']}
    docs={'d':{'content':'comments'}}
    rows=[{'observation_id':o,'facet_index':0,'entailed':True,'quote':'comments','doc_id':'d'} for o in ['a','b']]
    assert validate_facets(rows,claim,docs,{'a':'d','b':'d'})
    rows[1]['quote']='invented'
    assert not validate_facets(rows,claim,docs,{'a':'d','b':'d'})

def test_scan_must_account_for_every_chunk_and_ground_contradictions():
    batch=[{'id':'a','chunk_index':0,'content':'This was only a test.'}]
    good={'reviewed_chunks':['a:0'],'contradictions':[]}
    assert validate_scan(good,batch)==[]
    with pytest.raises(ValueError):validate_scan({**good,'reviewed_chunks':[]},batch)
    with pytest.raises(ValueError):validate_scan({**good,'contradictions':[{'doc_id':'a','quote':'invented','reason':'test'}]},batch)

def test_other_team_quote_in_same_article_cannot_prove_observation():
    claim={'facets':['uses tokens'],'support_ids':['a','b']}
    text='Studio A uses tokens. Studio B evaluates tokens.'
    docs={'d':{'content':text}}
    rows=[{'observation_id':o,'facet_index':0,'entailed':True,'quote':'Studio A uses tokens.','doc_id':'d'} for o in ['a','b']]
    observations={'a':{'change_quote':'Studio A uses tokens.'},'b':{'change_quote':'Studio B evaluates tokens.'}}
    assert not validate_facets(rows,claim,docs,{'a':'d','b':'d'},observations)

def test_large_supporting_documents_reach_verifier_after_complete_scan():
    import asyncio,json
    from worker.services.claim_verification import refine_and_scan,REFINE
    quote='Team A now uses tokens.'
    docs=[{'id':'a','content':('x '*26000)+quote},{'id':'b','content':('y '*26000)+'Team B now uses tokens.'}]
    claim={'kind':'practice','before':'old','after':'uses tokens','scope':'handoff','support_ids':['a','b'],
        'evidence':[{'id':'a','doc_id':'a','before':'','after':quote,'originator_quote':'Team A','change_quote':quote},
                    {'id':'b','doc_id':'b','before':'','after':'Team B now uses tokens.',
                     'originator_quote':'Team B','change_quote':'Team B now uses tokens.'}]}
    async def chat(client,system,payload,budget):
        if system==REFINE:return {'before':'old','scope':'handoff','facets':['uses tokens'],'reason':'common'}
        return {'reviewed_chunks':[f"{d['id']}:{d['chunk_index']}" for d in payload['documents']],'contradictions':[]}
    revised,view,scans=asyncio.run(refine_and_scan(claim,docs,None,chat,workspace_id='design',max_verify_chars=96000))
    assert scans and sum(len(d['content']) for d in view)<96000
    assert all('now uses tokens.' in d['content'] for d in view)
    assert revised['verification_input']=='evidence_windows_after_complete_scan'


def test_repeated_evidence_does_not_bypass_verifier_budget():
    import asyncio
    from worker.services.claim_verification import refine_and_scan,REFINE
    quote='Team A uses tokens.'
    docs=[{'id':'a','content':(quote+' x'*100)*700}]
    claim={'kind':'practice','before':'old','after':'uses tokens','scope':'handoff',
           'evidence':[{'doc_id':'a','change_quote':quote}]}
    async def chat(client,system,payload,budget):
        if system==REFINE:return {'before':'old','scope':'handoff','facets':['uses tokens'],'reason':'common'}
        return {'reviewed_chunks':[f"{d['id']}:{d['chunk_index']}" for d in payload['documents']],'contradictions':[]}
    with pytest.raises(ValueError,match='evidence_windows_exceed_verification_budget'):
        asyncio.run(refine_and_scan(claim,docs,None,chat,workspace_id='design',max_verify_chars=96000))


def test_missing_baseline_field_is_schema_failure_not_semantic_refusal():
    import asyncio
    from worker.services.claim_verification import refine_and_scan
    async def chat(*args):return {'facets':['using vehicle OS']}
    with pytest.raises(ValueError,match='invalid_claim_refinement'):
        asyncio.run(refine_and_scan({'kind':'practice'},[],None,chat,
            workspace_id='auto',max_verify_chars=96000))
