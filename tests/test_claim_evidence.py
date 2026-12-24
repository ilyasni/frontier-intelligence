"""Shadow claim evidence contract: independent teams, grounded quotations, separate claims."""

import asyncio
import json
from types import SimpleNamespace

from worker.services.claim_evidence import analyze_claims
from worker.services.claim_verification import REFINE


def doc(id, content, *, url=None):
    return {"id": id, "title": id, "url": url or f"https://example.org/{id}",
            "published_at": "2026-10-01T00:00:00Z", "content": content}


TEXT = "Studio A previously sent PDFs. Studio A now uses design tokens. Studio B previously sent PDFs. Studio B now uses design tokens."
DOCS = [doc("one", TEXT)]


def obs(id, originator, before, after, *, kind="practice", document="one", change=None):
    return {"id": id, "doc_id": document, "originator": originator,
            "originator_quote": originator, "kind": kind, "before": before,
            "after": after, "change_quote": change or after, "event_date": None,
            "date_quote": None}


A = obs("a", "Studio A", "previously sent PDFs", "now uses design tokens")
B = obs("b", "Studio B", "previously sent PDFs", "now uses design tokens")


class Client:
    def __init__(self, responses):
        self.responses = iter(responses)
        self.calls = []
        self.ids = {}

    async def chat(self, **kwargs):
        self.calls.append(kwargs)
        if kwargs['system'] == REFINE:
            claim = json.loads(kwargs['user'])['claim']
            return SimpleNamespace(content=json.dumps({'before':claim['before'],'scope':claim['scope'],
                'facets':[claim['after']],'reason':'Shared specific change.',
                'research_relation':'method_convergence' if claim['kind']=='research' else None}),finish_reason='stop')
        response = next(self.responses)
        if isinstance(response, Exception):
            raise response
        content, finish_reason = response if isinstance(response, tuple) else (response, "stop")
        if isinstance(content, dict) and "claims" in content:
            supplied = json.loads(kwargs["user"])["observations"]
            self.ids = {item["extractor_id"]: item["id"] for item in supplied}
            content = {**content, "claims": [{**claim, "observation_ids":
                                    [self.ids.get(i, i) for i in claim["observation_ids"]]}
                                   for claim in content["claims"]]}
        if isinstance(content, dict) and "supporting_ids" in content:
            evidence=json.loads(kwargs['user'])['claim']['evidence']
            self.ids={e['extractor_id']:e['id'] for e in evidence}
            content = {**content, "supporting_ids": [self.ids.get(i, i) if isinstance(i, str) else i
                                                   for i in content["supporting_ids"]]}
            claim = json.loads(kwargs['user'])['claim']
            content.setdefault('exact_claim',True)
            content.setdefault('facet_support',[{'observation_id':e['id'],'facet_index':0,
                'doc_id':e['doc_id'],'quote_ref':e['id'],'entailed':True} for e in claim['evidence']])
        return SimpleNamespace(content=json.dumps(content) if isinstance(content, dict) else content,
                               finish_reason=finish_reason, provider="test", actual_model="test", usage={})


def run(documents, responses):
    client = Client(responses)
    return asyncio.run(analyze_claims(documents, client, workspace_id="design")), client


def grouped(*ids):
    return {"claims": [{"kind": "practice", "before": "sent PDFs", "after": "uses design tokens",
                        "scope": "design handoff", "observation_ids": list(ids)}]}


def verified(*ids):
    return {"verdict": "confirmed", "reason": "Separate teams describe adoption.",
            "supporting_ids": list(ids), "independent_origins": True,
            "same_change": True, "same_user_job": True, "adoption_not_availability": True,
            "original_evidence": True,
            "contradictions": []}


def test_two_teams_in_one_article_can_verify():
    result, client = run(DOCS, [{"observations": [A, B]}, grouped("a", "b"), verified("a", "b")])
    assert result["status"] == "verified"
    assert len(result["claims"]) == 1
    assert result["claims"][0]["status"] == "verified"
    assert result["claims"][0]["independence"]["originator_count"] == 2
    assert [c["task"] for c in client.calls] == ["mcp_synthesis"] * 4


def test_indented_complete_json_fence_is_not_an_extraction_error():
    result,_=run(DOCS,['```json\n {"observations": []}\n ```'])
    assert result['status']=='insufficient'
    assert result['errors']==[]


def test_research_subset_keeps_author_bridge_and_drops_excluded_evidence():
    from worker.services.claim_evidence import research_subset
    parent={'id':'parent','kind':'research','before':'','after':'same question','scope':'task',
        'research_relation':'question_convergence','support_ids':['a','b','c'],
        'evidence':[{'id':x,'doc_id':x,'kind':'research','originator':'arxiv:'+x,
                     'source_id':'feed','url':'https://example.org/'+x,'event_date':'2026-10-23'} for x in 'abc'],
        'research_independence':{'status':'insufficient','independent_groups':[['arxiv:a','arxiv:b','arxiv:c']]}}
    subset=research_subset(parent,['a','c'],workspace_id='design')
    assert subset['support_ids']==['a','c']
    assert subset['known_author_groups']==[['arxiv:a','arxiv:b','arxiv:c']]
    assert all(e['doc_id']!='b' for e in subset['evidence'])
    assert subset['status']=='insufficient'
    assert subset['recovery_of']=='parent'
    assert subset['excluded_document_ids']==['b']


def test_research_question_and_finding_quotes_are_distinct_observations():
    from worker.services.claim_evidence import _observation
    source={**doc('one','Task completion does not imply user satisfaction.',url='https://arxiv.org/abs/2610.00001'),
            'source_id':None,'research_published_at':'2026-10-01'}
    base={'doc_id':'one','kind':'research','originator':'research team','originator_quote':'research team',
          'before':'','after':source['content'],'change_quote':source['content']}
    question,error=_observation({**base,'research_axis':'question'},{'one':source})
    finding,error2=_observation({**base,'research_axis':'finding'},{'one':source})
    assert error is None and error2 is None
    assert question['id']!=finding['id']
    assert question['research_axis']=='question'
    bad,error=_observation({**base,'research_axis':[]},{'one':source})
    assert bad is None and error=='invalid_research_axis'


def test_same_organization_in_two_feeds_is_insufficient():
    second = doc("two", "Studio A Inc previously sent PDFs. Studio A Inc now uses design tokens.")
    repeated = obs("b", "Studio A Inc", "previously sent PDFs", "now uses design tokens", document="two")
    result, _ = run([DOCS[0], second], [{"observations": [A, repeated]}, grouped("a", "b")])
    assert result["claims"][0]["status"] == "insufficient"
    assert result["claims"][0]["independence"]["originator_count"] == 1


def test_forged_quote_and_unknown_group_id_never_verify():
    forged = obs("b", "Studio B", "previously sent PDFs", "now uses sketch files", change="now uses sketch files")
    result, _ = run(DOCS, [{"observations": [A, forged]}, grouped("a", "b", "invented")])
    assert result["status"] != "verified"
    assert result["errors"]


def test_unrelated_compilations_remain_separate_claims():
    text = TEXT + " Lab C previously used surveys. Lab C now runs interviews. Lab D previously used surveys. Lab D now runs interviews."
    c = obs("c", "Lab C", "previously used surveys", "now runs interviews")
    d = obs("d", "Lab D", "previously used surveys", "now runs interviews")
    groups = {"claims": [grouped("a", "b")["claims"][0],
                         {"kind": "practice", "before": "used surveys", "after": "runs interviews",
                          "scope": "user research", "observation_ids": ["c", "d"]}]}
    result, _ = run([doc("one", text)], [{"observations": [A, B, c, d]}, groups,
                                         verified("a", "b"), verified("c", "d")])
    assert len(result["claims"]) == 2
    assert all(claim['kind']=='practice' for claim in result['claims'])
    assert len({claim["id"] for claim in result["claims"]}) == 2


def test_fictional_or_unknown_independence_blocks_promotion():
    fiction = doc("one", "Fictional demo: " + TEXT)
    result, _ = run([fiction], [{"observations": [A, B]}, grouped("a", "b"), verified("a", "b")])
    assert result["status"] != "verified"
    result, _ = run(DOCS, [{"observations": [A, B]}, grouped("a", "b"),
                           {**verified("a", "b"), "independent_origins": False}])
    assert result["claims"][0]["status"] != "verified"


def test_truncated_or_malformed_model_output_fails_closed():
    result, _ = run(DOCS, [('{"observations": [', "length")])
    assert result["status"] == "error"
    assert result["errors"]
    result, _ = run(DOCS, [{"observations": [A, B]}, (grouped("a", "b"), "length")])
    assert result["status"] == "error"


def test_ungrouped_observation_is_reported_as_incomplete():
    result, _ = run(DOCS, [{"observations": [A, B]}, {"claims": []}])
    assert result["status"] == "error"
    assert any(error["code"] == "ungrouped_observations" for error in result["errors"])


def test_direct_adopter_quote_survives_marketing_footer():
    interview = doc("one", TEXT + " Read our demo and advertising policy.")
    result, _ = run([interview], [{"observations": [A, B]}, grouped("a", "b"), verified("a", "b")])
    assert result["status"] == "verified"


def test_long_document_tail_reaches_extractor_without_clipping():
    long_doc = doc("long", "A" * 16000 + " TAIL EVIDENCE")
    result, client = run([long_doc], [{"observations": []}, {"observations": []}])
    assert result["status"] == "insufficient"
    chunks = [entry for call in client.calls for entry in json.loads(call["user"])["documents"]]
    assert len(chunks) == 2
    assert all(len(chunk["content"]) <= 16000 for chunk in chunks)
    assert "TAIL EVIDENCE" in chunks[-1]["content"]


def test_verifier_sees_non_supporting_candidate_document():
    other = doc("two", "Another team says the design token transition has not happened.")
    result, client = run([DOCS[0], other], [{"observations": [A, B]}, grouped("a", "b"),
                                               verified("a", "b")])
    assert result["status"] == "verified"
    verified_payload = json.loads(client.calls[-1]["user"])
    assert {item["id"] for item in verified_payload["documents"]} == {"one", "two"}


def test_malformed_skeptic_support_list_returns_error():
    bad = {**verified("a", "b"), "supporting_ids": [{"id": "a"}, "b"]}
    result, _ = run(DOCS, [{"observations": [A, B]}, grouped("a", "b"), bad])
    assert result["status"] == "error"
    assert result["claims"][0]["status"] == "insufficient"


def test_malformed_discard_id_and_url_return_structured_errors():
    result, _ = run(DOCS, [{"observations": [A]}, {"claims": [], "discarded_observations": [{"id": {}, "reason": "irrelevant"}]}])
    assert result["status"] == "error"
    assert any(e["code"] == "invalid_discarded_observations" for e in result["errors"])
    result, _ = run([{**DOCS[0], "url": "https://[invalid"}], [])
    assert result["status"] == "error"


def test_natural_language_date_preserves_grounded_adoption():
    dated = {**A, "event_date": "2020-01-01", "date_quote": "January 1, 2020"}
    result, _ = run([doc("one", TEXT + " Released January 1, 2020.")],
                    [{"observations": [dated, B]}, grouped("a", "b"), verified("a", "b")])
    assert result["status"] == "verified"
    assert result["claims"][0]["evidence"][0]["event_date"] == "2020-01-01"


def test_one_invalid_observation_does_not_erase_other_verified_claim():
    invalid = {**A, "id": "invented", "after": "this sentence does not exist"}
    result, _ = run(DOCS, [{"observations": [A, B, invalid]}, grouped("a", "b"), verified("a", "b")])
    assert result["status"] == "verified"
    assert result["discarded_observations"][0]["code"] == "ungrounded_quote"


def test_unverified_date_keeps_evidence_but_is_explicitly_marked():
    dated = {**A, "event_date": "2020-01-01", "date_quote": "2020-01-01"}
    result, _ = run(DOCS, [{"observations": [dated, B]}, grouped("a", "b"), verified("a", "b")])
    assert result["status"] == "verified"
    row = result["claims"][0]["evidence"][0]
    assert row["event_date"] is None
    assert row["date_status"] == "unverified"

def test_partial_verification_error_does_not_erase_other_verified_claim():
    text=TEXT+' Lab C previously used surveys. Lab C now runs interviews. Lab D previously used surveys. Lab D now runs interviews.'
    c=obs('c','Lab C','previously used surveys','now runs interviews')
    d=obs('d','Lab D','previously used surveys','now runs interviews')
    groups={'claims':[grouped('a','b')['claims'][0],{'kind':'practice','before':'surveys',
        'after':'interviews','scope':'interview planning','observation_ids':['c','d']}]}
    result,_=run([doc('one',text)],[{'observations':[A,B,c,d]},groups,verified('a','b'),('bad','length')])
    assert result['claims'][0]['status']=='verified'
    assert result['status']=='partial'

def test_research_without_historical_before_uses_authors_and_original_date(monkeypatch):
    async def scope(*args):return {'status':'confirmed'}
    monkeypatch.setattr('worker.services.claim_evidence.check_research_scope',scope)
    async def propose(claim,*args):raise AssertionError('verified_original_must_not_be_replaced')
    monkeypatch.setattr('worker.services.claim_evidence.propose_research_question',propose)
    docs=[{**doc('one','We evaluated method Z on task Y and improved accuracy.',url='https://arxiv.org/abs/2610.00001'),
           'authors':['Alice One'],'research_published_at':'2026-10-01T00:00:00Z'},
          {**doc('two','We evaluated method Z on task Y and improved accuracy.',url='https://arxiv.org/abs/2610.00002'),
           'authors':['Bob Two'],'research_published_at':'2026-10-02T00:00:00Z'}]
    observations=[{'id':i,'doc_id':d['id'],'kind':'research','originator':'unknown','originator_quote':'unknown',
        'before':'','after':'improved accuracy','change_quote':'We evaluated method Z on task Y and improved accuracy.'}
        for i,d in zip(['a','b'],docs)]
    groups={'claims':[{'kind':'research','before':'','after':'improved accuracy',
        'scope':'method Z on task Y','observation_ids':['a','b']}]}
    result,_=run(docs,[{'observations':[observations[0]]},{'observations':[observations[1]]},groups,verified('a','b')])
    assert result['status']=='verified'
    assert result['claims'][0]['research_independence']['independent_group_count']==2
    assert result['claims'][0]['evidence'][0]['event_date']=='2026-10-01'


def test_research_malformed_metadata_date_is_unverified_not_exception():
    from worker.services.claim_evidence import _observation
    source={**doc('one','We evaluated method Z.',url='https://arxiv.org/abs/2610.00001'),
            'research_published_at':{},'source_id':None}
    observation={'doc_id':'one','kind':'research','originator':'research team',
        'originator_quote':'research team','before':'','after':'We evaluated method Z.',
        'change_quote':'We evaluated method Z.'}
    result,error=_observation(observation,{'one':source})
    assert error is None
    assert result['date_status']=='unverified'
    assert result['event_date'] is None
    _,error=_observation({**observation,'before':'invented baseline'},{'one':source})
    assert error=='ungrounded_quote'


def test_large_facet_matrix_is_verified_in_bounded_batches():
    observations=[obs(str(i),f'Team {i}','previously sent PDFs','now uses design tokens') for i in range(10)]
    text=' '.join(f'Team {i} previously sent PDFs. Team {i} now uses design tokens.' for i in range(10))
    class MatrixClient(Client):
        async def chat(self,**kwargs):
            if kwargs['system'].startswith('Verify only the literal support'):
                self.calls.append(kwargs)
                claim=json.loads(kwargs['user'])['claim']
                assert len(claim['evidence'])<=2
                return SimpleNamespace(content=json.dumps({'exact_claim':True,'facet_support':[
                    {'observation_id':e['id'],'facet_index':0,'doc_id':e['doc_id'],
                     'quote_ref':e['id'],'entailed':True} for e in claim['evidence']]}),finish_reason='stop')
            return await super().chat(**kwargs)
    client=MatrixClient([{'observations':observations},grouped(*(str(i) for i in range(10))),
                         verified(*(str(i) for i in range(10)))])
    result=asyncio.run(analyze_claims([doc('one',text)],client,workspace_id='design'))
    assert result['status']=='verified'
    assert sum(c['system'].startswith('Verify only the literal support') for c in client.calls)==5


def test_refined_identity_collision_cannot_double_promote():
    c=obs('c','Studio A','previously used email','adopted design tokens')
    d=obs('d','Studio B','previously used email','adopted design tokens')
    text=TEXT+' Studio A previously used email and adopted design tokens. Studio B previously used email and adopted design tokens.'
    groups={'claims':[grouped('a','b')['claims'][0],{**grouped('c','d')['claims'][0],'before':'used email'}]}
    class NarrowClient(Client):
        async def chat(self,**kwargs):
            if kwargs['system']==REFINE:
                return SimpleNamespace(content=json.dumps({'before':'manual handoff','scope':'design handoff',
                    'facets':['use design tokens'],'reason':'common'}),finish_reason='stop')
            return await super().chat(**kwargs)
    client=NarrowClient([{'observations':[A,B,c,d]},groups,verified('a','b'),verified('c','d')])
    result=asyncio.run(analyze_claims([doc('one',text)],client,workspace_id='design'))
    assert len({c['id'] for c in result['claims']})==1
    assert all(c['status']=='insufficient' for c in result['claims'])
    assert any(e['code']=='refined_claim_collision' for e in result['errors'])
    assert result['status']=='error'


def test_research_evidence_can_support_general_and_specific_claim_without_global_error():
    d={**doc('one','We evaluated beliefs and interface protection.',url='https://arxiv.org/abs/2610.00001'),
       'authors':['Alice One'],'research_published_at':'2026-10-01'}
    observation={'id':'a','doc_id':'one','research_axis':'method','after':d['content'],'change_quote':d['content']}
    groups={'claims':[{'kind':'research','before':'','after':after,'scope':'dialog','observation_ids':['a']}
                      for after in ['belief change','interface protection']]}
    result,_=run([d],[{'observations':[observation]},groups])
    assert result['errors']==[]
    assert len(result['claims'])==2
    assert all(c['research_independence']['work_count']==1 for c in result['claims'])


def test_recovery_matching_original_pre_refinement_id_preserves_verified_claim(monkeypatch):
    text='We tested dialogue effects on beliefs and trust. Both changed.'
    original_question='Does dialogue change beliefs?'
    refined_question='Dialogue affects beliefs.'
    other_question='Does dialogue change trust?'
    docs=[{**doc(name,text,url=f'https://arxiv.org/abs/2610.0000{number}'),
           'authors':[name],'research_published_at':'2026-10-01'}
          for number,name in enumerate(('one','two'),1)]
    observations=[{'id':i,'doc_id':d['id'],'research_axis':'question','after':text,'change_quote':text}
                  for i,d in zip(('a','b'),docs)]
    groups={'claims':[{'kind':'research','before':'','after':q,'scope':'dialogue','observation_ids':['a','b']}
                      for q in (original_question,other_question)]}
    class RecoveryClient(Client):
        async def chat(self,**kwargs):
            if kwargs['system']==REFINE:
                c=json.loads(kwargs['user'])['claim']
                q=refined_question if c['after']==original_question else c['after']
                return SimpleNamespace(content=json.dumps({'before':'','scope':c['scope'],'facets':[q],
                    'reason':'Shared investigated question.','research_relation':'question_convergence'}),finish_reason='stop')
            return await super().chat(**kwargs)
    async def scope(c,*args):
        return {'status':'different' if c['after']==other_question else 'confirmed'}
    calls=[]
    async def propose(c,*args):
        calls.append(c['after'])
        return {**c,'after':original_question}
    monkeypatch.setattr('worker.services.claim_evidence.check_research_scope',scope)
    monkeypatch.setattr('worker.services.claim_evidence.propose_research_question',propose)
    client=RecoveryClient([{'observations':[observations[0]]},{'observations':[observations[1]]},groups,
                           verified('a','b'),verified('a','b')])
    result=asyncio.run(analyze_claims(docs,client,workspace_id='design'))
    original,rejected,recovery=result['claims']
    assert original['after']==refined_question and original['status']=='verified'
    assert rejected['status']==recovery['status']=='insufficient'
    assert recovery['reason']=='recovery_duplicates_existing_claim'
    assert recovery['recovery_of']==rejected['id']
    assert recovery['duplicate_of']==original['id']
    assert calls==[other_question]
    assert result['status']=='verified' and result['errors']==[]
