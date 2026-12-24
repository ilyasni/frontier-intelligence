import json
import pytest
from scripts.refresh_claim_signals import seed_candidates
from scripts.refresh_claim_signals import publication_review_binding,reviewed_bindings


def test_seed_is_only_a_candidate_not_a_verified_result(tmp_path):
    path=tmp_path/'seeds.json'
    path.write_text(json.dumps([{'workspace_id':'design','doc_ids':['b','a','a'],
                                'status':'verified','title':'Untrusted'}]),encoding='utf-8')
    [seed]=seed_candidates(path,['design'])
    assert seed['doc_ids']==['a','b']
    assert seed['signal_stage']=='weak' and seed['explainability']=={}
    assert seed['title']=='' and seed['signal_key'] is None


def test_seed_rejects_foreign_workspace(tmp_path):
    path=tmp_path/'seeds.json'
    path.write_text(json.dumps([{'workspace_id':'private','doc_ids':['a']}]),encoding='utf-8')
    with pytest.raises(ValueError,match='candidate_seed_schema'):seed_candidates(path,['design'])


def test_review_is_bound_to_exact_question_and_source_not_just_claim_id():
    claim={'id':'x','after':'Question','scope':'Scope','research_relation':'question_convergence',
           'evidence':[{'doc_id':'a','originator':'work-a'}]}
    docs=[{'id':'a','content':'Source'}]
    original=publication_review_binding('design',claim,docs)
    assert publication_review_binding('design',{**claim,'after':'Different question'},docs)!=original
    assert publication_review_binding('design',claim,[{'id':'a','content':'Changed source'}])!=original
    assert publication_review_binding('auto_hmi',claim,docs)!=original


def test_missing_review_manifest_never_approves_generated_candidates(tmp_path):
    assert reviewed_bindings(tmp_path/'absent.json')==set()
