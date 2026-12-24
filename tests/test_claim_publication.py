from copy import deepcopy
import pytest

from worker.services.claim_publication import prepare_record


def inputs():
    claim={'id':'question-1','kind':'research','status':'verified','after':'A research question',
        'scope':'task','research_scope_check':{'status':'confirmed'},
        'evidence':[{'doc_id':i,'originator':'work:'+i,'event_date':'2026-10-01','date_status':'metadata'} for i in 'ab']}
    assessment={'stage':'stable','reason':'research_independent_work_lifecycle','originator_count':2}
    posts=[{'post_id':i,'workspace_id':'design','source_id':'one-feed','published_at':'2026-10-02T00:00:00Z'} for i in 'ab']
    return claim,assessment,posts


def test_publication_counts_delivery_sources_separately_from_research_teams():
    claim,stage,posts=inputs()
    row=prepare_record(claim,stage,posts,workspace_id='design',title_ru='Исследовательский вопрос')
    assert row['signal_stage']=='stable'
    assert row['source_count']==1
    assert row['distinct_originators']==2
    assert row['signal_key'].startswith('claim-evidence:')
    assert row['doc_ids']==['a','b']
    assert row['first_seen_at'].date().isoformat()=='2026-10-01'


def test_unverified_claim_never_publishes_even_with_stable_assessment():
    claim,stage,posts=inputs();claim['status']='insufficient'
    assert prepare_record(claim,stage,posts,workspace_id='design',title_ru='Вопрос') is None


def test_cross_workspace_evidence_cannot_publish():
    claim,stage,posts=inputs();posts[1]['workspace_id']='auto_hmi'
    with pytest.raises(ValueError,match='missing_or_cross_workspace_evidence'):
        prepare_record(claim,stage,posts,workspace_id='design',title_ru='Вопрос')


def test_untranslated_title_cannot_publish():
    claim,stage,posts=inputs()
    with pytest.raises(ValueError,match='russian_title_required'):
        prepare_record(claim,stage,posts,workspace_id='design',title_ru='English title')


def test_stage_can_fade_without_rewriting_the_research_claim():
    claim,stage,posts=inputs();before=deepcopy(claim);stage['stage']='fading'
    row=prepare_record(claim,stage,posts,workspace_id='design',title_ru='Вопрос')
    assert row['signal_stage']=='fading'
    assert claim==before


def test_research_rollout_does_not_publish_unaccepted_product_lifecycle():
    claim,stage,posts=inputs();claim['kind']='product'
    assert prepare_record(claim,stage,posts,workspace_id='design',title_ru='Вопрос') is None


@pytest.mark.asyncio
async def test_duplicate_identity_rejected_before_any_database_write():
    from worker.services.claim_publication import publish_records
    claim,stage,posts=inputs()
    row=prepare_record(claim,stage,posts,workspace_id='design',title_ru='Вопрос')
    with pytest.raises(ValueError,match='duplicate_publication_identity'):
        await publish_records(None,[row,row],run_id='test')
