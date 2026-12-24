from dataclasses import replace
from tests.test_design_subgroup_pipeline import post, cfg
from worker.services.claim_stage import assess_claim


def claim(*pairs):
    return {"id": "claim-a", "kind": "practice", "status": "verified",
            "after": "Teams now review runnable prototypes before discussing the rationale",
            "evidence": [{"doc_id": doc, "originator": org, "change_quote": f"{org} adopted prototype review"}
                         for doc, org in pairs]}


def test_two_teams_in_one_article_count_as_two_units_not_one_feed():
    result = assess_claim(claim(("a", "Alpha"), ("a", "Beta")), [post("a", [1, 0])], cfg(), workspace_id="design")
    assert result["stage"] == "stable"
    assert result["originator_count"] == 2
    assert result["document_ids"] == ["a"]


def test_reposts_of_one_team_cannot_promote():
    result = assess_claim(claim(("a", "Alpha"), ("b", "Alpha Inc")), [post("a", [1, 0]), post("b", [1, 0])], cfg(), workspace_id="design")
    assert result["stage"] == "weak"
    assert result["reason"] == "independent_teams_missing"


def test_different_feeds_do_not_change_claim_stage_or_score():
    posts = [post("a", [1, 0], source="feed"), post("b", [1, 0], source="feed")]
    a = assess_claim(claim(("a", "Alpha"), ("b", "Beta")), posts, cfg(), workspace_id="design")
    b = assess_claim(claim(("a", "Alpha"), ("b", "Beta")), [replace(p, source_id=p.post_id) for p in posts], cfg(), workspace_id="design")
    assert a["stage"] == b["stage"] == "stable"
    assert a["signal_score"] == b["signal_score"]


def test_unverified_cross_workspace_and_missing_evidence_fail_closed():
    evidence = claim(("a", "Alpha"), ("b", "Beta"))
    posts = [post("a", [1, 0]), post("b", [1, 0])]
    assert assess_claim({**evidence, "status": "rejected"}, posts, cfg(), workspace_id="design")["stage"] == "weak"
    assert assess_claim(evidence, posts[:1], cfg(), workspace_id="design")["stage"] == "weak"
    assert assess_claim(evidence, posts, cfg(), workspace_id="auto_hmi")["stage"] == "weak"


def test_research_requires_verified_independent_author_groups():
    evidence = {**claim(("a", "Alpha"), ("b", "Beta")), "kind": "research"}
    result = assess_claim(evidence, [post("a", [1, 0]), post("b", [1, 0])], cfg(), workspace_id="design")
    assert result["stage"] == "weak"
    assert result["reason"] == "research_independence_unverified"


def test_independent_research_can_form_research_direction_not_product_adoption():
    evidence = {**claim(("a", "arxiv:2610.00001"), ("b", "arxiv:2610.00002")), "kind": "research",
        'research_scope_check':{'status':'confirmed'},
        'research_independence':{'status':'independent','independent_group_count':2,
            'independent_groups':[['arxiv:2610.00001'],['arxiv:2610.00002']]}}
    result = assess_research(evidence, [post("a", [1, 0]), post("b", [1, 0])], cfg(), workspace_id="design")
    assert result['stage']=='stable'
    assert result['evidence_kind']=='research'
    assert result['stage_scope']=='research_direction'


def test_independently_verified_shipped_interaction_is_product_trend():
    evidence = {**claim(("a", "Alpha"), ("b", "Beta")), "kind": "product"}
    result = assess_claim(evidence, [post("a", [1, 0]), post("b", [1, 0])], cfg(), workspace_id="design")
    assert result["stage"] == "stable"
    assert result["evidence_kind"] == "product"


def test_old_evidence_does_not_inherit_fresh_parent_activity():
    posts = [post("a", [1, 0], hours=480), post("b", [1, 0], hours=479)]
    result = assess_claim(claim(("a", "Alpha"), ("b", "Beta")), posts, cfg(), workspace_id="design")
    assert result["stage"] == "fading"


def test_old_explicit_adoption_date_is_not_refreshed_by_publication():
    evidence = claim(("a", "Alpha"), ("b", "Beta"))
    for item in evidence["evidence"]:
        item["event_date"] = "2020-01-01"
    result = assess_claim(evidence, [post("a", [1, 0]), post("b", [1, 0])], cfg(), workspace_id="design")
    assert result["stage"] == "fading"


def test_unverified_event_date_cannot_fall_back_to_fresh_publication():
    evidence = claim(("a", "Alpha"), ("b", "Beta"))
    evidence["evidence"][0]["date_status"] = "unverified"
    result = assess_claim(evidence, [post("a", [1, 0]), post("b", [1, 0])], cfg(), workspace_id="design")
    assert result["stage"] == "weak"


def assess_research(c,posts,config,*,workspace_id):
    dated={p.post_id:p for p in posts}
    for e in c['evidence']:
        if not e.get('event_date') and e.get('date_status')!='unverified':
            e['event_date']=dated[e['doc_id']].published_at.isoformat()
            e['date_status']='metadata'
    return assess_claim(c,posts,config,workspace_id=workspace_id)


def research_claim():
    return {**claim(('a','arxiv:1'),('b','arxiv:2')),'kind':'research',
        'research_scope_check':{'status':'confirmed'},
        'research_independence':{'status':'independent','independent_group_count':2,
            'independent_groups':[['arxiv:1'],['arxiv:2']]}}


def test_research_survives_quiet_weeks_without_daily_growth():
    result=assess_research(research_claim(),[post('a',[1,0],hours=24*20),post('b',[1,0],hours=24*10)],cfg(),workspace_id='design')
    assert result['stage']=='stable'
    assert result['lifecycle_window_days']==90


def test_research_fades_only_after_90_days_without_independent_work():
    result=assess_research(research_claim(),[post('a',[1,0],hours=24*100),post('b',[1,0],hours=24*91)],cfg(),workspace_id='design')
    assert result['stage']=='fading'
    renewed=assess_research(research_claim(),[post('a',[1,0],hours=24*100),post('b',[1,0],hours=24*20)],cfg(),workspace_id='design')
    assert renewed['stage']=='weak'
    assert renewed['recent_independent_groups']==1


def test_broad_model_verdict_alone_cannot_promote_research():
    c=research_claim();c.pop('research_scope_check')
    result=assess_research(c,[post('a',[1,0]),post('b',[1,0])],cfg(),workspace_id='design')
    assert result['stage']=='weak'
    assert result['reason']=='research_scope_not_confirmed'


def test_new_work_same_authors_updates_activity_not_independence():
    c=research_claim()
    c['research_independence']['independent_groups'][0].append('arxiv:3')
    c['evidence'].append({'doc_id':'c','originator':'arxiv:3','change_quote':'new work'})
    posts=[post('a',[1,0],hours=24*200),post('b',[1,0],hours=24*100),post('c',[1,0],hours=24*2)]
    result=assess_research(c,posts,cfg(),workspace_id='design')
    assert result['stage']=='weak'
    assert result['originator_count']==2
    assert result['recent_independent_groups']==1


def test_research_original_date_overrides_recent_repost():
    c=research_claim()
    for e in c['evidence']:
        e['event_date']='2020-01-01';e['date_status']='metadata'
    result=assess_research(c,[post('a',[1,0]),post('b',[1,0])],cfg(),workspace_id='design')
    assert result['stage']=='fading'


def test_research_boundary_and_future_dates(monkeypatch):
    from datetime import datetime, timezone, timedelta
    from worker.services import semantic_clustering as sc
    now=datetime(2026,10,23,tzinfo=timezone.utc)
    class Frozen(datetime):
        @classmethod
        def now(cls,tz=None):return now
    monkeypatch.setattr(sc,'datetime',Frozen)
    for days, expected in [(89,'stable'),(90,'stable'),(91,'fading')]:
        posts=[replace(post(i,[1,0]),published_at=now-timedelta(days=days)) for i in ('a','b')]
        assert assess_research(research_claim(),posts,cfg(),workspace_id='design')['stage']==expected
    posts=[replace(post(i,[1,0]),published_at=now+timedelta(days=1)) for i in ('a','b')]
    assert assess_research(research_claim(),posts,cfg(),workspace_id='design')['reason']=='future_research_publication'


def test_versions_of_one_work_cannot_refresh_research_activity():
    c=research_claim()
    c['evidence'].append({'doc_id':'version','originator':'arxiv:1','change_quote':'new version'})
    posts=[post('a',[1,0],hours=24*100),post('b',[1,0],hours=24*100),post('version',[1,0])]
    result=assess_research(c,posts,cfg(),workspace_id='design')
    assert result['stage']=='fading'


def test_missing_original_research_date_cannot_use_delivery_date():
    c=research_claim()
    result=assess_claim(c,[post('a',[1,0]),post('b',[1,0])],cfg(),workspace_id='design')
    assert result['reason']=='research_original_date_missing'
