from datetime import datetime,timezone,timedelta
import pytest
from worker.services.claim_lifecycle import accepted_research_stage


def accepted(days):
    now=datetime(2026,10,24,tzinfo=timezone.utc)
    return now,{'kind':'research','status':'verified','research_scope_check':{'status':'confirmed'},
        'research_independence':{'status':'independent','independent_groups':[['A'],['B']]},
        'evidence':[{'originator':work,'date_status':'metadata',
            'event_date':(now-timedelta(days=d)).date().isoformat()} for work,d in zip(['A','B'],days)]}


@pytest.mark.parametrize('days,stage',[([89,90],'stable'),([90,91],'weak'),([91,100],'fading')])
def test_aging_does_not_need_discovery_or_model(days,stage):
    now,claim=accepted(days)
    assert accepted_research_stage(claim,now)['stage']==stage


def test_repost_does_not_extend_original_work_lifecycle():
    now,claim=accepted([91,100])
    claim['evidence'].append({'originator':'A','date_status':'metadata','event_date':now.date().isoformat()})
    assert accepted_research_stage(claim,now)['stage']=='fading'


def test_unverified_direction_cannot_be_revived_by_lifecycle():
    now,claim=accepted([1,2]);claim['status']='insufficient'
    with pytest.raises(ValueError,match='unaccepted_research_claim'):accepted_research_stage(claim,now)


@pytest.mark.asyncio
async def test_legacy_seven_day_cleanup_excludes_claim_namespace():
    from worker.services.semantic_clustering import _lifecycle_updates
    class Session:
        calls=[]
        async def execute(self,query,params):self.calls.append(str(query))
    session=Session()
    await _lifecycle_updates(session,'design',set(),set(),set(),
        {'semantic_cluster_archive_hours':168,'semantic_cluster_cooling_hours':24})
    emerging=next(q for q in session.calls if 'UPDATE emerging_signals' in q)
    assert "NOT starts_with(COALESCE(signal_key, ''), 'claim-evidence:')" in emerging
