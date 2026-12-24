"""Затухание принятых исследований независимо от discovery, LLM и доступности metadata API."""
from datetime import datetime,timezone,timedelta
import json
from sqlalchemy import text
from worker.services.claim_publication import PREFIX


def accepted_research_stage(claim,now):
    if (claim.get('kind')!='research' or claim.get('status')!='verified' or
            claim.get('research_scope_check',{}).get('status')!='confirmed'):
        raise ValueError('unaccepted_research_claim')
    identity=claim.get('research_independence',{})
    groups=identity.get('independent_groups',[])
    if identity.get('status')!='independent' or len(groups)<2:
        raise ValueError('unaccepted_research_independence')
    work_groups={work:i for i,group in enumerate(groups) for work in group}
    dates={}
    for evidence in claim['evidence']:
        work=evidence['originator']
        if work not in work_groups or evidence.get('date_status')!='metadata':
            raise ValueError('unaccepted_research_date')
        date=datetime.fromisoformat(evidence['event_date']).replace(tzinfo=timezone.utc)
        if date>now:raise ValueError('future_research_date')
        dates[work]=min(date,dates.get(work,date))
    latest={}
    for work,date in dates.items():
        group=work_groups[work]
        latest[group]=max(date,latest.get(group,date))
    if len(latest)!=len(groups):raise ValueError('missing_accepted_group_evidence')
    cutoff=now-timedelta(days=90)
    recent=sum(date>=cutoff for date in latest.values())
    return {'stage':'fading' if max(latest.values())<cutoff else 'stable' if recent>=2 else 'weak',
        'recent_independent_groups':recent,'last_independent_work_at':max(latest.values()).isoformat(),
        'lifecycle_window_days':90}


async def age_accepted_research(session,workspaces,now):
    await session.execute(text("SELECT pg_advisory_xact_lock(hashtext('claim-publication-v5'))"))
    rows=(await session.execute(text("""
        SELECT id,workspace_id,signal_stage,explainability FROM emerging_signals
        WHERE workspace_id=ANY(:workspaces) AND signal_key LIKE :owned
          AND explainability->'claim_evidence'->>'kind'='research'
          AND NOT (explainability ? 'claim_withdrawal')
          AND NOT (explainability ? 'claim_quarantine')
        ORDER BY id FOR UPDATE
    """),{'workspaces':workspaces,'owned':PREFIX+'%'})).mappings().all()
    changed=[]
    for row in rows:
        explanation=dict(row['explainability'])
        stage=accepted_research_stage(explanation['claim_evidence'],now)
        if row['signal_stage']==stage['stage']:continue
        explanation['claim_stage']={**explanation['claim_stage'],**stage,'aged_at':now.isoformat()}
        await session.execute(text("""
            UPDATE emerging_signals SET signal_stage=:stage,explainability=CAST(:explanation AS jsonb),
              updated_at=NOW() WHERE id=:id AND workspace_id=:workspace_id AND signal_key LIKE :owned
        """),{'id':row['id'],'workspace_id':row['workspace_id'],'stage':stage['stage'],'owned':PREFIX+'%',
              'explanation':json.dumps(explanation,ensure_ascii=False)})
        changed.append(row['id'])
    return changed
