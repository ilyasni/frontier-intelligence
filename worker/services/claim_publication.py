"""Публикация проверенных тезисов без подмены источников независимыми командами."""
from datetime import datetime, timezone
import hashlib
import json
import re

from sqlalchemy import text


PREFIX='claim-evidence:'


def prepare_record(claim, assessment, posts, *, workspace_id, title_ru):
    # Этот rollout принимает исследовательские направления. Product/practice
    # остаются в прежнем pipeline до отдельной приёмки их lifecycle.
    if claim.get('kind')!='research':return None
    if claim.get('status')!='verified':return None
    if claim.get('kind')=='research' and claim.get('research_scope_check',{}).get('status')!='confirmed':
        return None
    if assessment.get('reason')!='research_independent_work_lifecycle':
        return None
    if assessment.get('stage') not in {'stable','emerging','weak','fading'}:
        return None
    if not isinstance(title_ru,str) or not re.search('[А-Яа-яЁё]',title_ru) or len(title_ru)>1000:
        raise ValueError('russian_title_required')
    by_id={p['post_id']:p for p in posts if p['workspace_id']==workspace_id}
    wanted={e['doc_id'] for e in claim['evidence']}
    if not wanted or not wanted<=set(by_id):
        raise ValueError('missing_or_cross_workspace_evidence')
    sources=sorted({by_id[i]['source_id'] for i in wanted if by_id[i].get('source_id')})
    dates=[]
    for e in claim['evidence']:
        raw=e.get('event_date') or by_id[e['doc_id']]['published_at']
        dt=datetime.fromisoformat(raw.replace('Z','+00:00')) if isinstance(raw,str) else raw
        dates.append(dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt)
    key=PREFIX+claim.get('canonicalization',{}).get('canonical_id',claim['id'])
    groups=assessment['originator_count']
    summary=(f'Независимые исследовательские группы: {groups}. ' if claim['kind']=='research'
             else f'Независимые команды или внедрения: {groups}. ')+title_ru.strip()
    return {'id':hashlib.sha256((workspace_id+'|'+key).encode()).hexdigest()[:32],
        'workspace_id':workspace_id,'signal_key':key,'title':title_ru.strip(),
        'signal_stage':assessment['stage'],'doc_ids':sorted(wanted),'source_ids':sources,
        'source_count':len(sources),'distinct_originators':groups,
        'evidence':claim['evidence'],'first_seen_at':min(dates),'last_seen_at':max(dates),
        'explainability':{'claim_pipeline':{'version':'claim-evidence-v5','summary_ru':summary},
                          'claim_evidence':claim,'claim_stage':assessment}}


async def publish_records(session, records, *, run_id):
    """Новые записи — только подтверждённые повышения; lifecycle обновляет уже опубликованные."""
    keys=[(row['workspace_id'],row['signal_key']) for row in records]
    if len(keys)!=len(set(keys)):raise ValueError('duplicate_publication_identity')
    changed=[]
    for row in records:
        if not row['signal_key'].startswith(PREFIX):raise ValueError('foreign_signal_namespace')
        params={**row,'run_id':run_id}
        for key in ('doc_ids','source_ids','evidence','explainability'):
            params[key]=json.dumps(row[key],ensure_ascii=False,default=str)
        result=await session.execute(text("""
            INSERT INTO emerging_signals
              (id,workspace_id,signal_key,title,signal_stage,doc_ids,source_ids,source_count,
               distinct_originators,evidence,explainability,first_seen_at,last_seen_at)
            SELECT :id,:workspace_id,:signal_key,:title,:signal_stage,CAST(:doc_ids AS jsonb),
              CAST(:source_ids AS jsonb),:source_count,:distinct_originators,CAST(:evidence AS jsonb),
              CAST(:explainability AS jsonb) || jsonb_build_object('claim_run_id',CAST(:run_id AS text)),
              :first_seen_at,:last_seen_at
            WHERE :signal_stage IN ('stable','emerging') OR EXISTS
              (SELECT 1 FROM emerging_signals WHERE workspace_id=:workspace_id AND signal_key=:signal_key)
            ON CONFLICT (workspace_id,signal_key) DO UPDATE SET
              title=EXCLUDED.title,signal_stage=EXCLUDED.signal_stage,doc_ids=EXCLUDED.doc_ids,
              source_ids=EXCLUDED.source_ids,source_count=EXCLUDED.source_count,
              distinct_originators=EXCLUDED.distinct_originators,evidence=EXCLUDED.evidence,
              explainability=EXCLUDED.explainability,first_seen_at=EXCLUDED.first_seen_at,
              last_seen_at=EXCLUDED.last_seen_at,updated_at=NOW()
            RETURNING id
        """),params)
        changed.extend(result.scalars().all())
    return changed
