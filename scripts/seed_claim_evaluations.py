"""Перенести завершённый shadow в cache; допускается только тот же runtime и входы."""
import argparse
import hashlib
import json
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from scripts.refresh_claim_signals import analysis_documents, engine_fingerprint
from scripts.shadow_claim_evidence import digest, save


def seed(report_path,snapshot_path,metrics_path,metadata_path,state):
    read=lambda p:json.loads(p.read_text(encoding='utf-8-sig'))
    report,snap,metrics,metadata=map(read,(report_path,snapshot_path,metrics_path,metadata_path))
    # shadow_claim_evidence подписывает snapshot после сортировки своей очереди.
    priority = set(snap.get("priority_ids", []))
    snap['candidates'].sort(key=lambda c:(c['id'] not in priority,c['workspace_id'],c['id']))
    binding=report['binding'];root=Path(__file__).resolve().parents[1]
    tree={str(p.relative_to(root)):hashlib.sha256(p.read_bytes()).hexdigest()
        for folder in ('worker','shared','admin') for p in sorted((root/folder).rglob('*.py'))}
    if (not report.get('coverage_complete') or binding['decision_tree_sha256']!=digest(tree)
            or binding['snapshot_sha256']!=digest(snap) or binding['metrics_sha256']!=digest(metrics)
            or binding['research_metadata_sha256']!=digest(metadata)):
        raise ValueError('shadow_binding_mismatch')
    candidates={c['id']:c for c in snap['candidates']}
    directory=state/'evaluations';directory.mkdir(parents=True,exist_ok=True)
    count=0
    for row in report['results']:
        if row['result'].get('errors') or row['result']['status']=='error':continue
        candidate=candidates[row['candidate_id']]
        documents=analysis_documents(candidate,metrics['posts'],metadata)
        key={'workspace_id':candidate['workspace_id'],'documents':documents,
             'engine':engine_fingerprint(),'route':binding['route_fingerprint']}
        path=directory/(digest(key)+'.json')
        if path.exists():continue
        save(path,{'binding':key,'result':row['result'],
                   'seeded_from':str(report_path),'shadow_binding':binding})
        count+=1
    return count


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ('report','snapshot','metrics','metadata','state'):parser.add_argument(name,type=Path)
    args=parser.parse_args()
    print(json.dumps({'seeded':seed(args.report,args.snapshot,args.metrics,args.metadata,args.state)}))
