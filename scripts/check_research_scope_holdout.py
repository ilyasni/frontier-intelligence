"""Read-only semantic regression on explicitly synthetic, pre-labelled cases."""
import argparse
import asyncio
import hashlib
import json
from pathlib import Path

from scripts.shadow_claim_evidence import RecordedClient, digest, save
from worker.llm_router_client import LLMRouterClient
from worker.services.claim_evidence import _chat
from worker.services.design_practice_gate import _route_fingerprint
from worker.services import research_scope


async def run(fixture, output):
    data=json.loads(fixture.read_text(encoding='utf-8'))
    client=LLMRouterClient(redis=None,service_name='worker')
    try:
        route=await _route_fingerprint(client)
        binding={'fixture_sha256':digest(data),'route':route,
            'scope_sha256':hashlib.sha256(Path(research_scope.__file__).read_bytes()).hexdigest(),
            'harness_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
        report={'synthetic':True,'binding':binding,'results':[],'total':len(data['cases'])}
        if output.exists():
            report=json.loads(output.read_text(encoding='utf-8'))
            if report['binding']!=binding:raise ValueError('resume_binding_mismatch')
        recorded=RecordedClient(client,output.parent/'requests',route)
        completed={r['id'] for r in report['results']}
        for case in data['cases']:
            if case['id'] in completed:continue
            docs=[{'id':case['id']+'/'+d['id'],'title':d['title'],'content':d['content'],
                   'url':'https://example.org/synthetic/'+case['id']+'/'+d['id']}
                  for d in case['documents']]
            claim={**case['claim'],'evidence':[{'doc_id':d['id']} for d in docs]}
            # expected/category remain in the local evaluator, never in model inputs.
            row={'id':case['id'],'category':case['category'],'expected':case['expected']}
            try:
                result=await research_scope.check_research_scope(claim,docs,recorded,_chat)
                row['result']=result
                expected=case['expected']
                passed=(result['status']=='confirmed') if expected['status']=='confirmed' else result['status']!='confirmed'
                if 'compatible_document_ids' in expected:
                    wanted={case['id']+'/'+i for i in expected['compatible_document_ids']}
                    actual=set(result.get('compatible_document_ids',[
                        r['doc_id'] for r in result.get('measurement_targets',[])
                        if r['relation'] in {'direct','operationalization'}]))
                    passed=passed and actual==wanted
                    if len(wanted)>=2:
                        subset={**claim,'evidence':[{'doc_id':i} for i in sorted(wanted)]}
                        row['subset']=await research_scope.check_research_scope(subset,docs,recorded,_chat)
                        passed=passed and row['subset']['status']=='confirmed'
                row['passed']=passed
            except Exception as exc:
                row.update(passed=False,error=type(exc).__name__+': '+str(exc))
            if await _route_fingerprint(client)!=route:raise RuntimeError('route_changed')
            report['results'].append(row)
            report['coverage_complete']=len(report['results'])==len(data['cases'])
            save(output,report)
            print(json.dumps({'id':case['id'],'passed':row['passed'],
                'status':row.get('result',{}).get('status'),'error':row.get('error')}),flush=True)
    finally:
        await client.close()


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('fixture',type=Path)
    parser.add_argument('output',type=Path)
    args=parser.parse_args()
    asyncio.run(run(args.fixture,args.output))
