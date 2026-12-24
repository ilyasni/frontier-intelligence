"""Frozen read-only shadow; writes only local evaluation files, never trend tables."""
from __future__ import annotations

import argparse
import asyncio
from datetime import datetime
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

from shared.wormsoft_http import CapacityWait

from worker.llm_router_client import LLMRouterClient
from worker.services import claim_evidence, claim_stage, semantic_clustering as sc
from worker.services import clustering_math
from worker.services.design_practice_gate import _route_fingerprint
from worker.services.research_identity import canonical_research_work


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False, default=str).encode()).hexdigest()


def save(path, value):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    temp.replace(path)


class RecordedClient:
    """Record exact calls; an interrupted request cannot silently replay on resume."""
    def __init__(self, client, directory, route):
        self.client, self.directory, self.route = client, directory, route
        self.directory.mkdir(parents=True, exist_ok=True)
        self.locks={}

    async def chat(self, **kwargs):
        key = digest({"route": self.route, "request": kwargs})
        async with self.locks.setdefault(key,asyncio.Lock()):
            return await self._request(key,kwargs)

    async def _request(self,key,kwargs):
        return await self._request_at(self.directory / f"{key}.json", key, kwargs)

    async def _request_at(self, path, key, kwargs):
        if path.exists():
            saved = json.loads(path.read_text(encoding="utf-8"))
            if saved.get("key") != key:
                raise ValueError("request_binding_mismatch")
            if saved["state"] == "complete":
                return SimpleNamespace(**saved["response"])
            if saved["state"] != "capacity_deferred":
                raise RuntimeError("unknown_previous_request_outcome")
        return await self._send(path, key, kwargs)

    async def _send(self, path, key, kwargs):
        save(path, {"state": "inflight", "key": key})
        try:
            result = await self.client.chat(**kwargs)
        except CapacityWait:
            # Только этот тип гарантирует локальный отказ до отправки модели.
            # При таймауте, отмене или сбое записи оставляем inflight.
            save(path, {"state": "capacity_deferred", "key": key})
            raise
        response = {name: getattr(result, name, None) for name in
                    ("content", "finish_reason", "provider", "model", "actual_model")}
        save(path, {"state": "complete", "key": key, "response": response})
        return SimpleNamespace(**response)


async def run(args):
    snapshot = json.loads(args.snapshot.read_text(encoding="utf-8-sig"))
    metrics = json.loads(args.metrics.read_text(encoding="utf-8-sig"))
    metadata = json.loads(args.metadata.read_text(encoding='utf-8-sig')) if args.metadata else {}
    asof = datetime.fromisoformat(snapshot["asof"])

    class Frozen(datetime):
        @classmethod
        def now(cls, tz=None):
            return asof.astimezone(tz) if tz else asof.replace(tzinfo=None)

    sc.datetime = clustering_math.datetime = Frozen
    posts = [sc.ClusterPost(**{**p, "published_at": datetime.fromisoformat(p["published_at"])})
             for p in metrics["posts"]]
    by_id = {p.post_id: p for p in posts}
    candidates = snapshot["candidates"]
    # Приоритет ручной проверки задаёт снимок, без привязки к конкретному корпусу.
    priority = set(snapshot.get("priority_ids", []))
    candidates.sort(key=lambda c: (c["id"] not in priority, c["workspace_id"], c["id"]))
    client = LLMRouterClient(redis=None, service_name="worker")
    try:
        route = await _route_fingerprint(client)
        root = Path(__file__).resolve().parents[1]
        decision_tree = {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
                         for folder in ("worker", "shared", "admin")
                         for p in sorted((root / folder).rglob("*.py"))}
        binding = {"snapshot_sha256": digest(snapshot), "metrics_sha256": digest(metrics),
                   "decision_tree_sha256": digest(decision_tree),
                   "engine_sha256": hashlib.sha256(Path(claim_evidence.__file__).read_bytes()).hexdigest(),
                   "stage_sha256": hashlib.sha256(Path(claim_stage.__file__).read_bytes()).hexdigest(),
                   "harness_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                   "route_fingerprint": route}
        binding['research_metadata_sha256']=digest(metadata)
        report = {"binding": binding, "asof": snapshot["asof"], "read_only": True,
                  "total_candidates": len(candidates), "results": []}
        if args.output.exists():
            report = json.loads(args.output.read_text(encoding="utf-8"))
            if report["binding"] != binding:
                raise ValueError("resume_binding_mismatch")
        recorded = RecordedClient(client, args.output.parent / "requests", route)
        completed = {r["candidate_id"] for r in report["results"]}
        async def evaluate(candidate):
            documents = []
            for doc_id in candidate["doc_ids"]:
                post = by_id.get(doc_id)
                if post is None or post.workspace_id != candidate["workspace_id"]:
                    raise ValueError("snapshot_missing_or_cross_workspace_document")
                documents.append({"id": post.post_id, "title": post.title, "url": post.url,
                                  "published_at": post.published_at.isoformat(), "content": post.content,
                                  "source_id": post.source_id})
                research=metadata.get('works',{}).get(canonical_research_work(post.url),{})
                documents[-1].update(authors=research.get('authors'),
                    research_published_at=research.get('original_published_at'))
            result = await claim_evidence.analyze_claims(documents, recorded, workspace_id=candidate["workspace_id"])
            if await _route_fingerprint(client) != route:
                raise RuntimeError("route_changed")
            for claim in result.get("claims", []):
                claim["stage_assessment"] = claim_stage.assess_claim(
                    claim, posts, metrics["cfg"][candidate["workspace_id"]], workspace_id=candidate["workspace_id"])
                if any('claim_id' not in e or e['claim_id']==claim['id'] for e in result.get('errors',[])):
                    claim["stage_assessment"] = {"stage": "weak", "reason": "incomplete_analysis"}
            return {"candidate_id": candidate["id"], "workspace_id": candidate["workspace_id"],
                    "original_stage": candidate["signal_stage"], "result": result}

        pending=[c for c in candidates if c['id'] not in completed]
        if args.limit:
            pending=pending[:max(0,args.limit-len(report['results']))]
        concurrency=args.concurrency
        if not 1<=concurrency<=4:
            raise ValueError('concurrency_must_be_1_to_4')
        report['concurrency']=concurrency
        for offset in range(0,len(pending),concurrency):
            rows=await asyncio.gather(*(evaluate(c) for c in pending[offset:offset+concurrency]))
            for row in rows:
                report['results'].append(row)
                report['coverage_complete']=len(report['results'])==len(candidates)
                save(args.output,report)
                result=row['result']
                print(json.dumps({'completed':len(report['results']),'candidate':row['candidate_id'],
                    'status':result['status'],'claims':len(result.get('claims',[])),
                    'stages':[c['stage_assessment']['stage'] for c in result.get('claims',[])]}),flush=True)
    finally:
        await client.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("metrics", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument('--metadata',type=Path)
    parser.add_argument('--concurrency',type=int,default=1)
    asyncio.run(run(parser.parse_args()))
