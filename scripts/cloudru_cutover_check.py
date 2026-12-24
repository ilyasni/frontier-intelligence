"""Exact coverage checks and paired alias transaction. Host holds migration.lock."""
import asyncio
import json
import sqlite3
import sys
from pathlib import Path
from qdrant_client import AsyncQdrantClient
from qdrant_client.models import CreateAlias, CreateAliasOperation, DeleteAlias, DeleteAliasOperation
from shared.config import get_settings
from shared.embedding_models import qdrant_collection_name_for_embedding
from worker.cloudru_embeddings import MODEL

ROOT=Path("/migration")

def require_same(actual, expected, label):
    if actual!=expected:
        raise RuntimeError(label+" coverage or workspace mismatch")

async def identities(q, collection, *, target=False):
    result={};offset=None
    while True:
        points,offset=await q.scroll(collection,limit=1024,offset=offset,with_payload=["workspace_id","embedding_version"],with_vectors=False)
        for p in points:
            if not p.payload.get("workspace_id"):raise RuntimeError("Missing workspace")
            if target and p.payload.get("embedding_version")!=MODEL:raise RuntimeError("Mixed embedding versions")
            result[str(p.id)]=p.payload["workspace_id"]
        if offset is None:return result

async def main(stage):
    settings=get_settings();q=AsyncQdrantClient(url=settings.qdrant_url,timeout=120)
    sources=json.loads((ROOT/"source-aliases.json").read_text())
    targets={"frontier_docs_active":qdrant_collection_name_for_embedding(settings.qdrant_collection,MODEL),
             "trend_clusters_active":qdrant_collection_name_for_embedding(settings.qdrant_trends_collection,MODEL)}
    try:
        aliases={a.alias_name:a.collection_name for a in (await q.get_aliases()).aliases}
        if stage=="cutover_rollback":
            if all(aliases.get(alias)==sources[alias] for alias in targets):
                print("Aliases already on original collections",flush=True)
                return
            for alias,target in targets.items():
                if aliases.get(alias)!=target:raise RuntimeError("Unexpected alias during rollback")
            destination={alias:sources[alias] for alias in targets}
        else:
            require_same(aliases,sources,"Source aliases")
            summary=json.loads((ROOT/"inventory-summary.json").read_text())
            if summary.get("state")!="complete" or summary.get("missing_posts")!=0:raise RuntimeError("Incomplete inventory")
            db=sqlite3.connect(ROOT/"inventory.sqlite")
            if db.execute("SELECT count(*) FROM embeddings WHERE state!='done'").fetchone()[0]:raise RuntimeError("Ambiguous paid requests")
            if db.execute("SELECT count(*) FROM docs d LEFT JOIN embeddings e USING(fingerprint) WHERE e.vector IS NULL").fetchone()[0]:raise RuntimeError("Missing vectors")
            docs=dict(db.execute("SELECT id,workspace FROM docs"));db.close()
            source_docs=await identities(q,sources["frontier_docs_active"])
            require_same(source_docs,docs,"Frozen source documents")
            target_docs=await identities(q,targets["frontier_docs_active"],target=True)
            require_same(target_docs,docs,"Target documents")
            trends=await identities(q,sources["trend_clusters_active"])
            audit=json.loads((ROOT/"trend-migration-summary.json").read_text())
            require_same(set(trends),set(audit["source_ids"]),"Source trends")
            quarantined=json.loads((ROOT/"trend-quarantine-output.json").read_text())
            quarantine_ids={p["id"] for p in quarantined}
            require_same(quarantine_ids,set(audit["quarantined_ids"]),"Quarantine")
            expected={i:w for i,w in trends.items() if i not in quarantine_ids}
            require_same(set(expected),set(audit["target_ids"]),"Trend manifest")
            require_same(await identities(q,targets["trend_clusters_active"],target=True),expected,"Target trends")
            for alias,target in targets.items():
                info=await q.get_collection(target)
                dense=info.config.params.vectors["dense"]
                if dense.size!=1024 or str(getattr(dense.distance,"value",dense.distance)).lower()!="cosine":raise RuntimeError("Wrong vector schema")
                if str(getattr(info.status,"value",info.status)).lower()!="green":raise RuntimeError("Target collection not healthy")
                source=await q.get_collection(sources[alias])
                if set(info.config.params.sparse_vectors or {})!=set(source.config.params.sparse_vectors or {}):raise RuntimeError("Sparse schema mismatch")
            result={"documents":len(docs),"trends":len(expected),"quarantined":len(quarantine_ids),"coverage":"exact","targets":targets}
            (ROOT/"cutover-validation.json").write_text(json.dumps(result))
            print(json.dumps(result),flush=True)
            if stage=="cutover_check":return
            destination=targets
        operations=[]
        for alias,target in destination.items():
            operations.extend([DeleteAliasOperation(delete_alias=DeleteAlias(alias_name=alias)),CreateAliasOperation(create_alias=CreateAlias(alias_name=alias,collection_name=target))])
        await q.update_collection_aliases(change_aliases_operations=operations)
        final={a.alias_name:a.collection_name for a in (await q.get_aliases()).aliases}
        for alias,target in destination.items():
            if final.get(alias)!=target:raise RuntimeError("Alias transaction verification failed")
        print(json.dumps({"stage":stage,"aliases":destination}),flush=True)
    finally:await q.close()

if __name__=="__main__":
    if sys.argv[1] not in ("cutover_check","cutover_apply","cutover_rollback"):raise SystemExit("Unsupported stage")
    asyncio.run(main(sys.argv[1]))
