"""Resumable side-by-side migration; never modifies active aliases or Postgres."""
import argparse
import asyncio
import json
import sqlite3
import time
from pathlib import Path
import numpy as np
from qdrant_client import AsyncQdrantClient
from qdrant_client.models import VectorParams, Distance, HnswConfigDiff, PointStruct, PointIdsList
from shared.config import get_settings
from shared.embedding_models import qdrant_collection_name_for_embedding
from worker.cloudru_embeddings import CloudRuEmbeddingsClient, MODEL
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from scripts.cloudru_migration_state import MigrationLedger, migration_lock, trend_member_ids, normalized_centroid, quarantine_matches

ROOT=Path("/migration")

async def ensure_target(q, source, target):
    aliases={a.collection_name for a in (await q.get_aliases()).aliases}
    if target in aliases: raise RuntimeError("Refusing to overwrite an active target")
    src=await q.get_collection(source)
    if not await q.collection_exists(target):
        await q.create_collection(target,vectors_config={"dense":VectorParams(size=1024,distance=Distance.COSINE,on_disk=True)},
            sparse_vectors_config=src.config.params.sparse_vectors,
            hnsw_config=HnswConfigDiff(m=16,ef_construct=100,max_indexing_threads=1,on_disk=True),on_disk_payload=True)
        for name,schema in src.payload_schema.items():
            await q.create_payload_index(target,field_name=name,field_schema=schema.data_type,wait=True)
    info=await q.get_collection(target)
    if info.config.params.vectors["dense"].size!=1024: raise RuntimeError("Target dimension mismatch")

async def embed_wave(client, ledger, items, *, batch_size):
    claimed=ledger.claim(items)
    chunks=[claimed[i:i+batch_size] for i in range(0,len(claimed),batch_size)]
    async def persist_chunk(chunk):
        vectors,tokens=await client.embed_batch([content for _,content in chunk])
        ledger.finish([key for key,_ in chunk],vectors,tokens)
    results=await asyncio.gather(*(persist_chunk(chunk) for chunk in chunks),return_exceptions=True)
    errors=[result for result in results if isinstance(result,BaseException)]
    if errors:raise errors[0]


async def main(args):
    lock=migration_lock(ROOT)
    settings=get_settings()
    summary=json.loads((ROOT/"inventory-summary.json").read_text())
    if summary.get("state")!="complete" or summary.get("missing_posts")!=0:
        raise RuntimeError("Inventory is not complete; uploads and paid requests are disabled")
    contract={"model":MODEL,"endpoint":settings.cloudru_embeddings_api_base,"preprocessing":"instruct-en-v1-utf8-8000"}
    manifest=ROOT/"embedding-contract.json"
    if manifest.exists() and json.loads(manifest.read_text())!=contract:
        raise RuntimeError("Migration embedding contract changed; existing ledger cannot be reused")
    manifest.write_text(json.dumps(contract))
    db=sqlite3.connect(ROOT/"inventory.sqlite",timeout=120)
    db.execute("CREATE INDEX IF NOT EXISTS docs_fingerprint ON docs(fingerprint)")
    db.execute("CREATE INDEX IF NOT EXISTS docs_post ON docs(workspace,post_id)")
    db.commit()
    if db.execute("SELECT count(*) FROM docs").fetchone()[0]!=summary["documents"]:
        raise RuntimeError("Inventory document count differs from completed manifest")
    ledger=MigrationLedger(db)
    if db.execute("SELECT count(*) FROM embeddings WHERE state!='done'").fetchone()[0]:
        raise RuntimeError("Ambiguous prior paid request: reconcile before continuing")
    if args.stage=="embed":
        if args.max_rub<=0: raise RuntimeError("Explicit spend cap required")
        summary=json.loads((ROOT/"inventory-summary.json").read_text())
        if summary["missing_posts"]: raise RuntimeError("Unresolved orphan source documents")
        client=CloudRuEmbeddingsClient(settings=settings)
        try:
            after=""
            last_reported=db.execute("SELECT count(*) FROM embeddings").fetchone()[0]
            started=time.monotonic()
            while True:
                if (ROOT/"STOP_AFTER_BATCH").exists():break
                done=db.execute("SELECT count(*) FROM embeddings WHERE state='done'").fetchone()[0]
                configured_batch=max(1,min(128,getattr(args,"batch_size",16)))
                wave_size=configured_batch*max(1,min(4,getattr(args,"concurrency",1)))
                remaining=args.limit_texts-done if args.limit_texts else wave_size
                if remaining<=0:break
                batch_size=min(wave_size,remaining)
                rows=db.execute("SELECT d.fingerprint,d.content FROM docs d LEFT JOIN embeddings e USING(fingerprint) WHERE e.fingerprint IS NULL AND d.fingerprint>? GROUP BY d.fingerprint ORDER BY d.fingerprint LIMIT ?",(after,batch_size)).fetchall()
                if not rows:break
                after=rows[-1][0]
                upper=sum(len(content.encode())+64 for _,content in rows)
                if (ledger.budget_tokens()+upper)*3.32/1e6>args.max_rub:raise RuntimeError("Migration spending cap reached")
                await embed_wave(client,ledger,rows,batch_size=configured_batch)
                done=db.execute("SELECT count(*) FROM embeddings").fetchone()[0]
                if args.limit_texts and done>=args.limit_texts:break
                if done-last_reported>=2048:
                    print(json.dumps({"unique_texts":done,"tokens":ledger.tokens(),"calculated_rub":ledger.tokens()*3.32/1e6,"elapsed_s":round(time.monotonic()-started)}),flush=True)
                    last_reported=done
            print(json.dumps({"stage":"embedding_stage_finished","tokens":ledger.tokens(),"calculated_rub":ledger.tokens()*3.32/1e6}),flush=True)
        finally:await client.close()
        return
    missing=db.execute("SELECT count(*) FROM docs d LEFT JOIN embeddings e USING(fingerprint) WHERE e.vector IS NULL").fetchone()[0]
    if missing:raise RuntimeError("Unembedded documents remain")
    sources=json.loads((ROOT/"source-aliases.json").read_text())
    q=AsyncQdrantClient(url=settings.qdrant_url,timeout=120)
    try:
        live_aliases={a.alias_name:a.collection_name for a in (await q.get_aliases()).aliases}
        if live_aliases!=sources:raise RuntimeError("Source aliases changed since inventory")
        if args.stage=="documents":
            target=qdrant_collection_name_for_embedding(settings.qdrant_collection,MODEL)
            await ensure_target(q,sources["frontier_docs_active"],target)
            cursor=db.execute("SELECT d.id,d.payload,d.sparse,e.vector FROM docs d JOIN embeddings e USING(fingerprint) ORDER BY d.id")
            count=0
            while rows:=cursor.fetchmany(128):
                points=[]
                for ident,payload,sparse,blob in rows:
                    vector={"dense":np.frombuffer(blob,dtype='<f4').tolist()}
                    if json.loads(sparse):vector["sparse"]=json.loads(sparse)
                    points.append(PointStruct(id=ident,payload=json.loads(payload),vector=vector))
                await q.upsert(target,points=points,wait=True);count+=len(points)
                if count%10240==0:print(json.dumps({"indexed":count}),flush=True)
            offset=None
            while True:
                stored,offset=await q.scroll(target,limit=256,offset=offset,with_payload=["workspace_id"],with_vectors=False)
                extras=[]
                for point in stored:
                    row=db.execute("SELECT workspace FROM docs WHERE id=?",(str(point.id),)).fetchone()
                    if row is None:extras.append(point.id)
                    elif row[0]!=point.payload.get("workspace_id"):raise RuntimeError("Target workspace mismatch")
                if extras:await q.delete(target,points_selector=PointIdsList(points=extras),wait=True)
                if offset is None:break
            if (await q.count(target,exact=True)).count!=count:raise RuntimeError("Target document count mismatch")
            print(json.dumps({"stage":"documents_complete","count":count}),flush=True)
        elif args.stage=="trends":
            target=qdrant_collection_name_for_embedding(settings.qdrant_trends_collection,MODEL)
            await ensure_target(q,sources["trend_clusters_active"],target)
            engine=create_async_engine(settings.database_url)
            quarantine_plan=json.loads(Path(args.quarantine_file).read_text()) if args.quarantine_file else {}
            quarantined=[];source_ids=[];workspace_counts={}
            offset=None;count=0;seen_trends=set()
            while True:
                points,offset=await q.scroll(sources["trend_clusters_active"],limit=64,offset=offset,with_payload=True,with_vectors=False)
                migrated=[]
                for point in points:
                    source_ids.append(str(point.id))
                    payload=dict(point.payload);workspace=payload["workspace_id"]
                    if quarantine_matches(quarantine_plan,point.id,payload):
                        quarantined.append({"id":str(point.id),"payload":payload,"reason":quarantine_plan[str(point.id)].get("reason")})
                        continue
                    seen_trends.add(str(point.id))
                    workspace_counts[workspace]=workspace_counts.get(workspace,0)+1
                    async with engine.connect() as connection:
                        row=(await connection.execute(text("SELECT explainability FROM trend_clusters WHERE workspace_id=:workspace AND id=:ident"),{"workspace":workspace,"ident":payload["cluster_id"]})).first()
                    if row is None:raise RuntimeError("Source trend has no authoritative Postgres row")
                    explanation=row[0]
                    if isinstance(explanation,str):explanation=json.loads(explanation)
                    vectors=[]
                    for pid in trend_member_ids(payload,explanation):
                        row=db.execute("SELECT e.vector FROM docs d JOIN embeddings e USING(fingerprint) WHERE d.workspace=? AND d.post_id=?",(workspace,pid)).fetchone()
                        if row is None:raise RuntimeError("Trend member missing from migration inventory")
                        vectors.append(np.frombuffer(row[0],dtype='<f4').tolist())
                    if not vectors:raise RuntimeError("Trend has no member documents")
                    vector=normalized_centroid(vectors);CloudRuEmbeddingsClient.validate(vector)
                    payload["embedding_version"]=MODEL
                    payload["embedding_migration"]="480m-centroid-v1"
                    migrated.append(PointStruct(id=point.id,payload=payload,vector={"dense":vector}))
                if migrated:await q.upsert(target,points=migrated,wait=True)
                count+=len(migrated)
                if offset is None:break
            await engine.dispose()
            offset=None
            while True:
                stored,offset=await q.scroll(target,limit=256,offset=offset,with_payload=False,with_vectors=False)
                extras=[point.id for point in stored if str(point.id) not in seen_trends]
                if extras:await q.delete(target,points_selector=PointIdsList(points=extras),wait=True)
                if offset is None:break
            if (await q.count(target,exact=True)).count!=count:raise RuntimeError("Target trend count mismatch")
            (ROOT/"trend-quarantine-output.json").write_text(json.dumps(quarantined))
            (ROOT/"trend-migration-summary.json").write_text(json.dumps({"source_ids":sorted(source_ids),"target_ids":sorted(seen_trends),"quarantined_ids":[p["id"] for p in quarantined],"workspace_counts":workspace_counts}))
            print(json.dumps({"stage":"trends_complete","count":count,"quarantined":len(quarantined)}),flush=True)
    finally:await q.close();db.close()

if __name__=="__main__":
    parser=argparse.ArgumentParser();parser.add_argument("stage",choices=["embed","documents","trends"]);parser.add_argument("--max-rub",type=float,default=0);parser.add_argument("--limit-texts",type=int,default=0);parser.add_argument("--quarantine-file",default="");parser.add_argument("--batch-size",type=int,default=128);parser.add_argument("--concurrency",type=int,default=4)
    asyncio.run(main(parser.parse_args()))
