"""Read-only inventory: source point IDs, production input texts and sparse vectors."""
import asyncio
import hashlib
import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from qdrant_client import AsyncQdrantClient
from shared.config import get_settings
from worker.tasks.reindex_task import ReindexTask, _as_dict
from worker.cloudru_embeddings import MODEL, CloudRuEmbeddingsClient
from scripts.cloudru_migration_state import migration_lock

ROOT=Path("/migration")

async def main():
    lock=migration_lock(ROOT)
    (ROOT/"inventory-summary.json").write_text(json.dumps({"state":"running"}))
    settings=get_settings()
    engine=create_async_engine(settings.database_url)
    q=AsyncQdrantClient(url=settings.qdrant_url,timeout=120)
    db=sqlite3.connect(ROOT/"inventory.sqlite")
    db.execute("CREATE TABLE IF NOT EXISTS docs (id TEXT PRIMARY KEY, workspace TEXT, post_id TEXT, content TEXT, payload TEXT, sparse TEXT, fingerprint TEXT, tokens INTEGER, vector BLOB)")
    builder=ReindexTask.__new__(ReindexTask);builder.settings=settings
    client=CloudRuEmbeddingsClient(settings=settings,client=object())
    db.execute("CREATE TEMP TABLE seen_ids (id TEXT PRIMARY KEY)")
    offset=None;count=0;missing=0
    aliases={a.alias_name:a.collection_name for a in (await q.get_aliases()).aliases}
    source=aliases["frontier_docs_active"]
    if source.find("embeddingsgigar")==-1: raise RuntimeError("Unexpected source model")
    (ROOT/"source-aliases.json").write_text(json.dumps(aliases))
    async with engine.connect() as conn:
        while True:
            points,offset=await q.scroll(source,limit=256,offset=offset,with_payload=True,with_vectors=["sparse"])
            db.executemany("INSERT OR IGNORE INTO seen_ids VALUES(?)",[(str(p.id),) for p in points])
            ids=[str(p.payload.get("doc_id") or p.payload.get("post_id") or "") for p in points]
            rows=(await conn.execute(text("SELECT p.*, s.extra AS source_extra FROM posts p LEFT JOIN sources s ON s.id=p.source_id AND s.workspace_id=p.workspace_id WHERE p.id=ANY(:ids)"),{"ids":ids})).mappings().all()
            posts={str(r["id"]):dict(r) for r in rows}
            enrich={}
            for r in (await conn.execute(text("SELECT post_id,kind,data FROM post_enrichments WHERE post_id=ANY(:ids)"),{"ids":ids})).mappings():
                enrich.setdefault(str(r["post_id"]),{})[r["kind"]]=_as_dict(r["data"])
            for point,pid in zip(points,ids):
                post=posts.get(pid)
                if not post: missing+=1;continue
                workspace=post["workspace_id"]
                if workspace != point.payload.get("workspace_id"): raise RuntimeError("Workspace mismatch")
                content,_,_,_=builder._build_index_document({"post":post,"enrichments":enrich.get(pid,{})})
                content=client.prepare(content)
                if not content.strip(): raise RuntimeError("Empty production input")
                payload=dict(point.payload);payload["embedding_version"]=MODEL
                payload["cloudru_input_sha256"]=hashlib.sha256(content.encode()).hexdigest()
                sparse=(point.vector or {}).get("sparse")
                sparse_json=json.dumps(sparse.model_dump() if hasattr(sparse,"model_dump") else sparse)
                fingerprint=hashlib.sha256(content.encode()).hexdigest()
                db.execute("INSERT INTO docs(id,workspace,post_id,content,payload,sparse,fingerprint) VALUES(?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET workspace=excluded.workspace,post_id=excluded.post_id,content=excluded.content,payload=excluded.payload,sparse=excluded.sparse,vector=CASE WHEN docs.fingerprint=excluded.fingerprint THEN docs.vector ELSE NULL END,tokens=CASE WHEN docs.fingerprint=excluded.fingerprint THEN docs.tokens ELSE NULL END,fingerprint=excluded.fingerprint",(str(point.id),workspace,pid,content,json.dumps(payload),sparse_json,fingerprint))
            db.commit();count+=len(points)
            if count%10240==0: print(json.dumps({"scanned":count,"missing_posts":missing}),flush=True)
            if offset is None: break
    final_aliases={a.alias_name:a.collection_name for a in (await q.get_aliases()).aliases}
    if final_aliases!=aliases:raise RuntimeError("Source aliases changed during inventory")
    if missing==0:
        db.execute("DELETE FROM docs WHERE id NOT IN (SELECT id FROM seen_ids)")
        db.commit()
    result={"state":"complete" if missing==0 else "incomplete","scanned":count,"missing_posts":missing,"documents":db.execute("select count(*) from docs").fetchone()[0],"utf8_bytes":db.execute("select sum(length(cast(content as blob))) from docs").fetchone()[0]}
    (ROOT/"inventory-summary.json").write_text(json.dumps(result))
    print(json.dumps(result),flush=True)
    db.close();await q.close();await engine.dispose()
    if missing: raise RuntimeError("Orphan source points require reconciliation before cutover")

if __name__=="__main__": asyncio.run(main())
