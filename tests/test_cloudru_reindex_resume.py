import json
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock
import pytest
from scripts import cloudru_reindex as migration

@pytest.mark.asyncio
async def test_limit_and_resume_do_not_send_extra_paid_requests(tmp_path,monkeypatch):
    monkeypatch.setattr(migration,"ROOT",tmp_path)
    monkeypatch.setattr(migration,"get_settings",lambda:SimpleNamespace(cloudru_embeddings_api_base="https://test.invalid/v1"))
    db=sqlite3.connect(tmp_path/"inventory.sqlite")
    db.execute("CREATE TABLE docs(id TEXT, workspace TEXT, post_id TEXT, fingerprint TEXT, content TEXT)")
    db.executemany("INSERT INTO docs VALUES(?,?,?,?,?)",[(str(i),"design",str(i),str(i),"text"+str(i)) for i in range(3)])
    db.commit();db.close()
    (tmp_path/"inventory-summary.json").write_text(json.dumps({"state":"complete","missing_posts":0,"documents":3}))
    api=SimpleNamespace(embed_batch=AsyncMock(side_effect=lambda texts: ([[1.0]*1024 for _ in texts],len(texts))),close=AsyncMock())
    monkeypatch.setattr(migration,"CloudRuEmbeddingsClient",lambda **kwargs:api)
    args=SimpleNamespace(stage="embed",max_rub=1,limit_texts=1)
    await migration.main(args)
    await migration.main(args)
    api.embed_batch.assert_awaited_once_with(["text0"])


@pytest.mark.asyncio
async def test_upload_rejects_incomplete_inventory_before_network(tmp_path,monkeypatch):
    monkeypatch.setattr(migration,"ROOT",tmp_path)
    monkeypatch.setattr(migration,"get_settings",lambda:SimpleNamespace(cloudru_embeddings_api_base="https://test.invalid/v1"))
    (tmp_path/"inventory-summary.json").write_text(json.dumps({"state":"running"}))
    with pytest.raises(RuntimeError,match="Inventory is not complete"):
        await migration.main(SimpleNamespace(stage="documents",max_rub=0,limit_texts=0))


@pytest.mark.asyncio
async def test_unknown_charge_reserve_blocks_an_over_budget_retry(tmp_path,monkeypatch):
    monkeypatch.setattr(migration,"ROOT",tmp_path)
    monkeypatch.setattr(migration,"get_settings",lambda:SimpleNamespace(cloudru_embeddings_api_base="https://test.invalid/v1"))
    db=sqlite3.connect(tmp_path/"inventory.sqlite")
    db.execute("CREATE TABLE docs(id TEXT,workspace TEXT,post_id TEXT,fingerprint TEXT,content TEXT)")
    db.execute("INSERT INTO docs VALUES('a','design','a','a','text')");db.commit()
    ledger=migration.MigrationLedger(db);ledger.claim([("a","text")]);ledger.reserve_unknown_retry([("a","text")],reason="bounded retry")
    db.close()
    (tmp_path/"inventory-summary.json").write_text(json.dumps({"state":"complete","missing_posts":0,"documents":1}))
    api=SimpleNamespace(embed_batch=AsyncMock(),close=AsyncMock())
    monkeypatch.setattr(migration,"CloudRuEmbeddingsClient",lambda **kwargs:api)
    with pytest.raises(RuntimeError,match="spending cap"):
        await migration.main(SimpleNamespace(stage="embed",max_rub=0.0003,limit_texts=0))
    api.embed_batch.assert_not_awaited()


@pytest.mark.asyncio
async def test_parallel_wave_keeps_successes_and_does_not_replay_unknown():
    from scripts.cloudru_migration_state import MigrationLedger
    db=sqlite3.connect(":memory:");ledger=MigrationLedger(db)
    async def respond(texts):
        if texts==["bad"]:raise RuntimeError("upstream ambiguity")
        return [[1.0]*1024],1
    api=SimpleNamespace(embed_batch=AsyncMock(side_effect=respond))
    items=[("a","good"),("b","bad"),("c","also good")]
    with pytest.raises(RuntimeError,match="upstream ambiguity"):
        await migration.embed_wave(api,ledger,items,batch_size=1)
    assert dict(db.execute("SELECT state,count(*) FROM embeddings GROUP BY state"))=={"done":2,"pending":1}
    assert ledger.tokens()==2
    with pytest.raises(RuntimeError,match="Ambiguous"):
        await migration.embed_wave(api,ledger,items,batch_size=1)
    assert api.embed_batch.await_count==3


@pytest.mark.asyncio
async def test_completed_chunk_is_durable_while_sibling_is_pending():
    import asyncio
    from scripts.cloudru_migration_state import MigrationLedger
    db=sqlite3.connect(":memory:");ledger=MigrationLedger(db)
    slow_started=asyncio.Event()
    async def respond(texts):
        if texts==["slow"]:
            slow_started.set()
            await asyncio.Event().wait()
        return [[1.0]*1024],7
    task=asyncio.create_task(migration.embed_wave(SimpleNamespace(embed_batch=respond),ledger,[("a","fast"),("b","slow")],batch_size=1))
    await slow_started.wait()
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):await task
    assert dict(db.execute("SELECT fingerprint,state FROM embeddings"))=={"a":"done","b":"pending"}
    assert ledger.tokens()==7
