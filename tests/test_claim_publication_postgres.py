"""Проверка публикации и старения в отдельной тестовой схеме PostgreSQL."""
import os
from datetime import datetime,timezone
import pytest
from sqlalchemy import text
from pathlib import Path
from uuid import uuid4
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from worker.services.claim_publication import prepare_record, publish_records
from worker.services.claim_lifecycle import age_accepted_research


@pytest.mark.asyncio
@pytest.mark.integration
async def test_publication_upsert_and_lifecycle_on_temporary_table():
    url = os.getenv("WORMSOFT_LEDGER_TEST_DATABASE_URL")
    if not url:
        pytest.skip("нужна изолированная БД")
    schema = "claim_test_" + uuid4().hex
    engine = create_async_engine(url)
    try:
        async with AsyncSession(engine) as session:
            await session.execute(text(f'CREATE SCHEMA {schema}'))
            await session.execute(text(f'SET LOCAL search_path TO {schema}'))
            sql = Path(__file__).resolve().parents[1] / "storage/postgres"
            conn = await session.connection()
            raw = (await conn.get_raw_connection()).driver_connection
            for file in ("init.sql", "migrations/20260714_provenance_dedup.sql"):
                await raw.execute((sql / file).read_text(encoding="utf-8"))
            await session.execute(text("INSERT INTO workspaces(id,name) VALUES ('design','Test')"))
            claim={'id':'test','kind':'research','status':'verified','research_scope_check':{'status':'confirmed'},
                'research_independence':{'status':'independent','independent_groups':[['a'],['b']]},
                'evidence':[{'doc_id':i,'originator':i,'event_date':'2026-10-01','date_status':'metadata'} for i in ['a','b']]}
            stage={'stage':'stable','reason':'research_independent_work_lifecycle','originator_count':2}
            posts=[{'post_id':i,'workspace_id':'design','source_id':'one','published_at':'2026-10-02'} for i in ['a','b']]
            row=prepare_record(claim,stage,posts,workspace_id='design',title_ru='Проверенный вопрос')
            assert await publish_records(session,[row],run_id='first')==[row['id']]
            assert await age_accepted_research(session,['design'],datetime(2027,1,1,tzinfo=timezone.utc))==[row['id']]
            from scripts.refresh_claim_signals import owned_binding
            old_binding=await owned_binding(session,['design'])
            row['signal_stage']='fading'
            assert await publish_records(session,[row],run_id='second')==[row['id']]
            assert await owned_binding(session,['design'])!=old_binding
            stored=(await session.execute(text('SELECT * FROM emerging_signals'))).mappings().one()
            assert stored['signal_stage']=='fading'
            assert stored['source_count']==1 and stored['distinct_originators']==2
            assert stored['explainability']['claim_run_id']=='second'
            await session.execute(text("""UPDATE emerging_signals SET
                explainability=explainability || '{"claim_quarantine":{"reason":"support_changed"}}'::jsonb"""))
            assert await age_accepted_research(session,['design'],datetime(2026,10,24,tzinfo=timezone.utc))==[]
            assert (await session.execute(text('SELECT signal_stage FROM emerging_signals'))).scalar_one()=='fading'
            row['signal_stage']='stable'
            assert await publish_records(session,[row],run_id='revalidated')==[row['id']]
            assert not (await session.execute(text("SELECT explainability ? 'claim_quarantine' FROM emerging_signals"))).scalar_one()
            row={**row,'id':'other','signal_key':'claim-evidence:other'}
            row['signal_stage']='fading'
            assert await publish_records(session,[row],run_id='third')==[]
            await session.rollback()
    finally:
        await engine.dispose()
