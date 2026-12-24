"""Integration tests for Neo4j concept graph upsert.

Нужен изолированный Neo4j с APOC. Задайте NEO4J_TEST_URL для тестовой БД.
При явно выбранном стенде ошибка подключения должна ломать прогон.

Запуск только интеграционных тестов: ``pytest -m integration tests/test_neo4j_concepts.py``
"""
import importlib.util
import os
from types import SimpleNamespace
import uuid

import pytest

# conftest не должен подменять neo4j на MagicMock — нужен реальный драйвер.
# Если пакета нет: тесты собираются и помечаются skip (pytest skipif).
pytestmark = pytest.mark.skipif(
    importlib.util.find_spec("neo4j") is None,
    reason="neo4j driver missing: pip install neo4j",
)

TEST_WORKSPACE = f"test-integration-{uuid.uuid4().hex}"
TEST_DOC = f"test-doc-{uuid.uuid4().hex}"


@pytest.fixture
async def neo4j_client(monkeypatch):
    """Каждый тест создаёт и закрывает драйвер в своём event loop."""
    from worker.integrations import neo4j_client as graph

    url = os.getenv("NEO4J_TEST_URL")
    if not url:
        pytest.skip("NEO4J_TEST_URL is not set")
    settings = SimpleNamespace(
        neo4j_url=url,
        neo4j_user=os.getenv("NEO4J_TEST_USER", "neo4j"),
        neo4j_password=os.getenv("NEO4J_TEST_PASSWORD", ""),
    )
    monkeypatch.setattr(graph, "get_settings", lambda: settings)
    client = graph.Neo4jFrontierClient()
    try:
        await client.driver.verify_connectivity()
        yield client
    finally:
        await client.close()


@pytest.fixture(autouse=True)
async def cleanup(neo4j_client):
    """Delete test nodes before and after each test."""
    async def _delete():
        async with neo4j_client.driver.session() as session:
            await (await session.run(
                "MATCH (n) WHERE n.workspace_id = $ws OR n.id IN [$doc, $ws] "
                "DETACH DELETE n",
                ws=TEST_WORKSPACE, doc=TEST_DOC,
            )).consume()

    await _delete()
    yield
    await _delete()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_upsert_creates_workspace_and_concepts(neo4j_client):
    """upsert_concepts must create Workspace node and Concept nodes."""
    concepts = [
        {"name": "OpenAI", "category": "company", "weight": 1},
        {"name": "GPT-5", "category": "product", "weight": 1},
    ]
    await neo4j_client.upsert_concepts(TEST_WORKSPACE, TEST_DOC, concepts)

    async with neo4j_client.driver.session() as session:
        result = await session.run(
            "MATCH (w:Workspace {id: $ws}) RETURN w.id",
            ws=TEST_WORKSPACE,
        )
        rows = await result.values()
    assert rows, "Workspace node not created"

    async with neo4j_client.driver.session() as session:
        result = await session.run(
            "MATCH (c:Concept {workspace_id: $ws}) RETURN c.name ORDER BY c.name",
            ws=TEST_WORKSPACE,
        )
        names = [r[0] for r in await result.values()]
    assert sorted(names) == ["GPT-5", "OpenAI"]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_upsert_creates_contains_relations(neo4j_client):
    """Workspace must have CONTAINS relations to each Concept."""
    concepts = [{"name": "HDBSCAN", "category": "algorithm", "weight": 1}]
    await neo4j_client.upsert_concepts(TEST_WORKSPACE, TEST_DOC, concepts)

    async with neo4j_client.driver.session() as session:
        result = await session.run(
            "MATCH (w:Workspace {id: $ws})-[:CONTAINS]->(c:Concept) RETURN c.name",
            ws=TEST_WORKSPACE,
        )
        names = [r[0] for r in await result.values()]
    assert "HDBSCAN" in names


@pytest.mark.integration
@pytest.mark.asyncio
async def test_upsert_is_idempotent(neo4j_client):
    """Calling upsert_concepts twice must not create duplicate nodes."""
    concepts = [{"name": "Qdrant", "category": "tool", "weight": 1}]
    await neo4j_client.upsert_concepts(TEST_WORKSPACE, TEST_DOC, concepts)
    await neo4j_client.upsert_concepts(TEST_WORKSPACE, TEST_DOC, concepts)

    async with neo4j_client.driver.session() as session:
        result = await session.run(
            "MATCH (c:Concept {name: 'Qdrant', workspace_id: $ws}) RETURN count(c) as cnt",
            ws=TEST_WORKSPACE,
        )
        row = await result.single()
    assert row["cnt"] == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_cooccurrence_relation_created(neo4j_client):
    """Two concepts in same document must get RELATED_TO co-occurrence edge."""
    concepts = [
        {"name": "LangChain", "category": "framework", "weight": 1},
        {"name": "GigaChat", "category": "model", "weight": 1},
    ]
    await neo4j_client.upsert_concepts(TEST_WORKSPACE, TEST_DOC, concepts)

    async with neo4j_client.driver.session() as session:
        result = await session.run(
            """
            MATCH (a:Concept {name: 'LangChain', workspace_id: $ws})
                  -[r:RELATED_TO]-
                  (b:Concept {name: 'GigaChat', workspace_id: $ws})
            RETURN r.count
            """,
            ws=TEST_WORKSPACE,
        )
        row = await result.single()
    assert row is not None, "RELATED_TO relation not created"
    assert row["r.count"] >= 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_cooccurrence_is_idempotent_for_same_document(neo4j_client):
    """Reprocessing the same document must not inflate RELATED_TO count."""
    concepts = [
        {"name": "LangChain", "category": "framework", "weight": 1},
        {"name": "GigaChat", "category": "model", "weight": 1},
    ]
    await neo4j_client.upsert_concepts(TEST_WORKSPACE, TEST_DOC, concepts)
    await neo4j_client.upsert_concepts(TEST_WORKSPACE, TEST_DOC, concepts)

    async with neo4j_client.driver.session() as session:
        result = await session.run(
            """
            MATCH (a:Concept {name: 'LangChain', workspace_id: $ws})
                  -[r:RELATED_TO]-
                  (b:Concept {name: 'GigaChat', workspace_id: $ws})
            RETURN r.count AS count, r.doc_ids AS doc_ids
            """,
            ws=TEST_WORKSPACE,
        )
        row = await result.single()

    assert row is not None, "RELATED_TO relation not created"
    assert row["count"] == 1
    assert row["doc_ids"] == [TEST_DOC]
