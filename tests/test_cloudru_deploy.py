import json
import pytest
from scripts import cloudru_deploy as deploy
from scripts.cloudru_cutover_check import require_same


def test_preflight_failure_restores_old_search(tmp_path,monkeypatch):
    (tmp_path/"images.json").write_text(json.dumps({}))
    (tmp_path/"manifest.json").write_text(json.dumps({}))
    monkeypatch.setattr(deploy,"CTX",tmp_path)
    monkeypatch.setattr(deploy,"DATA",tmp_path)
    commands=[]
    monkeypatch.setattr(deploy,"compose",lambda *args:commands.append(args))
    monkeypatch.setattr(deploy,"health",lambda *args:None)
    def fail():raise RuntimeError("concurrent service restart")
    monkeypatch.setattr(deploy,"frozen",fail)
    with pytest.raises(RuntimeError,match="concurrent service restart"):
        deploy.main("switch")
    assert commands==[("stop","-t","60","mcp"),("start","mcp")]


@pytest.mark.parametrize("actual",[{"a":"design"},{"a":"design","b":"disruption"}])
def test_exact_coverage_rejects_missing_id_or_wrong_workspace(actual):
    with pytest.raises(RuntimeError,match="coverage or workspace mismatch"):
        require_same(actual,{"a":"design","b":"auto_hmi"},"target")


def test_rollback_after_writer_start_requires_delta_reconciliation(tmp_path,monkeypatch):
    for filename in ("images.json","manifest.json","writes-started.json"):
        (tmp_path/filename).write_text("{}")
    monkeypatch.setattr(deploy,"CTX",tmp_path);monkeypatch.setattr(deploy,"DATA",tmp_path)
    commands=[];monkeypatch.setattr(deploy,"compose",lambda *args:commands.append(args))
    with pytest.raises(RuntimeError,match="delta reconciliation"):deploy.main("rollback")
    assert commands==[]


@pytest.mark.parametrize("field,value",[("EMBED_DIM","2560"),("CLOUDRU_EMBEDDINGS_API_KEY","")])
def test_consumer_config_rejects_wrong_dimension_or_missing_key(field,value):
    env={"EMBEDDINGS_PROVIDER":"cloudru","GIGACHAT_EMBEDDINGS_MODEL":"ai-sage/Giga-Embeddings-instruct-480M","EMBED_DIM":"1024","QDRANT_COLLECTION_ALIAS":"frontier_docs_active","QDRANT_TRENDS_COLLECTION_ALIAS":"trend_clusters_active","CLOUDRU_EMBEDDINGS_API_KEY":"test-only"}
    config={"services":{service:{"environment":dict(env)} for service in deploy.SERVICES}}
    config["services"]["admin"]["environment"][field]=value
    with pytest.raises(RuntimeError,match="admin"):deploy.validate_consumer_env(config)
