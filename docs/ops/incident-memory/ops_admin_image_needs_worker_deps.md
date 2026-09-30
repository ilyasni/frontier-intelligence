---
name: ops_admin_image_needs_worker_deps
description: "admin-образ должен иметь ВСЕ транзитивные зависимости worker.services.*, которые импортит pipeline_jobs — иначе admin крэшится в цикле на старте. Проверять здоровье admin после каждого деплоя."
metadata: 
  node_type: memory
  type: reference
  originSessionId: b69c9e3d-4231-4552-a5c7-a2cdc1467d35
---

admin/backend/scheduler.py → pipeline_jobs.py импортит worker.services.* НА УРОВНЕ МОДУЛЯ. Значит admin-образ обязан иметь все их транзитивные пакеты, иначе uvicorn падает на import (config.load) и admin крэшится в цикле (RestartCount растёт, ExitCode=1), а весь admin-планировщик (кластеризация, signal-analysis, retro-review, novelty-judge, relevance-audit, graph-maintenance) стоит.

**Инцидент 2026-06-26:** Контур D добавил `from worker.services.graph_maintenance import ...` → neo4j_client → `from neo4j import ...`, но admin/Dockerfile НЕ ставил пакет neo4j (worker ставит neo4j==5.23.1, admin — нет). admin крэшился в цикле несколько часов. Симптомы: Prometheus admin up=0, DNS «admin» флапает (есть IP только когда контейнер кратко жив), NetworkSettings ip=invalid. Я НЕ заметил сразу, потому что проверял Контур D через worker/mcp, а не через admin. Фикс: добавил `neo4j==5.23.1` в admin/Dockerfile, пересборка admin.

**Правило:** (1) admin/Dockerfile держать в синхроне с worker по пакетам, которые тянет pipeline_jobs (сейчас: qdrant-client, neo4j, openai, asyncpg, redis…). (2) ПОСЛЕ каждого деплоя, затрагивающего admin-импорты, проверять `docker inspect admin --format '{{.State.Status}} {{.RestartCount}}'` (running/0), а не только worker/mcp. (3) Флапающий DNS контейнера = почти всегда crash-loop, а не проблема сети. Связано с [[ops_code_deploy_needs_image_rebuild]], [[project_rsi_retrospective_loop]].
