---
name: ops_llm_truncation_silent_fallback
description: "Обрыв ответа LLM по max_tokens ломал парсинг JSON и молча уводил missing_signals на заглушку; лимит поднят, парсер научен спасать префикс"
metadata: 
  node_type: memory
  type: project
  originSessionId: 5ff79ec1-19cf-4dc9-a9c4-2437f7d2b3f9
  modified: 2026-08-02T11:26:42.255Z
---

Разбор 2026-08-02. `missing_signals_topic_generation_failed` на `ai_trends` и `ai_products_media`: `ValueError: no JSON object in response`.

**Причина — промах по лимиту на считанные токены.** `_generate_candidate_topics` в `worker/services/missing_signals.py` звал модель с `max_tokens=700`, а на боевом payload (10 заголовков сигналов + 12 концептов) модель стабильно упиралась ровно в 700 при потребности **725**. Замерено напрямую: при 700 → `completion_tokens=700`, нет закрывающего фенса, парсер отдаёт None; при 2000 → `completion_tokens=725`, всё парсится.

**Почему обрыв убивал ВЕСЬ ответ, а не хвост:** `strip_code_fences` требует ЗАКРЫВАЮЩИЙ ```-фенс (regex `` ```(?:json)?\s*([\s\S]*?)\s*``` ``). У оборванного ответа его нет → фенс не снимается; дальше `extract_balanced_json_object` не может свести `depth` к нулю → None → ValueError.

**Почему не заметили:** есть `_fallback_topics`, поэтому задача возвращала `status: "ok"`, а фича молча работала на шаблонных темах. Классическая тихая деградация — не падение.

**Фикс:**
- `max_tokens` 700 → 2000 (запас, а не впритык);
- `repair_truncated_json_object()` в `worker/llm_json.py` — спасает префикс оборванного ответа: режет по последней границе ЗАКРЫТОГО контейнера (`}`/`]`), затем закрывает стек. Обрыв по запятой — только запасной вариант для плоских объектов, иначе выживал бы полузаполненный объект (`{"topic": ...}` без query/category), неотличимый дальше по пайплайну от полноценного. Подключён в `parse_llm_json_object` как фолбэк после строгого пути, с `logger.warning`, чтобы ремонт был виден;
- строгий `extract_balanced_json_object` НЕ изменён — его контракт прежний.

**How to apply:** при любом `no JSON object in response` первым делом сравни `usage.completion_tokens` с `max_tokens` — совпадение вплотную означает обрыв, а не капризы модели. Тесты: `tests/test_llm_json.py` (6 кейсов на обрыв). Правки в `worker/` требуют пересборки образов admin+worker — см. [[ops_code_deploy_needs_image_rebuild]].

Родственная тихая деградация другого рода — [[ops_silent_analysis_failure]] (провал писался как success).

## Из индекса MEMORY.md (перенесено 2026-09-11, полная строка)

missing_signals молча жил на заглушке: max_tokens 700 при потребности 725, обрыв убивал весь JSON; при «no JSON object» сверяй completion_tokens с лимитом
