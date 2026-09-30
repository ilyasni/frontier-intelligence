---
base_sha: 4e37d8e (server /opt/frontier-intelligence @ 2026-09-30)
written_by: claude-code
task: погасить хронический шум FrontierClusterArtifactSplitRising (разбор алертов 30.09)
state: done
---

## Понимание задачи

После разведения публикаторов меткой `job_kind` (14.09) правило продолжало шуметь:
8 дайджестов из 14 за 13–30.09 (disruption, ai_trends, ai_research), поломки за ним не было ни разу.

## Причина

`frontier_cluster_quality` пишется раз в сутки, значит `avg_over_time(...[3d] offset 1d)` — среднее
трёх значений. У disruption/semantic_clusters (207–242 группы) доля за 21–30.09 ходила 0.004–0.058,
то есть 1–13 разъехавшихся групп: пуассоновский шум. 29–30.09 в базу легли три низких дня
(база 0.0124), обычные 0.034–0.044 читались как рост ×2.7.

## Что сделано (коммит d6f83df)

- `prometheus/alerts.yml`: база `[5d] offset 1d` (6 суток при retention 200ч) + гейт
  `(доля − база) × groups ≥ 3·sqrt(clamp_min(база × groups, 1))`, сопоставление `ignoring(metric)`.
  Текст аннотации обновлён.
- `prometheus/alerts.test.yml`: два прогона promtool — живая неделя 21–30.09 молчит; сдвиг ×1.56 на
  ряде в 1700 групп и ×2.5 на ряде в 230 групп будят; 29 групп молчат. Шаг серий 4m: при 1h сэмплы
  устаревают через 5 мин lookback и `for: 2h` сбрасывается — тест молчал бы на любом правиле.

## Валидация

- Красный прогон на СТАРОМ правиле: шумовой кейс падает (`got` алерт на 8d23h — воспроизводит 29.09).
- `bash scripts/verify-alert-rules.sh` → `SUCCESS: 91 rules`, `promtool test rules SUCCESS` (~2,5 мин).
- `docker run --rm -v …:/app frontier-intelligence-admin:latest sh -c "pip install pytest==8.3.4 && python -m pytest tests/test_alert_rules_contract.py tests/test_cluster_quality_metrics.py tests/test_alerts_workspace_coverage.py -q"`
  → 53 passed. (`.venv` на сервере — Python 3.10, не годится; в admin-образе pytest не установлен.)
- Новое выражение на живом Prometheus → пустой вектор; `POST /-/reload` 200, инода файла сохранена,
  правило `health=ok`, `inactive`.
- Бэктест по 200ч retention: старое правило срабатывало 29 и 30.09, новое — ноль.

## Неопределённости и риски

- Бэктест короткий: полной пятидневной базы в retention хватает на ~2 суток оценки.
- Малые ряды стали менее чувствительны намеренно: на 230 группах нужен сдвиг ~×2.5, на 1700 — ×1.5.
- Откат: `git revert d6f83df` + `POST /-/reload` (или `/tmp/alerts.yml.pre-split-20260930`, пока жив /tmp).

## Что дальше

- Наблюдать разборы до ~06.10: правило не должно всплывать без сдвига доли за недельный min–max.
- Не тронуто: `FrontierRedisStreamOldestPendingTooOld` утром (14.09, 23–24.09 crawl, 29–30.09
  enrichment) — пока короткие пробки, рассасываются сами; если станет ежедневным — смотреть
  throughput enrichment в окне 05:00–08:00 UTC.
- Локальное дерево: `prometheus/alerts.yml` и `alerts.test.yml` подтянуты с сервера (локальный
  alerts.test.yml отставал с 09.09 — без собственных правок).
