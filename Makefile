.PHONY: up-core up-all up-ingest up-worker up-mcp up-admin up-monitor check-profiles down logs init shell ps restart healthz stream-info

COMPOSE=docker compose

# Наборы профилей читаются из scripts/compose-profiles.sh — единственного места,
# где они объявлены. Раньше Makefile хранил свою копию, и она разъехалась:
# ALL_PROFILES без xray падал на `service "ingest" depends on undefined service "xray"`.
# Ошибка возникает при разборе проекта, то есть `make up-all` не поднимал НИЧЕГО.
PROFILES_FILE=scripts/compose-profiles.sh
profile_set=$(shell . ./$(PROFILES_FILE) >/dev/null 2>&1; echo $$FRONTIER_PROFILES_$(1))
ALL_PROFILES:=$(call profile_set,FULL)
BUILD_PROFILES:=$(call profile_set,BUILD)
CORE_PROFILES:=$(call profile_set,CORE)
INGEST_PROFILES:=$(call profile_set,INGEST)
WORKER_PROFILES:=$(call profile_set,WORKER)
MCP_PROFILES:=$(call profile_set,MCP)
ADMIN_PROFILES:=$(call profile_set,ADMIN)
MONITOR_PROFILES:=$(call profile_set,MONITOR)

# Цели без своего набора (logs, ps, restart-%, logs-%, shell-%, init, healthz, stream-info)
# получают полный: все сервисы объявлены с profiles:, и без набора `docker compose logs`
# не видел ни одного (0 строк, проверено 2026-09-30). Заданный в окружении набор важнее.
export COMPOSE_PROFILES ?= $(ALL_PROFILES)

up-core:
	COMPOSE_PROFILES=$(CORE_PROFILES) $(COMPOSE) up -d

up-all:
	COMPOSE_PROFILES=$(ALL_PROFILES) $(COMPOSE) up -d

up-ingest:
	COMPOSE_PROFILES=$(INGEST_PROFILES) $(COMPOSE) up -d

up-worker:
	COMPOSE_PROFILES=$(WORKER_PROFILES) $(COMPOSE) up -d

up-mcp:
	COMPOSE_PROFILES=$(MCP_PROFILES) $(COMPOSE) up -d

up-admin:
	COMPOSE_PROFILES=$(ADMIN_PROFILES) $(COMPOSE) up -d

# Проверить, что все объявленные здесь наборы валидны, ничего не запуская.
# Пустой набор даёт rc=0 и ноль сервисов, поэтому проверять только код возврата
# нельзя: при запуске make не из корня проекта $(shell . ./scripts/...) вернёт
# пустоту, и страж напечатал бы OK на пустоте. Считаем сервисы, как это делает
# frontier_assert_profiles в самом compose-profiles.sh.
check-profiles:
	@fail=0; \
	for s in "$(CORE_PROFILES)" "$(INGEST_PROFILES)" "$(WORKER_PROFILES)" \
	         "$(MCP_PROFILES)" "$(ADMIN_PROFILES)" "$(MONITOR_PROFILES)" \
	         "$(ALL_PROFILES)" "$(BUILD_PROFILES)"; do \
	  n=$$(COMPOSE_PROFILES="$$s" $(COMPOSE) config --services 2>/dev/null | grep -c .); \
	  if [ -z "$$s" ]; then \
	    echo "  ПУСТО    (переменная не раскрылась — make запущен не из корня?)"; fail=1; \
	  elif [ "$$n" -gt 0 ]; then \
	    echo "  OK  $$n  $$s"; \
	  else \
	    echo "  СЛОМАН   $$s"; fail=1; \
	  fi; \
	done; \
	exit $$fail

up-monitor:
	COMPOSE_PROFILES=$(MONITOR_PROFILES) $(COMPOSE) up -d

# Свой инлайновый набор здесь был невалиден — без xray и paddleocr, то есть
# `make down` падал на `crawl4ai depends on undefined service "xray"`. Причём
# check-profiles этого не ловил: он перебирает переменные, а литерал внутри
# цели в цикл не входил. Страж рапортовал 8/8 OK при сломанной соседней цели.
down:
	COMPOSE_PROFILES=$(ALL_PROFILES) $(COMPOSE) down

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=100

logs-%:
	$(COMPOSE) logs -f --tail=100 $*

restart-%:
	$(COMPOSE) restart $*

# CORE_PROFILES теперь голое имя профиля, а не флаг `--profile core`, поэтому
# без префикса COMPOSE_PROFILES= разворачивалось в `docker compose core up -d`.
init:
	COMPOSE_PROFILES=$(CORE_PROFILES) $(COMPOSE) up -d
	@echo "Waiting for services to be healthy..."
	@sleep 10
	docker compose exec -T postgres psql -U frontier -d frontier -c "SELECT 1" > /dev/null 2>&1 || (echo "Waiting for postgres..." && sleep 10)
	python3 scripts/init_storage.py

shell-%:
	$(COMPOSE) exec $* /bin/sh

healthz:
	@failed=0; \
	for probe in gpt2giga-proxy:8090/v1/models qdrant:6333/readyz; do \
	  if curl -fsS --max-time 10 -o /dev/null "http://127.0.0.1:$${probe#*:}"; then \
	    echo "$${probe%%:*}: OK"; \
	  else echo "$${probe%%:*}: FAIL"; failed=1; fi; \
	done; \
	if timeout 10 $(COMPOSE) exec -T redis redis-cli ping | grep -qx PONG; then \
	  echo "redis: OK"; \
	else echo "redis: FAIL"; failed=1; fi; \
	exit $$failed

stream-info:
	$(COMPOSE) exec -T redis redis-cli XLEN stream:posts:parsed
	$(COMPOSE) exec -T redis redis-cli XINFO GROUPS stream:posts:parsed
