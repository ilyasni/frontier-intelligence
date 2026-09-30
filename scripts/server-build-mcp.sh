#!/usr/bin/env bash
# Сборка образа mcp на сервере через classic builder и опциональный mirror PyPI.
set -euo pipefail
cd /opt/frontier-intelligence
# Профили — единое определение в compose-profiles.sh (инлайновые --profile разъезжались).
. ./scripts/compose-profiles.sh
frontier_assert_profiles || exit 1

: "${PIP_INDEX_URL:=https://mirrors.aliyun.com/pypi/simple/}"
export DOCKER_BUILDKIT=0
export COMPOSE_DOCKER_CLI_BUILD=0

exec docker compose \
  build \
  --build-arg "PIP_INDEX_URL=${PIP_INDEX_URL}" \
  mcp
