#!/usr/bin/env bash
set -euo pipefail
cd /opt/frontier-intelligence

# Набор профилей — из compose-profiles.sh, а не инлайновый `--profile core`: admin объявляет
# depends_on: xray, и без профиля xray compose падал на разборе проекта
# («no such service: xray»), контейнер не пересоздавался (2026-09-30).
. ./scripts/compose-profiles.sh
frontier_assert_profiles || exit 1

docker compose -f docker-compose.yml up -d --no-deps --force-recreate admin
echo OK
