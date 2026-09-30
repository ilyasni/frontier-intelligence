#!/usr/bin/env bash
# Сборка ingest на хостах с AppArmor/runc при BuildKit (ошибка profile на RUN pip).
# На многих серверах достаточно legacy builder — без privileged и без entitlement.
set -euo pipefail
cd /opt/frontier-intelligence
# Профили — единое определение в compose-profiles.sh (инлайновые --profile разъезжались).
. ./scripts/compose-profiles.sh
frontier_assert_profiles || exit 1
export DOCKER_BUILDKIT=0
docker compose build ingest
docker compose up -d --force-recreate xray ingest
