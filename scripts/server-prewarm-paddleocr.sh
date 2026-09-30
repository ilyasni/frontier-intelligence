#!/usr/bin/env bash
# Проверка/прогрев PaddleOCR через /readyz и явный preload в контейнере.
set -euo pipefail

cd /opt/frontier-intelligence
# Профили — единое определение в compose-profiles.sh (инлайновые --profile разъезжались).
. ./scripts/compose-profiles.sh
frontier_assert_profiles || exit 1
export DOCKER_BUILDKIT=0
export COMPOSE_DOCKER_CLI_BUILD=0

echo "=== Recreate paddleocr ==="
docker compose up -d --force-recreate paddleocr

echo "=== Probe /readyz (expect 200 when local model dirs or cached models are available) ==="
curl -sS --max-time 15 -w "\nHTTP %{http_code}\n" "http://127.0.0.1:${PADDLEOCR_PORT:-8008}/readyz" || true

echo "=== If not ready, try in-container preload once ==="
docker compose exec -T paddleocr \
  python -c "from app.service import get_default_service; s = get_default_service(); s._ensure_loaded(); print({'ready': s.is_models_ready(), 'error': s.get_models_error()})" || true

echo "=== Probe /readyz again ==="
curl -sS --max-time 15 -w "\nHTTP %{http_code}\n" "http://127.0.0.1:${PADDLEOCR_PORT:-8008}/readyz" || true

echo "=== Note ==="
echo "If /readyz stays 503 or times out, preload local weights into paddleocr_models and set LOCAL_OCR_*_MODEL_DIR in .env."
