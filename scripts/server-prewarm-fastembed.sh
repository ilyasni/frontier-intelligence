#!/usr/bin/env bash
# Прогрев fastembed/BM25 cache для worker и mcp в shared volume.
set -euo pipefail

cd /opt/frontier-intelligence
# Профили — единое определение в compose-profiles.sh (инлайновые --profile разъезжались).
. ./scripts/compose-profiles.sh
frontier_assert_profiles || exit 1
export DOCKER_BUILDKIT=0
export COMPOSE_DOCKER_CLI_BUILD=0

SERVICES=("$@")
if [[ ${#SERVICES[@]} -eq 0 ]]; then
  SERVICES=(worker mcp)
fi

for service in "${SERVICES[@]}"; do
  case "$service" in
    worker|mcp)
      ;;
    *)
      echo "Unsupported service: $service" >&2
      exit 2
      ;;
  esac

  echo "=== Prewarm fastembed for $service ==="
  docker compose run --rm "$service" \
    python -c "from shared.qdrant_sparse import sparse_encode; import json; vec = sparse_encode('frontier intelligence warmup'); print(json.dumps({'ok': vec is not None, 'service': '$service'}))"
done

echo "=== done ==="
