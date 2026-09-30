#!/usr/bin/env bash
set -euo pipefail

# Базовый образ для сборок: frontier/python-base:3.11-slim — это ЧИСТЫЙ python:3.11-slim.
# Раньше при недоступном Docker Hub база тегировалась из образа сервиса (admin/mcp/worker), и вместе
# с ним наследовалось запечённое в Config.Env окружение из .env со всеми секретами (2026-09-30).
# Теперь такой подмены нет: если чистого образа нет и pull не удался — сборка останавливается.

SOURCE_IMAGE="${FRONTIER_PYTHON_BASE_SOURCE:-python:3.11-slim}"
MIRROR_IMAGE="${FRONTIER_PYTHON_BASE_MIRROR:-frontier/python-base:3.11-slim}"
MAX_ATTEMPTS="${BASE_IMAGE_PULL_RETRIES:-3}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

image_exists() {
  docker image inspect "$1" >/dev/null 2>&1
}

pull_source_with_retry() {
  local source_image="$1"
  local attempt=1

  while (( attempt <= MAX_ATTEMPTS )); do
    echo "pulling python base image: $source_image (attempt $attempt/$MAX_ATTEMPTS)" >&2
    if docker pull "$source_image" >/dev/null; then
      return 0
    fi

    if (( attempt == MAX_ATTEMPTS )); then
      return 1
    fi

    sleep $(( attempt * 5 ))
    attempt=$(( attempt + 1 ))
  done
}

if ! image_exists "$MIRROR_IMAGE"; then
  if ! image_exists "$SOURCE_IMAGE" && ! pull_source_with_retry "$SOURCE_IMAGE"; then
    cat >&2 <<EOF
ОСТАНОВ: нет чистого $SOURCE_IMAGE, а Docker Hub недоступен. Завезти с машины, где он есть:
  docker pull $SOURCE_IMAGE && docker save $SOURCE_IMAGE | ssh frontier-intelligence docker load
Образ сервиса как базу не использовать: он несёт запечённое окружение.
EOF
    exit 1
  fi
  echo "tagging python base mirror: $SOURCE_IMAGE -> $MIRROR_IMAGE" >&2
  docker tag "$SOURCE_IMAGE" "$MIRROR_IMAGE"
fi

if ! python3 "$HERE/check_image_env.py" "$MIRROR_IMAGE" >&2; then
  cat >&2 <<EOF
ОСТАНОВ: $MIRROR_IMAGE несёт запечённое окружение. Заменить чистым:
  docker tag $SOURCE_IMAGE $MIRROR_IMAGE   # после docker load чистого $SOURCE_IMAGE
EOF
  exit 1
fi

printf 'export PYTHON_BASE_IMAGE=%q\n' "$MIRROR_IMAGE"
