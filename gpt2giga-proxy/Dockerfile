ARG PYTHON_BASE_IMAGE=python:3.11-slim
FROM ${PYTHON_BASE_IMAGE}
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
# Версии закреплены снимком живого контейнера — см. шапку requirements.txt.
COPY requirements.txt /app/requirements.txt
# Зеркало PyPI приходит явным --build-arg из scripts/server-build-stack.sh (как в mcp/Dockerfile).
ARG PIP_INDEX_URL=
RUN if [ -n "$PIP_INDEX_URL" ]; then \
      pip install --no-cache-dir --timeout=600 --retries=20 -i "$PIP_INDEX_URL" -r /app/requirements.txt; \
    else \
      pip install --no-cache-dir --timeout=600 --retries=20 -r /app/requirements.txt; \
    fi
COPY run_proxy.py /app/run_proxy.py
# TLS к GigaChat проверяется: корень Минцифры монтирует compose (config/certs), путь — GIGACHAT_CA_BUNDLE_FILE.
# Liveness по TCP (не тянуть GigaChat /v1/models — иначе unhealthy при сетевых/ключевых сбоях)
HEALTHCHECK --interval=30s --timeout=10s --start-period=10s --retries=3 \
    CMD python -c "import os,socket;s=socket.socket();s.settimeout(3);p=int(os.getenv('GPT2GIGA_PROXY_PORT','8090'));s.connect(('127.0.0.1',p));s.close()"
CMD ["python3", "/app/run_proxy.py"]
