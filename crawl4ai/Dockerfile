ARG PYTHON_BASE_IMAGE=python:3.11-slim
FROM ${PYTHON_BASE_IMAGE}

WORKDIR /app

COPY requirements-crawl4ai.txt .
RUN pip install --no-cache-dir -r requirements-crawl4ai.txt
# В slim нет libatomic. Она нужна встроенному Node ещё до install --with-deps.
RUN apt-get update && apt-get install -y --no-install-recommends libatomic1 \
    && python -m playwright install --with-deps chromium \
    && rm -rf /var/lib/apt/lists/*

COPY shared/ /app/shared/
COPY crawl4ai/ /app/crawl4ai/

ENV PLAYWRIGHT_BROWSERS_PATH=/root/.cache/ms-playwright

CMD ["python", "-m", "crawl4ai.main"]
