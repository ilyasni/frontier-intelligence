"""Cloud.ru embeddings: фиксированная модель и проверяемый формат входа."""
from __future__ import annotations
import hashlib
import json
import logging
import math
from openai import AsyncOpenAI
from shared.config import get_settings
from shared.embedding_models import embedding_input_text

logger = logging.getLogger(__name__)
MODEL = "ai-sage/Giga-Embeddings-instruct-480M"

class CloudRuEmbeddingsClient:
    def __init__(self, *, settings=None, client=None, redis=None):
        self.settings = settings or get_settings()
        if self.settings.gigachat_embeddings_model != MODEL or self.settings.embed_dim != 1024:
            raise ValueError("Cloud.ru requires the pinned 480M model and EMBED_DIM=1024")
        self.redis = redis
        self._owns_client = client is None
        self.client = client or AsyncOpenAI(base_url=self.settings.cloudru_embeddings_api_base,
            api_key=self.settings.cloudru_embeddings_api_key.get_secret_value(), max_retries=0, timeout=120)

    def prepare(self, text, *, purpose="document"):
        if purpose not in ("document", "query"):
            raise ValueError("Unsupported embedding purpose")
        prepared = embedding_input_text(MODEL, text, purpose=purpose)
        # UTF-8 bytes form a conservative token upper bound; leave room for special tokens.
        return prepared.encode("utf8")[:8000].decode("utf8", errors="ignore")

    @staticmethod
    def validate(vector):
        if len(vector) != 1024 or not all(math.isfinite(x) for x in vector) or not any(vector):
            raise ValueError("Invalid Cloud.ru embedding vector")

    async def embed_batch(self, texts, *, purpose="document"):
        if not texts or len(texts) > 128:
            raise ValueError("Cloud.ru batch must contain 1..128 inputs")
        inputs = [self.prepare(t, purpose=purpose) for t in texts]
        if any(not t.strip() for t in inputs):
            raise ValueError("Empty embedding input")
        response = await self.client.embeddings.create(model=MODEL,input=inputs,encoding_format="float")
        if response.model != MODEL:
            raise ValueError("Cloud.ru returned an unexpected model")
        rows = sorted(response.data, key=lambda r:r.index)
        if [r.index for r in rows] != list(range(len(inputs))):
            raise ValueError("Cloud.ru returned missing or duplicate vectors")
        vectors = [r.embedding for r in rows]
        for vector in vectors: self.validate(vector)
        return vectors, int(response.usage.prompt_tokens)

    async def embed(self, text, *, purpose="document"):
        prepared=self.prepare(text,purpose=purpose)
        key="embed:cloudru:v1:"+hashlib.sha256((self.settings.cloudru_embeddings_api_base+MODEL+purpose+prepared).encode()).hexdigest()
        if self.redis:
            try:
                cached=await self.redis.get(key)
                if cached:
                    vector=json.loads(cached)
                    self.validate(vector)
                    return vector
            except Exception:
                logger.warning("cloudru_embedding_cache_read_failed")
        vectors, _ = await self.embed_batch([text],purpose=purpose)
        if self.redis:
            try: await self.redis.setex(key,86400,json.dumps(vectors[0]))
            except Exception: logger.warning("cloudru_embedding_cache_write_failed")
        return vectors[0]

    async def close(self):
        if self._owns_client: await self.client.close()
