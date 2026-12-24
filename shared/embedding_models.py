"""Known GigaChat embedding model specs."""

from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any

from pydantic.fields import FieldInfo


@dataclass(frozen=True)
class EmbeddingModelSpec:
    model: str
    dim: int
    context_tokens: int
    tier: str
    distance_metric: str = "cosine"
    query_prefix: str = ""
    document_prefix: str = ""


EMBEDDING_MODEL_SPECS: dict[str, EmbeddingModelSpec] = {
    "ai-sage/Giga-Embeddings-instruct-480M": EmbeddingModelSpec(
        model="ai-sage/Giga-Embeddings-instruct-480M", dim=1024, context_tokens=8192,
        tier="advanced", query_prefix="Instruct: Given a search query, retrieve relevant passages about technology, research, products and design.\nQuery: ",
    ),
    "Embeddings": EmbeddingModelSpec(
        model="Embeddings",
        dim=1024,
        context_tokens=512,
        tier="base",
    ),
    "Embeddings-2": EmbeddingModelSpec(
        model="Embeddings-2",
        dim=1024,
        context_tokens=512,
        tier="base_plus",
    ),
    "EmbeddingsGigaR": EmbeddingModelSpec(
        model="EmbeddingsGigaR",
        dim=2560,
        context_tokens=4096,
        tier="advanced",
        query_prefix="search_query: ",
        document_prefix="search_document: ",
    ),
    "GigaEmbeddings-3B-2025-09": EmbeddingModelSpec(
        model="GigaEmbeddings-3B-2025-09",
        dim=2048,
        context_tokens=4096,
        tier="advanced",
        query_prefix="search_query: ",
        document_prefix="search_document: ",
    ),
}


def _normalize_model_name(model: Any) -> str:
    if isinstance(model, FieldInfo) or model is None:
        return ""
    return str(model).strip()


def get_embedding_model_spec(model: str) -> EmbeddingModelSpec | None:
    return EMBEDDING_MODEL_SPECS.get(_normalize_model_name(model))


def expected_embedding_dim(model: str) -> int | None:
    spec = get_embedding_model_spec(model)
    return spec.dim if spec else None


def embedding_profile(model: str) -> dict[str, Any]:
    spec = get_embedding_model_spec(model)
    if spec is None:
        return {}
    return {
        "dimension": spec.dim,
        "context_tokens": spec.context_tokens,
        "tier": spec.tier,
        "distance_metric": spec.distance_metric,
        "query_prefix": spec.query_prefix,
        "document_prefix": spec.document_prefix,
        "index_family": f"dense-{spec.dim}",
    }


def embedding_input_text(
    model: str,
    text: str,
    *,
    purpose: str = "document",
) -> str:
    raw_text = str(text or "")
    spec = get_embedding_model_spec(model)
    if spec is None:
        return raw_text
    normalized_purpose = str(purpose or "document").strip().lower()
    if normalized_purpose == "query" and spec.query_prefix:
        return f"{spec.query_prefix}{raw_text}"
    if normalized_purpose == "document" and spec.document_prefix:
        return f"{spec.document_prefix}{raw_text}"
    return raw_text


def embedding_version_slug(model: str) -> str:
    normalized = _normalize_model_name(model).lower()
    if not normalized:
        return "unknown"
    slug = re.sub(r"[^a-z0-9]+", "_", normalized).strip("_")
    return slug or "unknown"


def qdrant_collection_name_for_embedding(base_collection: str, model: str) -> str:
    base = str(base_collection or "").strip() or "frontier_docs"
    profile = embedding_profile(model)
    index_family = str(profile.get("index_family") or "dense-unknown").replace("-", "_")
    return f"{base}__{embedding_version_slug(model)}__{index_family}"
