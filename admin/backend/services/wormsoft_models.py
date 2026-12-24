"""Wormsoft model catalog lookup for the admin UI."""

from __future__ import annotations

from typing import Any

import httpx

from shared.config import get_settings


def _str_list(value: Any) -> list[str]:
    if isinstance(value, dict):
        # Каталог wormsoft отдаёт capabilities словарём флагов ({"vision": true, "reasoning": false}).
        # Берём только включённые: иначе ключ "vision" у модели с vision=false выглядел бы как умение.
        return [str(k).strip().lower() for k, on in value.items() if on and str(k).strip()]
    if isinstance(value, (list, tuple, set)):
        return [str(v).strip().lower() for v in value if str(v).strip()]
    return []


def normalize_catalog_item(item: Any) -> dict[str, Any] | None:
    """Элемент /models → запись каталога для админки и control-plane.

    До 2026-09-30 здесь оставались только id/label/provider, а модальности выбрасывались. Из-за этого
    normalize_wormsoft_model_snapshot ставил vision=False всем моделям wormsoft, и симулятор маршрутов
    отбрасывал их для vision как capability_mismatch — при том, что живой роутер каталог не смотрит и
    картинки этими моделями обрабатывал.
    """
    if isinstance(item, str):
        model_id = item.strip()
        return {"id": model_id, "label": model_id, "provider": "wormsoft"} if model_id else None
    if not isinstance(item, dict):
        return None
    model_id = str(item.get("id") or item.get("name") or "").strip()
    if not model_id:
        return None
    record: dict[str, Any] = {
        "id": model_id,
        "label": str(item.get("name") or model_id).strip() or model_id,
        "provider": "wormsoft",
        "modalities": _str_list(item.get("modalities")),
        "input_modalities": _str_list(item.get("input_modalities")),
        "output_modalities": _str_list(item.get("output_modalities")),
        "capabilities": _str_list(item.get("capabilities")),
    }
    for key in ("context_length", "max_completion_tokens"):
        value = item.get(key)
        if isinstance(value, (int, float)) and value > 0:
            record[key] = int(value)
    return record


async def fetch_wormsoft_models() -> dict[str, Any]:
    settings = get_settings()
    base_url = str(settings.wormsoft_api_base or "").rstrip("/")
    key_present = bool(settings.wormsoft_api_key)
    if not base_url:
        return {
            "available": False,
            "status": "missing_base_url",
            "key_present": key_present,
            "models": [],
        }
    if not key_present:
        return {
            "available": False,
            "status": "missing_api_key",
            "key_present": False,
            "models": [],
        }

    try:
        async with httpx.AsyncClient(timeout=20.0) as client:
            resp = await client.get(
                f"{base_url}/models",
                headers={"Authorization": f"Bearer {settings.wormsoft_api_key}"},
            )
            resp.raise_for_status()
            payload = resp.json()
    except Exception as exc:
        return {
            "available": False,
            "status": "request_error",
            "error": str(exc),
            "key_present": True,
            "models": [],
        }

    raw_models = payload if isinstance(payload, list) else payload.get("data") or payload.get("models") or []
    models: list[dict[str, Any]] = []
    for item in raw_models:
        normalized = normalize_catalog_item(item)
        if normalized is not None:
            models.append(normalized)

    deduped: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in models:
        key = item["id"]
        if key in seen:
            continue
        seen.add(key)
        deduped.append(item)

    return {
        "available": True,
        "status": "ok",
        "key_present": True,
        "models": deduped,
        "count": len(deduped),
        "base_url": base_url,
    }
