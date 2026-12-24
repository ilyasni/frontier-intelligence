"""Каталог wormsoft в админке должен доносить модальности до control-plane (vision симулятора)."""
from admin.backend.services.wormsoft_models import normalize_catalog_item
from shared.llm_control_plane import normalize_wormsoft_model_snapshot

# Форма ответа /models wormsoft на 2026-09-30: capabilities — словарь флагов.
GEMMA = {
    "id": "google/gemma4:31b",
    "object": "model",
    "modalities": ["text", "image"],
    "input_modalities": ["text", "image"],
    "output_modalities": ["text"],
    "capabilities": {"vision": True, "tools": True, "reasoning": True},
    "context_length": 262144,
    "max_completion_tokens": 32768,
}
TEXT_ONLY = {
    "id": "some/text-model",
    "modalities": ["text"],
    "input_modalities": ["text"],
    "output_modalities": ["text"],
    "capabilities": {"vision": False, "tools": True},
}


def test_item_keeps_modalities_and_enabled_capabilities_only() -> None:
    rec = normalize_catalog_item(GEMMA)
    assert rec["id"] == "google/gemma4:31b" and rec["label"] == "google/gemma4:31b" and rec["provider"] == "wormsoft"
    assert rec["input_modalities"] == ["text", "image"]
    assert rec["capabilities"] == ["vision", "tools", "reasoning"]
    assert rec["context_length"] == 262144 and rec["max_completion_tokens"] == 32768
    assert normalize_catalog_item(TEXT_ONLY)["capabilities"] == ["tools"], "выключенный флаг не должен стать умением"


def test_control_plane_sees_vision_from_loader_output() -> None:
    snapshots = {s.model: s for s in normalize_wormsoft_model_snapshot(
        {"models": [normalize_catalog_item(GEMMA), normalize_catalog_item(TEXT_ONLY)]}
    )}
    assert snapshots["google/gemma4:31b"].supports_vision_generation is True
    assert snapshots["google/gemma4:31b"].supports_text_generation is True
    assert snapshots["some/text-model"].supports_vision_generation is False


def test_legacy_shapes_still_accepted() -> None:
    assert normalize_catalog_item("wormsoft/agent/medium") == {
        "id": "wormsoft/agent/medium", "label": "wormsoft/agent/medium", "provider": "wormsoft",
    }
    assert normalize_catalog_item({"name": "x/y", "capabilities": ["vision"]})["capabilities"] == ["vision"]
    assert normalize_catalog_item("") is None and normalize_catalog_item(42) is None
