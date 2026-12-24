from __future__ import annotations

import json
from email.header import Header
import logging
import re
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx

from shared.config import get_settings

logger = logging.getLogger(__name__)

# ntfy 2.28.0 (VPS 109) читает тело через util.Peek(body, message-size-limit=4096) и
# ставит LimitReached при read == limit: тело РОВНО 4096 байт уже уходит в ветку
# attachment, а attachment-cache на сервере выключен → HTTP 400, code 40014
# "attachments not allowed". Замерено 2026-09-11 живым sender'ом: 4096 → 400, 4095 → 200.
# Держим запас: суффикс усечения, TrimSpace на стороне ntfy и возможное снижение лимита
# в server.yml не должны снова упереться в границу.
_NTFY_SERVER_MESSAGE_SIZE_LIMIT = 4096
_MAX_MESSAGE_BYTES = 3800
_MAX_RECEIPT_BYTES = 16384
_MAX_ERROR_TEXT_CHARS = 200
_RESERVED_TOPICS = {
    "account",
    "admin",
    "app",
    "docs",
    "file",
    "health",
    "metrics",
    "settings",
    "static",
    "v1",
}
_TOPIC_RE = re.compile(r"[A-Za-z0-9_-]{1,64}")
_CREDENTIAL_RE = re.compile(r"[A-Za-z0-9._~-]+")


class NtfyDeliveryError(RuntimeError):
    """Safe-to-log delivery failure without credentials or message content.

    Из ответа сервера наружу попадают только структурные поля ошибки ntfy
    (`code`, `error`) — см. `_describe_error_body`; заголовки и тело сообщения — никогда.
    """


def _describe_error_body(raw: bytes) -> str:
    """Вернуть ' (code N: text)' из JSON-ошибки ntfy или '' для любого другого тела.

    ntfy отвечает {"code":40014,"http":400,"error":"invalid request: ..."}. Без этих
    полей HTTP 400 на 4096-байтном теле диагностировался только догадкой.
    """
    if not raw or len(raw) > _MAX_RECEIPT_BYTES:
        return ""
    try:
        payload = json.loads(raw)
    except (ValueError, UnicodeError):
        return ""
    if not isinstance(payload, dict):
        return ""
    code = payload.get("code")
    error = payload.get("error")
    if not isinstance(code, int) or isinstance(code, bool) or not isinstance(error, str):
        return ""
    error = " ".join(error.split())[:_MAX_ERROR_TEXT_CHARS]
    return f" (code {code}: {error})" if error else f" (code {code})"


def ntfy_alerts_enabled() -> bool:
    settings = get_settings()
    return bool(
        str(settings.ntfy_url).strip()
        and str(settings.ntfy_credential_file).strip()
    )


def _validate_url(url: str, *, _allow_http_loopback: bool = False) -> str:
    try:
        parts = urlsplit(url)
        topic = parts.path.removeprefix("/")
        authority_suffix = parts.netloc.rsplit("]", 1)[-1]
        valid_transport = (
            parts.scheme == "https" and ":" not in authority_suffix
        ) or (
            _allow_http_loopback
            and parts.scheme == "http"
            and parts.hostname in {"127.0.0.1", "::1", "localhost"}
        )
        if (
            not valid_transport
            or not parts.hostname
            or parts.username is not None
            or parts.password is not None
            or parts.query
            or parts.fragment
            or "?" in url
            or "#" in url
            or _TOPIC_RE.fullmatch(topic) is None
            or topic in _RESERVED_TOPICS
            or any(char.isspace() for char in url)
            or parts.netloc.endswith(":")
            or parts.port == 0
        ):
            raise ValueError
    except ValueError:
        raise NtfyDeliveryError(
            "Invalid ntfy URL: expected HTTPS with exactly one topic"
        ) from None
    return topic


def _read_credential(path_value: str) -> str:
    try:
        credential = Path(path_value).read_text(encoding="utf-8").strip()
    except (OSError, UnicodeError):
        raise NtfyDeliveryError("ntfy credential file is unavailable") from None
    if not credential or _CREDENTIAL_RE.fullmatch(credential) is None:
        raise NtfyDeliveryError("ntfy credential file has invalid content")
    return credential


def _utf8_prefix(text: str, max_bytes: int) -> str:
    if max_bytes <= 0:
        return ""
    return text.encode("utf-8")[:max_bytes].decode("utf-8", errors="ignore")


def truncate_ntfy_message(
    text: str,
    suffix: str = "",
    max_bytes: int = _MAX_MESSAGE_BYTES,
) -> str:
    """Bound text by encoded size without splitting a UTF-8 code point."""
    if max_bytes < 0:
        raise ValueError("ntfy max_bytes must be non-negative")
    suffix_bytes = suffix.encode("utf-8")
    if len(suffix_bytes) > max_bytes:
        raise ValueError("ntfy truncation suffix exceeds max_bytes")
    if max_bytes == 0:
        return ""
    if len(text.encode("utf-8")) <= max_bytes:
        return text
    return _utf8_prefix(text, max_bytes - len(suffix_bytes)) + suffix


async def send_ntfy_alert_message(
    text: str,
    *,
    title: str | None = None,
    priority: str | None = None,
    tags: str | None = None,
) -> bool:
    return await _send_ntfy_alert_message(
        text, title=title, priority=priority, tags=tags
    )


async def _send_ntfy_alert_message(
    text: str,
    *,
    title: str | None = None,
    priority: str | None = None,
    tags: str | None = None,
    _allow_http_loopback: bool = False,
) -> bool:
    """HTTP loopback разрешается явно только для локальных transport-тестов."""
    settings = get_settings()
    url = str(settings.ntfy_url)
    topic = _validate_url(url, _allow_http_loopback=_allow_http_loopback)
    body = text.encode("utf-8")
    if not body or len(body) > _MAX_MESSAGE_BYTES:
        raise NtfyDeliveryError(
            f"ntfy message must be 1-{_MAX_MESSAGE_BYTES} UTF-8 bytes"
        )
    credential = _read_credential(str(settings.ntfy_credential_file))
    headers = {
        "Authorization": f"Bearer {credential}",
        "Content-Type": "text/plain; charset=utf-8",
    }
    if title:
        headers["Title"] = title if title.isascii() else Header(title, "utf-8", maxlinelen=998).encode()
    if priority:
        headers["Priority"] = priority
    if tags:
        headers["Tags"] = tags

    try:
        async with httpx.AsyncClient(timeout=15.0, follow_redirects=False) as client:
            response = await client.post(url, content=body, headers=headers)
        if response.status_code != 200:
            detail = _describe_error_body(response.content)
            logger.warning(
                "ntfy rejected publication: HTTP %s%s (body %d bytes)",
                response.status_code,
                detail,
                len(body),
            )
            raise NtfyDeliveryError(
                f"ntfy rejected publication: HTTP {response.status_code}{detail}"
            )
        raw = response.content
        receipt = json.loads(raw) if len(raw) <= _MAX_RECEIPT_BYTES else None
    except NtfyDeliveryError:
        raise
    except httpx.HTTPError:
        raise NtfyDeliveryError("ntfy connection failed") from None
    except (ValueError, UnicodeError):
        raise NtfyDeliveryError("ntfy returned an invalid receipt") from None

    if (
        not isinstance(receipt, dict)
        or not isinstance(receipt.get("id"), str)
        or not receipt["id"].strip()
        or receipt.get("event") != "message"
        or receipt.get("topic") != topic
    ):
        raise NtfyDeliveryError("ntfy receipt does not match the expected topic")
    return True


def fully_resolved(payload: dict[str, Any]) -> bool:
    return (
        payload.get("status") == "resolved"
        and not int(payload.get("truncatedAlerts") or 0)
        and all(alert.get("status", "resolved") == "resolved" for alert in payload.get("alerts", []))
    )


def alert_priority(payload: dict[str, Any]) -> str:
    if fully_resolved(payload):
        return "low"
    labels = payload.get("commonLabels") or {}
    if labels.get("severity") == "critical":
        return "max"
    if not payload.get("truncatedAlerts") and labels.get("alertname") in {
        "FrontierWormsoftFallbackBurst", "FrontierOpenRouterVisionFallbackBurst",
        "FrontierOpenRouterTextFallbackBurst", "FrontierSourceDatelessRatioJumped",
    }:
        return "low"
    return "high"


def format_alertmanager_message(payload: dict[str, Any]) -> str:
    common_labels = payload.get("commonLabels") or {}
    common_annotations = payload.get("commonAnnotations") or {}
    alerts = payload.get("alerts") or []

    severity = str(common_labels.get("severity") or "unknown").upper()
    alertname = str(common_labels.get("alertname") or "FrontierAlert")
    service = str(
        common_labels.get("service") or common_labels.get("job") or "frontier"
    )
    if fully_resolved(payload):
        return f"Frontier · {service}\nВосстановлено · {alertname}\nДействий не требуется."
    truncated = int(payload.get("truncatedAlerts") or 0)
    status = "PARTIAL" if truncated else "FIRING"
    active = [alert for alert in alerts if alert.get("status") != "resolved"]
    example = (active[0].get("annotations") or {}) if active else {}
    summary = common_annotations.get("summary") or example.get("summary") or alertname
    action = common_annotations.get("action") or example.get("action")
    if not active and truncated:
        summary = "Alertmanager передал только часть группы."
        action = f"Откройте группу {alertname} в Alertmanager и проверьте оставшиеся активные тревоги."
    if not action:
        action = f"На CT109 откройте {alertname} в Prometheus → Alerts. Сверьте время сбоя с журналом {service}."
    lines = [
        f"Frontier {status}: {alertname}",
        f"Что случилось: {str(summary)[:240]}",
        f"Что делать: {str(action)[:450]}",
        f"severity: {severity}",
        f"service: {service}",
        f"alerts: {len(alerts)}",
    ]

    description = str(common_annotations.get("description") or "").strip()
    runbook_url = str(common_annotations.get("runbook_url") or "").strip()

    for alert in active[:10]:
        labels = alert.get("labels") or {}
        item_bits = []
        for key in (
            "source_id", "workspace", "task", "reason", "to_provider", "stage",
            "job",
            "instance",
            "stream",
            "group",
            "job_name",
            "workspace_id",
            "usage",
        ):
            value = str(labels.get(key) or "").strip()
            if value:
                item_bits.append(f"{key}={value[:80]}")
        if item_bits:
            lines.append(f"- {' '.join(item_bits)}")

    if truncated > 0:
        lines.append(f"truncated_alerts: {truncated}")
    if runbook_url:
        lines.append(f"runbook: {runbook_url}")
    if description and active:
        lines.append(description)
    return truncate_ntfy_message(
        "\n".join(lines),
        suffix="\n… message truncated",
    )
