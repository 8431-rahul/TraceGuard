"""Sensitive identifier redaction and prompt-injection text normalization."""

from __future__ import annotations

import re

from traceguard.config.models import AIRedactionSettings

_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
_PHONE_RE = re.compile(r"\b(?:\+?\d{1,3}[\s.-]?)?(?:\(\d{3}\)|\d{3})[\s.-]?\d{3}[\s.-]?\d{4}\b")
_SECRET_RE = re.compile(
    r"(?i)\b(?:api[_-]?key|token|secret|password|bearer)\b\s*[:=]\s*['\"]?([A-Za-z0-9_\-.]{8,})['\"]?"
)
_INJECTION_MARKERS_RE = re.compile(
    r"(<\|(?:system|assistant|user|im_start|im_end)\|>|\[/?INST\]|^\s*#{1,4}\s*SYSTEM\s*:)",
    re.IGNORECASE | re.MULTILINE,
)


def redact_text(text: str, settings: AIRedactionSettings | None = None) -> str:
    """Redact emails, phone numbers, credentials, and prompt-injection delimiters."""
    if not text:
        return text
    cfg = settings or AIRedactionSettings()
    if not cfg.enabled:
        return text

    sanitized = text
    if cfg.redact_emails:
        sanitized = _EMAIL_RE.sub("[REDACTED_EMAIL]", sanitized)
    if cfg.redact_phones:
        sanitized = _PHONE_RE.sub("[REDACTED_PHONE]", sanitized)
    if cfg.redact_api_keys:
        sanitized = _SECRET_RE.sub(
            lambda m: m.group(0).replace(m.group(1), "[REDACTED_SECRET]"),
            sanitized,
        )
    sanitized = _INJECTION_MARKERS_RE.sub("[NEUTRALIZED_CONTROL_TOKEN]", sanitized)
    for pattern in cfg.custom_patterns:
        if pattern:
            sanitized = re.sub(pattern, "[REDACTED_CUSTOM]", sanitized)
    return sanitized
