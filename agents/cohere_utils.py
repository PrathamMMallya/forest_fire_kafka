"""Helpers for Cohere ClientV2 responses."""

from __future__ import annotations

import json
from typing import Any


def extract_text(response: Any) -> str:
    """Normalize ClientV2 chat content to a plain string."""
    content = getattr(getattr(response, "message", None), "content", None)
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, list) and content:
        first = content[0]
        text = getattr(first, "text", None)
        if text is not None:
            return text
        if isinstance(first, dict):
            return str(first.get("text", ""))
        return str(first)
    return str(content)


def extract_json(response: Any) -> dict:
    """Parse JSON object from a Cohere chat response."""
    text = extract_text(response).strip()
    if not text:
        return {}
    try:
        data = json.loads(text)
        return data if isinstance(data, dict) else {"value": data}
    except json.JSONDecodeError:
        start = text.find("{")
        end = text.rfind("}")
        if start >= 0 and end > start:
            data = json.loads(text[start : end + 1])
            return data if isinstance(data, dict) else {"value": data}
        raise
