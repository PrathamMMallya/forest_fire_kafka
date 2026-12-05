"""Append complete agent interaction events to a shared JSONL audit log."""

from __future__ import annotations

import json
import os
import sys
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

_LOG_PATH = Path(os.environ.get("AGENT_LOG_PATH", "logs/agent_interactions.jsonl"))
_LOCK = threading.Lock()


def log_interaction(event: str, **fields: Any) -> None:
    """Persist an interaction event and mirror it to the container log stream."""
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "event": event,
        **fields,
    }
    line = json.dumps(record, ensure_ascii=False, default=str)
    try:
        with _LOCK:
            _LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
            with _LOG_PATH.open("a", encoding="utf-8") as stream:
                stream.write(line + "\n")
            sys.stdout.write(line + "\n")
            sys.stdout.flush()
    except OSError as exc:
        # Keep the API available, but make a failed audit write visible.
        sys.stderr.write(f"agent interaction log write failed: {exc}\n")
        sys.stderr.flush()
