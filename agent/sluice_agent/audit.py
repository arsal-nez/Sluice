"""Append-only audit log: who/what/when for every tool call and approval decision."""
from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any


class AuditLog:
    def __init__(self, path: str | None = None):
        self.path = Path(path or os.environ.get("AGENT_AUDIT_LOG", "audit.jsonl"))
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def record(self, event: str, **fields: Any) -> None:
        entry = {"ts": time.time(), "event": event, **fields}
        line = json.dumps(entry, default=str, sort_keys=True)
        # Append-only; never rewrite history.
        with self.path.open("a", encoding="utf-8") as f:
            f.write(line + "\n")
