"""
Policy engine: the single place that decides whether a tool call may run.

Decisions are a pure function of (server, tool, static policy, recorded approval) —
never of model output or message/DLQ content. That is the prompt-injection defence:
text inside a Webex message or a DLQ payload is data, and cannot change what runs.
"""
from __future__ import annotations

import time
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Deque

import yaml


@dataclass(frozen=True)
class Decision:
    allowed: bool
    reason: str
    requires_approval: bool = False


class RateLimiter:
    """Sliding-window limiter: at most `per_minute` grants in any 60s window."""

    def __init__(self, per_minute: int, clock: Callable[[], float] = time.monotonic):
        self.per_minute = per_minute
        self._clock = clock
        self._events: Deque[float] = deque()

    def allow(self) -> bool:
        now = self._clock()
        while self._events and now - self._events[0] >= 60.0:
            self._events.popleft()
        if len(self._events) >= self.per_minute:
            return False
        self._events.append(now)
        return True


@dataclass
class PolicyEngine:
    policy: dict
    _rate: RateLimiter = field(init=False)
    _in_flight: int = field(default=0, init=False)

    def __post_init__(self):
        budgets = self.policy.get("budgets", {})
        self._rate = RateLimiter(int(budgets.get("rate_per_minute", 120)))
        self._max_concurrency = int(budgets.get("max_concurrency", 10))

    # ------------------------------------------------------------------ load
    @classmethod
    def load(cls, path: str | Path) -> "PolicyEngine":
        data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        return cls(policy=data)

    @classmethod
    def from_dict(cls, data: dict) -> "PolicyEngine":
        return cls(policy=data)

    # ---------------------------------------------------------------- decide
    def decide(self, server: str, tool: str, *, approved: bool = False) -> Decision:
        servers = self.policy.get("servers", {})
        if server not in servers:
            return Decision(False, f"unknown server '{server}'")
        tools = servers[server].get("tools", {})
        if tool not in tools:
            return Decision(False, f"tool '{tool}' not in allowlist for '{server}'")

        spec = tools[tool] or {}
        risk = spec.get("risk", "destructive")  # default-deny on misconfig
        rule = self.policy.get("rules", {}).get(risk, "deny")

        if rule == "deny":
            return Decision(False, f"{risk} tools are always denied")

        if rule == "require_approval":
            if spec.get("approval_exempt"):
                pass  # e.g. posting the approval card itself
            elif not approved:
                return Decision(False, f"{risk} tool '{tool}' requires a recorded human approval",
                                requires_approval=True)

        # Budget checks apply to every allowed call.
        if self._in_flight >= self._max_concurrency:
            return Decision(False, f"concurrency budget exceeded ({self._max_concurrency})")
        if not self._rate.allow():
            return Decision(False, "rate budget exceeded (120/min)")

        return Decision(True, "allowed")

    # ------------------------------------------------------- concurrency hooks
    def acquire(self) -> None:
        self._in_flight += 1

    def release(self) -> None:
        self._in_flight = max(0, self._in_flight - 1)
