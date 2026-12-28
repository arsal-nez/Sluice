"""Tests for the governance core — the most interview-valuable part of the agent."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sluice_agent.policy import PolicyEngine, RateLimiter  # noqa: E402

POLICY = {
    "budgets": {"rate_per_minute": 3, "max_concurrency": 2},
    "rules": {"read": "allow", "write": "require_approval", "destructive": "deny"},
    "servers": {
        "webex-messaging-mcp": {
            "tools": {
                "list_rooms": {"risk": "read"},
                "post_message": {"risk": "write", "approval_exempt": True},
                "delete_room": {"risk": "destructive"},
            }
        },
        "local": {"tools": {"get_dlq_events": {"risk": "read"}, "replay_events": {"risk": "write"}}},
    },
}


def engine():
    return PolicyEngine.from_dict({k: (v.copy() if isinstance(v, dict) else v) for k, v in POLICY.items()})


def test_read_is_allowed():
    assert engine().decide("local", "get_dlq_events").allowed


def test_write_denied_without_approval():
    d = engine().decide("local", "replay_events")
    assert not d.allowed and d.requires_approval


def test_write_allowed_with_approval():
    assert engine().decide("local", "replay_events", approved=True).allowed


def test_post_message_is_approval_exempt():
    assert engine().decide("webex-messaging-mcp", "post_message").allowed


def test_destructive_always_denied_even_with_approval():
    assert not engine().decide("webex-messaging-mcp", "delete_room", approved=True).allowed


def test_unknown_server_and_tool_denied():
    e = engine()
    assert not e.decide("nope", "x").allowed
    assert not e.decide("local", "not_a_tool").allowed


def test_rate_budget_enforced():
    e = engine()  # rate_per_minute = 3
    assert e.decide("local", "get_dlq_events").allowed
    assert e.decide("local", "get_dlq_events").allowed
    assert e.decide("local", "get_dlq_events").allowed
    assert not e.decide("local", "get_dlq_events").allowed  # 4th in window denied


def test_concurrency_budget_enforced():
    e = engine()  # max_concurrency = 2
    e.acquire()
    e.acquire()
    assert not e.decide("local", "get_dlq_events").allowed
    e.release()
    assert e.decide("local", "get_dlq_events").allowed


def test_rate_limiter_window_resets():
    clock = {"t": 0.0}
    rl = RateLimiter(2, clock=lambda: clock["t"])
    assert rl.allow() and rl.allow()
    assert not rl.allow()
    clock["t"] = 61.0
    assert rl.allow()
