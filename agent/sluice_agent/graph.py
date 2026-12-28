"""
LangGraph state machine for DLQ triage with a human-in-the-loop interrupt.

  collect_context (read-only) -> diagnose (LLM) -> post_to_webex (Adaptive Card)
      -> await_approval (INTERRUPT) --approve--> guarded_write (replay)
                                    --reject---> close

Every step up to the gate is read-only and automatic. The accented node is the
interrupt: the graph persists its state and stops until a human resumes it with a
decision (delivered by the Approve/Reject button webhook in production).
"""
from __future__ import annotations

import os
from typing import Any, TypedDict

from langgraph.checkpoint.memory import MemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

from .audit import AuditLog
from .cards import rca_card
from .config import AgentConfig
from .diagnose import diagnose
from .policy import PolicyEngine
from .tools import local_tools
from .tools.webex import WebexMessaging

# Kept alive for the process lifetime so the PostgresSaver's connection stays open.
_CHECKPOINT_CONN = None


def _make_checkpointer():
    """A durable Postgres checkpointer when AGENT_CHECKPOINT_DSN is set, else in-memory.

    The durable saver is what lets a *different* process (the approval consumer in
    ``serve`` mode, or the ``--resume`` CLI) resume a graph that was interrupted at
    the approval gate by an earlier run — closing the loop across restarts.
    """
    global _CHECKPOINT_CONN
    dsn = os.environ.get("AGENT_CHECKPOINT_DSN", "").strip()
    if not dsn:
        return MemorySaver()
    import psycopg
    from langgraph.checkpoint.postgres import PostgresSaver

    _CHECKPOINT_CONN = psycopg.connect(dsn, autocommit=True)
    saver = PostgresSaver(_CHECKPOINT_CONN)
    saver.setup()  # idempotent: creates the checkpoint tables if absent
    return saver


class TriageState(TypedDict, total=False):
    dlq_event: dict[str, Any]
    context: dict[str, Any]
    diagnosis: dict[str, Any]
    task_id: str
    decision: str
    result: dict[str, Any]


def build_graph(cfg: AgentConfig, policy: PolicyEngine, audit: AuditLog, webex: WebexMessaging):

    def collect_context(state: TriageState) -> dict[str, Any]:
        ev = state["dlq_event"]
        # Read tools are auto-allowed, but still recorded for audit.
        for tool in ("get_trace", "get_logs"):
            d = policy.decide("local", tool)
            audit.record("tool_call", server="local", tool=tool,
                         task_id=state["task_id"], allowed=d.allowed, reason=d.reason)
        ctx = {
            "reason": ev.get("reason"),
            "origTopic": ev.get("origTopic"),
            "payload": ev.get("payload"),
            "trace": None,
            "logs": None,
        }
        return {"context": ctx}

    def diagnose_node(state: TriageState) -> dict[str, Any]:
        d = diagnose(cfg, state["context"])
        audit.record("diagnose", task_id=state["task_id"],
                     root_cause=d.get("root_cause"), usage=d.get("_usage"))
        return {"diagnosis": d}

    def post_to_webex(state: TriageState) -> dict[str, Any]:
        d = state["diagnosis"]
        ev = state["dlq_event"]
        card = rca_card(
            state["task_id"], d.get("root_cause", "unknown"), d.get("summary", ""),
            list(d.get("evidence", [])), ev.get("topic", ""), ev.get("key"),
        )
        msg_id = webex.post_card(card, state["task_id"],
                                 markdown_fallback=f"DLQ triage: {d.get('root_cause')}")
        audit.record("post_card", task_id=state["task_id"], message_id=msg_id)
        return {}

    def await_approval(state: TriageState) -> dict[str, Any]:
        decision = interrupt({
            "task_id": state["task_id"],
            "root_cause": state["diagnosis"].get("root_cause"),
            "prompt": "Approve or reject the replay for this DLQ event.",
        })
        audit.record("approval", task_id=state["task_id"], decision=str(decision))
        return {"decision": str(decision)}

    def guarded_write(state: TriageState) -> dict[str, Any]:
        d = policy.decide("local", "replay_events", approved=True)
        audit.record("tool_call", server="local", tool="replay_events",
                     task_id=state["task_id"], allowed=d.allowed, reason=d.reason)
        if not d.allowed:
            return {"result": {"status": "blocked", "reason": d.reason}}
        ev = state["dlq_event"]
        orig = ev.get("origTopic") or ""
        # Tenant is not carried in the Webex envelope payload; default to 'dev'.
        tenant = cfg_replay_tenant()
        # Scope the replay to the single failed resource (its Kafka key) so approving a
        # triage re-emits only that event, not the whole topic (avoids amplification).
        key = ev.get("key")
        try:
            res = local_tools.replay_events(cfg, tenant, orig, key=key)
            return {"result": {"status": "replayed", "job": res, "scoped_key": key}}
        except Exception as e:
            return {"result": {"status": "error", "error": str(e)}}

    def cfg_replay_tenant() -> str:
        import os
        return os.environ.get("AGENT_REPLAY_TENANT", "dev")

    def close(state: TriageState) -> dict[str, Any]:
        audit.record("closed", task_id=state["task_id"], decision=state.get("decision"))
        return {"result": {"status": "closed"}}

    def route(state: TriageState) -> str:
        return "guarded_write" if str(state.get("decision", "")).lower().startswith("approve") else "close"

    g = StateGraph(TriageState)
    g.add_node("collect_context", collect_context)
    g.add_node("diagnose", diagnose_node)
    g.add_node("post_to_webex", post_to_webex)
    g.add_node("await_approval", await_approval)
    g.add_node("guarded_write", guarded_write)
    g.add_node("close", close)

    g.add_edge(START, "collect_context")
    g.add_edge("collect_context", "diagnose")
    g.add_edge("diagnose", "post_to_webex")
    g.add_edge("post_to_webex", "await_approval")
    g.add_conditional_edges("await_approval", route, {"guarded_write": "guarded_write", "close": "close"})
    g.add_edge("guarded_write", END)
    g.add_edge("close", END)

    return g.compile(checkpointer=_make_checkpointer())
