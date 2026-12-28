"""
Persistent agent service that CLOSES the human-in-the-loop approval loop.

Two Kafka consumers run in one process over a durable (Postgres-checkpointed) graph:

  1. triage consumer  — reads new *.DLQ records, runs the graph to the approval gate
                         (diagnose + post an Adaptive Card), and leaves the graph
                         interrupted with its state persisted under thread_id=task_id.

  2. approval consumer — reads ``webex.attachmentactions`` (the Approve/Reject button
                         clicks, delivered as Webex ``attachmentActions:created`` webhooks
                         through the gateway's normal ingest -> outbox -> Kafka path),
                         fetches the click's inputs from Webex, and RESUMES the matching
                         graph with the decision. Approve -> policy-governed replay.

Because the checkpointer is durable, the graph that posted a card in one run can be
resumed by a later click even across a process restart — exactly the production
"durable checkpointer + webhook-driven resume" design.
"""
from __future__ import annotations

import json
import time
import uuid
from typing import Any

from langgraph.types import Command

from .audit import AuditLog
from .config import AgentConfig
from .policy import PolicyEngine
from .tools.webex import WebexMessaging

DLQ_PATTERN = r"^(webex|meraki)\..*\.DLQ$"


def _dlq_event(msg) -> dict[str, Any]:
    headers = {k: (v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else v)
               for k, v in (msg.headers() or [])}
    try:
        payload = json.loads(msg.value().decode("utf-8")) if msg.value() else {}
    except Exception:
        payload = {"_raw": msg.value().decode("utf-8", "replace") if msg.value() else ""}
    return {
        "topic": msg.topic(),
        "partition": msg.partition(),
        "offset": msg.offset(),
        "key": msg.key().decode("utf-8") if msg.key() else None,
        "reason": headers.get("x-sluice-reason"),
        "origTopic": headers.get("x-sluice-orig-topic"),
        "payload": payload,
    }


def resume_decision(graph, audit: AuditLog, task_id: str, decision: str) -> dict[str, Any]:
    """Resume the interrupted graph for ``task_id`` with a human decision."""
    cfg_thread = {"configurable": {"thread_id": task_id}}
    audit.record("approval_received", task_id=task_id, decision=decision)
    state = graph.invoke(Command(resume=decision), cfg_thread)
    result = state.get("result", {})
    audit.record("resume_result", task_id=task_id, result=result)
    return result


def run(cfg: AgentConfig, policy: PolicyEngine, audit: AuditLog,
        webex: WebexMessaging, graph, poll_s: float = 1.0,
        idle_exit_after: float | None = None) -> None:
    """Run the triage + approval loop until interrupted (or until idle, for tests)."""
    from confluent_kafka import Consumer

    triage = Consumer({
        "bootstrap.servers": cfg.kafka_bootstrap,
        "group.id": "sluice-agent-triage",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    triage.subscribe([DLQ_PATTERN])

    approvals = Consumer({
        "bootstrap.servers": cfg.kafka_bootstrap,
        "group.id": "sluice-agent-approvals",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    approvals.subscribe([cfg.actions_topic])

    print(f"[serve] triage <- {DLQ_PATTERN}   approvals <- {cfg.actions_topic}", flush=True)
    last_activity = time.time()
    # One open approval per failing resource: a resource that is dead-lettered many
    # times (or re-dead-lettered when an approved replay fails again) must not spawn a
    # new card each time. Keyed by (origTopic, key); cleared when its task resolves.
    open_keys: dict[tuple, str] = {}
    task_keys: dict[str, tuple] = {}
    try:
        while True:
            busy = False

            # --- new DLQ events -> triage to the approval gate ---
            msg = triage.poll(poll_s)
            if msg is not None and not msg.error():
                busy = True
                ev = _dlq_event(msg)
                dedupe_key = (ev.get("origTopic") or ev.get("topic"), ev.get("key"))
                if dedupe_key in open_keys:
                    print(f"[serve] triage skip {dedupe_key} (open task {open_keys[dedupe_key]})", flush=True)
                    audit.record("triage_skipped_duplicate", key=str(dedupe_key),
                                 open_task=open_keys[dedupe_key])
                    triage.commit(msg, asynchronous=False)
                    last_activity = time.time()
                    continue
                task_id = str(uuid.uuid4())[:8]
                print(f"[serve] triage {ev['topic']} key={ev.get('key')} -> task {task_id}", flush=True)
                try:
                    state = graph.invoke({"dlq_event": ev, "task_id": task_id},
                                         {"configurable": {"thread_id": task_id}})
                    if "__interrupt__" in state:
                        rc = state["__interrupt__"][0].value.get("root_cause")
                        open_keys[dedupe_key] = task_id
                        task_keys[task_id] = dedupe_key
                        print(f"[serve]   posted card, awaiting approval (root_cause={rc})", flush=True)
                    else:
                        print(f"[serve]   completed without gate: {state.get('result')}", flush=True)
                except Exception as e:  # never let one bad event kill the loop
                    audit.record("triage_error", task_id=task_id, error=str(e))
                    print(f"[serve]   triage error: {e}", flush=True)
                triage.commit(msg, asynchronous=False)

            # --- button clicks -> resume the matching graph ---
            amsg = approvals.poll(poll_s)
            if amsg is not None and not amsg.error():
                busy = True
                try:
                    env = json.loads(amsg.value().decode("utf-8")) if amsg.value() else {}
                    action_id = (env.get("data") or {}).get("id")
                    if action_id:
                        action = webex.get_attachment_action(action_id)
                        inputs = action.get("inputs") or {}
                        task_id = inputs.get("taskId")
                        decision = inputs.get("sluiceAction")
                        if task_id and decision:
                            print(f"[serve] approval task={task_id} decision={decision}", flush=True)
                            result = resume_decision(graph, audit, task_id, decision)
                            # Resolved: allow this resource to be triaged afresh later.
                            k = task_keys.pop(task_id, None)
                            if k is not None:
                                open_keys.pop(k, None)
                            print(f"[serve]   resume result={result}", flush=True)
                        else:
                            audit.record("approval_skipped", reason="missing taskId/sluiceAction",
                                         action_id=action_id)
                except Exception as e:
                    audit.record("approval_error", error=str(e))
                    print(f"[serve]   approval error: {e}", flush=True)
                approvals.commit(amsg, asynchronous=False)

            if busy:
                last_activity = time.time()
            elif idle_exit_after is not None and (time.time() - last_activity) > idle_exit_after:
                print("[serve] idle; exiting", flush=True)
                return
    finally:
        triage.close()
        approvals.close()
