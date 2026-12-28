"""
CLI entrypoint. Reads DLQ events and runs the triage graph up to the approval gate
(posting an RCA card). In production the Approve/Reject button webhook resumes the graph;
for a local demo you can simulate the decision with --decision.

  python -m sluice_agent.main --limit 5
  python -m sluice_agent.main --decision approve      # demo: auto-resume same process
  python -m sluice_agent.main --serve                 # persistent closed loop (prod)
  python -m sluice_agent.main --resume 56d52d76 --decision approve   # resume one task
"""
from __future__ import annotations

import argparse
import uuid
from pathlib import Path

from langgraph.types import Command

from .audit import AuditLog
from .config import AgentConfig
from .graph import build_graph
from .policy import PolicyEngine
from .tools import local_tools
from .tools.webex import WebexMessaging

POLICY_PATH = Path(__file__).resolve().parent.parent / "policy.yaml"


def main() -> None:
    ap = argparse.ArgumentParser(description="Sluice DLQ triage agent")
    ap.add_argument("--limit", type=int, default=5, help="max DLQ events to triage")
    ap.add_argument("--decision", choices=["approve", "reject"],
                    help="simulate/apply the human decision (with --resume, or demo auto-resume)")
    ap.add_argument("--serve", action="store_true",
                    help="run the persistent closed loop (triage + button-click resume)")
    ap.add_argument("--resume", metavar="TASK_ID",
                    help="resume one interrupted task by id (needs --decision; durable checkpointer)")
    ap.add_argument("--policy", default=str(POLICY_PATH))
    args = ap.parse_args()

    cfg = AgentConfig()
    policy = PolicyEngine.load(args.policy)
    audit = AuditLog()
    webex = WebexMessaging(cfg, policy, audit)
    graph = build_graph(cfg, policy, audit, webex)

    if args.serve:
        from . import serve
        serve.run(cfg, policy, audit, webex, graph)
        return

    if args.resume:
        if not args.decision:
            ap.error("--resume requires --decision approve|reject")
        from .serve import resume_decision
        print(f"resuming task {args.resume} with decision={args.decision}")
        result = resume_decision(graph, audit, args.resume, args.decision)
        print(f"result={result}")
        return

    events = local_tools.get_dlq_events(cfg, max_events=args.limit)
    if not events:
        print("No DLQ events found (or Kafka unreachable).")
        return

    for ev in events:
        task_id = str(uuid.uuid4())[:8]
        cfg_thread = {"configurable": {"thread_id": task_id}}
        print(f"\n=== triage task {task_id} :: {ev.get('topic')} key={ev.get('key')} ===")

        state = graph.invoke({"dlq_event": ev, "task_id": task_id}, cfg_thread)
        if "__interrupt__" in state:
            intr = state["__interrupt__"][0].value
            print(f"  diagnosed root_cause={intr.get('root_cause')} — awaiting approval")
            if args.decision:
                print(f"  [demo] resuming with decision={args.decision}")
                audit.record("decision_simulated", task_id=task_id, decision=args.decision)
                state = graph.invoke(Command(resume=args.decision), cfg_thread)
                print(f"  result={state.get('result')}")
            else:
                print("  (resume via the Approve/Reject webhook; or re-run with --decision for a demo)")
        else:
            print(f"  result={state.get('result')}")


if __name__ == "__main__":
    main()
