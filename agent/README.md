# Sluice DLQ triage agent

A governed, human-in-the-loop agent that triages dead-lettered events. It reads a DLQ
record (plus trace/logs), asks an LLM for a root cause, posts an **Adaptive Card** into a
Webex space, and **waits for a human to Approve or Reject** before any replay. Writes are
gated by a policy engine; destructive tools are never allowed.

## Why it is built this way

- **The model never executes tools.** It only proposes a root-cause label and summary.
  The LangGraph graph performs fixed read-only calls, and the **policy engine**
  (`policy.yaml` + `sluice_agent/policy.py`) — not the model, not the message content —
  decides what runs. That is the prompt-injection defence: a DLQ payload or a Webex
  message is *data*, and cannot authorize an action.
- **Human-in-the-loop by construction.** The `await_approval` node is a LangGraph
  `interrupt()`: the graph persists and stops until a human resumes it. Replay is a
  guarded write, blocked until an approval is recorded.
- **Everything is audited.** Every tool call, diagnosis and approval is appended to an
  immutable JSONL audit log (`AGENT_AUDIT_LOG`, default `audit.jsonl`).

## Graph

```
collect_context (read-only) -> diagnose (LLM) -> post_to_webex (Adaptive Card)
    -> await_approval (INTERRUPT) --approve--> guarded_write (replay)
                                  --reject---> close
```

## Run

```bash
cd agent
python -m venv .venv && . .venv/bin/activate      # (Windows: .venv\Scripts\activate)
pip install -r requirements.txt

# Reads DLQ events from Kafka and posts RCA cards (dry-run if no Webex creds):
KAFKA_BOOTSTRAP=localhost:29092 python -m sluice_agent.main --limit 5

# Local demo: simulate the human decision and resume in-process
python -m sluice_agent.main --limit 1 --decision approve
```

Or with Docker: `docker build -t sluice-agent . && docker run --rm --network=host sluice-agent`.

## Configuration (env)

| Var | Purpose | Default |
|-----|---------|---------|
| `OPENAI_API_KEY` | enables the real LLM diagnose backend | — (falls back to heuristic) |
| `OPENAI_MODEL` | model id | `gpt-4o-mini` |
| `DIAGNOSE_BACKEND` | force `openai` or `heuristic` | auto |
| `KAFKA_BOOTSTRAP` | brokers for reading `*.DLQ` topics | `localhost:29092` |
| `WEBEX_MCP_TOKEN` | bearer (scope `spark:mcp`) for the official Webex Messaging MCP server | — |
| `WEBEX_BOT_TOKEN` + `AGENT_WEBEX_ROOM_ID` | REST fallback for posting cards | — |
| `GATEWAY_BASE` | gateway base URL for replay | `http://localhost:8080` |
| `JAEGER_BASE`, `LOKI_BASE` | trace/log lookups | localhost defaults |
| `AGENT_AUDIT_LOG` | audit log path | `audit.jsonl` |

If neither a Webex MCP token nor a bot token is set, card posting is a **dry-run** (logged
to the audit log) so the agent is runnable end-to-end without Webex.

## Governance (`policy.yaml`)

Each tool has a risk class; rules map risk → action:

- `read` → allow, `write` → require recorded approval, `destructive` → deny (always).
- `post_message` is `write` but `approval_exempt` (posting the card *is* how approval is
  requested) — still rate/concurrency-limited and audited.
- Budgets: 120 calls/min, 10 concurrent (the official Webex MCP limits).

## Evaluations (CI gate)

A frozen golden set (`evals/golden.json`) with expected root-cause labels. The runner
reports diagnosis accuracy (overall + per label), latency, and token usage (OpenAI
backend), and **exits non-zero** if accuracy drops below `evals/baseline.json`
(`min_accuracy`). CI runs the offline heuristic backend (no key); run with
`DIAGNOSE_BACKEND=openai OPENAI_API_KEY=...` to grade the real model.

```bash
python evals/run_evals.py
```

Tool-call precision is 1.0 by construction — the model does not select tools, so it
cannot make an unsafe or wasted call.

## Credentials setup

See [`../docs/CREDENTIALS.md`](../docs/CREDENTIALS.md) for how to get a Webex bot token,
enable the Webex Messaging MCP server (Control Hub), and provision an OpenAI key.
