"""
Local read-only tools over the gateway's own stores (not MCP):
  get_dlq_events  — recent records from Kafka *.DLQ topics (with failure headers)
  get_trace       — a trace from Jaeger by id (best-effort)
  get_logs        — logs from Loki by key/trace (best-effort)

All are READ risk in policy.yaml. They degrade gracefully when infra is absent so the
agent and its evals run without a full stack.
"""
from __future__ import annotations

import json
from typing import Any

import httpx

from ..config import AgentConfig


def get_dlq_events(cfg: AgentConfig, max_events: int = 20, timeout_s: float = 8.0) -> list[dict[str, Any]]:
    try:
        from confluent_kafka import Consumer, KafkaError  # noqa
    except Exception:
        return []

    from confluent_kafka import Consumer
    import time as _time

    consumer = Consumer({
        "bootstrap.servers": cfg.kafka_bootstrap,
        "group.id": f"sluice-agent-dlq-reader-{int(_time.time())}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([r"^(webex|meraki)\..*\.DLQ$"])
    out: list[dict[str, Any]] = []
    deadline = _time.time() + timeout_s
    try:
        while _time.time() < deadline and len(out) < max_events:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            headers = {k: (v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else v)
                       for k, v in (msg.headers() or [])}
            try:
                payload = json.loads(msg.value().decode("utf-8")) if msg.value() else {}
            except Exception:
                payload = {"_raw": msg.value().decode("utf-8", "replace") if msg.value() else ""}
            out.append({
                "topic": msg.topic(),
                "partition": msg.partition(),
                "offset": msg.offset(),
                "key": msg.key().decode("utf-8") if msg.key() else None,
                "reason": headers.get("x-sluice-reason"),
                "origTopic": headers.get("x-sluice-orig-topic"),
                "payload": payload,
            })
    finally:
        consumer.close()
    return out


def get_trace(cfg: AgentConfig, trace_id: str, timeout_s: float = 5.0) -> dict[str, Any]:
    try:
        r = httpx.get(f"{cfg.jaeger_base}/api/traces/{trace_id}", timeout=timeout_s)
        if r.status_code == 200:
            return r.json()
        return {"error": f"jaeger {r.status_code}"}
    except Exception as e:
        return {"error": str(e)}


def get_logs(cfg: AgentConfig, query: str, limit: int = 50, timeout_s: float = 5.0) -> dict[str, Any]:
    try:
        r = httpx.get(
            f"{cfg.loki_base}/loki/api/v1/query_range",
            params={"query": query, "limit": str(limit)},
            timeout=timeout_s,
        )
        if r.status_code == 200:
            return r.json()
        return {"error": f"loki {r.status_code}"}
    except Exception as e:
        return {"error": str(e)}


def replay_events(cfg: AgentConfig, tenant: str, topic: str,
                  from_timestamp: str | None = None, key: str | None = None,
                  timeout_s: float = 10.0) -> dict[str, Any]:
    """GUARDED WRITE — only call after the policy engine has recorded an approval.

    Starts a gateway replay job (POST /api/tenants/{tenant}/replay). When ``key`` is
    given the replay is scoped to that single resource, so approving a triage replays
    only the one failed event rather than the whole topic.
    """
    body: dict[str, Any] = {"topic": topic}
    if from_timestamp:
        body["fromTimestamp"] = from_timestamp
    if key:
        body["key"] = key
    r = httpx.post(f"{cfg.gateway_base}/api/tenants/{tenant}/replay", json=body, timeout=timeout_s)
    r.raise_for_status()
    return r.json()
