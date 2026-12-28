"""Adaptive Card builder for the RCA + approval message posted into a Webex space."""
from __future__ import annotations

from typing import Any


def rca_card(task_id: str, root_cause: str, summary: str, evidence: list[str],
             dlq_topic: str, resource_id: str | None) -> dict[str, Any]:
    body: list[dict[str, Any]] = [
        {"type": "TextBlock", "text": "DLQ Triage — proposed root cause", "weight": "Bolder", "size": "Medium"},
        {"type": "FactSet", "facts": [
            {"title": "Root cause", "value": root_cause},
            {"title": "DLQ topic", "value": dlq_topic},
            {"title": "Resource", "value": resource_id or "—"},
            {"title": "Task", "value": task_id},
        ]},
        {"type": "TextBlock", "text": summary, "wrap": True},
    ]
    if evidence:
        body.append({"type": "TextBlock", "text": "Evidence", "weight": "Bolder"})
        for e in evidence[:5]:
            body.append({"type": "TextBlock", "text": f"• {e}", "wrap": True, "spacing": "None"})

    card = {
        "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
        "type": "AdaptiveCard",
        "version": "1.3",
        "body": body,
        "actions": [
            {"type": "Action.Submit", "title": "Approve replay",
             "data": {"sluiceAction": "approve", "taskId": task_id}},
            {"type": "Action.Submit", "title": "Reject",
             "data": {"sluiceAction": "reject", "taskId": task_id}},
        ],
    }
    return card


def attachment(card: dict[str, Any]) -> dict[str, Any]:
    return {"contentType": "application/vnd.microsoft.card.adaptive", "content": card}
