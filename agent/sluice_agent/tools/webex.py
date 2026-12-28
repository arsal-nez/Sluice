"""
Governed Webex Messaging tool. Every call passes through the policy engine first and
is written to the audit log. Posting the RCA card is the approval-exempt write (it is
how approval is requested); any other write is blocked until approval is recorded.

Backends, in order of preference:
  1. Official Webex Messaging MCP server (the governed path) — if WEBEX_MCP_TOKEN set
  2. Webex REST API with the bot token — fallback
  3. Dry-run — logs the card so the agent is runnable with no Webex creds
"""
from __future__ import annotations

import json
from typing import Any

import httpx

from ..audit import AuditLog
from ..cards import attachment
from ..config import AgentConfig
from ..policy import PolicyEngine

SERVER = "webex-messaging-mcp"


class WebexMessaging:
    def __init__(self, cfg: AgentConfig, policy: PolicyEngine, audit: AuditLog):
        self.cfg = cfg
        self.policy = policy
        self.audit = audit

    def post_card(self, card: dict[str, Any], task_id: str, markdown_fallback: str = "DLQ triage") -> str:
        decision = self.policy.decide(SERVER, "post_message")
        self.audit.record("tool_call", server=SERVER, tool="post_message",
                          task_id=task_id, allowed=decision.allowed, reason=decision.reason)
        if not decision.allowed:
            raise PermissionError(f"post_message denied: {decision.reason}")

        self.policy.acquire()
        try:
            if self.cfg.webex_mcp_token:
                try:
                    return self._post_via_mcp(card, markdown_fallback)
                except Exception as e:  # fall back, never fail the triage on MCP quirks
                    self.audit.record("mcp_fallback", reason=str(e))
            if self.cfg.webex_bot_token and self.cfg.webex_room_id:
                return self._post_via_rest(card, markdown_fallback)
            # Dry-run
            self.audit.record("dry_run_post", card=json.dumps(card))
            return "dry-run"
        finally:
            self.policy.release()

    def get_attachment_action(self, action_id: str) -> dict[str, Any]:
        """Fetch a submitted Adaptive Card action (the Approve/Reject button click).

        Webex's ``attachmentActions:created`` webhook carries only the action id; the
        button's ``inputs`` (our ``taskId`` / ``sluiceAction``) live on the action
        resource, so we read it back with the bot token.
        """
        r = httpx.get(
            f"{self.cfg.webex_api_base}/attachment/actions/{action_id}",
            headers={"Authorization": f"Bearer {self.cfg.webex_bot_token}"},
            timeout=15.0,
        )
        r.raise_for_status()
        return r.json()

    def _post_via_rest(self, card: dict[str, Any], markdown: str) -> str:
        r = httpx.post(
            f"{self.cfg.webex_api_base}/messages",
            headers={"Authorization": f"Bearer {self.cfg.webex_bot_token}"},
            json={"roomId": self.cfg.webex_room_id, "markdown": markdown,
                  "attachments": [attachment(card)]},
            timeout=15.0,
        )
        r.raise_for_status()
        return r.json().get("id", "")

    def _post_via_mcp(self, card: dict[str, Any], markdown: str) -> str:
        # Official Webex Messaging MCP server (https://mcp.webexapis.com/mcp/webex-messaging).
        # The send/card tool is "webex-create-message" and it supports adaptive-card
        # attachments. Auth is a Webex OAuth bearer token with the spark:mcp scope (plus
        # spark:messages_write). Falls back to REST on any mismatch.
        import anyio
        from mcp.client.streamable_http import streamable_http_client, create_mcp_http_client
        from mcp import ClientSession

        async def _run() -> str:
            headers = {"Authorization": f"Bearer {self.cfg.webex_mcp_token}"}
            # The streamable-HTTP client takes a pre-built http client (for auth headers),
            # not a `headers=` kwarg, and yields a (read, write) pair.
            async with create_mcp_http_client(headers=headers) as http_client:
              async with streamable_http_client(self.cfg.webex_mcp_url, http_client=http_client) as (r, w):
                async with ClientSession(r, w) as session:
                    await session.initialize()
                    result = await session.call_tool(
                        "webex-create-message",
                        {"roomId": self.cfg.webex_room_id, "markdown": markdown,
                         "attachments": [attachment(card)]},
                    )
                    return str(getattr(result, "content", "") or "mcp-ok")

        return anyio.run(_run)
