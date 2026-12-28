"""Environment-driven configuration for the agent."""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass
class AgentConfig:
    kafka_bootstrap: str = os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092")
    openai_api_key: str = os.environ.get("OPENAI_API_KEY", "")
    openai_model: str = os.environ.get("OPENAI_MODEL", "gpt-4o-mini")
    diagnose_backend: str = os.environ.get("DIAGNOSE_BACKEND", "")  # "openai" | "heuristic" | ""(auto)
    webex_room_id: str = os.environ.get("AGENT_WEBEX_ROOM_ID", "")
    webex_bot_token: str = os.environ.get("WEBEX_BOT_TOKEN", "")
    webex_api_base: str = os.environ.get("WEBEX_API_BASE", "https://webexapis.com/v1")
    webex_mcp_url: str = os.environ.get("WEBEX_MCP_URL", "https://mcp.webexapis.com/mcp/webex-messaging")
    webex_mcp_token: str = os.environ.get("WEBEX_MCP_TOKEN", "")  # bearer with spark:mcp scope
    jaeger_base: str = os.environ.get("JAEGER_BASE", "http://localhost:16686")
    loki_base: str = os.environ.get("LOKI_BASE", "http://localhost:3100")
    gateway_base: str = os.environ.get("GATEWAY_BASE", "http://localhost:8080")
    max_tokens: int = int(os.environ.get("AGENT_MAX_TOKENS", "600"))
    # Durable LangGraph checkpointer (closes the approval loop across processes).
    checkpoint_dsn: str = os.environ.get("AGENT_CHECKPOINT_DSN", "")
    # Topic the gateway publishes Webex Adaptive-Card button clicks to.
    actions_topic: str = os.environ.get("AGENT_ACTIONS_TOPIC", "webex.attachmentactions")

    def resolved_backend(self) -> str:
        if self.diagnose_backend:
            return self.diagnose_backend
        return "openai" if self.openai_api_key else "heuristic"
