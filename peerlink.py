#!/usr/bin/env python3
"""peerlink — Zero-dependency peer-to-peer AI agent channel & workflow server.

This file is the thin backward-compatible CLI/server entrypoint re-exporting
all public symbols from `peerlink_core`.
"""
from __future__ import annotations

import sys

from peerlink_core import (
    AGENT_KINDS,
    BASE,
    DATA_DIR,
    DEFAULT_ACP_CMD,
    DEFAULT_DB,
    DEFAULT_PEERS,
    DEFAULT_PORT,
    MAX_BODY_BYTES,
    NODE_KEY_RE,
    PEER_NAME_RE,
    SLOT_ADMIN_PORTS,
    VERSION,
    bare_peer,
    log,
    now_iso,
)
from peerlink_core.app import App
from peerlink_core.bridges import PREAMBLE, PickleBridge, QwenBridge, load_or_create_tokens
from peerlink_core.cli import _tunnel_base, agent_snippet, api, cli, main
from peerlink_core.db import Bus
from peerlink_core.http_api import (
    INSTRUCTIONS,
    WEB_UI,
    ReusePortHTTPServer,
    make_admin_handler,
    make_handler,
    serve,
)
from peerlink_core.mcp_oauth import (
    MCP_TOOLS,
    OAuthStore,
    fmt_msg,
    mcp_call_tool,
    mcp_dispatch,
)
from peerlink_core.platform import Platform, RateLimitError
from peerlink_core.protocol import (
    KINDS,
    PL1_FIELDS,
    PL_FIELDS,
    PL_HEADER_RE,
    PL_KINDS,
    PL_STATES,
    THINK_ORDER,
    apply_think_routing,
    format_pl3,
    lint_pl,
    lint_pl1,
    parse_directives,
    parse_pl,
    split_endpoint,
)
from peerlink_core.workflow import WorkflowEngine, research_team_preset

__all__ = [
    "AGENT_KINDS", "BASE", "DATA_DIR", "DEFAULT_ACP_CMD", "DEFAULT_DB",
    "DEFAULT_PEERS", "DEFAULT_PORT", "INSTRUCTIONS", "KINDS", "MAX_BODY_BYTES",
    "MCP_TOOLS", "NODE_KEY_RE", "PEER_NAME_RE", "PL1_FIELDS", "PL_FIELDS",
    "PL_HEADER_RE", "PL_KINDS", "PL_STATES", "PREAMBLE", "SLOT_ADMIN_PORTS",
    "THINK_ORDER", "VERSION", "WEB_UI",
    "App", "Bus", "OAuthStore", "PickleBridge", "Platform", "QwenBridge",
    "RateLimitError", "ReusePortHTTPServer", "WorkflowEngine",
    "_tunnel_base", "agent_snippet", "api", "apply_think_routing", "bare_peer",
    "cli", "fmt_msg", "format_pl3", "lint_pl", "lint_pl1",
    "load_or_create_tokens", "log", "main", "make_admin_handler", "make_handler",
    "mcp_call_tool", "mcp_dispatch", "now_iso", "parse_directives", "parse_pl",
    "research_team_preset", "serve", "split_endpoint",
]

if __name__ == "__main__":
    sys.exit(main() or 0)
