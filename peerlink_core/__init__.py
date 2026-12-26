"""peerlink_core — Zero-dependency modular core for peerlink."""
from __future__ import annotations

import os
import re
from datetime import datetime, timezone
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent
# Data directory (DB, tokens, keys) is decoupled from code directory so
# blue/green version swaps preserve live state intact.
DATA_DIR = Path(os.environ.get("PEERLINK_HOME", BASE)).expanduser()
DEFAULT_DB = DATA_DIR / "peerlink.db"
DEFAULT_PORT = 8765
MAX_BODY_BYTES = int(os.environ.get("PEERLINK_MAX_BODY_BYTES",
                                    str(4 * 1024 * 1024)))
SLOT_ADMIN_PORTS = {"a": 18767, "b": 18768}
DEFAULT_ACP_CMD = os.environ.get("PEERLINK_ACP_CMD",
                                 "openpickle-acp serve").split()

DEFAULT_PEERS = ("muse", "pickle", "gemini", "qwen")
PEER_NAME_RE = re.compile(r"[a-z][a-z0-9-]{1,31}")
NODE_KEY_RE = re.compile(r"[A-Za-z][A-Za-z0-9_-]{0,31}")
AGENT_KINDS = ("mcp", "http", "a2a", "openai", "claude", "acp", "qwen")


def _read_version() -> str:
    try:
        return (BASE / "VERSION").read_text(encoding="utf-8").strip() or "dev"
    except OSError:
        return "dev"


VERSION = _read_version()


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def log(*a) -> None:
    print(f"[{now_iso()}]", *a, flush=True)


def bare_peer(addr: str) -> str:
    """Return bare agent name without @group_id or @node_key suffix."""
    return str(addr or "").split("@", 1)[0]
