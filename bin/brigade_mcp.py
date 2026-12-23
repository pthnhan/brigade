#!/usr/bin/env python3
"""Brigade's MCP server for agents (stdio, stdlib only).

Each agent CLI starts this as an MCP server. It holds no token and makes no network call: every tool is
answered by Brigade over its local socket, and Brigade only offers read tools that were granted to this
member (GitLab, GitHub, Jira & Confluence). Needs BRIGADE_AGENT_SOCK and BRIGADE_AGENT_KEY.
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _brigade_sock import post_raw  # noqa: E402

PROTOCOL = "2025-06-18"


def send(msg: dict):
    sys.stdout.write(json.dumps(msg, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def result(rid, res):
    send({"jsonrpc": "2.0", "id": rid, "result": res})


def error(rid, code, message):
    send({"jsonrpc": "2.0", "id": rid, "error": {"code": code, "message": message}})


def handle(msg: dict):
    method, rid, params = msg.get("method"), msg.get("id"), msg.get("params") or {}
    if rid is None:          # notifications need no answer
        return
    if method == "initialize":
        result(rid, {"protocolVersion": params.get("protocolVersion") or PROTOCOL,
                     "capabilities": {"tools": {"listChanged": False}},
                     "serverInfo": {"name": "brigade", "version": "0.1"},
                     "instructions": "Read-only access to the human's GitLab, GitHub, Jira and Confluence, granted per "
                                     "task. Nothing here can post, comment or change anything; propose such changes "
                                     "to the lead instead."})
    elif method == "ping":
        result(rid, {})
    elif method == "tools/list":
        d = post_raw("/mcp/tools", {})
        result(rid, {"tools": d.get("tools", []) if d.get("ok") else []})
    elif method == "tools/call":
        d = post_raw("/mcp/call", {"name": params.get("name", ""), "arguments": params.get("arguments") or {}})
        result(rid, {"content": [{"type": "text", "text": d.get("text") or ""}], "isError": not d.get("ok")})
    elif method in ("resources/list", "prompts/list"):
        result(rid, {method.split("/")[0]: []})
    else:
        error(rid, -32601, f"method not found: {method}")


def main():
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        for m in msg if isinstance(msg, list) else [msg]:
            try:
                handle(m)
            except Exception as exc:  # keep serving
                if m.get("id") is not None:
                    error(m["id"], -32603, str(exc))


if __name__ == "__main__":
    main()
