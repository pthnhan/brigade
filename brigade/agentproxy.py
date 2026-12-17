"""Local socket through which agents read external systems without ever holding a token.

Brigade listens on a Unix socket (runs/.agent.sock). Each running task has its own random key, given to the
agents it grants a tool to. Only read tools pass; nothing here can post, comment or change anything.
"""
from __future__ import annotations

import json
import os
import socketserver
import threading
from http.server import BaseHTTPRequestHandler
from pathlib import Path

from . import atlassian

SOCK = Path(__file__).resolve().parent.parent / "runs" / ".agent.sock"
_keys: dict[str, dict] = {}        # key -> {run, tools: {tool id: params}}
_lock = threading.Lock()


def register(key: str, run_id: str, tools: dict[str, dict]):
    with _lock:
        _keys[key] = {"run": run_id, "tools": dict(tools)}


def unregister(key: str):
    with _lock:
        _keys.pop(key, None)


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code: int, obj: dict):
        body = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        with _lock:
            grant = _keys.get(self.headers.get("X-Brigade-Key", ""))
        if not grant:
            return self._send(403, {"ok": False, "text": "Unknown or finished task key."})
        try:
            req = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0") or 0)) or b"{}")
        except ValueError:
            return self._send(400, {"ok": False, "text": "Bad JSON"})
        if self.path == "/atlassian/tools":
            if "jira" not in grant["tools"]:
                return self._send(403, {"ok": False, "text": "Jira & Confluence is not granted to you."})
            try:
                tools = [{"name": t["name"], "description": (t.get("description") or "").split("\n")[0][:200],
                          "args": sorted((t.get("inputSchema") or {}).get("properties", {}))}
                         for t in atlassian.list_tools() if atlassian.is_read_tool(t["name"])]
                return self._send(200, {"ok": True, "tools": tools})
            except Exception as exc:
                return self._send(502, {"ok": False, "text": str(exc)})
        if self.path == "/atlassian/call":
            if "jira" not in grant["tools"]:
                return self._send(403, {"ok": False, "text": "Jira & Confluence is not granted to you."})
            tool, args = str(req.get("tool", "")), dict(req.get("arguments") or {})
            if not atlassian.is_read_tool(tool):
                return self._send(403, {"ok": False, "text": f"{tool} is not a read tool. Agents only read Atlassian; "
                                        "propose comments or status changes to the lead instead."})
            if "cloudId" not in args and tool not in ("atlassianUserInfo", "getAccessibleAtlassianResources"):
                try:
                    args["cloudId"] = atlassian.site_id(str(grant["tools"]["jira"].get("site") or ""))
                except Exception as exc:
                    return self._send(502, {"ok": False, "text": str(exc)})
            try:
                ok, text = atlassian.call(tool, args)
                return self._send(200, {"ok": ok, "text": text})
            except Exception as exc:
                return self._send(502, {"ok": False, "text": str(exc)})
        self._send(404, {"ok": False, "text": "unknown path"})


class _Server(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True


def start() -> Path:
    SOCK.parent.mkdir(exist_ok=True)
    if SOCK.exists():
        SOCK.unlink()
    srv = _Server(str(SOCK), _Handler)
    os.chmod(SOCK, 0o600)
    threading.Thread(target=srv.serve_forever, daemon=True, name="agent-proxy").start()
    return SOCK
