"""Talk to Brigade's local agent socket (stdlib only). Used by bin/glab.py and bin/gh.py."""
import http.client
import json
import os
import socket
import sys


class _UnixConn(http.client.HTTPConnection):
    def __init__(self, path: str):
        super().__init__("localhost", timeout=200)
        self._path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(200)
        self.sock.connect(self._path)


def post(path: str, payload: dict) -> dict:
    sock, key = os.environ.get("BRIGADE_AGENT_SOCK", ""), os.environ.get("BRIGADE_AGENT_KEY", "")
    if not sock or not key:
        sys.exit("This tool is not granted to you for this task (ask the lead to request it).")
    c = _UnixConn(sock)
    try:
        c.request("POST", path, body=json.dumps(payload),
                  headers={"Content-Type": "application/json", "X-Brigade-Key": key})
        return json.loads(c.getresponse().read() or b"{}")
    except OSError as exc:
        sys.exit(f"Cannot reach Brigade's local socket ({exc}). Is Brigade still running?")


def run_cli(tool_id: str, args: list, doc: str):
    if not args:
        sys.exit(doc)
    d = post(f"/cli/{tool_id}", {"args": args})
    print(d.get("text", ""))
    sys.exit(0 if d.get("ok") else 1)


def post_raw(path: str, payload: dict) -> dict:
    """Like post(), but returns an error dict instead of exiting (for the MCP server)."""
    sock, key = os.environ.get("BRIGADE_AGENT_SOCK", ""), os.environ.get("BRIGADE_AGENT_KEY", "")
    if not sock or not key:
        return {"ok": False, "text": "No Brigade tools are granted to you for this task."}
    c = _UnixConn(sock)
    try:
        c.request("POST", path, body=json.dumps(payload),
                  headers={"Content-Type": "application/json", "X-Brigade-Key": key})
        return json.loads(c.getresponse().read() or b"{}")
    except OSError as exc:
        return {"ok": False, "text": f"Cannot reach Brigade's local socket ({exc}). Is Brigade still running?"}
