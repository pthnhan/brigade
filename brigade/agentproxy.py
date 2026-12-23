"""Local socket through which agents read external systems without ever holding a token.

Brigade listens on a Unix socket (runs/.agent.sock). Each running task has its own random key, given to the
agents it grants a tool to. Only read tools pass; nothing here can post, comment or change anything.
"""
from __future__ import annotations

import fnmatch
import json
import os
import re
import shlex
import socketserver
import subprocess
import threading
from http.server import BaseHTTPRequestHandler
from pathlib import Path

from . import atlassian
from . import tools as toolsmod
from .adapters import clean_env

CLI_TOOLS = {"gitlab": "glab", "github": "gh"}   # tool id -> binary Brigade runs for the agent

SOCK = Path(__file__).resolve().parent.parent / "runs" / ".agent.sock"
_keys: dict[str, dict] = {}        # key -> {run, tools: {tool id: params}}
_lock = threading.Lock()


def register(key: str, run_id: str, tools: dict[str, dict], cwd: str = ""):
    with _lock:
        _keys[key] = {"run": run_id, "tools": dict(tools), "cwd": cwd}


def _cli_allowed(tool_id: str, binary: str, args: list[str]) -> tuple[bool, str]:
    """Same allow/deny lists as tools.yaml: only read commands pass."""
    t = toolsmod.catalog().get(tool_id) or {}
    cmd = shlex.join([binary, *args])
    if any(fnmatch.fnmatchcase(cmd, d) for d in t.get("deny") or []):
        return False, f"`{cmd}` changes something on the server. Agents only read; propose it to the lead instead."
    pats = t.get("read_commands") or []
    if any(fnmatch.fnmatchcase(cmd, p) or cmd == p.removesuffix(" *") for p in pats):
        return True, ""
    return False, f"`{cmd}` is not one of the read commands allowed: " + ", ".join(p.removesuffix(" *") for p in pats)


def _run_cli(binary: str, args: list[str], cwd: str) -> tuple[bool, str]:
    env = clean_env()
    env.update({"NO_PROMPT": "1", "GLAB_NO_PROMPT": "1", "GH_PROMPT_DISABLED": "1", "NO_COLOR": "1", "PAGER": "cat",
                "GH_PAGER": "cat", "GLAB_PAGER": "cat"})
    try:
        p = subprocess.run([binary, *args], cwd=cwd or None, capture_output=True, text=True, timeout=180, env=env,
                           stdin=subprocess.DEVNULL)
    except FileNotFoundError:
        return False, f"{binary} is not installed on this Mac"
    except subprocess.TimeoutExpired:
        return False, f"{binary} took longer than 3 minutes"
    out = (p.stdout or "") + (("\n" + p.stderr) if p.stderr.strip() else "")
    return p.returncode == 0, out[-200_000:]


def unregister(key: str):
    with _lock:
        _keys.pop(key, None)


# --------------------------------------------------------------------------- MCP tools (served to bin/brigade_mcp.py)

MAX_TEXT = 60_000


def _s(desc: str) -> dict:
    return {"type": "string", "description": desc}


def _i(desc: str) -> dict:
    return {"type": "integer", "description": desc}


def _b(desc: str) -> dict:
    return {"type": "boolean", "description": desc}


def _schema(props: dict, required: list[str] | None = None) -> dict:
    return {"type": "object", "properties": props, "required": required or [], "additionalProperties": False}


def _num(v) -> str:
    """'!123', '#12', 123 or an MR/PR URL -> '123'; branch names pass through."""
    s = str(v).strip()
    m = re.search(r"(?:merge_requests|pull)/(\d+)", s) or re.fullmatch(r"[!#]?(\d+)", s)
    return m.group(1) if m else s


# name -> (tool id, description, schema, argv builder)
CLI_MCP = {
    "gitlab_mr_view": ("gitlab", "Show a GitLab merge request: title, description, state, pipeline; optionally its comments.",
                       _schema({"mr": _s("MR number (!123), URL or source branch"), "comments": _b("Include comments")}, ["mr"]),
                       lambda a: ["mr", "view", _num(a["mr"])] + (["--comments"] if a.get("comments") else [])),
    "gitlab_mr_diff": ("gitlab", "Show the diff of a GitLab merge request.",
                       _schema({"mr": _s("MR number, URL or source branch")}, ["mr"]),
                       lambda a: ["mr", "diff", _num(a["mr"]), "--color", "never"]),
    "gitlab_mr_list": ("gitlab", "List merge requests of this repository's GitLab project.",
                       _schema({"state": {"type": "string", "enum": ["opened", "merged", "closed", "all"]},
                                "search": _s("Text to search in title/description"), "author": _s("Author username"),
                                "limit": _i("Max results (default 20)")}),
                       lambda a: ["mr", "list", "--per-page", str(min(int(a.get("limit") or 20), 100))]
                       + ({"merged": ["--merged"], "closed": ["--closed"], "all": ["--all"]}.get(a.get("state") or "", []))
                       + (["--search", a["search"]] if a.get("search") else []) + (["--author", a["author"]] if a.get("author") else [])),
    "gitlab_ci_list": ("gitlab", "List recent CI pipelines, optionally for one branch.",
                       _schema({"branch": _s("Branch name"), "limit": _i("Max results (default 10)")}),
                       lambda a: ["ci", "list", "--per-page", str(min(int(a.get("limit") or 10), 50))]
                       + (["--ref", a["branch"]] if a.get("branch") else [])),
    "gitlab_ci_status": ("gitlab", "Show the latest pipeline of a branch with each job and its status (job ids for gitlab_ci_job_log).",
                         _schema({"branch": _s("Branch name (default: current branch)")}),
                         lambda a: ["ci", "get"] + (["--branch", a["branch"]] if a.get("branch") else []) + ["--with-job-details"]),
    "gitlab_ci_job_log": ("gitlab", "Show the log of one CI job.",
                          _schema({"job_id": _s("Job id")}, ["job_id"]),
                          lambda a: ["ci", "trace", str(a["job_id"])]),
    "gitlab_issue_view": ("gitlab", "Show a GitLab issue, optionally with comments.",
                          _schema({"issue": _s("Issue number or URL"), "comments": _b("Include comments")}, ["issue"]),
                          lambda a: ["issue", "view", _num(a["issue"])] + (["--comments"] if a.get("comments") else [])),
    "gitlab_issue_list": ("gitlab", "List issues of this repository's GitLab project.",
                          _schema({"search": _s("Text to search"), "limit": _i("Max results (default 20)")}),
                          lambda a: ["issue", "list", "--per-page", str(min(int(a.get("limit") or 20), 100))]
                          + (["--search", a["search"]] if a.get("search") else [])),
    "gitlab_run": ("gitlab", "Run another read-only glab command, e.g. [\"mr\", \"view\", \"12\", \"-R\", \"group/project\"]. "
                             "Only view/list/diff/trace style commands are allowed.",
                   _schema({"args": {"type": "array", "items": {"type": "string"}, "description": "glab arguments"}}, ["args"]),
                   lambda a: [str(x) for x in a.get("args") or []]),
    "github_pr_view": ("github", "Show a GitHub pull request; optionally its comments.",
                       _schema({"pr": _s("PR number (#12), URL or branch"), "comments": _b("Include comments")}, ["pr"]),
                       lambda a: ["pr", "view", _num(a["pr"])] + (["--comments"] if a.get("comments") else [])),
    "github_pr_diff": ("github", "Show the diff of a GitHub pull request.",
                       _schema({"pr": _s("PR number, URL or branch")}, ["pr"]),
                       lambda a: ["pr", "diff", _num(a["pr"]), "--color", "never"]),
    "github_pr_list": ("github", "List pull requests of this repository.",
                       _schema({"state": {"type": "string", "enum": ["open", "closed", "merged", "all"]},
                                "search": _s("Search query"), "limit": _i("Max results (default 20)")}),
                       lambda a: ["pr", "list", "--limit", str(min(int(a.get("limit") or 20), 100))]
                       + (["--state", a["state"]] if a.get("state") else []) + (["--search", a["search"]] if a.get("search") else [])),
    "github_pr_checks": ("github", "Show CI checks of a pull request.",
                         _schema({"pr": _s("PR number, URL or branch")}, ["pr"]),
                         lambda a: ["pr", "checks", _num(a["pr"])]),
    "github_run_log": ("github", "Show a GitHub Actions run; with failed_only, the logs of its failed steps.",
                       _schema({"run_id": _s("Run id"), "failed_only": _b("Only logs of failed steps")}, ["run_id"]),
                       lambda a: ["run", "view", str(a["run_id"])] + (["--log-failed"] if a.get("failed_only") else [])),
    "github_issue_view": ("github", "Show a GitHub issue, optionally with comments.",
                          _schema({"issue": _s("Issue number or URL"), "comments": _b("Include comments")}, ["issue"]),
                          lambda a: ["issue", "view", _num(a["issue"])] + (["--comments"] if a.get("comments") else [])),
    "github_run": ("github", "Run another read-only gh command, e.g. [\"pr\", \"view\", \"12\", \"-R\", \"owner/repo\"].",
                   _schema({"args": {"type": "array", "items": {"type": "string"}, "description": "gh arguments"}}, ["args"]),
                   lambda a: [str(x) for x in a.get("args") or []]),
}


def _cap(text: str) -> str:
    if len(text) <= MAX_TEXT:
        return text
    return text[:MAX_TEXT] + f"\n\n[cut: {len(text) - MAX_TEXT} more characters. Ask for a narrower result.]"


def mcp_tools(grant: dict) -> list[dict]:
    tools = [{"name": n, "description": d, "inputSchema": s}
             for n, (tid, d, s, _) in CLI_MCP.items() if tid in grant["tools"]]
    if "jira" in grant["tools"]:
        for t in atlassian.list_tools():
            if not atlassian.is_read_tool(t["name"]):
                continue
            schema = json.loads(json.dumps(t.get("inputSchema") or {"type": "object", "properties": {}}))
            if "cloudId" in schema.get("required", []):
                schema["required"] = [r for r in schema["required"] if r != "cloudId"]
                schema.setdefault("properties", {}).setdefault("cloudId", {})["description"] = \
                    "Optional: Brigade fills in the site set for this task"
            tools.append({"name": t["name"], "description": (t.get("description") or "")[:1000], "inputSchema": schema})
    return tools


def mcp_call(grant: dict, name: str, args: dict) -> tuple[bool, str]:
    if name in CLI_MCP:
        tid, _, _, build = CLI_MCP[name]
        if tid not in grant["tools"]:
            return False, f"{tid} is not granted to you for this task."
        try:
            argv = build(args)
        except (KeyError, ValueError) as exc:
            return False, f"Bad arguments for {name}: {exc}"
        binary = CLI_TOOLS[tid]
        ok, why = _cli_allowed(tid, binary, argv)
        if not ok:
            return False, why
        ok, text = _run_cli(binary, argv, grant.get("cwd", ""))
        return ok, _cap(text)
    if "jira" not in grant["tools"]:
        return False, f"Unknown tool {name}, or Jira & Confluence is not granted to you."
    if not atlassian.is_read_tool(name):
        return False, f"{name} is not a read tool. Agents only read Atlassian; propose changes to the lead instead."
    if "cloudId" not in args and name not in ("atlassianUserInfo", "getAccessibleAtlassianResources"):
        args = {**args, "cloudId": atlassian.site_id(str(grant["tools"]["jira"].get("site") or ""))}
    ok, text = atlassian.call(name, args)
    return ok, _cap(text)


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
        if self.path == "/mcp/tools":
            try:
                return self._send(200, {"ok": True, "tools": mcp_tools(grant)})
            except Exception as exc:
                return self._send(502, {"ok": False, "text": str(exc), "tools": []})
        if self.path == "/mcp/call":
            try:
                ok, text = mcp_call(grant, str(req.get("name", "")), dict(req.get("arguments") or {}))
                return self._send(200, {"ok": ok, "text": text})
            except Exception as exc:
                return self._send(502, {"ok": False, "text": str(exc)})
        if self.path.startswith("/cli/"):
            tool_id = self.path.split("/", 2)[2]
            binary = CLI_TOOLS.get(tool_id)
            if not binary or tool_id not in grant["tools"]:
                return self._send(403, {"ok": False, "text": f"{tool_id} is not granted to you for this task."})
            args = [str(a) for a in req.get("args") or []]
            ok, why = _cli_allowed(tool_id, binary, args)
            if not ok:
                return self._send(403, {"ok": False, "text": why})
            ok, text = _run_cli(binary, args, grant.get("cwd", ""))
            return self._send(200, {"ok": ok, "text": text})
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
