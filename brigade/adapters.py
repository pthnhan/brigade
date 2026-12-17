"""Adapters: run one turn of an official coding-agent CLI in headless mode.

Each adapter builds the command line, then turns the CLI's JSON stream into
small normalized events:  {"kind": status|text|thinking|tool|tool_result|error|usage, "text": str}

We only ever launch the official CLIs (claude / codex / agy) as subprocesses.
Authentication stays inside each CLI; this program never touches tokens.
"""
from __future__ import annotations

import json
import os
import re
import shlex
import signal
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

ROOT = Path(__file__).resolve().parent.parent
ARG_PROMPT_LIMIT = 100_000  # chars; longer prompts go through a file
OWN_VENV = str(ROOT / ".venv")


def repo_python_env(repo: str | Path | None) -> str | None:
    """The repo's own virtualenv. With several, prefer the one its Makefile / README / .envrc mentions."""
    if not repo or not Path(repo).is_dir():
        return None
    venvs = [d for d in sorted(Path(repo).iterdir())
             if d.is_dir() and (d / "bin" / "python").exists() and (d / "pyvenv.cfg").exists()]
    if not venvs:
        return None
    hints = ""
    for f in ("Makefile", ".envrc", "README.md", "CLAUDE.md"):
        try:
            hints += (Path(repo) / f).read_text(encoding="utf-8", errors="ignore")
        except OSError:
            pass
    mentioned = [d for d in venvs if re.search(rf"(?<![\w-]){re.escape(d.name)}(?![\w-])", hints)]
    if mentioned:
        return str(mentioned[0])
    by_name = {d.name: d for d in venvs}
    return str(by_name.get(".venv") or by_name.get("venv") or venvs[0])


def clean_env(repo: str | Path | None = None, venv: str | None = None) -> dict:
    """Environment for agents, git hooks and checks: the user's own environment, never ours.

    `uv run` puts Brigade's venv first on PATH; a repo hook running `python` would then use
    our interpreter (missing the repo's packages). Strip it, and activate the repo's venv if it has one.
    """
    env = dict(os.environ)
    for k in ("VIRTUAL_ENV", "VIRTUAL_ENV_PROMPT", "PYTHONHOME", "PYTHONPATH", "UV_RUN_RECURSION_DEPTH"):
        env.pop(k, None)
    # Never let an API key in the shell switch a CLI from your subscription to pay-per-use API billing.
    for k in ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_USE_BEDROCK", "CLAUDE_CODE_USE_VERTEX",
              "OPENAI_API_KEY", "CODEX_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY"):
        env.pop(k, None)
    parts = [p for p in env.get("PATH", "").split(os.pathsep) if p and not p.startswith(OWN_VENV)]
    if venv:
        venv = str(Path(venv).expanduser() if Path(venv).expanduser().is_absolute() else Path(repo or ".") / venv)
        if not (Path(venv) / "bin" / "python").exists():
            venv = None
    venv = venv or repo_python_env(repo)
    if venv:
        parts.insert(0, str(Path(venv) / "bin"))
        env["VIRTUAL_ENV"] = venv
    env["PATH"] = os.pathsep.join(parts)
    return env


def _resolve_settings(arg: str) -> str:
    """A settings file that mentions {root} (e.g. a socket path) is passed as a copy with the real path."""
    p = Path(arg)
    if arg.endswith(".json") and p.is_file():
        text = p.read_text(encoding="utf-8")
        if "{root}" in text:
            out = ROOT / "config" / ".resolved" / p.name
            out.parent.mkdir(exist_ok=True)
            resolved = text.replace("{root}", str(ROOT))
            if not out.exists() or out.read_text(encoding="utf-8") != resolved:
                out.write_text(resolved, encoding="utf-8")
            return str(out)
    return arg


@dataclass
class AgentResult:
    ok: bool = False
    text: str = ""
    session_id: str | None = None
    error: str | None = None
    usage: dict = field(default_factory=dict)
    cost_usd: float | None = None
    exit_code: int | None = None
    empty_answer: bool = False   # the agent ran but ended without a final message (worth one nudge)
    denied: list = field(default_factory=list)


def _short(value, n: int = 300) -> str:
    s = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    s = s.replace("\n", " ⏎ ")
    return s if len(s) <= n else s[: n - 1] + "…"


# --------------------------------------------------------------------------- base


class Adapter:
    name = "base"
    prompt_via_stdin = False

    def __init__(self, cfg: dict, effort: str = ""):
        self.cfg = cfg
        self.effort = effort
        self.result = AgentResult()

    def command(self) -> list[str]:
        return shlex.split(self.cfg.get("command", self.name))

    override_args: list[str] | None = None

    def role_args(self, role: str) -> list[str]:
        args = self.override_args if self.override_args is not None else \
            ((self.cfg.get("role_args") or {}).get(role, []) or [])
        return [_resolve_settings(str(a).replace("{root}", str(ROOT))) for a in args]

    def build(self, prompt_arg: str, model: str, session_id: str | None, role: str) -> list[str]:
        raise NotImplementedError

    def effort_args(self, effort: str) -> list[str]:
        if not effort:
            return []
        if self.cfg.get("effort_style") == "codex_config":
            return ["-c", f"model_reasoning_effort={effort}"]
        return ["--effort", effort]

    def parse(self, obj: dict) -> list[dict]:
        raise NotImplementedError

    def finish(self, exit_code: int, stderr_tail: str) -> AgentResult:
        r = self.result
        r.exit_code = exit_code
        if r.error is None and exit_code != 0:
            r.error = f"exit code {exit_code}. {stderr_tail[-1500:]}".strip()
        if r.error is None and not r.text:
            r.error = "agent returned no final message. " + stderr_tail[-1500:]
            r.empty_answer = exit_code == 0 and bool(r.session_id)
        r.ok = r.error is None
        return r


# --------------------------------------------------------------------------- claude


class ClaudeAdapter(Adapter):
    """claude -p --output-format stream-json --verbose  (prompt on stdin)."""

    name = "claude"
    prompt_via_stdin = True

    def build(self, prompt_arg, model, session_id, role):
        argv = self.command() + ["-p", "--output-format", "stream-json", "--verbose"]
        if model:
            argv += ["--model", model]
        if session_id:
            argv += ["--resume", session_id]
        return argv + self.effort_args(self.effort) + self.role_args(role)

    def parse(self, obj):
        ev: list[dict] = []
        t = obj.get("type")
        if obj.get("session_id"):
            self.result.session_id = obj["session_id"]
        if t == "system":
            sub = obj.get("subtype")
            if sub == "init":
                ev.append({"kind": "status", "text": f"session {obj.get('session_id','?')[:8]} · model {obj.get('model','?')}"})
            elif sub == "api_retry":
                ev.append({"kind": "status", "text": f"API retry {obj.get('attempt')}/{obj.get('max_retries')}: {obj.get('error')}"})
            elif sub == "permission_denied":
                ev.append({"kind": "error", "text": "permission denied: " + _short(obj)})
        elif t == "assistant":
            for block in (obj.get("message") or {}).get("content") or []:
                bt = block.get("type")
                if bt == "text" and block.get("text", "").strip():
                    ev.append({"kind": "text", "text": block["text"]})
                elif bt == "thinking" and block.get("thinking"):
                    ev.append({"kind": "thinking", "text": _short(block["thinking"], 600)})
                elif bt == "tool_use":
                    ev.append({"kind": "tool", "text": f"{block.get('name')}: {_short(block.get('input', {}), 400)}"})
        elif t == "user":
            for block in (obj.get("message") or {}).get("content") or []:
                if isinstance(block, dict) and block.get("type") == "tool_result":
                    content = block.get("content")
                    if isinstance(content, list):
                        content = " ".join(c.get("text", "") for c in content if isinstance(c, dict))
                    ev.append({"kind": "tool_result", "text": _short(content or "", 400)})
        elif t == "result":
            self.result.text = obj.get("result") or self.result.text
            self.result.cost_usd = obj.get("total_cost_usd")
            self.result.usage = obj.get("usage") or {}
            if obj.get("is_error"):
                self.result.error = obj.get("result") or obj.get("subtype") or "claude reported an error"
            cost = f" · ~${self.result.cost_usd:.3f}" if isinstance(self.result.cost_usd, (int, float)) else ""
            ev.append({"kind": "usage", "text": f"done in {obj.get('num_turns','?')} turns{cost}"})
        return ev


class FakeAdapter(ClaudeAdapter):
    """Simulated agent (bin/fake_agent.py) speaking Claude's stream-json. For demos and tests."""

    name = "fake"

    def command(self):
        return [sys.executable, str(ROOT / "bin" / "fake_agent.py")]

    def build(self, prompt_arg, model, session_id, role):
        argv = self.command() + ["--role", role] + (["--effort", self.effort] if self.effort else [])
        if model:
            argv += ["--model", model]
        if session_id:
            argv += ["--resume", session_id]
        return argv


# --------------------------------------------------------------------------- codex


class CodexAdapter(Adapter):
    """codex exec --json [resume <id>] "<prompt>"."""

    name = "codex"

    def build(self, prompt_arg, model, session_id, role):
        argv = self.command() + ["exec", "--json", "--skip-git-repo-check"]
        if model:
            argv += ["-m", model]
        argv += self.effort_args(self.effort) + self.role_args(role)
        if session_id:
            argv += ["resume", session_id]
        return argv + [prompt_arg]

    def parse(self, obj):
        ev: list[dict] = []
        t = obj.get("type", "")
        if t == "thread.started":
            self.result.session_id = obj.get("thread_id")
            ev.append({"kind": "status", "text": f"thread {str(obj.get('thread_id'))[:8]}"})
        elif t.startswith("item."):
            item = obj.get("item") or {}
            it = item.get("type")
            done = t == "item.completed"
            if it == "agent_message" and done:
                self.result.text = item.get("text", "")
                ev.append({"kind": "text", "text": item.get("text", "")})
            elif it == "reasoning" and done and item.get("text"):
                ev.append({"kind": "thinking", "text": _short(item["text"], 600)})
            elif it == "command_execution":
                if t == "item.started":
                    ev.append({"kind": "tool", "text": f"$ {item.get('command')}"})
                elif done:
                    out = item.get("aggregated_output") or ""
                    ev.append({"kind": "tool_result", "text": f"exit {item.get('exit_code')} · {_short(out[-600:], 400)}"})
            elif it == "file_change" and done:
                paths = [f"{c.get('kind','')} {c.get('path','')}" for c in item.get("changes") or []]
                ev.append({"kind": "tool", "text": "edit: " + ", ".join(paths)})
            elif it in ("mcp_tool_call", "web_search") and t == "item.started":
                ev.append({"kind": "tool", "text": f"{it}: {_short(item, 300)}"})
            elif it == "todo_list" and done:
                ev.append({"kind": "status", "text": "plan: " + _short(item.get("items"), 300)})
            elif it == "error":
                ev.append({"kind": "error", "text": _short(item.get("message", item), 500)})
        elif t == "turn.completed":
            self.result.usage = obj.get("usage") or {}
            u = self.result.usage
            ev.append({"kind": "usage", "text": f"tokens in {u.get('input_tokens','?')} / out {u.get('output_tokens','?')}"})
        elif t in ("turn.failed", "error"):
            msg = obj.get("message") or (obj.get("error") or {}).get("message") or _short(obj)
            self.result.error = msg
            ev.append({"kind": "error", "text": msg})
        return ev


# --------------------------------------------------------------------------- antigravity


class AgyAdapter(Adapter):
    """agy -p "<prompt>" --output-format stream-json [--conversation <id>]."""

    name = "agy"

    def __init__(self, cfg, effort=""):
        super().__init__(cfg, effort)
        self._buf: dict = {}
        self._announced: set = set()

    def build(self, prompt_arg, model, session_id, role):
        argv = self.command() + ["-p", prompt_arg, "--output-format", "stream-json"]
        if model:
            argv += ["--model", model]
        if session_id:
            argv += ["--conversation", session_id]
        return argv + self.effort_args(self.effort) + self.role_args(role)

    @staticmethod
    def _payload(obj, name):
        p = obj.get(name)
        if isinstance(p, dict):
            return p
        p = obj.get("payload")
        return p if isinstance(p, dict) else obj

    def _flush(self, idx) -> list[dict]:
        text = self._buf.pop(idx, "")
        return [{"kind": "text", "text": text}] if text.strip() else []

    def parse(self, obj):
        ev: list[dict] = []
        name = obj.get("event")
        if name == "init":
            p = self._payload(obj, "init")
            ev.append({"kind": "status", "text": f"agy init · model {p.get('model','default')} · mode {p.get('permission_mode','?')}"})
        elif name == "step_update":
            p = self._payload(obj, "step_update")
            if p.get("conversation_id"):
                self.result.session_id = p["conversation_id"]
            idx, stype, state = p.get("step_index"), p.get("step_type"), p.get("state")
            if stype == "agent_response":
                if p.get("text_delta"):
                    self._buf[idx] = self._buf.get(idx, "") + p["text_delta"]
                if state == "DONE":
                    ev += self._flush(idx)
            elif stype == "tool":
                if idx not in self._announced:
                    self._announced.add(idx)
                    ev.append({"kind": "tool", "text": f"{p.get('tool_name')}: {_short(p.get('tool_info') or '', 300)}"})
                elif state == "DONE":
                    ev.append({"kind": "tool_result", "text": f"{p.get('tool_name')} done"})
        elif name == "result":
            for idx in list(self._buf):
                ev += self._flush(idx)
            p = self._payload(obj, "result")
            if p.get("conversation_id"):
                self.result.session_id = p["conversation_id"]
            self.result.text = p.get("response") or self.result.text
            self.result.usage = p.get("usage") or {}
            self.result.denied = [d.get("display_name") or d.get("action") or "?" for d in p.get("denied_actions") or []
                                  if isinstance(d, dict)]
            if self.result.denied:
                ev.append({"kind": "error", "text": "agy blocked these actions (headless agy cannot ask for approval): "
                                                    + ", ".join(self.result.denied)})
            status = str(p.get("status", "")).upper()
            if p.get("error") or status in ("ERROR", "FAILED"):
                self.result.error = _short(p.get("error") or status, 1500)
            ev.append({"kind": "usage", "text": f"status {status or '?'} · {p.get('num_turns','?')} turns"})
        return ev

    def finish(self, exit_code, stderr_tail):
        r = self.result
        if not r.text and r.error is None and exit_code == 0:
            if r.denied:
                r.error = ("agy stopped without an answer after it was blocked from: " + ", ".join(r.denied)
                           + ". Headless agy cannot ask for approval.")
            elif r.session_id:
                r.error = "agy finished without a final message."
            else:
                r.error = ("agy returned no output. Older agy versions drop stdout when not on a TTY; "
                           "update agy (`agy update`) and check ~/.gemini/antigravity-cli/cli.log.")
            r.empty_answer = bool(r.session_id)
            r.exit_code = exit_code
            r.ok = False
            return r
        return super().finish(exit_code, stderr_tail)


ADAPTERS = {"claude": ClaudeAdapter, "codex": CodexAdapter, "agy": AgyAdapter, "fake": FakeAdapter}


# --------------------------------------------------------------------------- runner


class ProcessHandle:
    """Lets the engine cancel a running agent."""

    def __init__(self):
        self.proc: subprocess.Popen | None = None
        self.cancelled = False

    def kill(self):
        self.cancelled = True
        p = self.proc
        if p and p.poll() is None:
            try:
                os.killpg(p.pid, signal.SIGINT)
                time.sleep(3)
                if p.poll() is None:
                    os.killpg(p.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


def run_agent(
    *,
    provider: str,
    provider_cfg: dict,
    prompt: str,
    model: str,
    session_id: str | None,
    role: str,
    cwd: Path,
    on_event: Callable[[dict], None],
    raw_log: Path,
    prompt_file: Path,
    timeout_s: int,
    handle: ProcessHandle | None = None,
    effort: str = "",
    extra_env: dict | None = None,
    role_args_override: list[str] | None = None,
    base_env: dict | None = None,
) -> AgentResult:
    adapter = ADAPTERS[provider](provider_cfg, effort)
    adapter.override_args = role_args_override
    prompt_file.parent.mkdir(parents=True, exist_ok=True)
    prompt_file.write_text(prompt, encoding="utf-8")

    if adapter.prompt_via_stdin or len(prompt) <= ARG_PROMPT_LIMIT:
        prompt_arg = prompt
    else:
        prompt_arg = (
            f"Your full instructions are in the file {prompt_file} . "
            "Read that whole file first, then follow it exactly."
        )
    argv = adapter.build(prompt_arg, model, session_id, role)
    shown = " ".join("<prompt>" if len(a) >= 80 else
                     (a.split("=")[0] + "=***" if ".env." in a else shlex.quote(a)) for a in argv)
    on_event({"kind": "status", "text": f"$ {shown}"})

    env = dict(base_env) if base_env is not None else clean_env()
    env.setdefault("NO_COLOR", "1")
    # Claude Code's auto memory is shared by every worktree of a repo: one member's notes (and your own
    # interactive sessions' notes) would leak into the others. Each agent starts clean.
    env["CLAUDE_CODE_DISABLE_AUTO_MEMORY"] = "1"
    for k, v in (extra_env or {}).items():
        if v is None:
            env.pop(k, None)
        else:
            env[k] = v
    try:
        proc = subprocess.Popen(
            argv,
            cwd=str(cwd),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
            start_new_session=True,
            env=env,
        )
    except FileNotFoundError:
        r = AgentResult(error=f"command not found: {argv[0]} (is the {provider} CLI installed and on PATH?)")
        on_event({"kind": "error", "text": r.error})
        return r
    if handle:
        handle.proc = proc

    def feed_stdin():
        try:
            if adapter.prompt_via_stdin:
                proc.stdin.write(prompt)
            proc.stdin.close()
        except (BrokenPipeError, OSError):
            pass

    stderr_lines: list[str] = []

    def read_stderr():
        for line in proc.stderr:
            stderr_lines.append(line)
            if len(stderr_lines) > 200:
                del stderr_lines[:100]

    threading.Thread(target=feed_stdin, daemon=True).start()
    threading.Thread(target=read_stderr, daemon=True).start()

    timed_out = threading.Event()

    def killer():
        deadline = time.time() + timeout_s
        while proc.poll() is None:
            if time.time() > deadline:
                timed_out.set()
                if handle:
                    handle.kill()
                else:
                    _kill(proc)
                return
            time.sleep(1)

    threading.Thread(target=killer, daemon=True).start()

    raw_log.parent.mkdir(parents=True, exist_ok=True)
    with raw_log.open("a", encoding="utf-8") as raw:
        for line in proc.stdout:
            raw.write(line)
            raw.flush()
            s = line.strip()
            if not s:
                continue
            try:
                obj = json.loads(s)
            except json.JSONDecodeError:
                on_event({"kind": "status", "text": _short(s, 500)})
                continue
            if not isinstance(obj, dict):
                continue
            try:
                for e in adapter.parse(obj):
                    on_event(e)
            except Exception as exc:  # never let a parser bug kill the run
                on_event({"kind": "error", "text": f"parser error: {exc}"})
    code = proc.wait()
    time.sleep(0.1)
    result = adapter.finish(code, "".join(stderr_lines))
    if timed_out.is_set():
        result.ok, result.error = False, f"timed out after {timeout_s // 60} min"
    if handle and handle.cancelled and not timed_out.is_set():
        result.ok, result.error = False, "cancelled"
    if result.error:
        on_event({"kind": "error", "text": result.error})
    return result


def _kill(proc: subprocess.Popen):
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
