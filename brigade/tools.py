"""Tools that can be granted to agents per task: catalog, credential checks, per-member injection."""
from __future__ import annotations

import json
import os
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

import yaml

from .adapters import ROOT, clean_env

TOOLS_FILE = ROOT / "config" / "tools.yaml"
EMPTY_AWS = ROOT / "config" / ".empty-aws-config"
EXPIRED_RE = re.compile(
    r"ExpiredToken|Token has expired|token is expired|SSO session.{0,40}expired|session has expired|"
    r"UnrecognizedClientException|InvalidClientTokenId|Error loading SSO Token|refresh failed",
    re.I,
)


class CredentialError(Exception):
    """A granted tool's credential is missing or expired; the run must wait for the human."""

    def __init__(self, message: str, tools: list[str]):
        super().__init__(message)
        self.tools = tools


# --------------------------------------------------------------------------- catalog


def catalog() -> dict:
    if not TOOLS_FILE.exists():
        return {}
    tools = (yaml.safe_load(TOOLS_FILE.read_text(encoding="utf-8")) or {}).get("tools") or {}
    for k, t in tools.items():
        t["id"] = k
    return tools


# --------------------------------------------------------------------------- your defaults (.env + detection)

ENV_FILE = ROOT / ".env"
SECRET_RE = re.compile(r"token|secret|password|passwd|api_?key|private", re.I)
_detect_cache: dict = {}


def env_key(tool_id: str, param: str) -> str:
    return "BRIGADE_" + re.sub(r"\W", "_", f"{tool_id}_{param}").upper()


def read_env_file() -> dict:
    """BRIGADE_* keys from Brigade's own .env (never the repo's). Nothing here reaches the agents' env."""
    out = {}
    if not ENV_FILE.exists():
        return out
    for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
        m = re.match(r"\s*(?:export\s+)?(BRIGADE_[A-Z0-9_]+)\s*=\s*(.*)$", line)
        if not m:
            continue
        v = m.group(2).strip()
        q = re.match(r"""(["'])(.*?)\1""", v)
        v = q.group(2) if q else re.sub(r"\s+#.*$", "", v)
        out[m.group(1)] = v
    return out


def _detect(kind: str) -> str:
    """Values Brigade can find on this Mac by itself. Cached for 5 minutes."""
    hit = _detect_cache.get(kind)
    if hit and time.time() - hit[0] < 300:
        return hit[1]

    def run(argv):
        try:
            p = subprocess.run(argv, capture_output=True, text=True, timeout=10, stdin=subprocess.DEVNULL)
            return p.stdout.strip() if p.returncode == 0 else ""
        except (OSError, subprocess.TimeoutExpired):
            return ""

    val = ""
    if kind == "aws_profile":
        val = os.environ.get("AWS_PROFILE") or os.environ.get("AWS_DEFAULT_PROFILE") or ""
    elif kind == "aws_region":
        val = (os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
               or run(["aws", "configure", "get", "region", "--profile", _detect("aws_profile") or "default"]))
    elif kind == "git_email":
        val = run(["git", "config", "--global", "user.email"])
    elif kind == "glab_host":
        val = run(["glab", "config", "get", "host"])
    elif kind == "gh_host":
        val = os.environ.get("GH_HOST", "")
    _detect_cache[kind] = (time.time(), val)
    return val


def resolved_defaults(tool: dict) -> dict:
    """{param: {value, source}} — source: env (shell), .env, detected, or tools.yaml.

    A param falls back to the same param of the tools in `env_fallback` (Athena reuses your AWS profile/region).
    """
    tid = tool.get("id", "")
    file_env = read_env_file()
    out = {}
    for k, spec in (tool.get("params") or {}).items():
        spec = spec or {}
        val, src, used = spec.get("default", ""), "tools.yaml", ""
        if spec.get("detect"):
            d = _detect(spec["detect"])
            if d:
                val, src = d, "detected"
        for owner in [tid] + list(tool.get("env_fallback") or []):
            key = env_key(owner, k)
            if key in os.environ:
                val, src, used = os.environ[key], "env", key
                break
            if key in file_env:
                val, src, used = file_env[key], ".env", key
                break
        out[k] = {"value": val, "source": src, "key": used}
    return out


def save_defaults(tool_id: str, params: dict) -> list[str]:
    """Write BRIGADE_<TOOL>_<PARAM> lines into Brigade's .env, keeping everything else in the file."""
    tool = catalog()[tool_id]
    current = resolved_defaults(tool)
    keys = {}
    for k in (tool.get("params") or {}):
        if k not in params:
            continue
        own = env_key(tool_id, k)
        if str(params[k]).strip() == str(current[k]["value"]).strip() and current[k]["key"] != own:
            continue   # already the default (from tools.yaml, detection or another tool): nothing to pin
        if SECRET_RE.search(k):
            raise ValueError(f"{k} looks like a secret; secrets stay in the Keychain, not in .env")
        v = str(params[k]).strip()
        if "\n" in v:
            raise ValueError(f"{k}: one line only")
        keys[env_key(tool_id, k)] = v
    lines = ENV_FILE.read_text(encoding="utf-8").splitlines() if ENV_FILE.exists() else [
        "# Brigade defaults (not secrets). Format: BRIGADE_<TOOL>_<PARAM>=value", ""]
    done = set()
    for i, line in enumerate(lines):
        m = re.match(r"\s*(?:export\s+)?(BRIGADE_[A-Z0-9_]+)\s*=", line)
        if m and m.group(1) in keys:
            lines[i] = f"{m.group(1)}={_q(keys[m.group(1)])}"
            done.add(m.group(1))
    lines += [f"{k}={_q(v)}" for k, v in keys.items() if k not in done]
    ENV_FILE.write_text("\n".join(lines).rstrip("\n") + "\n", encoding="utf-8")
    try:
        ENV_FILE.chmod(0o600)
    except OSError:
        pass
    return sorted(keys)


def _q(v: str) -> str:
    return f'"{v}"' if re.search(r"[\s#'\"]", v) or v == "" else v


def fill(value, params: dict):
    """Replace {param} placeholders in strings / lists / dicts."""
    if isinstance(value, str):
        def sub(m):
            k = m.group(1)
            if k == "brigade":
                return str(ROOT)
            return str(params.get(k, m.group(0)))
        return re.sub(r"\{(\w+)\}", sub, value)
    if isinstance(value, list):
        return [fill(v, params) for v in value]
    if isinstance(value, dict):
        return {k: fill(v, params) for k, v in value.items()}
    return value


def params_with_defaults(tool: dict, params: dict | None) -> dict:
    out = {k: d["value"] for k, d in resolved_defaults(tool).items()}
    out.update({k: v for k, v in (params or {}).items() if v not in (None,)})
    return out


def truthy(v) -> bool:
    return v is True or str(v).strip().lower() in ("yes", "true", "1", "on")


def default_roles(tool: dict) -> list[str]:
    return [r for r in tool.get("default_roles") or ROLES if r in ROLES]


ROLES = ("lead", "researcher", "dev", "tester", "reviewer")


def always_denied() -> list[str]:
    """Write commands of every catalog tool, denied to Claude members whether or not the tool is granted.
    External writes only happen through actions the human approves."""
    out = ["security *"]
    for t in catalog().values():
        out += [d for d in t.get("deny") or [] if d not in out]
    return out


def normalize_grants(grants: list[dict] | None) -> list[dict]:
    cat = catalog()
    out = []
    for g in grants or []:
        tid = g.get("id")
        if tid not in cat:
            raise ValueError(f"unknown tool {tid!r}")
        roles = [r for r in (g.get("roles") if g.get("roles") is not None else default_roles(cat[tid])) if r in ROLES]
        if not roles:
            continue
        out.append({"id": tid, "roles": roles, "params": params_with_defaults(cat[tid], g.get("params"))})
    return out


# --------------------------------------------------------------------------- aws credentials


def _empty_aws_file() -> str:
    if not EMPTY_AWS.exists():
        EMPTY_AWS.write_text("# intentionally empty: agents get explicit credentials only\n")
    return str(EMPTY_AWS)


def aws_credentials(params: dict) -> dict:
    """Resolve temporary credentials for a profile. Returns {ok, env, expires_at, minutes_left, error}."""
    profile = params.get("profile") or "default"
    try:
        p = subprocess.run(["aws", "configure", "export-credentials", "--profile", profile, "--format", "process"],
                           capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL, env=clean_env())
    except FileNotFoundError:
        return {"ok": False, "error": "aws CLI is not installed (AWS CLI v2 required).", "login_needed": False}
    except subprocess.TimeoutExpired:
        return {"ok": False, "error": "aws configure export-credentials timed out.", "login_needed": True}
    if p.returncode != 0:
        msg = (p.stderr or p.stdout).strip()
        return {"ok": False, "error": msg[-600:] or f"could not get credentials for profile {profile}",
                "login_needed": True}
    data = json.loads(p.stdout)
    env = {
        "AWS_ACCESS_KEY_ID": data["AccessKeyId"],
        "AWS_SECRET_ACCESS_KEY": data["SecretAccessKey"],
        "AWS_REGION": params.get("region") or "",
        "AWS_DEFAULT_REGION": params.get("region") or "",
        "AWS_CONFIG_FILE": _empty_aws_file(),
        "AWS_SHARED_CREDENTIALS_FILE": _empty_aws_file(),
        "AWS_PROFILE": None, "AWS_DEFAULT_PROFILE": None,
    }
    if data.get("SessionToken"):
        env["AWS_SESSION_TOKEN"] = data["SessionToken"]
    exp = data.get("Expiration")
    minutes = None
    if exp:
        dt = datetime.fromisoformat(exp.replace("Z", "+00:00"))
        minutes = int((dt - datetime.now(timezone.utc)).total_seconds() // 60)
    env = {k: v for k, v in env.items() if v != ""}
    return {"ok": True, "env": env, "expires_at": exp, "minutes_left": minutes}


def credentials(tool: dict, params: dict) -> dict | None:
    kind = tool.get("kind")
    if kind == "aws":
        return aws_credentials(params)
    if kind == "atlassian_mcp":
        from . import atlassian
        st = atlassian.status()
        if not st["connected"]:
            return {"ok": False, "error": st["detail"], "login_needed": True}
        site = str(params.get("site") or "").strip().removeprefix("https://").strip("/")
        hosts = [(x.get("url") or "").removeprefix("https://").strip("/") for x in st["sites"]]
        if site and hosts and site not in hosts:
            return {"ok": False, "error": f"Your sign-in cannot see {site}; it sees {', '.join(hosts)}", "login_needed": False}
        return {"ok": True, "env": {}, "detail": st["detail"]}
    return None


def _run_env(env_updates: dict) -> dict:
    env = clean_env()
    for k, v in env_updates.items():
        if v is None:
            env.pop(k, None)
        else:
            env[k] = v
    return env


def _athena_select1(params: dict, env: dict) -> tuple[bool, str]:
    if not params.get("workgroup"):
        return False, "no workgroup selected"
    argv = ["aws", "athena", "start-query-execution", "--query-string", "SELECT 1",
            "--work-group", params.get("workgroup") or "primary", "--output", "json"]
    if params.get("output_location"):
        argv += ["--result-configuration", f"OutputLocation={params['output_location']}"]
    p = subprocess.run(argv, capture_output=True, text=True, timeout=60, env=env)
    if p.returncode != 0:
        return False, (p.stderr or p.stdout).strip()[-500:]
    qid = json.loads(p.stdout)["QueryExecutionId"]
    for _ in range(30):
        time.sleep(1)
        q = subprocess.run(["aws", "athena", "get-query-execution", "--query-execution-id", qid, "--output", "json"],
                           capture_output=True, text=True, timeout=30, env=env)
        if q.returncode != 0:
            return False, (q.stderr or q.stdout).strip()[-500:]
        st = json.loads(q.stdout)["QueryExecution"]["Status"]
        if st["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            return st["State"] == "SUCCEEDED", f"SELECT 1 → {st['State']} {st.get('StateChangeReason', '')}".strip()
    return False, "SELECT 1 did not finish within 30 seconds"


# --------------------------------------------------------------------------- choices for params


def _athena_workgroups(params: dict, _repos: list[str]) -> list[dict]:
    cred = aws_credentials(params)
    if not cred["ok"]:
        raise RuntimeError("Credentials: " + cred["error"])
    env = _run_env(cred["env"])
    p = subprocess.run(["aws", "athena", "list-work-groups", "--output", "json"], capture_output=True, text=True,
                       timeout=60, env=env)
    if p.returncode != 0:
        raise RuntimeError((p.stderr or p.stdout).strip()[-500:])
    out = []
    for wg in json.loads(p.stdout).get("WorkGroups", []):
        name, state = wg.get("Name"), wg.get("State", "?")
        loc = ""
        if state == "ENABLED" and len(out) < 25:
            q = subprocess.run(["aws", "athena", "get-work-group", "--work-group", name, "--output", "json"],
                               capture_output=True, text=True, timeout=30, env=env)
            if q.returncode == 0:
                cfg = (json.loads(q.stdout).get("WorkGroup") or {}).get("Configuration") or {}
                loc = (cfg.get("ResultConfiguration") or {}).get("OutputLocation", "")
        extra = "" if state != "ENABLED" else (f" · {loc}" if loc else " · (no output location: set S3 output)")
        out.append({"value": name, "label": f"{name} · {state}{extra}",
                    "ok": state == "ENABLED", "note": wg.get("Description", "")})
    out.sort(key=lambda x: (not x["ok"], x["value"]))
    return out


def _python_interpreters(_params: dict, repos: list[str]) -> list[dict]:
    cands: list[str] = []
    env = clean_env()
    for name in ("python3", "python"):
        p = subprocess.run(["which", "-a", name], capture_output=True, text=True, env=env)
        cands += [x for x in p.stdout.split() if x]
    home = Path.home()
    cands += [str(x) for x in sorted(home.glob(".pyenv/versions/*/bin/python"))]
    cands += ["/opt/homebrew/bin/python3", "/usr/local/bin/python3", "/usr/bin/python3"]
    for repo in repos:
        for d in sorted(Path(repo).iterdir()) if Path(repo).is_dir() else []:
            if (d / "bin" / "python").exists() and (d / "pyvenv.cfg").exists():
                cands.append(str(d / "bin" / "python"))
    out, seen = [], set()
    for c in cands:
        if c in seen or not Path(c).exists():
            continue
        seen.add(c)
        try:
            v = subprocess.run([c, "-c", "import sys;print(sys.version.split()[0])"], capture_output=True,
                               text=True, timeout=5).stdout.strip()
        except (OSError, subprocess.TimeoutExpired):
            continue
        venv = next((r for r in repos if c.startswith(r.rstrip("/") + "/")), None)
        out.append({"value": c, "label": f"{c} · Python {v}" + (f" · venv of {Path(venv).name}" if venv else ""),
                    "ok": True})
    return out


CHOICES = {"athena_workgroups": _athena_workgroups, "python_interpreters": _python_interpreters}


def param_choices(tool_id: str, param: str, params: dict | None, repos: list[str]) -> list[dict]:
    tool = catalog()[tool_id]
    spec = (tool.get("params") or {}).get(param) or {}
    fn = CHOICES.get(spec.get("choices", ""))
    if not fn:
        return []
    return fn(params_with_defaults(tool, params), repos)


# --------------------------------------------------------------------------- checks


def check_tool(tool_id: str, params: dict | None = None) -> dict:
    """Orchestrator-side check (no model call). Returns {id, ok, detail, expires_at, minutes_left, login}."""
    tool = catalog()[tool_id]
    params = params_with_defaults(tool, params)
    missing = [k for k, spec in (tool.get("params") or {}).items()
               if spec and spec.get("choices") and not str(params.get(k, "")).strip()]
    res = {"id": tool_id, "label": tool.get("label", tool_id), "ok": False, "detail": "", "expires_at": None,
           "minutes_left": None, "login": fill(tool.get("login", ""), params), "checked_at": time.strftime("%H:%M:%S")}
    if missing:
        res["detail"] = "Missing: " + ", ".join(missing) + " (click Load options)"
        return res
    env_updates: dict = {}
    if tool.get("login_hint"):
        res["login_hint"] = fill(tool["login_hint"], params)
    if tool.get("kind") == "atlassian_mcp":
        from . import atlassian
        atlassian._status_cache.clear()
    cred = credentials(tool, params)
    if cred is not None:
        if not cred["ok"]:
            res["detail"] = "Credentials: " + cred["error"]
            res["login_needed"] = cred.get("login_needed", False)
            return res
        env_updates = cred["env"]
        res["expires_at"], res["minutes_left"] = cred.get("expires_at"), cred.get("minutes_left")
    details = [cred["detail"]] if cred and cred.get("detail") else []
    for argv in tool.get("check") or []:
        argv = fill(argv, params)
        try:
            p = subprocess.run(argv, capture_output=True, text=True, timeout=60, env=_run_env(env_updates),
                               stdin=subprocess.DEVNULL)
        except FileNotFoundError:
            res["detail"] = f"command not found: {argv[0]}"
            return res
        except subprocess.TimeoutExpired:
            res["detail"] = f"{' '.join(argv)} timed out"
            return res
        out = (p.stdout or p.stderr).strip()
        out = "\n".join(l for l in out.splitlines() if "token" not in l.lower() or "✓" in l)  # never echo tokens
        if p.returncode != 0:
            res["detail"] = f"{' '.join(argv[:4])}… failed: {out[-500:]}"
            res["login_needed"] = bool(EXPIRED_RE.search(out))
            return res
        details.append(_summarize(out))
    if tool.get("athena_test_query") and truthy(params.get("test_query", "yes")):
        ok, msg = _athena_select1(params, _run_env(env_updates))
        details.append(msg)
        if not ok:
            res["detail"] = " · ".join(details)
            return res
    res["ok"] = True
    res["detail"] = " · ".join(d for d in details if d)[:600] or "OK"
    return res


def _summarize(out: str) -> str:
    m = re.search(r"Logged in to (\S+) (?:as|account) (\S+)", out)   # glab / gh auth status
    if m:
        return f"Signed in to {m.group(1)} as {m.group(2)}"
    try:
        data = json.loads(out)
        if "Arn" in data:
            return f"{data.get('Account')} · {data.get('Arn')}"
        if "WorkGroup" in data:
            wg = data["WorkGroup"]
            loc = ((wg.get("Configuration") or {}).get("ResultConfiguration") or {}).get("OutputLocation", "")
            return f"workgroup {wg.get('Name')} ({wg.get('State')}) {loc}".strip()
    except (json.JSONDecodeError, TypeError, AttributeError):
        pass
    return out.splitlines()[0][:200] if out else ""


# --------------------------------------------------------------------------- injection into agents


def member_tools(grants: list[dict], role: str, all_tools: bool = False) -> list[dict]:
    return [g for g in grants if all_tools or role in g["roles"]]


def injection(provider: str, provider_cfg: dict, role: str, granted: list[dict], mcp_file: Path,
              agent_env: dict | None = None) -> dict:
    """Build env, CLI args and prompt text that give a member exactly its granted tools.

    Raises CredentialError when an aws credential cannot be resolved.
    """
    cat = catalog()
    env: dict = {}
    allow: list[str] = []
    network = False
    mcp_servers: dict = {}
    lines: list[str] = []
    min_left = None
    failed = []
    for g in granted:
        tool, params = cat[g["id"]], g["params"]
        cred = credentials(tool, params)
        if cred is not None:
            if not cred["ok"]:
                failed.append(g["id"])
                continue
            env.update(cred["env"])
            if tool.get("kind") == "atlassian_mcp" and agent_env:
                env.update(agent_env)   # a socket and a task key; never a token
            if cred.get("minutes_left") is not None:
                min_left = cred["minutes_left"] if min_left is None else min(min_left, cred["minutes_left"])
        if tool.get("kind") == "mcp" and tool.get("mcp"):
            spec = fill(tool["mcp"], params)
            srv = {"command": spec["command"], "args": spec.get("args", [])}
            senv = {k: os.environ.get(v, "") for k, v in (spec.get("env_from") or {}).items()}
            senv.update(spec.get("env") or {})
            if senv:
                srv["env"] = senv
            mcp_servers[g["id"]] = srv
            allow.append(f"mcp__{g['id']}__*")
        allow += [f"Bash({a})" for a in fill(tool.get("allow") or [], params)]
        network = network or bool(tool.get("network"))
        lines.append(f"- **{g['id']}** — {fill(tool.get('usage', ''), params)}")
    if failed:
        raise CredentialError(f"Credentials for {', '.join(failed)} are expired or signed out.", failed)

    # Members without AWS grants must not reach your profiles either.
    if not any(cat[g["id"]].get("kind") == "aws" for g in granted):
        env.update({"AWS_CONFIG_FILE": _empty_aws_file(), "AWS_SHARED_CREDENTIALS_FILE": _empty_aws_file(),
                    "AWS_PROFILE": None, "AWS_DEFAULT_PROFILE": None, "AWS_ACCESS_KEY_ID": None,
                    "AWS_SECRET_ACCESS_KEY": None, "AWS_SESSION_TOKEN": None})

    args = list((provider_cfg.get("role_args") or {}).get(role, []) or [])
    if provider in ("claude", "fake"):
        deny = [f"Bash({d})" for d in always_denied()]
        if deny:
            args += ["--disallowedTools", ",".join(deny)]
        if allow and "--allowedTools" in args:
            i = args.index("--allowedTools") + 1
            if args[i].strip() != "Bash":  # a bare "Bash" already allows every command
                args[i] = ",".join([args[i]] + allow)
        elif allow:
            args += ["--allowedTools", ",".join(allow)]
        if mcp_servers and provider == "claude":
            mcp_file.parent.mkdir(parents=True, exist_ok=True)
            mcp_file.write_text(json.dumps({"mcpServers": mcp_servers}, indent=2))
            args += ["--mcp-config", str(mcp_file)]
    elif provider == "codex":
        if network:
            if "--sandbox" in args and args[args.index("--sandbox") + 1] == "read-only":
                args[args.index("--sandbox") + 1] = "workspace-write"  # read-only has no network switch
            args += ["-c", "sandbox_workspace_write.network_access=true"]
        for name, srv in mcp_servers.items():
            args += ["-c", f"mcp_servers.{name}.command={json.dumps(srv['command'])}",
                     "-c", f"mcp_servers.{name}.args={json.dumps(srv.get('args', []))}"]
            for k, v in (srv.get("env") or {}).items():
                args += ["-c", f"mcp_servers.{name}.env.{k}={json.dumps(v)}"]

    if lines:
        prompt = ("\n\n## Tools granted to you for this task\n" + "\n".join(lines)
                  + "\nUse only these external tools. Never print secrets or credentials. External systems are "
                    "read-only for you: never post, comment, transition, approve or merge anything there.")
        if provider == "agy" and mcp_servers:
            prompt += "\n(Note: MCP tools cannot be injected into this CLI per run; use only the CLI tools above.)"
    else:
        prompt = "\n\n## Tools\nNo external tools or cloud access are granted to you for this task."
    return {"env": env, "role_args": args, "prompt": prompt, "minutes_left": min_left}
