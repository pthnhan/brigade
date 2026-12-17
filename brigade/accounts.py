"""Login status of each CLI, opening a login terminal, and live model lists (agy models)."""
from __future__ import annotations

import json
import platform
import re
import shlex
import shutil
import subprocess
import time
from pathlib import Path

from .adapters import ROOT, clean_env

CACHE_FILE = ROOT / "config" / "models_cache.json"
_status_cache: dict[str, dict] = {}
STATUS_TTL_S = 600


def _run(argv: list[str], timeout: int = 30) -> tuple[int, str, str]:
    try:
        p = subprocess.run(argv, capture_output=True, text=True, timeout=timeout, stdin=subprocess.DEVNULL,
                           env=clean_env())
        return p.returncode, p.stdout, p.stderr
    except FileNotFoundError:
        return 127, "", f"{argv[0]}: command not found"
    except subprocess.TimeoutExpired:
        return 124, "", f"timed out after {timeout}s (CLI may be waiting for an interactive login)"


def _version(cmd: str) -> str:
    code, out, err = _run([cmd, "--version"], timeout=15)
    return (out or err).strip().splitlines()[0] if code == 0 and (out or err).strip() else ""


ANSI_RE = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b\][^\x07]*\x07")
SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9._:/-]*$")


def parse_agy_models(text: str) -> list[dict]:
    """`agy models` prints '<slug> <Display name>' per line (spaces or tabs, maybe colored, maybe on stderr)."""
    models, seen = [], set()
    for raw in ANSI_RE.sub("", text or "").splitlines():
        parts = raw.strip().split(None, 1)
        if len(parts) != 2:
            continue
        slug, label = parts[0], parts[1].strip()
        if not SLUG_RE.match(slug) or "-" not in slug or slug in seen or not label[:1].isupper():
            continue
        seen.add(slug)
        models.append({"id": slug, "label": label, "source": "agy models"})
    return models


def load_cache() -> dict:
    try:
        return json.loads(CACHE_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}


def save_models(provider: str, models: list[dict]):
    cache = load_cache()
    cache[provider] = {"models": models, "updated": time.strftime("%Y-%m-%d %H:%M")}
    CACHE_FILE.write_text(json.dumps(cache, ensure_ascii=False, indent=2), encoding="utf-8")


def check(provider: str, cfg: dict, force: bool = False) -> dict:
    """Is the CLI installed, which version, is it logged in."""
    cached = _status_cache.get(provider)
    if cached and not force and time.time() - cached["ts"] < STATUS_TTL_S:
        return cached
    res = {"provider": provider, "ts": time.time(), "checked_at": time.strftime("%H:%M:%S"),
           "login_command": cfg.get("login_command", ""), "installed": False, "logged_in": False,
           "version": "", "path": "", "detail": ""}
    if provider == "fake":
        res.update(installed=True, logged_in=True, version="built-in", detail="Simulated agent, no sign-in needed.")
        _status_cache[provider] = res
        return res
    cmd = shlex.split(cfg.get("command", provider))[0]
    path = shutil.which(cmd)
    if not path:
        res["detail"] = f"Command `{cmd}` not found on PATH. Install the CLI first."
        _status_cache[provider] = res
        return res
    res.update(installed=True, path=path, version=_version(cmd))
    argv = cfg.get("status_command") or []
    if not argv:
        res["detail"] = "No status command configured; assuming signed in."
        res["logged_in"] = True
    else:
        code, out, err = _run(argv, timeout=45)
        text = (out + "\n" + err).strip()
        res["logged_in"] = code == 0
        if provider == "claude":
            try:
                info = json.loads(out)
                wanted = ("loggedIn", "authMethod", "email", "subscriptionType", "orgName", "organizationName", "apiProvider")
                keep = {k: info[k] for k in wanted if k in info and isinstance(info[k], (str, bool, int))}
                res["detail"] = ", ".join(f"{k}: {v}" for k, v in keep.items())[:400] or text[:400]
                if "loggedIn" in info:
                    res["logged_in"] = bool(info["loggedIn"]) and code == 0
            except json.JSONDecodeError:
                res["detail"] = text[:400]
        elif provider == "agy":
            models = parse_agy_models(out + "\n" + err) if code == 0 else []
            if models:
                save_models("agy", models)
                res["detail"] = f"OK · {len(models)} models available (list updated)"
            else:
                res["logged_in"] = False
                res["detail"] = (text[:400] or "agy models returned no models") + \
                    " — open a terminal and run `agy` to sign in."
        else:
            res["detail"] = text[:400]
    _status_cache[provider] = res
    return res


def open_login_terminal(command: str) -> dict:
    """Open a new terminal window running the login command (macOS Terminal.app)."""
    if platform.system() != "Darwin":
        return {"opened": False, "command": command, "detail": "Terminal can only be opened automatically on macOS; run the command yourself."}
    script = f'tell application "Terminal"\n activate\n do script "{command}"\nend tell'
    code, out, err = _run(["osascript", "-e", script], timeout=15)
    return {"opened": code == 0, "command": command, "detail": err.strip()[:300]}


def invalidate(provider: str | None = None):
    if provider:
        _status_cache.pop(provider, None)
    else:
        _status_cache.clear()
