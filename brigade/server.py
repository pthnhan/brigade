"""Local web server: team editor, runs, live event stream."""
from __future__ import annotations

import argparse
import asyncio
import html
import json
import re
import subprocess
from pathlib import Path

import uvicorn
import yaml
from fastapi import Request, Body, FastAPI, HTTPException
from fastapi.responses import FileResponse, HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from concurrent.futures import ThreadPoolExecutor

from . import accounts
from . import tools as toolsmod
from .adapters import ROOT
from .engine import RULES_DIR, TEAMS_DIR, Manager, load_providers, load_team

app = FastAPI(title="Brigade")


@app.middleware("http")
async def same_origin_only(request, call_next):
    """Changing requests must come from this app's own page, never from another site or an agent-made page."""
    if request.method not in ("GET", "HEAD", "OPTIONS") and request.url.path.startswith("/api/"):
        origin = request.headers.get("origin")
        host = request.headers.get("host", "")
        if origin is not None and origin.split("://", 1)[-1] != host:
            from fastapi.responses import JSONResponse
            return JSONResponse({"detail": "cross-origin request refused"}, status_code=403)
    return await call_next(request)
app.mount("/static", StaticFiles(directory=ROOT / "static"), name="static")
manager: Manager | None = None
NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,60}$")


def mgr() -> Manager:
    global manager
    if manager is None:
        manager = Manager()
    return manager


def safe_name(name: str) -> str:
    if not NAME_RE.match(name or ""):
        raise HTTPException(400, f"invalid name: {name!r}")
    return name


# --------------------------------------------------------------------------- static


@app.get("/", response_class=HTMLResponse)
def index():
    return FileResponse(ROOT / "static" / "index.html")


# --------------------------------------------------------------------------- meta / teams / rules


def norm_models(raw: list) -> list[dict]:
    out = []
    for m in raw or [""]:
        out.append({"id": m, "label": m or "default"} if isinstance(m, str) else
                   {"id": str(m.get("id", "")), "label": m.get("label") or m.get("id") or "default",
                    "note": m.get("note", ""), "efforts": m.get("efforts", []), "source": m.get("source", "")})
    return out


def provider_models(name: str, cfg: dict) -> tuple[list[dict], str]:
    models = norm_models(cfg.get("models"))
    cached = accounts.load_cache().get(name)
    if cached and cached.get("models"):
        known = {m["id"]: m for m in models}
        live = []
        for m in cached["models"]:
            base = known.get(m["id"], {})
            live.append({**base, **m, "note": base.get("note", ""), "efforts": base.get("efforts", [])})
        default = [m for m in models if m["id"] == ""]
        return default + live, cached.get("updated", "")
    return models, ""


@app.get("/api/meta")
def meta():
    cfg = load_providers()
    providers = {}
    for k, v in cfg["providers"].items():
        models, updated = provider_models(k, v)
        providers[k] = {"label": v.get("label", k), "models": models, "models_updated": updated,
                        "effort_style": v.get("effort_style", "")}
    return {"roles": cfg["roles"], "providers": providers,
            "rules": sorted(p.name for p in RULES_DIR.glob("*.md")),
            "repos": sorted({r.state["repo"] for r in mgr().runs.values()})}


# --------------------------------------------------------------------------- accounts


def _public(st: dict) -> dict:
    return {k: v for k, v in st.items() if k != "ts"}


@app.get("/api/accounts")
def get_accounts(refresh: int = 0):
    cfg = load_providers()["providers"]
    names = [n for n in cfg if n != "fake"]
    with ThreadPoolExecutor(max_workers=len(names) or 1) as ex:
        results = list(ex.map(lambda n: accounts.check(n, cfg[n], force=bool(refresh)), names))
    return {r["provider"]: {**_public(r), "label": cfg[r["provider"]].get("label", r["provider"])} for r in results}


@app.post("/api/accounts/{provider}/check")
def check_account(provider: str):
    cfg = load_providers()["providers"]
    if provider not in cfg:
        raise HTTPException(404, "unknown provider")
    return _public(accounts.check(provider, cfg[provider], force=True))


@app.post("/api/accounts/{provider}/login")
def login_account(provider: str):
    cfg = load_providers()["providers"]
    if provider not in cfg or not cfg[provider].get("login_command"):
        raise HTTPException(404, "no login command for this provider")
    accounts.invalidate(provider)
    return accounts.open_login_terminal(cfg[provider]["login_command"])


@app.get("/api/tools")
def list_tools():
    out = {}
    for k, t in toolsmod.catalog().items():
        if t.get("hidden"):
            continue
        res = toolsmod.resolved_defaults(t)
        params = {p: {**(spec or {}), "default": res[p]["value"], "source": res[p]["source"],
                      "env_key": toolsmod.env_key(k, p)} for p, spec in (t.get("params") or {}).items()}
        out[k] = {"label": t.get("label", k), "kind": t.get("kind", "cli"), "description": t.get("description", ""),
                  "params": params, "login": t.get("login", ""), "network": bool(t.get("network")),
                  "default_roles": toolsmod.default_roles(t), "login_hint": t.get("login_hint", ""),
                  "connect": t.get("connect", ""), "auto_check": t.get("kind") in ("cli", "atlassian_mcp")}
    return out


# ---- Atlassian sign-in (like a connector: browser login, token kept in your Keychain)

PORT = {"value": 8765}


@app.get("/api/atlassian/status")
def atlassian_status(force: bool = False):
    from . import atlassian
    return atlassian.status(force=force)


@app.post("/api/atlassian/connect")
def atlassian_connect(body: dict = Body(default={})):
    from . import atlassian
    redirect = f"http://localhost:{PORT['value']}/api/atlassian/callback"
    try:
        return {"url": atlassian.start_connect(redirect, body.get("server") or "")}
    except Exception as exc:
        raise HTTPException(502, str(exc))


@app.get("/api/atlassian/callback", response_class=HTMLResponse)
def atlassian_callback(state: str = "", code: str = "", error: str = "", error_description: str = ""):
    from . import atlassian
    page = ('<!doctype html><meta charset="utf-8"><title>Brigade · Atlassian</title>'
            '<body style="font:15px system-ui;margin:60px auto;max-width:520px;color:#0f172a">{}</body>')
    if error:
        return HTMLResponse(page.format(f"<h2>Not connected</h2><p>Atlassian said: {html.escape(error_description or error)}</p>"), 400)
    try:
        st = atlassian.finish_connect(state, code)
    except Exception as exc:
        return HTMLResponse(page.format(f"<h2>Not connected</h2><p>{html.escape(str(exc))}</p>"), 400)
    return HTMLResponse(page.format(f"<h2>Atlassian connected</h2><p>{html.escape(st.get('detail', ''))}</p>"
                                    "<p>You can close this tab and go back to Brigade.</p><script>setTimeout(()=>window.close(),1500)</script>"))


@app.post("/api/atlassian/disconnect")
def atlassian_disconnect():
    from . import atlassian
    atlassian.disconnect()
    return {"ok": True}


@app.post("/api/tools/{tool_id}/defaults")
def save_tool_defaults(tool_id: str, body: dict = Body(...)):
    """Save the values on screen as your defaults (Brigade's .env). Never secrets."""
    if tool_id not in toolsmod.catalog():
        raise HTTPException(404, "unknown tool")
    try:
        keys = toolsmod.save_defaults(tool_id, body.get("params") or {})
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    return {"ok": True, "keys": keys, "file": str(toolsmod.ENV_FILE)}


@app.post("/api/tools/{tool_id}/check")
def check_tool(tool_id: str, body: dict = Body(default={})):
    if tool_id not in toolsmod.catalog():
        raise HTTPException(404, "unknown tool")
    try:
        return toolsmod.check_tool(tool_id, body.get("params"))
    except Exception as exc:   # show why instead of a bare "Internal Server Error"
        import traceback
        traceback.print_exc()
        return {"id": tool_id, "ok": False, "detail": f"The check crashed ({type(exc).__name__}: {exc}). "
                "If you just updated Brigade, restart it (Ctrl+C, then ./start.sh)."}


@app.post("/api/tools/{tool_id}/choices/{param}")
def tool_choices(tool_id: str, param: str, body: dict = Body(default={})):
    if tool_id not in toolsmod.catalog():
        raise HTTPException(404, "unknown tool")
    repos = sorted({r.state["repo"] for r in mgr().runs.values()} | set(body.get("repos") or []))
    try:
        return toolsmod.param_choices(tool_id, param, body.get("params"), repos)
    except Exception as exc:
        raise HTTPException(400, str(exc))


@app.post("/api/tools/{tool_id}/login")
def login_tool(tool_id: str, body: dict = Body(default={})):
    cat = toolsmod.catalog()
    if tool_id not in cat or not cat[tool_id].get("login"):
        raise HTTPException(404, "this tool has no login command")
    params = toolsmod.params_with_defaults(cat[tool_id], body.get("params"))
    empty = [k for k in re.findall(r"\{(\w+)\}", cat[tool_id]["login"]) if k != "brigade" and not str(params.get(k, "")).strip()]
    if empty:
        raise HTTPException(400, "Fill in first: " + ", ".join(empty))
    out = accounts.open_login_terminal(toolsmod.fill(cat[tool_id]["login"], params))
    out["hint"] = toolsmod.fill(cat[tool_id].get("login_hint", ""), params)
    return out


@app.post("/api/runs/{run_id}/login/{tool_id}")
def login_run_tool(run_id: str, tool_id: str):
    run = get_run(run_id)
    g = next((g for g in run.state.get("tools") or [] if g["id"] == tool_id), None)
    if not g:
        raise HTTPException(404, "tool not granted in this run")
    return login_tool(tool_id, {"params": g["params"]})


def require_logged_in(team: dict):
    cfg = load_providers()["providers"]
    missing = []
    for p in sorted({m["provider"] for m in team.get("members", [])} - {"fake"}):
        st = accounts.check(p, cfg[p])
        if not st["logged_in"]:
            st = accounts.check(p, cfg[p], force=True)  # maybe they just logged in
        if not st["logged_in"]:
            missing.append(f"{cfg[p].get('label', p)} ({'not installed' if not st['installed'] else 'signed out'})")
    if missing:
        raise HTTPException(412, "The team uses providers that are not ready: " + ", ".join(missing)
                            + ". Sign in on the Connections page.")


@app.get("/api/teams")
def list_teams():
    out = []
    for f in sorted(TEAMS_DIR.glob("*.yaml")):
        t = yaml.safe_load(f.read_text(encoding="utf-8"))
        out.append({"name": f.stem, "description": t.get("description", ""), "size": len(t.get("members", []))})
    return out


@app.get("/api/teams/{name}")
def get_team(name: str):
    f = TEAMS_DIR / f"{safe_name(name)}.yaml"
    if not f.exists():
        raise HTTPException(404, "team not found")
    team = yaml.safe_load(f.read_text(encoding="utf-8"))
    st = team.get("settings") or {}
    if st.get("tools"):   # default tools saved under an old id (athena) show as the tool they became
        st["tools"] = [toolsmod.canonical_grant(g) for g in st["tools"]]
    return team


def validate_team(team: dict) -> list[str]:
    cfg = load_providers()
    errors, ids = [], set()
    members = team.get("members") or []
    for m in members:
        if not NAME_RE.match(str(m.get("id", ""))):
            errors.append(f"invalid member id {m.get('id')!r}")
        if m.get("id") in ids:
            errors.append(f"duplicate member id {m['id']}")
        ids.add(m.get("id"))
        if m.get("role") not in cfg["roles"]:
            errors.append(f"{m.get('id')}: unknown role {m.get('role')}")
        if m.get("provider") not in cfg["providers"]:
            errors.append(f"{m.get('id')}: unknown provider {m.get('provider')}")
        if m.get("rules") and not (RULES_DIR / m["rules"]).is_file():
            errors.append(f"{m.get('id')}: rules file {m['rules']} not found")
    for role, lim in cfg["roles"].items():
        n = sum(1 for m in members if m.get("role") == role)
        if n < lim["min"] or n > lim["max"]:
            errors.append(f"role {role}: {n} members, allowed {lim['min']}–{lim['max']}")
    s = team.get("settings") or {}
    if s.get("plan_gate", "lead") not in ("lead", "human", "skip"):
        errors.append("settings.plan_gate must be lead | human | skip")
    return errors


@app.put("/api/teams/{name}")
def put_team(name: str, team: dict = Body(...)):
    name = safe_name(name)
    errors = validate_team(team)
    if errors:
        raise HTTPException(400, "; ".join(errors))
    team["name"] = name
    (TEAMS_DIR / f"{name}.yaml").write_text(yaml.safe_dump(team, allow_unicode=True, sort_keys=False), encoding="utf-8")
    return {"ok": True}


@app.delete("/api/teams/{name}")
def delete_team(name: str):
    f = TEAMS_DIR / f"{safe_name(name)}.yaml"
    if f.exists():
        f.unlink()
    return {"ok": True}


@app.get("/api/rules/{name}")
def get_rules(name: str):
    f = RULES_DIR / safe_name(name)
    if not f.is_file():
        raise HTTPException(404, "not found")
    return {"name": name, "content": f.read_text(encoding="utf-8")}


@app.put("/api/rules/{name}")
def put_rules(name: str, body: dict = Body(...)):
    name = safe_name(name)
    if not name.endswith(".md"):
        name += ".md"
    (RULES_DIR / name).write_text(body.get("content", ""), encoding="utf-8")
    return {"ok": True, "name": name}


# --------------------------------------------------------------------------- runs


def summary(run) -> dict:
    s = run.state
    out = {k: s.get(k) for k in ("id", "title", "status", "stage", "team_name", "repo", "branch",
                                  "created_at", "updated_at", "mr_url", "review_round", "iteration", "task_type",
                                  "archived", "mr_state")}
    out["repos"] = [Path(s["repo"]).name] + [r["name"] for r in s.get("extra_repos") or []]
    out["mrs"] = ([{"name": Path(s["repo"]).name, "url": s["mr_url"]}] if s.get("mr_url") else []) \
        + [{"name": r["name"], "url": r["mr_url"]} for r in s.get("extra_repos") or [] if r.get("mr_url")]
    return out


@app.get("/api/runs")
def list_runs():
    return sorted((summary(r) for r in mgr().runs.values()), key=lambda x: x["id"], reverse=True)


@app.get("/api/fs/stat")
def fs_stat(path: str):
    """For the Resources picker: does a local path exist, and roughly how big is it."""
    from .engine import _tree_size, RES_MAX_TOTAL
    p = Path(path).expanduser()
    if not p.exists():
        return {"exists": False}
    size, skipped = _tree_size(p)
    return {"exists": True, "is_dir": p.is_dir(), "name": p.name, "path": str(p.resolve()), "size": size,
            "too_big": size > RES_MAX_TOTAL, "skipped": skipped}


@app.get("/api/fs/complete")
def fs_complete(prefix: str = ""):
    """Path suggestions for the Resources picker (folders and files under the typed prefix)."""
    p = Path(prefix or "~").expanduser()
    parent, stem = (p, "") if prefix.endswith("/") or prefix in ("", "~") else (p.parent, p.name)
    try:
        items = sorted(x for x in parent.iterdir() if x.name.lower().startswith(stem.lower()) and not x.name.startswith("."))
    except OSError:
        return {"items": []}
    return {"items": [str(x) + ("/" if x.is_dir() else "") for x in items[:40]]}


@app.post("/api/uploads")
async def upload(request: Request):
    """Browser upload of one file (raw body, name in X-Filename) → a path usable as a resource."""
    import uuid
    from urllib.parse import unquote
    from .engine import UPLOADS_DIR
    name = Path(unquote(request.headers.get("x-filename", "upload.bin"))).name or "upload.bin"
    data = await request.body()
    if len(data) > 200 * 1024 * 1024:
        raise HTTPException(413, "file too large (max 200 MB); add it by path with Link instead")
    d = UPLOADS_DIR / uuid.uuid4().hex[:12]
    d.mkdir(parents=True, exist_ok=True)
    (d / name).write_bytes(data)
    return {"path": str(d / name), "name": name, "size": len(data)}


@app.post("/api/runs/{run_id}/archive")
def run_archive(run_id: str, body: dict = Body(default={})):
    run = get_run(run_id)
    run.state["archived"] = bool(body.get("archived", True))
    run.save()
    return {"ok": True}


@app.get("/api/runs/{run_id}/delete_plan")
def run_delete_plan(run_id: str):
    return get_run(run_id).delete_plan()


@app.delete("/api/runs/{run_id}")
def run_delete(run_id: str):
    run = get_run(run_id)
    try:
        plan = run.delete()
    except Exception as exc:
        raise HTTPException(409, str(exc))
    mgr().runs.pop(run_id, None)
    return plan


@app.post("/api/runs/mr_states")
def runs_mr_states(body: dict = Body(default={})):
    """Ask GitLab/GitHub for the state of each task's MR (cached for 10 minutes)."""
    import time as _t
    out = {}
    for r in list(mgr().runs.values()):
        url = r.state.get("mr_url")
        if not url:
            continue
        if not body.get("force") and _t.time() - (r.state.get("mr_state_at") or 0) < 600 and r.state.get("mr_state"):
            out[r.id] = r.state["mr_state"]
            continue
        m = re.search(r"/(?:merge_requests|pull)/(\d+)", url)
        if not m:
            continue
        gl = "/merge_requests/" in url
        argv = (["glab", "mr", "view", m.group(1), "--output", "json"] if gl
                else ["gh", "pr", "view", m.group(1), "--json", "state,isDraft"])
        try:
            p = subprocess.run(argv, cwd=r.state["repo"], capture_output=True, text=True, timeout=20)
            d = json.loads(p.stdout[p.stdout.index("{"):p.stdout.rindex("}") + 1])
            st = (d.get("state") or "").lower()
            st = {"opened": "open"}.get(st, st)
            if d.get("draft") or d.get("isDraft"):
                st = "draft" if st == "open" else st
        except Exception:
            continue
        r.state.update(mr_state=st, mr_state_at=_t.time())
        r.save()
        out[r.id] = st
    return out


def _repos_arg(v) -> list[dict]:
    """Other repos of a task: list of {path, base} or text lines 'path [base]'."""
    if isinstance(v, str):
        v = [l for l in v.splitlines() if l.strip()]
    out = []
    for x in v or []:
        if isinstance(x, dict):
            out.append({"path": str(x.get("path") or "").strip(), "base": str(x.get("base") or "").strip(),
                        "branch": str(x.get("branch") or "").strip(), "why": str(x.get("why") or "")})
        else:
            parts = str(x).split()
            if parts:
                out.append({"path": parts[0], "base": parts[1] if len(parts) > 1 else "",
                            "branch": parts[2] if len(parts) > 2 else ""})
    return [o for o in out if o["path"]]


@app.post("/api/runs")
def create_run(body: dict = Body(...)):
    for k in ("team", "repo", "title", "task"):
        if not str(body.get(k, "")).strip():
            raise HTTPException(400, f"missing {k}")
    team = get_team(body["team"])
    errors = validate_team(team)
    if errors:
        raise HTTPException(400, "team invalid: " + "; ".join(errors))
    require_logged_in(team)
    try:
        grants = toolsmod.normalize_grants(body.get("tools"))
        run = mgr().create(team_name=body["team"], repo=body["repo"], base_branch=body.get("base_branch", ""),
                           title=body["title"].strip(), task=body["task"].strip(), grants=grants,
                           repo_venv=body.get("repo_venv", ""), task_type=body.get("task_type") or "auto",
                           review_target=body.get("review_target", ""), review_staffing=body.get("review_staffing"),
                           outputs=body.get("outputs") or [], output_note=body.get("output_note", ""),
                           resources=body.get("resources") or [], repos=_repos_arg(body.get("repos")))
    except Exception as exc:
        raise HTTPException(400, str(exc))
    return summary(run)


def get_run(run_id: str):
    try:
        return mgr().get(run_id)
    except KeyError:
        raise HTTPException(404, "run not found")


@app.get("/api/runs/{run_id}")
def run_state(run_id: str):
    return get_run(run_id).state


@app.get("/api/runs/{run_id}/artifact/{name}")
def run_artifact(run_id: str, name: str):
    run = get_run(run_id)
    f = run.dir / "artifacts" / f"{safe_name(name)}.md"
    return {"content": f.read_text(encoding="utf-8") if f.exists() else ""}


@app.get("/api/runs/{run_id}/prompt/{name}")
def run_prompt(run_id: str, name: str):
    run = get_run(run_id)
    f = run.dir / "prompts" / f"{safe_name(name)}.md"
    return {"content": f.read_text(encoding="utf-8") if f.exists() else ""}


@app.post("/api/runs/{run_id}/answer")
def run_answer(run_id: str, body: dict = Body(...)):
    run = get_run(run_id)
    if run.state["status"] != "waiting":
        raise HTTPException(409, "run is not waiting for you")
    try:
        run.answer(body.get("action", ""), body.get("text", ""), body.get("choice"), body.get("data"))
    except (ValueError, RuntimeError) as exc:
        raise HTTPException(400, str(exc))
    return {"ok": True}


@app.post("/api/runs/{run_id}/actions/{action_id}")
def run_action(run_id: str, action_id: str, body: dict = Body(...)):
    """Approve (perform) or dismiss an external action the lead proposed. Nothing is posted without this call."""
    run = get_run(run_id)
    op = body.get("op")
    if op not in ("approve", "dismiss"):
        raise HTTPException(400, "op must be approve or dismiss")
    try:
        return run.act(action_id, op, body.get("body"))
    except KeyError:
        raise HTTPException(404, "no such action")
    except RuntimeError as exc:
        raise HTTPException(409, str(exc))


@app.get("/api/runs/{run_id}/outputs")
def run_outputs(run_id: str):
    run = get_run(run_id)
    root = run.dir / "outputs"
    files = [{"path": str(f.relative_to(root)), "size": f.stat().st_size}
             for f in sorted(root.rglob("*")) if f.is_file()] if root.exists() else []
    return {"files": files}


@app.get("/api/runs/{run_id}/outputs/{path:path}")
def run_output_file(run_id: str, path: str, download: int = 0):
    run = get_run(run_id)
    root = (run.dir / "outputs").resolve()
    f = (root / path).resolve()
    if root not in f.parents or not f.is_file():
        raise HTTPException(404, "no such file")
    # Agent-made pages run in an opaque sandbox origin: their scripts cannot call this app's API.
    headers = {"Content-Security-Policy": "sandbox allow-scripts allow-popups allow-downloads",
               "X-Content-Type-Options": "nosniff"}
    if download:
        return FileResponse(f, filename=f.name, headers=headers)
    return FileResponse(f, headers=headers)


@app.post("/api/runs/{run_id}/cancel")
def run_cancel(run_id: str):
    get_run(run_id).cancel()
    return {"ok": True}


@app.post("/api/runs/{run_id}/resume")
def run_resume(run_id: str, body: dict = Body(default={})):
    run = get_run(run_id)
    require_logged_in(run.team)
    try:
        run.resume(body.get("note", ""))
    except Exception as exc:
        raise HTTPException(409, str(exc))
    return {"ok": True}


@app.get("/api/runs/{run_id}/restaff")
def run_restaff_info(run_id: str, latest: bool = False):
    try:
        return get_run(run_id).restaff_info(latest)
    except Exception as exc:
        raise HTTPException(400, str(exc))


@app.post("/api/runs/{run_id}/restaff")
def run_restaff(run_id: str, body: dict = Body(...)):
    run = get_run(run_id)
    if body.get("resume"):
        require_logged_in(load_team(run.state["team_name"]) if body.get("reload_team") else run.team)
    try:
        run.restaff(body.get("playbook", ""), body.get("staff") or {}, body.get("brief", ""),
                    bool(body.get("reload_team")), bool(body.get("resume")), body.get("note", ""))
    except Exception as exc:
        raise HTTPException(409, str(exc))
    return {"ok": True}


@app.post("/api/runs/{run_id}/followup")
def run_followup(run_id: str, body: dict = Body(...)):
    run = get_run(run_id)
    team = get_team(run.state["team_name"]) if body.get("reload_team") else run.team
    require_logged_in(team)
    try:
        grants = toolsmod.normalize_grants(body["tools"]) if "tools" in body else None
        run.followup(body.get("text", ""), body.get("plan_gate", ""), bool(body.get("reload_team")), grants,
                     body.get("review_staffing"), body.get("outputs") or [], body.get("output_note", ""),
                     body.get("resources") or [], _repos_arg(body.get("repos")))
    except Exception as exc:
        raise HTTPException(409, str(exc))
    return {"ok": True}


@app.post("/api/runs/{run_id}/settings")
def run_settings(run_id: str, body: dict = Body(...)):
    run = get_run(run_id)
    if "repo_venv" in body:
        v = (body["repo_venv"] or "").strip()
        p = Path(v).expanduser() if v else None
        if p and not p.is_absolute():
            p = Path(run.state["repo"]) / p
        if p and not (p / "bin" / "python").exists():
            raise HTTPException(400, f"{p}/bin/python not found")
        run.state["repo_venv"] = str(p) if p else None
        run.event("status", f"Repo Python env: {run.state['repo_venv'] or '(auto)'}")
        run.save()
    return {"ok": True, "repo_venv": run.state.get("repo_venv")}


@app.post("/api/runs/{run_id}/cleanup")
def run_cleanup(run_id: str):
    run = get_run(run_id)
    if run.state["status"] in ("running", "waiting"):
        raise HTTPException(409, "run is still active")
    try:
        return {"ok": True, "branch": run.cleanup_worktree()}
    except Exception as exc:
        raise HTTPException(400, str(exc))


@app.get("/api/runs/{run_id}/events")
async def run_events(run_id: str, after: int = 0):
    run = get_run(run_id)
    path = run.dir / "events.jsonl"

    async def gen():
        sent, last_state = after, None
        while True:
            if path.exists():
                with path.open(encoding="utf-8") as f:
                    for i, line in enumerate(f, start=1):
                        if i > sent:
                            sent = i
                            yield f"event: ev\ndata: {line.strip()}\n\n"
            stamp = (run.state.get("updated_at"), run.state.get("status"), run.state.get("stage"))
            if stamp != last_state:
                last_state = stamp
                yield f"event: state\ndata: {json.dumps(stamp)}\n\n"
            await asyncio.sleep(0.5)

    return StreamingResponse(gen(), media_type="text/event-stream", headers={"Cache-Control": "no-cache"})


# --------------------------------------------------------------------------- main


def main():
    ap = argparse.ArgumentParser(description="Brigade local UI")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8765)
    a = ap.parse_args()
    PORT["value"] = a.port
    from . import agentproxy
    agentproxy.start()
    mgr()
    print(f"\n  Brigade → http://{a.host}:{a.port}\n")
    uvicorn.run(app, host=a.host, port=a.port, log_level="warning")


if __name__ == "__main__":
    main()
