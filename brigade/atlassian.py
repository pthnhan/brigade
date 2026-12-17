"""Atlassian (Jira / Confluence) through Atlassian's official remote MCP server, signed in like a connector.

You click Connect once: Brigade registers itself with Atlassian (dynamic client registration), opens Atlassian's
sign-in and consent page in your browser, and keeps the resulting OAuth refresh token in your macOS Keychain.
Agents never get the token: they ask Brigade over a local socket (see agentproxy.py), and Brigade only lets
read tools through. Writes (comments, transitions) happen only for actions you approve.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import secrets
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from .adapters import ROOT

DEFAULT_SERVER = "https://mcp.atlassian.com/v2/mcp"
KEYCHAIN_SERVICE = "brigade-atlassian-oauth"
FALLBACK_FILE = ROOT / ".atlassian-oauth.json"      # only where there is no macOS Keychain (git-ignored)
READ_PREFIXES = ("get", "search", "lookup", "fetch", "atlassianUserInfo")
_lock = threading.RLock()
_pending: dict = {}           # state -> {verifier, redirect, meta, client, server, created}
_status_cache: dict = {}
_session: dict = {}           # {token, id}


class NotConnected(RuntimeError):
    pass


# --------------------------------------------------------------------------- storage (Keychain)


CHUNK = 1000   # `security -i` reads one command per line and cuts long lines; keep every item short


def _kc(args: list[str], stdin: str | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(["security", *args] if stdin is None else ["security", "-i"], input=stdin,
                          capture_output=True, text=True, timeout=20)


def _store(blob: dict | None):
    """Saved = only what survives a restart (refresh token, client). Split over several Keychain items."""
    if blob is not None:
        blob = {k: v for k, v in blob.items() if k not in ("access_token", "expires_at")}
    if sys.platform != "darwin":
        if blob is None:
            FALLBACK_FILE.unlink(missing_ok=True)
        else:
            FALLBACK_FILE.write_text(json.dumps(blob))
            FALLBACK_FILE.chmod(0o600)
        return
    acct = os.environ.get("USER", "brigade")
    old = _kc(["find-generic-password", "-s", KEYCHAIN_SERVICE, "-a", acct, "-w"]).stdout.strip()
    old_n = int(old) if old.isdigit() else 0
    if blob is None:
        for k in range(old_n):
            _kc(["delete-generic-password", "-s", f"{KEYCHAIN_SERVICE}.{k}", "-a", acct])
        _kc(["delete-generic-password", "-s", KEYCHAIN_SERVICE, "-a", acct])
        return
    data = base64.b64encode(json.dumps(blob).encode()).decode()
    parts = [data[i:i + CHUNK] for i in range(0, len(data), CHUNK)]
    # secrets go through stdin (security -i), never through the process list
    cmds = "".join(f'add-generic-password -U -s {KEYCHAIN_SERVICE}.{k} -a {acct} -w "{p}"\n' for k, p in enumerate(parts))
    cmds += f'add-generic-password -U -s {KEYCHAIN_SERVICE} -a {acct} -w "{len(parts)}"\n'
    r = _kc([], stdin=cmds)
    if r.returncode != 0 or "error" in (r.stderr or "").lower() or "unknown command" in (r.stderr or ""):
        raise RuntimeError(f"Could not save the sign-in to your Keychain (security exited with {r.returncode}).")
    for k in range(len(parts), old_n):
        _kc(["delete-generic-password", "-s", f"{KEYCHAIN_SERVICE}.{k}", "-a", acct])


def _load() -> dict | None:
    if sys.platform != "darwin":
        return json.loads(FALLBACK_FILE.read_text()) if FALLBACK_FILE.exists() else None
    acct = os.environ.get("USER", "brigade")
    n = _kc(["find-generic-password", "-s", KEYCHAIN_SERVICE, "-a", acct, "-w"]).stdout.strip()
    if not n.isdigit():
        return None
    data = ""
    for k in range(int(n)):
        r = _kc(["find-generic-password", "-s", f"{KEYCHAIN_SERVICE}.{k}", "-a", acct, "-w"])
        if r.returncode != 0:
            return None
        data += r.stdout.strip()
    try:
        return json.loads(base64.b64decode(data))
    except ValueError:
        return None


_mem: dict = {}   # access token lives in memory only: {access_token, expires_at}


# --------------------------------------------------------------------------- http helpers


def _http(method: str, url: str, *, data: bytes | None = None, headers: dict | None = None, timeout: int = 60):
    req = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, dict(r.headers), r.read()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read()


def _get_json(url: str) -> dict | None:
    code, _, body = _http("GET", url, headers={"Accept": "application/json"})
    if code == 200:
        try:
            return json.loads(body)
        except ValueError:
            return None
    return None


def _form(url: str, fields: dict) -> dict:
    code, _, body = _http("POST", url, data=urllib.parse.urlencode(fields).encode(),
                          headers={"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json"})
    try:
        d = json.loads(body or b"{}")
    except ValueError:
        d = {"error": body.decode(errors="replace")[:300]}
    if code >= 400 or "error" in d:
        raise RuntimeError(f"Atlassian sign-in failed ({code}): {d.get('error_description') or d.get('error') or d}")
    return d


# --------------------------------------------------------------------------- OAuth 2.1 (DCR + PKCE)


def _discover(server: str) -> dict:
    u = urllib.parse.urlsplit(server)
    origin = f"{u.scheme}://{u.netloc}"
    res = _get_json(f"{origin}/.well-known/oauth-protected-resource{u.path}") or \
        _get_json(f"{origin}/.well-known/oauth-protected-resource") or {}
    issuer = (res.get("authorization_servers") or [origin])[0].rstrip("/")
    iu = urllib.parse.urlsplit(issuer)
    iorigin, ipath = f"{iu.scheme}://{iu.netloc}", iu.path
    meta = None
    for url in (f"{iorigin}/.well-known/oauth-authorization-server{ipath}", f"{issuer}/.well-known/oauth-authorization-server",
                f"{iorigin}/.well-known/openid-configuration{ipath}", f"{issuer}/.well-known/openid-configuration"):
        meta = _get_json(url)
        if meta and meta.get("authorization_endpoint"):
            break
    if not meta:
        raise RuntimeError(f"Could not find Atlassian's sign-in endpoints for {server}")
    meta["_resource"] = res.get("resource") or server
    meta["_scopes"] = res.get("scopes_supported") or meta.get("scopes_supported") or []
    return meta


def _pick_scopes(supported: list[str]) -> str:
    if not supported:
        return ""
    keep = [s for s in supported if s in ("offline_access", "read:me", "read:account", "email")
            or (re.search(r"jira|confluence", s) and not re.search(r"delete|manage|admin", s))]
    return " ".join(keep or supported)


def start_connect(redirect_uri: str, server: str = "") -> str:
    """Begin sign-in. Returns the Atlassian URL to open in the browser."""
    server = server or DEFAULT_SERVER
    meta = _discover(server)
    if not meta.get("registration_endpoint"):
        raise RuntimeError("Atlassian's sign-in server does not allow app registration here")
    reg = {"client_name": "Brigade (local)", "redirect_uris": [redirect_uri],
           "grant_types": ["authorization_code", "refresh_token"], "response_types": ["code"],
           "token_endpoint_auth_method": "none"}
    scope = _pick_scopes(meta["_scopes"])
    if scope:
        reg["scope"] = scope
    code, _, body = _http("POST", meta["registration_endpoint"], data=json.dumps(reg).encode(),
                          headers={"Content-Type": "application/json", "Accept": "application/json"})
    if code >= 400:
        raise RuntimeError(f"Atlassian refused to register Brigade ({code}): {body.decode(errors='replace')[:300]}")
    client = json.loads(body)
    verifier = secrets.token_urlsafe(64)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    state = secrets.token_urlsafe(24)
    q = {"response_type": "code", "client_id": client["client_id"], "redirect_uri": redirect_uri,
         "code_challenge": challenge, "code_challenge_method": "S256", "state": state, "resource": meta["_resource"]}
    if scope:
        q["scope"] = scope
    with _lock:
        _pending.clear()
        _pending[state] = {"verifier": verifier, "redirect": redirect_uri, "meta": meta, "client": client,
                           "server": server, "created": time.time()}
    return meta["authorization_endpoint"] + "?" + urllib.parse.urlencode(q)


def finish_connect(state: str, code: str) -> dict:
    with _lock:
        p = _pending.pop(state, None)
    if not p or time.time() - p["created"] > 900:
        raise RuntimeError("This sign-in link expired or was already used. Click Connect again.")
    client, meta = p["client"], p["meta"]
    fields = {"grant_type": "authorization_code", "code": code, "redirect_uri": p["redirect"],
              "client_id": client["client_id"], "code_verifier": p["verifier"], "resource": meta["_resource"]}
    if client.get("client_secret"):
        fields["client_secret"] = client["client_secret"]
    tok = _form(meta["token_endpoint"], fields)
    blob = {"server": p["server"], "token_endpoint": meta["token_endpoint"], "resource": meta["_resource"],
            "client_id": client["client_id"], "client_secret": client.get("client_secret", ""),
            "refresh_token": tok.get("refresh_token", ""), "access_token": tok["access_token"],
            "expires_at": time.time() + int(tok.get("expires_in", 3600)), "connected_at": time.strftime("%Y-%m-%d %H:%M")}
    with _lock:
        _store(blob)
        _mem.clear()
        _mem.update(access_token=blob["access_token"], expires_at=blob["expires_at"])
        _status_cache.clear()
        _session.clear()
    return status(force=True)


def disconnect():
    with _lock:
        _store(None)
        _mem.clear()
        _status_cache.clear()
        _session.clear()


def _access_token() -> tuple[str, dict]:
    with _lock:
        blob = _load()
        if not blob:
            raise NotConnected("Atlassian is not connected. Click Connect on the Connections page.")
        blob.update(_mem)
        if blob.get("access_token") and blob.get("expires_at", 0) - time.time() > 120:
            return blob["access_token"], blob
        if not blob.get("refresh_token"):
            raise NotConnected("The Atlassian sign-in expired. Click Connect again.")
        fields = {"grant_type": "refresh_token", "refresh_token": blob["refresh_token"],
                  "client_id": blob["client_id"], "resource": blob.get("resource", blob["server"])}
        if blob.get("client_secret"):
            fields["client_secret"] = blob["client_secret"]
        try:
            tok = _form(blob["token_endpoint"], fields)
        except RuntimeError as exc:
            raise NotConnected(f"The Atlassian sign-in expired ({exc}). Click Connect again.")
        blob["access_token"] = tok["access_token"]
        blob["expires_at"] = time.time() + int(tok.get("expires_in", 3600))
        _mem.update(access_token=blob["access_token"], expires_at=blob["expires_at"])
        if tok.get("refresh_token") and tok["refresh_token"] != blob["refresh_token"]:   # tokens rotate
            blob["refresh_token"] = tok["refresh_token"]
            _store(blob)
        _session.clear()
        return blob["access_token"], blob


# --------------------------------------------------------------------------- MCP client (streamable HTTP)


def _rpc(method: str, params: dict | None = None, *, notify: bool = False, _retry: bool = True):
    token, blob = _access_token()
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json",
               "Accept": "application/json, text/event-stream", "MCP-Protocol-Version": "2025-06-18"}
    if method != "initialize":
        if _session.get("token") != token:
            _init()
            return _rpc(method, params, notify=notify, _retry=_retry)
        if _session.get("id"):
            headers["Mcp-Session-Id"] = _session["id"]
    msg = {"jsonrpc": "2.0", "method": method, **({"params": params} if params is not None else {})}
    rid = None
    if not notify:
        rid = secrets.randbelow(10**9)
        msg["id"] = rid
    code, rh, body = _http("POST", blob["server"], data=json.dumps(msg).encode(), headers=headers, timeout=120)
    if code in (401, 403):
        if _retry:
            with _lock:
                _mem["expires_at"] = 0
            return _rpc(method, params, notify=notify, _retry=False)
        raise NotConnected("Atlassian rejected the sign-in. Click Connect again.")
    if code in (400, 404) and method != "initialize" and _retry and _session.get("id"):
        _session.clear()   # session expired on the server
        return _rpc(method, params, notify=notify, _retry=False)
    if code >= 400:
        raise RuntimeError(f"Atlassian MCP error {code}: {body.decode(errors='replace')[:300]}")
    if notify:
        return None
    if method == "initialize":
        sid = {k.lower(): v for k, v in rh.items()}.get("mcp-session-id")
        _session.update(token=token, id=sid)
    text = body.decode(errors="replace")
    ctype = {k.lower(): v for k, v in rh.items()}.get("content-type", "")
    if "event-stream" in ctype:
        for chunk in text.split("\n\n"):
            data = "\n".join(l[5:].strip() for l in chunk.splitlines() if l.startswith("data:"))
            if not data:
                continue
            d = json.loads(data)
            if d.get("id") == rid:
                break
        else:
            raise RuntimeError("Atlassian MCP sent no answer")
    else:
        d = json.loads(text or "{}")
    if "error" in d:
        raise RuntimeError(f"Atlassian MCP: {d['error'].get('message', d['error'])}")
    return d.get("result")


def _init():
    _session.clear()
    _rpc("initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                        "clientInfo": {"name": "brigade", "version": "0.1"}})
    _rpc("notifications/initialized", notify=True)


def list_tools() -> list[dict]:
    with _lock:
        return (_rpc("tools/list", {}) or {}).get("tools", [])


def call(tool: str, arguments: dict) -> tuple[bool, str]:
    """Call one Atlassian MCP tool. Returns (ok, text)."""
    with _lock:
        r = _rpc("tools/call", {"name": tool, "arguments": arguments}) or {}
    parts = [c.get("text", "") for c in r.get("content") or [] if c.get("type") == "text"]
    if not parts and r.get("structuredContent") is not None:
        parts = [json.dumps(r["structuredContent"], ensure_ascii=False)]
    return not r.get("isError"), "\n".join(parts)


def is_read_tool(name: str) -> bool:
    return name.startswith(READ_PREFIXES)


def site_id(site: str = "") -> str:
    """cloudId argument: the site you set (host name works), else the first site your sign-in can see."""
    if site:
        return site.removeprefix("https://").strip("/")
    st = status()
    if not st.get("sites"):
        raise RuntimeError("No Atlassian site is visible to this sign-in")
    return st["sites"][0]["id"]


def status(force: bool = False) -> dict:
    """{connected, user, sites, detail}. Cached for two minutes."""
    hit = _status_cache.get("s")
    if hit and not force and time.time() - hit[0] < 120:
        return hit[1]
    out = {"connected": False, "user": "", "sites": [], "detail": ""}
    try:
        ok, text = call("atlassianUserInfo", {})
        m = re.search(r'"(?:name|displayName|display_name|email|nickname)"\s*:\s*"([^"]+)"', text) or \
            re.search(r"(?:name|email)\W+([\w .@+-]{2,60})", text, re.I)
        out["user"] = m.group(1).strip() if m else ""
        ok2, text2 = call("getAccessibleAtlassianResources", {})
        try:
            out["sites"] = [{"id": s.get("id"), "url": s.get("url"), "name": s.get("name")} for s in json.loads(text2)]
        except (ValueError, AttributeError):
            pass
        out["connected"] = ok
        out["detail"] = "Connected" + (f" as {out['user']}" if out["user"] else "") + \
            (f" · {', '.join((s.get('url') or '').removeprefix('https://') for s in out['sites'])}" if out["sites"] else "")
    except NotConnected as exc:
        out["detail"] = str(exc)
    except Exception as exc:  # network, server errors
        out["detail"] = f"Could not reach Atlassian: {exc}"
    _status_cache["s"] = (time.time(), out)
    return out
