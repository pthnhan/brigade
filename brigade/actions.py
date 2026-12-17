"""External write actions (Jira, MR/PR comments) that the lead proposes and the human approves one by one.

Agents never write to external systems. The lead lists actions in its final report; Brigade shows each one
with Approve / Dismiss, and only after approval does the orchestrator perform it with your credentials.
"""
from __future__ import annotations

import json
import re
import subprocess

from .adapters import clean_env

KINDS = {
    "jira_comment": "Comment on Jira ticket",
    "jira_transition": "Move Jira ticket to status",
    "mr_comment": "Comment on GitLab merge request",
    "pr_comment": "Comment on GitHub pull request",
}
BLOCK_RE = re.compile(r"^[ \t]*ACTION[ \t]+(\w+)[ \t]+(\S+)[ \t]*\n(.*?)^[ \t]*END[ \t_]?ACTION[ \t]*$", re.M | re.S)
JIRA_KEY = re.compile(r"^[A-Z][A-Z0-9_]+-\d+$")


def parse(text: str) -> tuple[str, list[dict]]:
    """Pull ACTION … END ACTION blocks out of the lead's report. Returns (report without them, actions)."""
    found = []
    for m in BLOCK_RE.finditer(text or ""):
        kind, target, body = m.group(1).lower(), m.group(2).strip("`*"), m.group(3).strip()
        if kind not in KINDS or not body:
            continue
        found.append({"kind": kind, "target": target, "body": body})
    clean = BLOCK_RE.sub("", text or "")
    clean = re.sub(r"\n*```\s*\n?\s*```", "", clean)          # empty fence left behind
    clean = re.sub(r"\n{3,}", "\n\n", clean).strip()
    return clean, found


def available(state: dict, settings: dict) -> list[str]:
    """Which kinds make sense for this task (so the lead is not tempted to invent the rest)."""
    out = []
    if any(g["id"] == "jira" for g in (state.get("tools") or []) + list(settings.get("tools") or [])):
        out += ["jira_comment", "jira_transition"]
    tool = ((settings.get("mr") or {}).get("tool") or "glab")
    if state.get("mr_url") or state.get("review_ref") or state.get("mr_context"):
        out.append("mr_comment" if tool != "gh" else "pr_comment")
    return out


def prompt_md(kinds: list[str]) -> str:
    if not kinds:
        return ""
    lines = "\n".join(f"- `{k}` <{'TICKET-KEY' if k.startswith('jira') else '!number or URL' if k == 'mr_comment' else '#number or URL'}>"
                      f": {KINDS[k]}" + (" (body = the exact target status name)" if k == "jira_transition" else "")
                      for k in kinds)
    return ("\n\n## Proposed actions (optional)\nNobody on the team can write to Jira, GitLab or GitHub. If the request asks "
            "for it, or it clearly helps (e.g. post the review on the MR, note the result on the ticket), propose it. "
            "The human approves each one before Brigade does it. Available:\n" + lines +
            "\nFormat, one block per action, after your report (body in the language the readers use; keep it short):\n"
            "```\nACTION jira_comment PROJ-123\n<comment text>\nEND ACTION\n```")


# --------------------------------------------------------------------------- execution


def _site(state: dict, settings: dict) -> str:
    for g in (state.get("tools") or []) + list(settings.get("tools") or []):
        if g.get("id") == "jira":
            return str((g.get("params") or {}).get("site") or "")
    return ""


def _jira(tool: str, args: dict, state: dict, settings: dict) -> str:
    from . import atlassian
    args = {"cloudId": atlassian.site_id(_site(state, settings)), **args}
    ok, text = atlassian.call(tool, args)
    if not ok:
        raise RuntimeError(text[:400] or f"{tool} failed")
    return text


def _num(target: str, sep: str) -> str:
    m = re.search(rf"(?:{sep}|/(?:merge_requests|pull)/)(\d+)", target) or re.fullmatch(r"(\d+)", target)
    if not m:
        raise RuntimeError(f"cannot read a number from {target!r}")
    return m.group(1)


def execute(action: dict, state: dict, settings: dict) -> str:
    """Perform one approved action. Returns a short result line; raises RuntimeError on failure."""
    kind, target, body = action["kind"], action["target"], action["body"]
    if kind in ("jira_comment", "jira_transition"):
        key = target.upper().rsplit("/", 1)[-1]
        if not JIRA_KEY.match(key):
            raise RuntimeError(f"{target!r} is not a Jira ticket key")
        if kind == "jira_comment":
            _jira("addCommentToJiraIssue", {"issueIdOrKey": key, "commentBody": body}, state, settings)
            return f"Commented on {key}"
        want = body.strip().splitlines()[0].strip().lower()
        raw = _jira("getTransitionsForJiraIssue", {"issueIdOrKey": key}, state, settings)
        try:
            data = json.loads(raw)
            ts = data.get("transitions", data) if isinstance(data, dict) else data
        except ValueError:
            raise RuntimeError(f"Could not read the possible statuses of {key}: {raw[:200]}")
        t = next((t for t in ts if want in (str(t.get("name", "")).lower(), str((t.get("to") or {}).get("name", "")).lower())), None)
        if not t:
            raise RuntimeError(f"{key} cannot move to {body.strip()!r} now. Possible: "
                               + ", ".join(sorted({str((t.get('to') or {}).get('name') or t.get('name')) for t in ts})))
        _jira("transitionJiraIssue", {"issueIdOrKey": key, "transition": {"id": str(t["id"])}}, state, settings)
        return f"Moved {key} to {(t.get('to') or {}).get('name', t.get('name'))}"
    repo = state["repo"]
    if kind == "mr_comment":
        argv = ["glab", "mr", "note", _num(target, "!"), "--message", body]
    elif kind == "pr_comment":
        argv = ["gh", "pr", "comment", _num(target, "#"), "--body", body]
    else:
        raise RuntimeError(f"unknown action {kind}")
    try:
        p = subprocess.run(argv, cwd=repo, capture_output=True, text=True, timeout=120, env=clean_env(),
                           stdin=subprocess.DEVNULL)
    except FileNotFoundError:
        raise RuntimeError(f"{argv[0]} is not installed")
    if p.returncode != 0:
        raise RuntimeError((p.stderr or p.stdout).strip()[-400:] or f"{argv[0]} failed")
    return (p.stdout.strip().splitlines() or [f"Posted on {target}"])[-1][:300]
