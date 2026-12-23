"""Pipeline engine: a small, resumable state machine per run.

plan → lead_gate ⇄ plan_revise → implement → review ⇄ fix → mr → lead_final → done
                ↘ waiting (human)                    ↘ waiting (human)

Everything a run knows lives in runs/<id>/state.json, so a run that is waiting
for the human survives a server restart. Agent output is in runs/<id>/events.jsonl
(live stream), runs/<id>/artifacts/*.md (final messages) and runs/<id>/raw/*.jsonl.
"""
from __future__ import annotations

import json
import os
import shutil
import re
import secrets
import subprocess
import threading
import time
import unicodedata
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

import yaml

from . import actions as actionsmod
from . import agentproxy
from . import tools as toolsmod
from .adapters import ROOT, ProcessHandle, clean_env, repo_python_env, run_agent
from .tools import CredentialError

RUNS_DIR = ROOT / "runs"
TEAMS_DIR = ROOT / "teams"
RULES_DIR = ROOT / "rules"
PROMPTS_DIR = ROOT / "prompts"
CONFIG_FILE = ROOT / "config" / "providers.yaml"
DIFF_EMBED_LIMIT = 60_000
RUNTIME_EXPIRED_RE = re.compile(
    r"An error occurred \((ExpiredToken|ExpiredTokenException|UnrecognizedClientException|InvalidClientTokenId)\)"
    r"|Error when retrieving token from sso|Token has expired and refresh failed"
    r"|SSO session associated with this profile has expired", re.I)

TERMINAL = {"done", "failed", "cancelled"}
TASK_TYPES = ("auto", "build", "quickfix", "research", "report", "review")
# which roles a task type needs (at least one member of each)
TASK_NEEDS = {"auto": [], "build": ["dev"], "quickfix": ["dev"], "research": ["researcher"], "report": [], "review": ["reviewer"]}
PLAYBOOKS = {
    "build": "Code change: devs plan → you approve a plan → a dev implements → tester (if staffed) → test command → "
             "reviewers ⇄ dev fixes → merge request. Roles: dev (required), researcher, tester, reviewer.",
    "quickfix": "Small, clear code change: one dev implements directly, no planning and no review (the test command "
                "still runs) → merge request. Roles: dev.",
    "research": "Answer a question with docs, papers or data checks. No code, no branch. Roles: researcher.",
    "report": "Deliver files the human opens, not a code change: analysis report, self-contained HTML dashboard, CSV, "
              "notebook, charts. Researchers (optional) investigate first, then devs (or researchers) produce the "
              "files; you judge them. Roles: dev and/or researcher.",
    "review": "Review an existing merge request or branch (give TARGET); you merge the findings. Nothing is changed. "
              "Roles: reviewer.",
    "fix": "Only as a follow-up of a review: devs fix the review findings on that MR's code, reviewers re-check, "
           "and it is pushed to the MR after the human confirms. Roles: dev (required), tester, reviewer.",
}
PLAYBOOK_ROLES = {"build": {"researcher", "dev", "tester", "reviewer"}, "quickfix": {"researcher", "dev"},
                  "research": {"researcher"}, "report": {"researcher", "dev"}, "review": {"researcher", "reviewer"},
                  "fix": {"dev", "tester", "reviewer"}}
PLAYBOOK_NEEDS = {"build": ["dev"], "quickfix": ["dev"], "research": ["researcher"], "report": ["dev|researcher"],
                  "review": ["reviewer"], "fix": ["dev"]}
OUT_DIR = ".brigade-out"
RES_DIR = ".brigade-res"
REPOS_DIR = ".brigade-repos"        # extra repositories of a multi-repo task, inside the primary worktree
RES_MAX_TOTAL = 300 * 1024 * 1024    # bigger resources are linked, not copied
RES_MAX_FILE = 100 * 1024 * 1024
RES_SKIP_DIRS = {".git", "node_modules", "__pycache__", ".venv", "venv", ".mypy_cache", ".pytest_cache"}
UPLOADS_DIR = RUNS_DIR / "_uploads"
OUTPUT_KINDS = {
    "mr": "a merge request (new, or the existing one updated)",
    "worktree": "the code on a branch in a ready-to-use worktree next to the repo (no MR)",
    "report": "a written report (markdown) the human reads",
    "dashboard": "a self-contained HTML dashboard (charts/tables) the human opens",
    "review": "review findings on a merge request or branch",
    "answer": "a direct answer in the lead's summary",
}
TYPE_HINT = {
    "build": "Plan, implement, test and review a change, then open a merge request.",
    "quickfix": "A small change: one dev implements it directly, no planning or review.",
    "research": "Investigate and answer a question. No code is written.",
    "review": "Review an existing merge request or branch. If the human asks for changes in a follow-up, devs can fix "
              "the findings on that MR's branch (FIX: yes).",
}
TEST_FILE_RE = re.compile(r"(^|/)(tests?/|test_[^/]*$|[^/]*_test\.[a-z]+$|[^/]*\.test\.[a-z]+$|conftest\.py$)")


# --------------------------------------------------------------------------- helpers


def load_providers() -> dict:
    return yaml.safe_load(CONFIG_FILE.read_text(encoding="utf-8"))


def load_team(name: str) -> dict:
    return yaml.safe_load((TEAMS_DIR / f"{name}.yaml").read_text(encoding="utf-8"))


def render(template: str, **values) -> str:
    text = (PROMPTS_DIR / f"{template}.md").read_text(encoding="utf-8")
    for k, v in values.items():
        text = text.replace("{{" + k + "}}", str(v if v is not None else ""))
    return re.sub(r"\n{3,}", "\n\n", text)


def git(cwd: Path | str, *args: str, check: bool = True, env: dict | None = None) -> str:
    p = subprocess.run(["git", *args], cwd=str(cwd), capture_output=True, text=True,
                       env=env if env is not None else clean_env())
    if check and p.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed: {p.stderr.strip() or p.stdout.strip()}")
    return p.stdout.strip()


class CommitError(Exception):
    """git commit failed, usually because a pre-commit hook rejected the change."""


def sh(cwd: Path, argv: list[str], env: dict | None = None) -> tuple[int, str]:
    try:
        p = subprocess.run(argv, cwd=str(cwd), capture_output=True, text=True,
                           env=env if env is not None else clean_env())
    except FileNotFoundError:
        return 127, f"{argv[0]}: command not found"
    return p.returncode, (p.stdout + "\n" + p.stderr).strip()


def slugify(s: str) -> str:
    s = unicodedata.normalize("NFKD", s.replace("đ", "d").replace("Đ", "D"))
    s = "".join(c for c in s if not unicodedata.combining(c))
    s = re.sub(r"[^a-zA-Z0-9]+", "-", s.lower()).strip("-")
    return s[:30] or "task"


def parse_block(text: str, key: str) -> str | None:
    """Value of 'KEY: value' (value may continue on following lines until the next KEY:)."""
    m = re.search(rf"^\s*\**{key}\**\s*:\s*(.*?)(?=^\s*\**[A-Z_]{{3,}}\**\s*:|```|\Z)", text, re.M | re.S)
    return m.group(1).strip() if m else None


def mr_summary(report: str) -> str:
    """Short MR text: the dev's 'MR description' section, else the first bullets of its summary."""
    report = report or ""
    m = re.search(r"(?:^|\n)\s*(?:#+\s*|\*\*)\s*MR description\s*:?\s*(?:\*\*)?\s*:?\s*\n?(.*?)(?=\n\s*(?:#+\s|\*\*[^*\n]+\*\*\s*:?\s*\n)|\Z)",
                  report, re.I | re.S)
    text = m.group(1).strip() if m else ""
    if not text:
        bullets = [ln.strip() for ln in report.splitlines() if re.match(r"\s*[-*] ", ln)]
        text = "\n".join(bullets[:4])
    if not text:
        text = report.strip().split("\n\n")[0][:400]
    return text.strip()


def parse_verdict(text: str) -> str | None:
    found = re.findall(r"VERDICT\s*:\s*\**\s*(APPROVE|CHANGES)", text or "", re.I)
    return found[-1].upper() if found else None


def _res_ignore(dirpath: str, names: list[str]) -> set[str]:
    out = set()
    for n in names:
        p = Path(dirpath) / n
        if n in RES_SKIP_DIRS or (p.is_file() and p.stat().st_size > RES_MAX_FILE):
            out.add(n)
    return out


def _tree_size(p: Path) -> tuple[int, int]:
    """Bytes that a copy would take (skipping what _res_ignore skips), and how many entries are skipped."""
    if p.is_file():
        return p.stat().st_size, 0
    total, skipped = 0, 0
    for dirpath, dirnames, filenames in os.walk(p):
        dirnames[:] = [d for d in dirnames if d not in RES_SKIP_DIRS]   # .git, venvs, caches: never useful
        for f in filenames:
            try:
                sz = (Path(dirpath) / f).stat().st_size
            except OSError:
                continue
            if sz > RES_MAX_FILE:
                skipped += 1
            else:
                total += sz
        if total > RES_MAX_TOTAL:
            break
    return total, skipped


def _none_to_empty(v: str | None) -> str:
    v = (v or "").strip()
    return "" if v.lower() in ("", "none", "n/a", "no", "-", "null") else v


def _worktrees(top: str) -> dict[str, str]:
    """Checked-out worktrees of the repo: path -> branch."""
    out, path = {}, None
    for line in git(top, "worktree", "list", "--porcelain", check=False).splitlines():
        if line.startswith("worktree "):
            path = line[9:]
        elif line.startswith("branch ") and path:
            out[path] = line[7:].removeprefix("refs/heads/")
    return out


def normalize_review_target(top: str, raw: str) -> tuple[str, str | None]:
    """What the human or the lead wrote ("feat/x (worktree ~/…, with its uncommitted files)") -> (target, worktree path).
    The target is an MR URL, !number or branch; the path is set when uncommitted work in a worktree must be included."""
    raw = (raw or "").strip().strip("`*")
    m = re.search(r"https?://\S+?/merge_requests/\d+", raw) or re.search(r"(?<![\w/])!\d+\b", raw)
    if m:
        return m.group(0), None
    trees = _worktrees(top)
    for p in re.findall(r"(~?/[^\s,;)'\"`]+)", raw):
        path = str(Path(p).expanduser()).rstrip("/")
        if path in trees:
            return trees[path], path
        if Path(path).is_dir() and git(path, "rev-parse", "--is-inside-work-tree", check=False) == "true":
            top_of = git(path, "rev-parse", "--show-toplevel", check=False)
            if top_of in trees:
                return trees[top_of], top_of
    if re.fullmatch(r"\d+", raw):
        return raw, None
    for tok in re.split(r"[\s()'\"`,;]+", raw):
        tok = tok.strip(".:")
        if not tok:
            continue
        b = tok.removeprefix("origin/")
        for cand in (b, f"origin/{b}"):
            if git(top, "rev-parse", "--verify", "-q", cand + "^{commit}", check=False):
                wants_wip = re.search(r"uncommitted|chưa commit|working (copy|tree)|worktree", raw, re.I)
                path = next((p for p, br in trees.items() if br == b), None) if wants_wip else None
                return b, path
    return raw.split()[0] if raw.split() else raw, None


def snapshot_worktree(path: str, ref_name: str) -> tuple[str, int]:
    """Commit object of a worktree's current files (tracked changes and new files, .gitignore respected), made with a
    temporary index: the worktree, its index, stash and branch are not touched. Returns (commit sha, files changed)."""
    import tempfile
    changed = len([x for x in git(path, "status", "--porcelain", "-uall").splitlines() if x.strip()])
    with tempfile.TemporaryDirectory() as tmp:
        env = {**clean_env(), "GIT_INDEX_FILE": str(Path(tmp) / "index")}
        git(path, "read-tree", "HEAD", env=env)
        git(path, "add", "-A", env=env)
        tree = git(path, "write-tree", env=env)
        sha = git(path, "commit-tree", tree, "-p", "HEAD", "-m", f"Brigade snapshot of uncommitted work in {path}", env=env)
    git(path, "update-ref", ref_name, sha)     # keeps the snapshot from being garbage-collected
    return sha, changed


def resolve_review_target(top: str, target: str, base: str) -> tuple[str, str, str, str, str | None]:
    """MR URL / !123 / 123 / branch → (ref to check out, source branch, target branch, target ref, MR url)."""
    target = target.strip()
    src, tgt, mr_url = target, base, None
    m = re.search(r"merge_requests/(\d+)", target) or re.fullmatch(r"!?(\d+)", target)
    if m:
        code, out = sh(Path(top), ["glab", "mr", "view", m.group(1), "--output", "json"])
        if code != 0 or "{" not in out:
            raise RuntimeError(f"glab could not read MR {m.group(1)}: {out[-300:]}")
        d = json.loads(out[out.index("{"):out.rindex("}") + 1])
        src, tgt, mr_url = d["source_branch"], base or d.get("target_branch"), d.get("web_url")
    if not tgt:
        head = git(top, "symbolic-ref", "-q", "--short", "refs/remotes/origin/HEAD", check=False)
        tgt = head.split("/", 1)[1] if "/" in head else "main"
    for b in {src, tgt}:
        sh(Path(top), ["git", "fetch", "-q", "origin", b])

    def ref_of(b: str) -> str:
        for cand in (f"origin/{b}", b):
            if subprocess.run(["git", "rev-parse", "--verify", "-q", cand + "^{commit}"], cwd=top,
                              capture_output=True).returncode == 0:
                return cand
        raise RuntimeError(f"branch {b!r} not found locally or on origin")
    return ref_of(src), src, tgt, ref_of(tgt), mr_url


# --------------------------------------------------------------------------- run


class Run:
    def __init__(self, run_id: str):
        self.id = run_id
        self.dir = RUNS_DIR / run_id
        self.state: dict = json.loads((self.dir / "state.json").read_text(encoding="utf-8"))
        self._lock = threading.RLock()
        self._ev_lock = threading.Lock()
        self._seq = self._count_events()
        self._thread: threading.Thread | None = None
        self.handles: dict[str, ProcessHandle] = {}
        self._heal_worktree_path()

    def _heal_worktree_path(self):
        """The app folder may have been moved/renamed: the worktree always lives in <run dir>/worktree."""
        want = str(self.dir / "worktree")
        if self.state.get("worktree") == want or self.state.get("worktree_external"):
            return
        self.state["worktree"] = want
        if Path(want).exists():
            git(self.state["repo"], "worktree", "repair", want, check=False)
        self.save()

    # ---- persistence ------------------------------------------------------

    def save(self):
        with self._lock:
            self.state["updated_at"] = datetime.now().isoformat(timespec="seconds")
            tmp = self.dir / "state.json.tmp"
            tmp.write_text(json.dumps(self.state, ensure_ascii=False, indent=2), encoding="utf-8")
            tmp.replace(self.dir / "state.json")

    def _count_events(self) -> int:
        f = self.dir / "events.jsonl"
        return sum(1 for _ in f.open(encoding="utf-8")) if f.exists() else 0

    def event(self, kind: str, text: str, step: str | None = None, member: str | None = None):
        with self._ev_lock:
            self._seq += 1
            rec = {"seq": self._seq, "ts": time.strftime("%H:%M:%S"), "step": step, "member": member,
                   "kind": kind, "text": text}
            with (self.dir / "events.jsonl").open("a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")

    def artifact(self, name: str, text: str):
        d = self.dir / "artifacts"
        d.mkdir(exist_ok=True)
        (d / f"{name}.md").write_text(text or "", encoding="utf-8")

    # ---- team helpers -----------------------------------------------------

    @property
    def team(self) -> dict:
        return self.state["team"]

    @property
    def settings(self) -> dict:
        return self.team.get("settings", {})

    def members(self, role: str) -> list[dict]:
        """Members of a role who work on this iteration (the lead's staffing), or the whole team before staffing."""
        staff = self.state.get("staff")
        return [m for m in self.team["members"] if m["role"] == role
                and (staff is None or role == "lead" or m["id"] in staff)]

    def member(self, member_id: str) -> dict:
        return next(m for m in self.team["members"] if m["id"] == member_id)

    def rules(self, m: dict) -> str:
        f = RULES_DIR / (m.get("rules") or "")
        return f.read_text(encoding="utf-8") if m.get("rules") and f.is_file() else "(none)"

    def human_notes(self) -> str:
        notes = self.state.get("human_notes") or []
        if not notes:
            return ""
        return "## Notes from the human owner (highest priority)\n" + "\n".join(f"- {n['text']}" for n in notes)

    def iteration(self) -> int:
        return int(self.state.get("iteration", 1))

    def gate(self) -> str:
        return self.state.get("plan_gate_override") or self.settings.get("plan_gate", "lead")

    def task_text(self, with_repos: bool = True) -> str:
        """Original task, plus history and the current follow-up request when there is one."""
        text = self.state["task"]
        for extra in ((self.repos_md() if with_repos else ""), self.resources_md()):
            if extra:
                text = text + "\n\n" + extra
        ups = self.state.get("followups") or []
        if not ups:
            return text
        parts = [text, "\n## What the team already delivered"]
        for h in self.state.get("history") or []:
            parts.append(f"### Round {h['iteration']}\n" + (h.get("lead_final") or h.get("impl_report") or "(no summary)")[:4000])
        cur = ups[-1]
        parts.append(f"\n## NEW follow-up request #{cur['iteration']} (this is what you must do now)\n{cur['text']}")
        if self.state.get("new_work_iter") == cur["iteration"]:
            parts.append("This is new work on a fresh branch; the earlier work stays on its own branch and merge request.")
        else:
            parts.append("Work on the existing branch; the previous changes are already committed there.")
        return "\n".join(parts)

    def ttype(self) -> str:
        return self.state.get("task_type") or "build"

    def intake_on(self) -> bool:
        if self.state.get("auto") or self.ttype() == "auto":
            return True
        if not self.settings.get("lead_intake", True):
            return False
        return self.ttype() != "quickfix" or bool(self.settings.get("intake_quickfix", False))

    def first_stage(self) -> str:
        """Where a task (or a follow-up) starts after the access check."""
        return "intake" if self.intake_on() else self._work_start()

    def fix_mode(self) -> bool:
        return bool(self.state.get("fix_mode"))

    def builds(self) -> bool:
        """True when this iteration changes code and goes through review (build, or fixing a reviewed MR)."""
        return self.ttype() == "build" or self.fix_mode()

    def _work_start(self) -> str:
        """Where the team's work starts for this task type."""
        t = self.ttype()
        if self.fix_mode():
            return "implement"
        if t in ("research", "review"):
            return t
        if t == "report":
            return "research" if self.members("researcher") and not self._research_items() else "produce"
        if t == "quickfix":
            return "implement"
        if (self.members("researcher") and self.settings.get("research_mode", "lead") == "always"
                and not self._research_items()):
            return "research"
        return "plan"

    def _research_items(self) -> list[dict]:
        return [x for x in self.state.get("research") or [] if x.get("iter", 1) == self.iteration()]

    def research_md(self) -> str:
        items = self._research_items()
        if not items:
            return ""
        return "## Research notes from the team's researchers\n" + "\n\n".join(
            f"### {x['member']} (research round {x['round']})\nQuestions: {x.get('questions', '')[:600]}\n\n{x['text'][:9000]}"
            for x in items)

    def can_research(self) -> bool:
        if not self.members("researcher") or self.settings.get("research_mode", "lead") == "never":
            return False
        rounds = {x["round"] for x in self._research_items()}
        return len(rounds) < int(self.settings.get("max_research_rounds", 1))

    def _to_review_or_mr(self):
        if self.members("reviewer") and self.builds():
            self.state["review_round"] = 1
            return self.go("review")
        self.event("status", "No review step for this task; the lead checks the work")
        self.go("lead_check")

    def brief(self) -> str:
        """The lead's team brief + the human's notes: the shared context every role receives."""
        b = (self.state.get("brief") or "").strip()
        if not b:
            b = "(no brief from the lead; follow the task and the approved plan)"
        notes = self.human_notes()
        return b + ("\n\n" + notes if notes else "")

    def test_gate_md(self) -> str:
        t = self.state.get("test_gate")
        if not t:
            return ""
        head = "PASSED" if t["ok"] else "FAILED"
        return (f"## Test gate (run by the orchestrator after the last commit): {head}\n"
                f"Command: `{t['cmd']}`\n```\n{t['output'][-3000:]}\n```")

    def env(self) -> dict:
        """User environment + the repo's own venv (so git hooks and agents use the repo's Python)."""
        return clean_env(self.state["repo"], self.state.get("repo_venv"))

    def lang(self) -> str:
        return self.settings.get("report_language", "English")

    # ---- calling an agent -------------------------------------------------

    def call(self, stage: str, m: dict, prompt: str, *, fresh: bool = False) -> dict:
        if (m.get("focus") or "").strip():
            prompt = f"## Your personal focus in this team\n{m['focus'].strip()}\n\n" + prompt
        task_job = (self.state.get("assignments") or {}).get(m["id"])
        if task_job and m["role"] != "lead":
            prompt = f"## Your assignment from the lead for this task\n{task_job}\n\n" + prompt
        with self._lock:
            step_id = f"{len(self.state['steps']) + 1:02d}-{stage}-{m['id']}"
            step = self._new_step(step_id, stage, m)
        session = None if fresh else self.state["sessions"].get(m["id"])
        return self._call(step, m, prompt, session)

    def _new_step(self, step_id: str, stage: str, m: dict) -> dict:
        step = {"id": step_id, "iter": self.iteration(), "stage": stage, "member": m["id"], "role": m["role"],
                "provider": m["provider"], "model": (m.get("model") or "default") + (f" · {m['effort']}" if m.get("effort") else ""),
                "status": "running", "started": time.strftime("%H:%M:%S"), "ended": None,
                "error": None, "cost_usd": None}
        self.state["steps"].append(step)
        self.save()
        return step

    def _call(self, step: dict, m: dict, prompt: str, session: str | None) -> dict:
        providers = load_providers()["providers"]
        step_id, stage = step["id"], step["stage"]
        granted = toolsmod.member_tools(self.state.get("tools") or [], m["role"], all_tools=(stage == "access"))
        try:
            agent_env = None
            if granted:   # one key per member: Brigade only answers for the tools granted to this member
                key = self.state.setdefault("agent_keys", {}).setdefault(m["id"], secrets.token_urlsafe(24))
                agentproxy.register(key, self.id, {g["id"]: g["params"] for g in granted}, self.state.get("worktree", ""))
                agent_env = {"BRIGADE_AGENT_SOCK": str(agentproxy.SOCK), "BRIGADE_AGENT_KEY": key}
                if m["provider"] == "agy" and toolsmod.needs_brigade_mcp(granted):
                    self._agy_mcp_config()
            inj = toolsmod.injection(m["provider"], providers[m["provider"]], m["role"], granted,
                                     self.dir / "mcp" / f"{m['id']}.json", agent_env)
            if m["provider"] == "claude":
                for r in self.state.get("resources") or []:
                    if r.get("status") == "linked":
                        inj["role_args"] = list(inj["role_args"]) + ["--add-dir", r["path"]]
        except CredentialError as exc:
            with self._lock:
                step.update(status="error", ended=time.strftime("%H:%M:%S"), error=str(exc))
                self.save()
            self.event("error", str(exc), step_id, m["id"])
            raise
        prompt += inj["prompt"]
        if inj.get("minutes_left") is not None:
            self.event("status", f"AWS credential valid for ~{inj['minutes_left']} min", step_id, m["id"])
        expired_seen = []

        def on_event(e):
            if granted and e["kind"] in ("tool_result", "error", "text") and RUNTIME_EXPIRED_RE.search(e["text"] or ""):
                expired_seen.append(e["text"][:200])
            self.event(e["kind"], e["text"], step_id, m["id"])
        handle = ProcessHandle()
        self.handles[step_id] = handle
        self.event("step_start", f"{m['id']} ({m['role']} · {m['provider']}/{m.get('model') or 'default'}) → {stage}",
                   step_id, m["id"])

        res = run_agent(
            provider=m["provider"],
            provider_cfg=providers[m["provider"]],
            prompt=prompt,
            model=m.get("model") or "",
            session_id=session,
            role=m["role"],
            cwd=Path(self.state["worktree"]),
            on_event=on_event,
            raw_log=self.dir / "raw" / f"{step_id}.jsonl",
            prompt_file=self.dir / "prompts" / f"{step_id}.md",
            timeout_s=int(self.settings.get("step_timeout_min", 45)) * 60,
            handle=handle,
            effort=m.get("effort") or "",
            extra_env=inj["env"],
            base_env=self.env(),
            role_args_override=inj["role_args"],
        )
        if (not res.ok and res.empty_answer and res.session_id and not handle.cancelled
                and self.state["status"] == "running"):
            blocked = f" Some actions were blocked: {', '.join(res.denied)}; do without them." if res.denied else ""
            self.event("status", "The agent ended without a final answer; asking it once to finish." + blocked, step_id, m["id"])
            nudge = ("Your previous turn ended without a final answer." + blocked +
                     " Continue the same task from where you stopped and end with the final message in the exact format "
                     "the instructions asked for.")
            res2 = run_agent(
                provider=m["provider"], provider_cfg=providers[m["provider"]], prompt=nudge, model=m.get("model") or "",
                session_id=res.session_id, role=m["role"], cwd=Path(self.state["worktree"]), on_event=on_event,
                raw_log=self.dir / "raw" / f"{step_id}.retry.jsonl", prompt_file=self.dir / "prompts" / f"{step_id}.retry.md",
                timeout_s=int(self.settings.get("step_timeout_min", 45)) * 60, handle=handle, effort=m.get("effort") or "",
                extra_env=inj["env"], base_env=self.env(), role_args_override=inj["role_args"])
            if res2.ok or res2.text:
                res2.cost_usd = (res.cost_usd or 0) + (res2.cost_usd or 0) if (res.cost_usd or res2.cost_usd) else None
                res = res2
        self.handles.pop(step_id, None)
        with self._lock:
            if res.session_id:
                self.state["sessions"][m["id"]] = res.session_id
            step.update(status="ok" if res.ok else "error", ended=time.strftime("%H:%M:%S"),
                        error=res.error, cost_usd=res.cost_usd)
            self.save()
        self.artifact(step_id, res.text)
        self.event("step_end", "ok" if res.ok else f"failed: {res.error}", step_id, m["id"])
        if expired_seen and self.state["status"] == "running":
            with self._lock:
                step.update(status="error", error="credential expired during the step")
                self.save()
            raise CredentialError("Credential expired while the agent was running: " + expired_seen[0],
                                  [g["id"] for g in granted if toolsmod.catalog().get(g["id"], {}).get("kind") == "aws"])
        return {"ok": res.ok, "text": res.text, "error": res.error, "step": step_id}

    # ---- control ----------------------------------------------------------

    def start(self):
        if self._thread and self._thread.is_alive():
            return
        self._thread = threading.Thread(target=self._loop, daemon=True, name=f"run-{self.id}")
        self._thread.start()

    def _loop(self):
        handlers = {
            "access": self.do_access, "post_intake": self.do_post_intake, "lead_check": self.do_lead_check, "plan": self.do_plan, "lead_gate": self.do_lead_gate, "plan_revise": self.do_plan_revise,
            "human_plan": self.do_human_plan, "implement": self.do_implement, "review": self.do_review,
            "fix": self.do_fix, "arbitrate": self.do_arbitrate, "research": self.do_research, "tests": self.do_tests, "intake": self.do_intake,
            "staff": self.do_staff, "produce": self.do_produce, "mr": self.do_mr, "lead_final": self.do_lead_final,
            "deliver": self.do_deliver,
        }
        try:
            while self.state["status"] == "running":
                stage = self.state["stage"]
                if stage == "done":
                    self.state["status"] = "done"
                    self.event("status", "Run finished ✔")
                    break
                handlers[stage]()
                self.save()
        except CredentialError as exc:
            self.wait_credentials(str(exc), exc.tools)
        except Exception as exc:  # unexpected bug: park the run so the human can retry
            self.wait("error", f"Unexpected error in stage '{self.state['stage']}': {exc}", ["retry", "abort"])
        for key in (self.state.get("agent_keys") or {}).values():
            agentproxy.unregister(key)
        self.save()

    def wait(self, kind: str, message: str, options: list[str], **extra):
        self.state["status"] = "waiting"
        self.state["waiting"] = {"kind": kind, "message": message, "options": options, **extra}
        self.event("waiting", message)
        self.save()

    def go(self, stage: str):
        self.state["stage"] = stage
        self.event("stage", stage)

    def cancel(self):
        self.state["status"] = "cancelled"
        self.state["waiting"] = None
        for h in list(self.handles.values()):
            threading.Thread(target=h.kill, daemon=True).start()
        self.event("status", "Run cancelled by human")
        self.save()

    def _ensure_worktree(self):
        wt = Path(self.state["worktree"])
        if wt.exists():
            return
        git(self.state["repo"], "worktree", "prune", check=False)
        if self.state.get("fix_branch"):
            git(self.state["repo"], "worktree", "add", "-q", str(wt), self.state["fix_branch"])
        elif self.state.get("review_ref"):
            git(self.state["repo"], "worktree", "add", "-q", "--detach", str(wt), self.state["review_ref"])
        else:
            git(self.state["repo"], "worktree", "add", "-q", str(wt), self.state["branch"])
        self.state["worktree_removed"] = False
        self._mirror_resources()
        self.event("status", f"Worktree re-created from branch {self.state['branch']}")

    def _join_old_thread(self):
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=15)

    def resume(self, note: str = ""):
        """Continue a cancelled run from the stage where it stopped. Sessions are kept."""
        if self.state["status"] != "cancelled":
            raise RuntimeError("only a cancelled run can be resumed")
        self._join_old_thread()
        self._ensure_worktree()
        self._ensure_extra_worktrees()
        if note.strip():
            self.state.setdefault("human_notes", []).append({"stage": self.state["stage"], "text": note.strip()})
        self.state.update(status="running", waiting=None)
        self.event("human", f"[resume] {note.strip()}" if note.strip() else "[resume]")
        self.event("status", f"Resuming at stage '{self.state['stage']}'")
        self.save()
        self.start()

    PRE_WORK = ("access", "intake", "post_intake", "staff")

    def restaff_info(self, latest: bool = False) -> dict:
        """What the human needs to re-staff a stopped task."""
        team = load_team(self.state["team_name"]) if latest else self.team
        st = self.state.get("staffing") or {}
        prop = self.state.get("proposal") or {}
        started = self.state["stage"] not in self.PRE_WORK
        return {"roster": [{"id": m["id"], "role": m["role"], "provider": m["provider"], "model": m.get("model") or "",
                            "focus": m.get("focus") or ""} for m in team["members"] if m["role"] != "lead"],
                "playbook": st.get("playbook") or prop.get("playbook") or "",
                "staff": st.get("staff") or prop.get("staff") or {},
                "brief": self.state.get("brief") or prop.get("brief") or "",
                "playbooks": {k: PLAYBOOKS[k] for k in self._allowed_playbooks()},
                "playbook_locked": started, "stage": self.state["stage"]}

    def restaff(self, playbook: str, staff: dict, brief: str = "", reload_team: bool = False,
                resume: bool = False, note: str = ""):
        """Change who works on a stopped task (and, before the team started, the playbook), then optionally resume."""
        if self.state["status"] != "cancelled":
            raise RuntimeError("Stop the task first, then re-staff it")
        if reload_team:
            self.state["team"] = load_team(self.state["team_name"])
        started = self.state["stage"] not in self.PRE_WORK
        cur_pb = (self.state.get("staffing") or {}).get("playbook") or (self.state.get("proposal") or {}).get("playbook")
        if started and playbook and cur_pb and playbook != cur_pb:
            raise RuntimeError(f"The team already started ({self.state['stage']}): the playbook stays {cur_pb}. "
                               "Change the people only, or start a follow-up / new task for another kind of work.")
        prop = {**(self.state.get("proposal") or {}), "playbook": playbook or cur_pb or "build",
                "staff": {k: (v or "").strip() for k, v in (staff or {}).items()}, "edited": True}
        if brief.strip():
            prop["brief"] = brief.strip()
        prop, problem = self._normalize_proposal(prop)
        if problem:
            raise RuntimeError(problem)
        self.state["proposal"] = prop
        if not started:
            self.state["stage"] = "staff"          # do_staff prepares the working copy for the (new) playbook
        else:
            self.state["staff"] = list(prop["staff"])
            self.state["assignments"] = {k: v for k, v in prop["staff"].items() if v}
            if prop.get("brief"):
                self.state["brief"] = prop["brief"]
            self.state["staffing"] = {**(self.state.get("staffing") or {}), "staff": prop["staff"], "by": "you",
                                      "auto_added": prop.get("auto_added", [])}
            devs = [m["id"] for m in self.members("dev")]
            plans = self.state.get("plans") or {}
            if self.state["stage"] in ("plan", "plan_revise", "lead_gate", "human_plan") and any(d not in plans for d in devs):
                # a new dev joined before a plan was approved: plans are made again by the devs now on the task
                self.state["plans"] = {d: p for d, p in plans.items() if d in devs}
                self.state["stage"] = "plan"
            if devs and self.state.get("chosen_dev") not in devs:
                self.state["chosen_dev"] = devs[0]
        self.event("human", "[re-staffed] " + (", ".join(prop["staff"]) or "lead only")
                   + (f" · added {', '.join(prop['auto_added'])} (the playbook needs them)" if prop.get("auto_added") else ""))
        self.save()
        if resume:
            self.resume(note)

    def followup(self, text: str, plan_gate: str = "", reload_team: bool = False, grants: list | None = None,
                 review_staffing: bool | None = None, outputs: list | None = None, output_note: str = "",
                 resources: list | None = None, repos: list | None = None):
        """Give the team a new request on the same branch / sessions / MR."""
        if self.state["status"] != "done":
            raise RuntimeError("follow-ups are only possible on a finished run")
        if not text.strip():
            raise RuntimeError("empty follow-up request")
        if self.state.get("worktree_external") and Path(self.state["worktree"]).exists() and \
                git(Path(self.state["worktree"]), "status", "--porcelain", check=False):
            raise RuntimeError(f"You have uncommitted changes in {self.state['worktree']}. Commit or stash them first, "
                               "so the team does not mix its work with yours.")
        self._join_old_thread()
        self._ensure_worktree()
        self._ensure_extra_worktrees()
        st = self.state
        for r in st.get("extra_repos") or []:
            r["iter_base_sha"] = git(r["worktree"], "rev-parse", "HEAD")
        st.setdefault("history", []).append({
            "iteration": self.iteration(), "approved_plan": st.get("approved_plan"),
            "impl_report": st.get("impl_report"), "lead_final": st.get("lead_final"),
            "chosen_dev": st.get("chosen_dev"), "fix_reports": st.get("fix_reports", []),
            "brief": st.get("brief"), "task_type": st.get("task_type"), "staffing": st.get("staffing"),
            "outputs_wanted": st.get("outputs_wanted"), "delivered": st.get("delivered"),
        })
        nxt = self.iteration() + 1
        st.setdefault("followups", []).append({"iteration": nxt, "text": text.strip(),
                                                "at": datetime.now().isoformat(timespec="seconds")})
        if reload_team:
            st["team"] = load_team(st["team_name"])
        st.update(iteration=nxt, iter_base_sha=git(st["worktree"], "rev-parse", "HEAD"),
                  plan_gate_override=plan_gate if plan_gate in ("lead", "human", "skip") else None,
                  plans={}, approved_plan=None, lead_notes=None, lead_assessment=None, impl_report=None,
                  fix_reports=[], plan_round=0, review_round=0, extra_review_rounds=0, lead_final=None,
                  test_gate=None, arbitrations=0, arbitration=None, mr_facts=None, tester_report=None,
                  fix_mode=False, assignments={}, push_ok=False, brief=None, staff=None, staffing=None,
                  proposal=None, produce_reports=[], redo_count=0, lead_checks=0, lead_check=None,
                  lead_check_history=[], lead_feedback=None, accepted_by_human=False, mr_update_ok=False,
                  git_ops_count=0,
                  human_notes=[], status="running", waiting=None, expiry_ack=False, access=None)
        if grants is not None:
            st["tools"] = grants
        if review_staffing is not None:
            st["review_staffing"] = bool(review_staffing)
        if resources:
            self.add_resources(resources)
        if repos:
            self.add_repos(repos)
        st["outputs_wanted"] = [o for o in outputs or [] if o in OUTPUT_KINDS]
        st["output_note"] = (output_note or "").strip()
        st["delivered"] = None
        st["extra_produce"] = False
        st["stage"] = "access" if st.get("tools") else self.first_stage()
        self.event("human", f"[follow-up #{nxt}] {text.strip()}")
        self.event("stage", st["stage"])
        self.save()
        self.start()

    def cleanup_worktree(self) -> str:
        """Remove the git worktree (the branch and its commits stay in the repo)."""
        if self.state.get("worktree_external"):
            raise RuntimeError(f"{self.state['worktree']} is your worktree now; remove it yourself with git worktree remove")
        wt = Path(self.state["worktree"])
        if wt.exists():
            git(self.state["repo"], "worktree", "remove", "--force", str(wt))
        git(self.state["repo"], "worktree", "prune", check=False)
        self.state["worktree_removed"] = True
        self.event("status", f"Worktree removed. Branch {self.state['branch']} is kept.")
        self.save()
        return self.state["branch"]

    def delete_plan(self) -> dict:
        """What deleting this task removes, and which local branches are kept because only they hold the work."""
        top, wt = self.state["repo"], Path(self.state["worktree"])
        local = [b for b in {self.state.get("own_branch"), self.state.get("fix_branch"), f"outsource/{self.id}",
                             f"brigade/{self.id}", f"outsource/{self.id}-fix", f"brigade/{self.id}-fix"} if b]
        if self.state.get("branch", "").startswith(("outsource/", "brigade/")):
            local.append(self.state["branch"])
        delete, keep = [], []
        for b in sorted(set(local)):
            sha = git(top, "rev-parse", "--verify", "-q", f"refs/heads/{b}", check=False)
            if not sha:
                continue
            # safe to delete only if its commits are on some remote branch
            on_remote = bool(git(top, "branch", "-r", "--contains", sha, check=False).strip())
            unique = int(git(top, "rev-list", "--count", sha, "--not", "--remotes", check=False) or 0)
            (delete if on_remote or unique == 0 else keep).append(b)
        if self.state.get("worktree_external"):
            keep = sorted(set(keep + delete + [self.state.get("branch", "")]) - {""})
            delete = []
            return {"run_dir": str(self.dir), "worktree": None, "kept_worktree": str(wt),
                    "delete_branches": [], "keep_branches": keep}
        return {"run_dir": str(self.dir), "worktree": str(wt) if wt.exists() else None,
                "delete_branches": delete, "keep_branches": keep}

    def delete(self) -> dict:
        if self.state["status"] == "running":
            raise RuntimeError("stop the task before deleting it")
        plan = self.delete_plan()
        top = self.state["repo"]
        for r in self.state.get("extra_repos") or []:
            if not self.state.get("worktree_external"):
                git(r["repo"], "worktree", "remove", "--force", r["worktree"], check=False)
            git(r["repo"], "worktree", "prune", check=False)
            sha = git(r["repo"], "rev-parse", "--verify", "-q", f"refs/heads/{r['branch']}", check=False)
            unique = int(git(r["repo"], "rev-list", "--count", sha, "--not", "--remotes", check=False) or 0) if sha else 0
            if sha and unique == 0 and not self.state.get("worktree_external"):
                git(r["repo"], "branch", "-D", r["branch"], check=False)
            elif sha:
                plan.setdefault("keep_branches", []).append(f"{r['name']}:{r['branch']}")
            for b in git(r["repo"], "for-each-ref", "--format=%(refname:short)",
                         f"refs/heads/brigade-backup/{self.id}-*", check=False).split():
                git(r["repo"], "branch", "-D", b, check=False)
        if plan["worktree"]:
            git(top, "worktree", "remove", "--force", plan["worktree"], check=False)
        git(top, "worktree", "prune", check=False)
        for b in plan["delete_branches"]:
            git(top, "branch", "-D", b, check=False)
        for b in git(top, "for-each-ref", "--format=%(refname:short)", f"refs/heads/brigade-backup/{self.id}-*",
                     check=False).split():
            git(top, "branch", "-D", b, check=False)   # backups made before the lead's git operations
        git(top, "update-ref", "-d", f"refs/brigade/snapshots/{self.id}", check=False)
        shutil.rmtree(self.dir, ignore_errors=True)
        return plan

    def answer(self, action: str, text: str = "", choice: str | None = None, data: dict | None = None):
        """Apply the human's answer to a waiting run, then resume."""
        w = self.state.get("waiting") or {}
        kind = w.get("kind")
        text = (text or "").strip()
        if action == "abort":
            self.cancel()
            return
        if text and action != "answer":
            self.state.setdefault("human_notes", []).append({"stage": self.state["stage"], "text": text})
        self.event("human", f"[{action}] {text}" if text else f"[{action}]")

        if kind == "lead_question" and action == "answer":
            back = w.get("return_stage") or "lead_gate"
            self.state.setdefault("human_notes", []).append({"stage": back, "text": text})
            if back == "lead_gate":
                self.state["lead_followup"] = text
            self.go(back)
        elif kind == "push_confirm":
            if action == "push":
                self.state["push_ok"] = True
                self.state["push_mode"] = (data or {}).get("mode", "asis")
                self.state["push_message"] = (data or {}).get("message", "")
            elif action == "skip_push":
                self.state["push_skipped"] = True
        elif kind == "no_dev" and action == "review_only":
            self.go("review")
        elif kind == "staffing":
            if action == "approve":
                self.go("staff")
            elif action == "edit":
                self.state["proposal"] = {**(self.state.get("proposal") or {}), **(data or {}), "edited": True}
                self.go("staff")
            elif action == "revise":
                self.go("intake")
        elif kind == "repo_request":
            if action == "add_repos":
                items = [x for x in (data or {}).get("repos") or [] if str(x.get("path") or "").strip()]
                added = self.add_repos(items)
                asked = {r["ref"] for r in w.get("requests") or []}
                self.state.setdefault("repos_declined", []).extend(sorted(asked - {str(x.get("ref")) for x in items}))
                self.event("status", "Repos added: " + (", ".join(added) or "none"))
            else:
                self.state.setdefault("repos_declined", []).extend(r["ref"] for r in w.get("requests") or [])
            self.state["repo_requests_done"] = True
            self.go("post_intake")
        elif kind == "tool_request":
            if action == "grant_tools":
                new = toolsmod.normalize_grants((data or {}).get("tools") or [])
                cur = {g["id"]: g for g in self.state.get("tools") or []}
                for g in new:
                    old = cur.get(g["id"])
                    cur[g["id"]] = {**g, "roles": sorted(set(g["roles"]) | set(old["roles"] if old else []))}
                self.state["tools"] = list(cur.values())
                asked = {t["id"] for t in w.get("requests") or []}
                self.state.setdefault("tools_declined", []).extend(sorted(asked - {g["id"] for g in new}))
                self.state["tool_requests_done"] = True
                self.event("status", "You granted: " + (", ".join(f"{g['id']} → {', '.join(g['roles'])}" for g in new) or "nothing"))
                self.state["after_access"] = "post_intake"
                self.go("access" if new else "post_intake")
            elif action == "skip_tools":
                self.state.setdefault("tools_declined", []).extend(t["id"] for t in w.get("requests") or [])
                self.state["tool_requests_done"] = True
                self.go("post_intake")
        elif kind == "lead_check_human":
            if action == "answer":
                if text:
                    self.state.setdefault("human_notes", []).append({"stage": "lead_check", "text": text})
                self.go("lead_check")
            elif action == "send_to_dev":
                self.state["lead_feedback"] = text or (self.state.get("lead_check") or {}).get("text", "")
                self.go("fix")
            elif action == "accept_anyway":
                self.state["accepted_by_human"] = True
                self.event("status", "You accepted the work as it is")
                self.go("mr")
        elif kind == "base_choice":
            if action == "use_lead_base":
                self.state["base_override_ok"] = True
            elif action == "keep_my_base":
                self.state["proposal"] = {**(self.state.get("proposal") or {}), "base": ""}
            self.go("staff")
        elif kind == "mr_update_confirm":
            if action == "confirm_update":
                self.state["mr_update_ok"] = True
            elif action == "skip_push":
                self.state["push_skipped"] = True
        elif kind == "team_problem" and action == "reload_retry":
            self.state["team"] = load_team(self.state["team_name"])
            self.event("status", "Reloaded the team from the Team page")
            self.go("intake")
        elif kind == "plan_approval":
            dev = choice or self.state.get("chosen_dev") or next(iter(self.state["plans"]), None)
            self.state["chosen_dev"] = dev
            if action == "approve":
                self.state["approved_plan"] = self.state["plans"].get(dev, "")
                self.go("implement")
            elif action == "revise":
                self.state["revise_feedback"] = text or "Please improve the plan."
                self.go("plan_revise")
        elif kind == "review_exhausted":
            if action == "approve_anyway":
                self.go("lead_check")
            elif action == "more_round":
                self.state["extra_review_rounds"] = self.state.get("extra_review_rounds", 0) + 1
                self.go("fix")
        elif kind == "access":
            if action == "drop_failed":
                gone = set(w.get("failed") or [])
                self.state["tools"] = [g for g in self.state.get("tools") or [] if g["id"] not in gone]
                self.event("status", f"Dropped tools: {', '.join(sorted(gone))}")
                if self.state["stage"] == "access":
                    self.state["expiry_ack"] = False
            elif action == "continue_anyway":
                self.state["expiry_ack"] = True
                if self.state["stage"] == "access" and w.get("report"):
                    self.go(self.state.pop("after_access", None) or self.first_stage())
            # recheck: same stage runs again (credentials are fetched fresh)
        elif kind == "commit_failed" and action == "commit_no_verify":
            self.state["commit_no_verify"] = True
            self.event("status", "You allowed one commit without pre-commit hooks (--no-verify)")
        elif kind == "error" and action == "retry":
            pass  # same stage again
        elif kind == "no_changes" and action == "ask_lead":
            self.go("lead_check")
        elif kind == "lead_final_done":
            pass
        self.state["waiting"] = None
        self.state["status"] = "running"
        self.save()
        self.start()

    # ---- stages -----------------------------------------------------------

    def _logins(self, tool_ids: list[str]) -> dict:
        cat = toolsmod.catalog()
        out = {}
        for g in self.state.get("tools") or []:
            if g["id"] in tool_ids and cat.get(g["id"], {}).get("login"):
                out[g["id"]] = toolsmod.fill(cat[g["id"]]["login"], g["params"])
        return out

    def wait_credentials(self, message: str, tool_ids: list[str]):
        self.wait("access", message + " Sign in again, then click Recheck: the task re-runs this exact step.",
                  ["recheck", "drop_failed", "abort"], failed=tool_ids, logins=self._logins(tool_ids))

    def do_intake(self):
        lead = self.members("lead")[0]
        team = [m for m in self.team["members"] if m["role"] != "lead"]
        roster = "\n".join(f"- {m['id']} · {m['role']} · {m['provider']}/{m.get('model') or 'default'}"
                           + (f" · focus: {m['focus'].strip()}" if (m.get("focus") or "").strip() else "")
                           for m in team) or "(no one else)"
        allowed = self._allowed_playbooks()
        books = "\n".join(f"- **{k}**: {PLAYBOOKS[k]}" for k in allowed)
        forced = ""
        if not self.state.get("auto"):
            forced = (f"\nThe human fixed the playbook for this task: **{self.state.get('forced_type')}**"
                      + (" (or **fix** if they now want the review findings fixed)" if "fix" in allowed else "") + ".")
        r = self.call("intake", lead, render("intake", member_id=lead["id"], rules=self.rules(lead), title=self.state["title"],
                                             task=self.task_text(False), human_notes=self.human_notes(), roster=roster,
                                             repos=self._repos_intake_md(),
                                             playbooks=books, forced=forced, conventions=self._conventions(),
                                             mr_context=self._mr_context(), outputs=self.outputs_md(),
                                             tools=self._tools_md(), base_branch=self.state["base_branch"],
                                             language=self.lang()))
        if self.state["status"] != "running":
            return
        self._revert_readonly("The lead")
        if not r["ok"]:
            return self.wait("error", f"The lead could not read the task: {r['error']}", ["retry", "abort"])
        text = r["text"]
        self.artifact(f"intake-{self.iteration()}", text)
        if (parse_block(text, "DECISION") or "GO").upper().startswith("ASK"):
            q = parse_block(text, "QUESTIONS") or text
            return self.wait("lead_question", "Before starting, the lead has questions for you.", ["answer", "abort"],
                             questions=q, return_stage="intake")
        ids = {m["id"] for m in team}
        staff = {}
        for line in (parse_block(text, "STAFF") or parse_block(text, "ASSIGN") or "").splitlines():
            mm = re.match(r"\s*[-*]\s*`?([\w.-]+)`?\s*[:—-]\s*(.*)", line)
            if mm and mm.group(1) in ids:
                staff[mm.group(1)] = (staff.get(mm.group(1), "") + " " + mm.group(2)).strip()
        prop = {"playbook": (parse_block(text, "PLAYBOOK") or "").strip().lower().split(" ")[0].strip("*`."),
                "target": _none_to_empty((parse_block(text, "TARGET") or "").split("\n")[0].strip("`* ")),
                "branch": _none_to_empty((parse_block(text, "BRANCH") or "").split("\n")[0].strip("`* ")),
                "base": _none_to_empty((parse_block(text, "BASE") or "").split("\n")[0].strip("`* ")),
                "new_branch": (parse_block(text, "NEW_BRANCH") or "").strip().lower().startswith("yes"),
                "mr_title": _none_to_empty((parse_block(text, "MR_TITLE") or "").split("\n")[0].strip("`* ")), "why": _none_to_empty(parse_block(text, "WHY")),
                "brief": _none_to_empty(parse_block(text, "BRIEF")), "research": _none_to_empty(parse_block(text, "RESEARCH")),
                "staff": staff, "tools": self._parse_tool_requests(parse_block(text, "TOOLS") or "", team),
                "repos": self._parse_repo_requests(parse_block(text, "REPOS") or ""),
                "note": text}
        prop, problem = self._normalize_proposal(prop)
        self.state["proposal"] = prop
        if problem:
            return self.wait("team_problem", problem, ["reload_retry", "abort"])
        self.state["tool_requests_done"] = False
        self.state["repo_requests_done"] = False
        self.do_post_intake()

    # ---- tools the lead asks for ------------------------------------------

    def _tools_md(self) -> str:
        cat = toolsmod.catalog()
        if not cat:
            return "(no tools are set up)"
        granted = {g["id"]: g for g in self.state.get("tools") or []}
        lines = []
        for tid, t in cat.items():
            g = granted.get(tid)
            now = f"granted to: {', '.join(g['roles'])}" if g else "not granted"
            lines.append(f"- `{tid}` ({t.get('label', tid)}): {t.get('description', '')} — {now}")
        return "\n".join(lines)

    def _parse_tool_requests(self, block: str, team: list[dict]) -> list[dict]:
        """'- aws: res-1, dev — why' → [{id, roles, why}] for tools that are not yet granted to those roles."""
        cat = toolsmod.catalog()
        by_id = {m["id"]: m["role"] for m in team} | {self.members("lead")[0]["id"]: "lead"}
        granted = {toolsmod.canonical_grant(g)["id"]: set(g["roles"]) for g in self.state.get("tools") or []}
        out = []
        for line in block.splitlines():
            mm = re.match(r"\s*[-*]\s*`?([\w.-]+)`?\s*:\s*(.*)", line)
            if not mm or mm.group(1) not in cat:
                continue
            alias = cat[mm.group(1)].get("alias_of")
            tid = alias or mm.group(1)
            who, why = (re.split(r"\s+(?:—|–|-)\s+", mm.group(2), maxsplit=1) + [""])[:2]
            roles = set()
            for tok in re.split(r"[,\s]+", who.strip("`* ")):
                tok = tok.strip("`*.").lower()
                if tok in by_id:
                    roles.add(by_id[tok])
                elif tok.rstrip("s") in toolsmod.ROLES:
                    roles.add(tok.rstrip("s"))
            roles = roles or set(toolsmod.default_roles(cat[tid]))
            missing = roles - granted.get(tid, set())
            if missing:
                out.append({"id": tid, "roles": sorted(granted.get(tid, set()) | roles),
                            "new_roles": sorted(missing), "why": _none_to_empty(why.strip()),
                            **({"params": dict(cat[mm.group(1)]["params_forced"])} if alias else {})})
        return out

    def _find_repo(self, ref: str) -> str:
        """A path, or a repo name the lead knows from the request: look next to the primary repo."""
        ref = ref.strip().strip("`*")
        p = Path(ref).expanduser()
        if p.is_absolute() or ref.startswith(("~", ".")):
            return str(p) if p.is_dir() else ""
        here = Path(self.state["repo"]).parent
        for d in (here / ref, here.parent / ref, *(here.parent.glob(f"*/{ref}"))):
            if d.is_dir() and (d / ".git").exists():
                return str(d)
        return ""

    def _parse_repo_requests(self, block: str) -> list[dict]:
        """'- repo-b (base develop) — why' → [{ref, path, base, why}] for repos not yet in the task."""
        have = {self.state["repo"]} | {r["repo"] for r in self.state.get("extra_repos") or []}
        out = []
        for line in block.splitlines():
            m = re.match(r"\s*[-*]\s*`?([^\s`]+)`?\s*(.*)$", line)
            if not m or m.group(1).lower() in ("none", "n/a"):
                continue
            rest = m.group(2)
            base = (re.search(r"base[:= ]\s*`?([\w./-]+)`?", rest) or [None, ""])[1]
            take = (re.search(r"branch[:= ]\s*`?([\w./-]+)`?", rest) or [None, ""])[1]
            why = (re.split(r"\s+(?:—|–|-)\s+", rest, maxsplit=1) + [""])[1].strip()
            path = self._find_repo(m.group(1))
            top = git(path, "rev-parse", "--show-toplevel", check=False) if path else ""
            if top and top in have:
                continue
            out.append({"ref": m.group(1), "path": top or path, "base": base, "branch": take, "why": why})
        return out

    def _tool_defaults(self, tid: str) -> dict:
        """Params for a tool the lead asks for: this task's grant, else the team's default tools, else the catalog."""
        for g in (self.state.get("tools") or []) + list(self.settings.get("tools") or []):
            g = toolsmod.canonical_grant(g)
            if g.get("id") == tid:
                return dict(g.get("params") or {})
        return {}

    def do_post_intake(self):
        prop = self.state.get("proposal") or {}
        rasks = [r for r in prop.get("repos") or [] if r["ref"] not in (self.state.get("repos_declined") or [])]
        if rasks and not self.state.get("repo_requests_done"):
            return self.wait("repo_request", "The lead says this task also needs changes in other repositories. "
                             "Add them (each gets its own worktree, branch and merge request), or continue without.",
                             ["add_repos", "skip_repos", "abort"], requests=rasks)
        declined = set(self.state.get("tools_declined") or [])
        role_of = {m["id"]: m["role"] for m in self.team["members"]}
        working = {"lead"} | {role_of[k] for k in prop.get("staff") or {} if k in role_of}
        asks = []
        for t in prop.get("tools") or []:
            need = [r for r in t.get("new_roles") or t["roles"] if r in working]
            if t["id"] not in declined and need:
                asks.append({**t, "new_roles": need, "roles": sorted(set(t["roles"]) - (set(t.get("new_roles") or []) - set(need)))})
        if asks and not self.state.get("tool_requests_done"):
            cat = toolsmod.catalog()
            for t in asks:
                t["label"] = cat[t["id"]].get("label", t["id"])
                t["params"] = {**self._tool_defaults(t["id"]), **(t.get("params") or {})}   # the UI adds catalog defaults
            return self.wait("tool_request", "The lead asks for tools for this task. Grant them, or continue without.",
                             ["grant_tools", "skip_tools", "abort"], requests=asks)
        if self.state.get("review_staffing"):
            return self.wait("staffing", "The lead proposes how to staff this task. Approve it, edit it, or send it back.",
                             ["approve", "edit", "revise", "abort"], proposal=prop,
                             roster=[{"id": m["id"], "role": m["role"], "provider": m["provider"], "model": m.get("model") or "",
                                      "focus": m.get("focus") or ""} for m in self.team["members"] if m["role"] != "lead"],
                             playbooks={k: PLAYBOOKS[k] for k in self._allowed_playbooks()})
        self.go("staff")

    def _allowed_playbooks(self) -> list[str]:
        has_review = bool(self.state.get("review_ref")) and self.iteration() > 1
        books = [k for k in PLAYBOOKS if k != "fix" or has_review]
        if not self.state.get("auto"):
            ft = self.state.get("forced_type") or self.ttype()
            books = [ft] + (["fix"] if ft == "review" and has_review else [])
        return books

    def _normalize_proposal(self, prop: dict) -> tuple[dict, str | None]:
        """Make the lead's (or the human's edited) staffing valid: known playbook, real members, needed roles."""
        allowed = self._allowed_playbooks()
        pb = (prop.get("playbook") or "").lower()
        if pb == "fix" and "fix" not in allowed:
            pb = "build"
        if pb not in allowed:
            pb = allowed[0] if not self.state.get("auto") else ("review" if pb == "fix" else "build")
        team = {m["id"]: m for m in self.team["members"] if m["role"] != "lead"}
        roles = PLAYBOOK_ROLES[pb]
        staff = {k: (v or "").strip() for k, v in (prop.get("staff") or {}).items() if k in team and team[k]["role"] in roles}
        added = []
        for need in PLAYBOOK_NEEDS[pb]:
            options = need.split("|")
            if any(team[k]["role"] in options for k in staff):
                continue
            pick = next((m for m in team.values() if m["role"] in options), None)
            if not pick:
                return {**prop, "playbook": pb, "staff": staff}, (
                    f"The lead chose the **{pb}** playbook, which needs a {' or '.join(options)}, but the team has none. "
                    "Add one on the Team page, then click “Reload team and retry”.")
            staff[pick["id"]] = ""
            added.append(pick["id"])
        return {**prop, "playbook": pb, "staff": staff, "auto_added": added}, None

    def do_staff(self):
        prop, problem = self._normalize_proposal(self.state.get("proposal") or {})
        if problem:
            return self.wait("team_problem", problem, ["reload_retry", "abort"])
        pb = prop["playbook"]
        self.state["staff"] = list(prop["staff"])
        self.state["assignments"] = {k: v for k, v in prop["staff"].items() if v}
        if prop.get("brief"):
            self.state["brief"] = prop["brief"]
            self.artifact("brief", prop["brief"])
        self.state["staffing"] = {"playbook": pb, "why": prop.get("why", ""), "staff": prop["staff"],
                                  "by": "you" if prop.get("edited") else "lead", "auto_added": prop.get("auto_added", [])}
        self.event("status", f"Playbook: {pb} · staff: {', '.join(prop['staff']) or 'lead only'}"
                             + (f" · {prop['why']}" if prop.get("why") else "")
                             + (f" · added {', '.join(prop['auto_added'])} (the playbook needs them)" if prop.get("auto_added") else ""))
        # prepare the working copy for this playbook
        if pb == "review":
            err = self._prepare_review(prop.get("target", ""))
            if err:
                return self.wait("lead_question", err, ["answer", "abort"], questions=err, return_stage="intake")
            self.state["task_type"] = "review"
        elif pb == "fix" or (pb in ("build", "quickfix") and self.state.get("review_ref")):
            self.state["task_type"] = "review"
            self._start_fix_mode()
        elif pb in ("build", "quickfix"):
            self._ensure_build_branch()
            bases, brs = self._spec_map(prop.get("base", "")), self._spec_map(prop.get("branch", ""))
            if prop.get("new_branch") and any(self._commits_in(c) or c.get("mr_url") for _, c in self._repos()):
                if self._start_new_work(bases) == "error":
                    return
            elif self._apply_bases(bases) == "wait":
                return
            blocked = self._takeover_blockers(brs)
            if blocked:
                return self.wait("error", blocked, ["retry", "abort"])
            self._name_branches(brs)
            if prop.get("mr_title") and not self.state.get("mr_url"):
                self.state["mr_title"] = prop["mr_title"]
            self.state["task_type"] = pb
        else:  # research, report: nothing is committed
            self._detach_if_unused()
            self.state["task_type"] = pb
        self.state["proposal"] = None
        rq = prop.get("research", "")
        if rq and self.can_research():
            self.state["research_questions"] = rq
            return self.go("research")
        self.go(self._work_start())

    # ---- working copy per playbook -------------------------------------------
    def _own_branch(self) -> str:
        return self.state.get("own_branch") or f"outsource/{self.id}"

    def _mr_context(self) -> str:
        """MRs mentioned in the request (URL, !123, project!123): the orchestrator reads them with glab so the lead
        and reviewers see title, description, branches and ticket links without needing GitLab access."""
        text = self.task_text() + " " + (self.state.get("mr_url") or "") + " " + (self.state.get("review_target") or "")
        nums = []
        for m in re.finditer(r"(?:merge_requests/|(?<![\w/])[\w-]*!)(\d{2,7})\b", text):
            if m.group(1) not in nums:
                nums.append(m.group(1))
        cache = self.state.setdefault("mr_context", {})
        blocks = []
        for n in nums[:3]:
            if n not in cache:
                code, out = sh(Path(self.state["repo"]), ["glab", "mr", "view", n, "--output", "json"])
                d = {}
                if code == 0 and "{" in out:
                    try:
                        d = json.loads(out[out.index("{"):out.rindex("}") + 1])
                    except ValueError:
                        d = {}
                cache[n] = {"title": d.get("title"), "state": d.get("state"), "url": d.get("web_url"),
                            "source": d.get("source_branch"), "target": d.get("target_branch"),
                            "author": (d.get("author") or {}).get("username"), "labels": d.get("labels"),
                            "description": (d.get("description") or "")[:4000],
                            "error": None if d else (out or "glab returned nothing")[-300:]}
            c = cache[n]
            if c.get("error"):
                blocks.append(f"### !{n}\n(could not read it with glab: {c['error']})")
            else:
                blocks.append(f"### !{n}: {c['title']}\n- State: {c['state']} · author {c['author']} · {c['url']}\n"
                              f"- Branches: {c['source']} → {c['target']}\n- Labels: {', '.join(c['labels'] or []) or 'none'}\n"
                              f"- Description:\n{c['description'] or '(empty)'}")
        if not blocks:
            return ""
        return ("## Merge requests mentioned in the request (read from GitLab by the orchestrator; you do not need "
                "GitLab access yourself)\n" + "\n\n".join(blocks))

    def _repos_intake_md(self) -> str:
        """What the lead needs to set BASE/BRANCH for every repository of the task."""
        lines = []
        for i, (name, c) in enumerate(self._repos()):
            where = "the working directory" if i == 0 else f"`{REPOS_DIR}/{name}/`"
            temp = c["branch"].startswith(("brigade/", "outsource/"))
            n = self._commits_in(c) if Path(c["worktree"]).exists() else 0
            lines.append(f"- `{name}` ({where}; {c['repo']}): branch `{c['branch']}`"
                         + (" (temporary name, you name it)" if temp and not c.get("mr_url") else "")
                         + f", base `{c['base_branch']}`, {n} commit(s) of this task"
                         + (f", merge request {c['mr_url']}" if c.get("mr_url") else ", no merge request yet"))
        return "\n".join(lines)

    def _conventions(self) -> str:
        if not self.multi():
            return self._conventions_of(self.state["repo"], self.state["base_sha"])
        return "\n\n".join(f"### {n}\n" + self._conventions_of(c["repo"], c["base_sha"]) for n, c in self._repos())

    def _conventions_of(self, top: str, base_sha: str) -> str:
        """Recent branch names and commit titles of the repo, so the lead can follow its naming style."""
        refs = git(top, "for-each-ref", "--sort=-committerdate", "--count=80", "--format=%(refname:short)",
                   "refs/remotes", "refs/heads", check=False).splitlines()
        seen, names = set(), []
        for r in refs:
            n = r.split("/", 1)[1] if r.startswith("origin/") else r
            if n in seen or n in ("HEAD", "origin") or n.startswith(("outsource/", "brigade/", "mr/")):
                continue
            seen.add(n)
            names.append(n)
        titles = git(top, "log", "-15", "--no-merges", "--format=%s", base_sha, check=False)
        return ("Branches (newest first): " + ", ".join(names[:25]) + "\n\nRecent commit titles:\n"
                + "\n".join(f"- {t}" for t in titles.splitlines()))

    def _name_branch(self, wanted: str):
        """Fallback naming (no lead intake): every repo of the task gets the same convention-style name."""
        self._name_branches({"*": (wanted, False)})

    def _spec_map(self, spec: str) -> dict:
        """'feat/x' → {'*': ('feat/x', False)}; 'repo-a=feat/a (existing), repo-b=develop' → per repo.
        A value marked '(existing)' names a branch that already exists and should be taken over."""
        out = {}
        for part in re.split(r"[,;\n]", spec or ""):
            part = part.strip().strip("`* ")
            if not part:
                continue
            key, val = ("*", part)
            m = re.match(r"([^=\s]+)\s*=\s*(.+)$", part)
            if m:
                key, val = Path(m.group(1).strip("`* ").rstrip("/")).name, m.group(2)
            existing = bool(re.search(r"\((?:existing|take over|taken over)\)", val, re.I))
            val = re.sub(r"\s*\(.*?\)\s*", " ", val).strip().strip("`* ").split(" ")[0] if val.strip() else ""
            if val and val.lower() not in ("none", "default", "n/a"):
                out[key] = (val, existing)
        return out

    def _pick(self, spec: dict, name: str):
        return spec.get(name) or spec.get("*")

    def _branch_exists(self, top: str, branch: str) -> bool:
        remote = (self.settings.get("mr") or {}).get("remote", "origin")
        return bool(git(top, "rev-parse", "--verify", "-q", f"refs/heads/{branch}", check=False)
                    or git(top, "rev-parse", "--verify", "-q", f"refs/remotes/{remote}/{branch}", check=False))

    def _takes_over(self, ctx: dict, wanted: tuple | None) -> bool:
        """Take over an existing branch only when the lead marked it (existing) or the human named it in the request,
        never because a new name happens to collide with someone else's branch."""
        if not wanted:
            return False
        branch, marked = wanted
        if not (marked or re.search(rf"(?<![\w/.-]){re.escape(branch)}(?![\w/.-])", self.task_text())):
            return False
        return (branch != ctx["branch"] and not ctx.get("mr_url") and not self._commits_in(ctx)
                and self._branch_exists(ctx["repo"], branch))

    def _takeover_blockers(self, brs: dict) -> str:
        """Branches to take over that are checked out somewhere else (e.g. a worktree made by hand)."""
        out = []
        for name, ctx in self._repos():
            want = self._pick(brs, name)
            if self._takes_over(ctx, want):
                holder = next((p for p, b in _worktrees(ctx["repo"]).items()
                               if b == want[0] and Path(p).resolve() != Path(ctx["worktree"]).resolve()), None)
                if holder:
                    out.append(f"- `{name}`: branch `{want[0]}` is checked out in `{holder}`. "
                               f"Remove that worktree (`git -C {ctx['repo']} worktree remove {holder}`).")
        return ("The lead wants to continue on existing branches, but they are checked out elsewhere:\n"
                + "\n".join(out) + "\nThen Retry.") if out else ""

    def _name_branches(self, brs: dict):
        """Name (or take over) each repo's branch as the lead said. Only temporary, unpushed task branches are touched."""
        remote = (self.settings.get("mr") or {}).get("remote", "origin")
        cur0 = self.state["branch"]
        primary_named = None if cur0.startswith(("brigade/", "outsource/")) else cur0
        for name, ctx in self._repos():
            want = self._pick(brs, name) or ((primary_named, False) if primary_named and ctx is not self.state else None)
            if not want:
                continue
            wt, top = Path(ctx["worktree"]), ctx["repo"]
            cur = git(wt, "rev-parse", "--abbrev-ref", "HEAD", check=False)
            if self._takes_over(ctx, want):
                b = want[0]
                if git(top, "rev-parse", "--verify", "-q", f"refs/heads/{b}", check=False):
                    git(wt, "checkout", "-q", b)
                else:
                    git(wt, "checkout", "-q", "-b", b, "--track", f"{remote}/{b}")
                if cur.startswith(("brigade/", "outsource/")) and cur != b:
                    git(top, "branch", "-D", cur, check=False)
                base_ref = f"{remote}/{ctx['base_branch']}" if git(top, "rev-parse", "--verify", "-q",
                                                                    f"{remote}/{ctx['base_branch']}", check=False) else ctx["base_sha"]
                start = git(wt, "merge-base", base_ref, "HEAD", check=False) or ctx["base_sha"]
                n = int(git(wt, "rev-list", "--count", f"{start}..HEAD", check=False) or 0)
                ctx.update(branch=b, own_branch=b, branch_named=True, base_sha=start, iter_base_sha=start)
                self.event("status", f"{name}: continuing on existing branch {b} ({n} commit(s) on top of {ctx['base_branch']})")
                primary_named = b if ctx is self.state else (primary_named or b)
                continue
            if ctx.get("mr_url") or ctx.get("branch_named") or not cur.startswith(("brigade/", "outsource/")) \
                    or cur != ctx.get("own_branch", cur):
                continue
            wanted = re.sub(r"[^\w./-]+", "-", want[0].strip()).strip("-/.").lower()
            nm, i = wanted, 2
            while self._branch_exists(top, nm):
                nm, i = f"{wanted}-{i}", i + 1
            if subprocess.run(["git", "check-ref-format", "--branch", nm], cwd=top, capture_output=True).returncode != 0:
                self.event("status", f"{name}: the lead's branch name {wanted!r} is not valid; keeping {cur}")
                continue
            git(wt, "branch", "-m", nm)
            ctx.update(branch=nm, own_branch=nm, branch_named=True)
            primary_named = nm if ctx is self.state else (primary_named or nm)
            self.event("status", f"{name}: branch named {nm} (from the lead, following the repo's convention)")

    def _commits_since_base(self) -> int:
        wt = Path(self.state["worktree"])
        return int(git(wt, "rev-list", "--count", f"{self.state['base_sha']}..HEAD") or 0)

    def _prepare_review(self, target: str) -> str | None:
        """Point the worktree at the MR/branch to review. Returns a question for the human if there is no target."""
        if self.state.get("review_ref"):
            return None
        wt, top = Path(self.state["worktree"]), self.state["repo"]
        if not target:
            if self._commits_since_base():
                return None   # review the team's own branch
            return "Which merge request or branch should be reviewed? Paste the MR link, !number or branch name."
        raw = target
        target, wip_path = normalize_review_target(top, raw)
        try:
            ref, src, tgt, base_ref, mr_url = resolve_review_target(top, target, "")
        except Exception as exc:
            return (f"I could not find what to review ({exc}). Paste the MR link, !number, branch name, or the path of "
                    "a worktree (to include its uncommitted changes).")
        snap = None
        if wip_path:
            if git(wip_path, "status", "--porcelain", check=False):
                sha, n = snapshot_worktree(wip_path, f"refs/brigade/snapshots/{self.id}")
                snap = {"path": wip_path, "files": n, "commit": sha, "branch_ref": ref}
                ref = sha
            else:
                self.event("status", f"{wip_path} has no uncommitted changes; reviewing the branch as committed")
        else:
            dirty = next((p for p, b in _worktrees(top).items() if b == src and p != str(wt)
                          and git(p, "status", "--porcelain", check=False)), None)
            if dirty:
                self.event("status", f"Note: {src} has uncommitted changes in {dirty}; they are not reviewed. "
                                     "Give that worktree path as the target to include them.")
        git(wt, "checkout", "-q", "--detach", ref)
        git(top, "branch", "-D", self._own_branch(), check=False)
        base_sha = git(top, "merge-base", base_ref, ref)
        self.state.update(review_ref=ref, branch=src, base_branch=tgt, base_sha=base_sha, iter_base_sha=base_sha,
                          mr_url=mr_url or self.state.get("mr_url"), review_target=target, review_snapshot=snap)
        self.event("status", f"Reviewing {src} → {tgt}" + (f" ({mr_url})" if mr_url else "")
                   + (f", including {snap['files']} uncommitted file(s) from {snap['path']} (snapshot {snap['commit'][:10]})"
                      if snap else ""))
        return None

    # ---- several repositories in one task -----------------------------------------
    # The primary repo's fields live at the top of the state (as before); each extra repo has the same fields in
    # state["extra_repos"]. Extra worktrees sit inside the primary worktree (.brigade-repos/<name>, git-excluded), so
    # every CLI and sandbox reaches them from its working directory.

    def primary_name(self) -> str:
        return Path(self.state["repo"]).name

    def _repos(self) -> list[tuple[str, dict]]:
        return [(self.primary_name(), self.state)] + [(r["name"], r) for r in self.state.get("extra_repos") or []]

    def multi(self) -> bool:
        return bool(self.state.get("extra_repos"))

    def add_repos(self, items: list) -> list[str]:
        """Add repositories to this task: each gets its own worktree and branch inside the task's workspace."""
        added = []
        primary_top = self.state["repo"]
        have = {r["repo"] for r in self.state.get("extra_repos") or []}
        for it in items or []:
            it = {"path": it} if isinstance(it, str) else dict(it)
            raw = str(it.get("path") or "").strip()
            if not raw:
                continue
            path = Path(raw).expanduser()
            top = git(path, "rev-parse", "--show-toplevel", check=False) if path.is_dir() else ""
            if not top:
                raise RuntimeError(f"{raw} is not a git repository")
            if top == primary_top or top in have:
                continue
            names = {n for n, _ in self._repos()}
            name, i = Path(top).name, 2
            while name in names:
                name, i = f"{Path(top).name}-{i}", i + 1
            remote = (self.settings.get("mr") or {}).get("remote", "origin")
            base = str(it.get("base") or "").strip()
            if not base:
                base = git(top, "rev-parse", "--abbrev-ref", "HEAD", check=False)
                if base in ("", "HEAD"):
                    head = git(top, "symbolic-ref", "-q", "--short", f"refs/remotes/{remote}/HEAD", check=False)
                    base = head.split("/", 1)[1] if "/" in head else "main"
            sh(Path(top), ["git", "fetch", "-q", remote, base])
            base_sha = git(top, "rev-parse", "--verify", "-q", base, check=False) or \
                git(top, "rev-parse", "--verify", "-q", f"{remote}/{base}", check=False)
            if not base_sha:
                raise RuntimeError(f"{name}: base branch {base!r} not found locally or on {remote}")
            self._git_exclude(REPOS_DIR)
            wt = Path(self.state["worktree"]) / REPOS_DIR / name
            wt.parent.mkdir(exist_ok=True)
            take = str(it.get("branch") or "").strip("`* ")
            if take and (git(top, "rev-parse", "--verify", "-q", f"refs/heads/{take}", check=False)
                         or git(top, "rev-parse", "--verify", "-q", f"{remote}/{take}", check=False)):
                holder = next((p for p, b in _worktrees(top).items() if b == take), None)
                if holder:
                    raise RuntimeError(f"{name}: branch {take} is checked out in {holder}. Remove that worktree "
                                       f"(git worktree remove {holder}) so this task can take the branch over.")
                if git(top, "rev-parse", "--verify", "-q", f"refs/heads/{take}", check=False):
                    git(top, "worktree", "add", "-q", str(wt), take)
                else:
                    git(top, "worktree", "add", "-q", "-b", take, str(wt), f"{remote}/{take}")
                branch = take
                base_sha = git(wt, "merge-base", base_sha, "HEAD")
                self.event("status", f"{name}: took over existing branch {take}")
            else:
                want = take or (self.state["branch"] if not self.state["branch"].startswith(("brigade/", "outsource/"))
                                and self.state.get("branch_named") else f"brigade/{self.id}")
                branch, i = want, 2
                while git(top, "rev-parse", "--verify", "-q", f"refs/heads/{branch}", check=False):
                    branch, i = f"{want}-{i}", i + 1
                git(top, "worktree", "add", "-q", "-b", branch, str(wt), base_sha)
            self.state.setdefault("extra_repos", []).append({
                "name": name, "repo": top, "worktree": str(wt), "branch": branch, "own_branch": branch,
                "base_branch": base, "base_sha": base_sha, "iter_base_sha": base_sha, "mr_url": None,
                "mr_created": False, "why": str(it.get("why") or "")})
            have.add(top)
            added.append(name)
            self.event("status", f"Added repo {name} ({top}) on branch {branch} from {base}")
        if added:
            self.save()
        return added

    def repos_md(self) -> str:
        if not self.multi():
            return ""
        lines = ["## Repositories in this task",
                 f"- `{self.primary_name()}`: your working directory, branch `{self.state['branch']}`, "
                 f"base `{self.state['base_branch']}`"]
        for r in self.state["extra_repos"]:
            lines.append(f"- `{r['name']}`: at `{REPOS_DIR}/{r['name']}/` (a separate git repository; real repo "
                         f"{r['repo']}), branch `{r['branch']}`, base `{r['base_branch']}`"
                         + (f". Why: {r['why']}" if r.get("why") else ""))
        lines.append("Change each repository only where the task needs it. Run git and tests inside the repository you "
                     "changed (`cd` into it); each one gets its own commits and, at the end, its own merge request.")
        return "\n".join(lines)

    def _ensure_extra_worktrees(self):
        for r in self.state.get("extra_repos") or []:
            wt = Path(r["worktree"])
            if not wt.exists():
                git(r["repo"], "worktree", "prune", check=False)
                wt.parent.mkdir(parents=True, exist_ok=True)
                git(r["repo"], "worktree", "add", "-q", str(wt), r["branch"])

    def _repair_extra_worktrees(self):
        """After the primary worktree moved, point each extra repo at its worktree's new place."""
        base = Path(self.state["worktree"]) / REPOS_DIR
        for r in self.state.get("extra_repos") or []:
            new = base / r["name"]
            if str(new) != r["worktree"] and new.exists():
                git(r["repo"], "worktree", "repair", str(new), check=False)
                r["worktree"] = str(new)

    def _commits_in(self, ctx: dict) -> int:
        return int(git(Path(ctx["worktree"]), "rev-list", "--count", f"{ctx['base_sha']}..HEAD", check=False) or 0)

    def _ctx(self, name: str) -> dict | None:
        name = (name or "").strip().lstrip("@")
        return next((c for n, c in self._repos() if n == name), None)

    def _snapshot_note(self) -> str:
        sn = self.state.get("review_snapshot")
        if not sn:
            return ""
        return (f"\n\n## What you review\nBranch `{self.state['branch']}` **plus {sn['files']} uncommitted file(s)** from the "
                f"author's worktree `{sn['path']}`, as a snapshot (commit {sn['commit'][:10]}, not pushed anywhere). "
                f"The committed part ends at `{sn['branch_ref']}`; `git diff {sn['branch_ref']} HEAD` shows only the "
                "uncommitted part. Say which findings are in uncommitted files.")

    def _ensure_build_branch(self):
        wt = Path(self.state["worktree"])
        if git(wt, "rev-parse", "--abbrev-ref", "HEAD") == "HEAD":   # detached (after a research/report round)
            git(wt, "checkout", "-q", "-B", self._own_branch())
            self.state["branch"] = self._own_branch()
            self.event("status", f"Working on branch {self._own_branch()}")

    def _start_new_work(self, bases: dict):
        """A follow-up that is separate work (another ticket / MR): every repo of the task moves to a fresh branch
        from its base. The previous branches and MRs stay as they are and are listed in the task's history.
        Naming or taking over existing branches happens next, in _name_branches."""
        remote = (self.settings.get("mr") or {}).get("remote", "origin")
        dirty = [n for n, c in self._repos() if git(Path(c["worktree"]), "status", "--porcelain", check=False)]
        if dirty:
            self.wait("error", f"Uncommitted changes in {', '.join(dirty)}; cannot start new work on a new branch.",
                      ["retry", "abort"])
            return "error"
        plan = []
        for name, ctx in self._repos():
            want = self._pick(bases, name)
            base = (want[0] if want else ctx["base_branch"]).removeprefix(f"{remote}/")
            wt = Path(ctx["worktree"])
            sh(wt, ["git", "fetch", "-q", remote, base], env=self.env())
            ref = f"{remote}/{base}" if git(wt, "rev-parse", "--verify", "-q", f"{remote}/{base}", check=False) else base
            tip = git(wt, "rev-parse", "--verify", "-q", ref, check=False)
            if not tip:
                self.wait("error", f"{name}: the lead's base {base!r} does not exist here or on {remote}.", ["retry", "abort"])
                return "error"
            plan.append((name, ctx, base, tip))
        old = {k: self.state.get(k) for k in ("branch", "base_branch", "base_sha", "mr_url", "mr_created", "mr_target",
                                                "mr_title")}
        old["until_iteration"] = self.iteration() - 1
        old["extra_repos"] = [{k: r.get(k) for k in ("name", "repo", "branch", "base_branch", "mr_url")}
                              for r in self.state.get("extra_repos") or []]
        self.state.setdefault("work_items", []).append(old)
        tmp = f"brigade/{self.id}-r{self.iteration()}"
        for name, ctx, base, tip in plan:
            prev = ctx["branch"]
            git(Path(ctx["worktree"]), "checkout", "-q", "-B", tmp, tip)
            if prev.startswith(("brigade/", "outsource/")) and prev != tmp and not ctx.get("mr_url") and \
                    not int(git(ctx["repo"], "rev-list", "--count", f"{ctx['base_sha']}..{prev}", check=False) or 0):
                git(ctx["repo"], "branch", "-D", prev, check=False)   # an unused temporary branch
            ctx.update(branch=tmp, own_branch=tmp, base_branch=base, base_sha=tip, iter_base_sha=tip, mr_url=None,
                       mr_created=False, mr_target=base, mr_retarget=False, history_rewritten=False, branch_named=False)
        self.state.update(mr_title=None, mr_description=None, new_work_iter=self.iteration())
        self.event("status", "New work in this task: " + ", ".join(f"{n} from {b}" for n, _, b, _ in plan)
                             + f". The previous work stays on {old['branch']}" + (f" ({old['mr_url']})" if old["mr_url"] else ""))
        return None

    def _apply_bases(self, bases: dict):
        for name, ctx in self._repos():
            want = self._pick(bases, name)
            if want and self._apply_base(want[0], ctx, name) == "wait":
                return "wait"
        return None

    def _apply_base(self, base: str, ctx: dict | None = None, name: str = ""):
        """Start the work from the branch the lead chose (e.g. a stacked MR's branch); the MR then targets it."""
        ctx = ctx if ctx is not None else self.state
        name = name or self.primary_name()
        primary = ctx is self.state
        remote = (self.settings.get("mr") or {}).get("remote", "origin")
        base = (base or "").strip("`* ").removeprefix(f"{remote}/")
        if not base or base.lower() in ("default", "none", ctx["base_branch"].lower()):
            return None
        wt = Path(ctx["worktree"])
        if self._commits_in(ctx):
            self.event("status", f"{name}: the lead wants base {base}, but the branch already has commits; "
                                 "it can move them with a lead check (REBASE_ONTO).")
            return None
        if primary and self.state.get("base_explicit") and not self.state.get("base_override_ok"):
            self.wait("base_choice", f"You chose base `{self.state['base_branch']}`, but the lead reads the request as "
                      f"starting from `{base}` (the merge request would target it too). Which one?",
                      ["use_lead_base", "keep_my_base", "abort"], lead_base=base)
            return "wait"
        sh(wt, ["git", "fetch", "-q", remote, base], env=self.env())
        sha = git(wt, "rev-parse", "--verify", "-q", f"{remote}/{base}", check=False) or \
            git(wt, "rev-parse", "--verify", "-q", base, check=False)
        if not sha:
            self.event("error", f"{name}: the lead's base {base} does not exist here or on {remote}; keeping {ctx['base_branch']}")
            return None
        git(wt, "reset", "-q", "--hard", sha)
        ctx.update(base_branch=base, base_sha=sha, iter_base_sha=sha, mr_target=base)
        self.event("status", f"{name}: base set by the lead: {base} at {sha[:10]} (the MR will target it)")
        return None

    def _detach_if_unused(self):
        """Research/report rounds commit nothing: drop the empty task branch so it does not clutter the repo."""
        wt = Path(self.state["worktree"])
        if git(wt, "rev-parse", "--abbrev-ref", "HEAD") == self._own_branch() and not self._commits_since_base():
            git(wt, "checkout", "-q", "--detach")
            git(self.state["repo"], "branch", "-D", self._own_branch(), check=False)

    # ---- report playbook: deliverable files -------------------------------------
    def _out_dir(self) -> Path:
        wt = Path(self.state["worktree"])
        out = wt / OUT_DIR
        out.mkdir(exist_ok=True)
        self._git_exclude(OUT_DIR)
        return out

    def _git_exclude(self, name: str, is_dir: bool = True):
        """Keep a Brigade folder out of git (local exclude, never committed, survives git clean)."""
        wt = Path(self.state["worktree"])
        ex = Path(git(wt, "rev-parse", "--git-path", "info/exclude"))
        ex = ex if ex.is_absolute() else wt / ex
        ex.parent.mkdir(parents=True, exist_ok=True)
        entry = f"{name}/" if is_dir else f"/{name}"
        if entry not in (ex.read_text() if ex.exists() else "").splitlines():
            with ex.open("a") as fh:
                fh.write(f"\n{entry}\n")

    def _agy_mcp_config(self):
        """agy reads MCP servers from <workspace>/.agents/mcp_config.json; Brigade's server goes there for this task.
        A file the repo already has is never touched (agy members then use the bin/ scripts)."""
        wt = Path(self.state["worktree"])
        f = wt / ".agents" / "mcp_config.json"
        if f.exists() and not self.state.get("agy_mcp_written"):
            return
        f.parent.mkdir(exist_ok=True)
        f.write_text(json.dumps({"mcpServers": {"brigade": toolsmod.brigade_mcp_server({"BRIGADE_AGENT_SOCK": str(agentproxy.SOCK)})}},
                                indent=2))
        self._git_exclude(".agents/mcp_config.json", is_dir=False)
        self.state["agy_mcp_written"] = True

    # ---- resources the human attaches (docs, specs, files outside the repo) -----------
    def resources_md(self) -> str:
        items = [r for r in self.state.get("resources") or [] if r.get("status") in ("copied", "linked")]
        if not items:
            return ""
        lines = []
        for r in items:
            where = f"`{RES_DIR}/{r['name']}` (a copy in your working directory)" if r["status"] == "copied" \
                else f"`{r['path']}` (read it from there)"
            lines.append(f"- **{r['name']}**{' (folder)' if r.get('is_dir') else ''}: {where}"
                         + (f" — {r['note']}" if r.get("note") else ""))
        return ("## Resources from the human (part of the request: read what is relevant; do not modify them)\n"
                + "\n".join(lines))

    def add_resources(self, items: list[dict]):
        """items: [{path, mode: copy|link}] → snapshot copies in runs/<id>/resources, mirrored into the worktree."""
        cur = self.state.setdefault("resources", [])
        known = {r["path"] for r in cur}
        for it in items or []:
            p = str(Path(str(it.get("path", ""))).expanduser())
            if not it.get("path") or p in known:
                continue
            cur.append({"path": p, "mode": it.get("mode") or "auto", "status": "pending", "iter": self.iteration(),
                        "from_team": bool(it.get("from_team"))})
            known.add(p)
        self._materialize_resources()

    def _materialize_resources(self):
        root = self.dir / "resources"
        names = {r["name"] for r in self.state.get("resources") or [] if r.get("name")}
        for r in self.state.get("resources") or []:
            if r.get("status") != "pending":
                continue
            p = Path(r["path"])
            if not p.exists():
                r.update(status="missing", note="path not found")
                continue
            base, name, i = p.name or "resource", p.name or "resource", 2
            while name in names:
                name, i = f"{p.stem}-{i}{p.suffix}", i + 1
            names.add(name)
            r.update(name=name, is_dir=p.is_dir())
            size, skipped = _tree_size(p)
            if r["mode"] == "link" or (r["mode"] == "auto" and size > RES_MAX_TOTAL):
                r.update(status="linked", size=size,
                         note="" if r["mode"] == "link" else "too big to copy, so it is read in place")
                continue
            dst = root / name
            dst.parent.mkdir(parents=True, exist_ok=True)
            if p.is_dir():
                shutil.copytree(p, dst, symlinks=True, dirs_exist_ok=True, ignore=_res_ignore)
            else:
                shutil.copy2(p, dst)
            r.update(status="copied", size=size,
                     note=(f"{skipped} file(s) over {RES_MAX_FILE // 1048576} MB left out" if skipped else ""))
            if UPLOADS_DIR in p.parents:   # browser upload: the copy is the only one we need
                shutil.rmtree(p.parent, ignore_errors=True)
        self._mirror_resources()
        self.save()
        got = [r["name"] for r in self.state.get("resources") or [] if r.get("status") in ("copied", "linked")]
        if got:
            self.event("status", "Resources attached: " + ", ".join(got))

    def _mirror_resources(self):
        src, wt = self.dir / "resources", Path(self.state["worktree"])
        if not src.exists() or not wt.exists():
            return
        self._git_exclude(RES_DIR)
        dst = wt / RES_DIR
        shutil.rmtree(dst, ignore_errors=True)
        shutil.copytree(src, dst, symlinks=True)

    def _collect_outputs(self) -> list[str]:
        src = Path(self.state["worktree"]) / OUT_DIR
        dst = self.dir / "outputs" / f"round-{self.iteration()}"
        files = []
        if src.exists():
            for f in sorted(src.rglob("*")):
                if f.is_file() and f.stat().st_size < 50_000_000:
                    rel = f.relative_to(src)
                    (dst / rel).parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(f, dst / rel)
                    files.append(str(rel))
        self.state["outputs"] = {**(self.state.get("outputs") or {}), str(self.iteration()): files}
        return files

    def do_produce(self):
        workers = self.members("dev") or self.members("researcher")
        if not workers:
            return self.wait("team_problem", "The report playbook needs a dev or a researcher.", ["reload_retry", "abort"])
        out = self._out_dir()
        fb = self.state.pop("redo_feedback", None)
        prompt = lambda m: render("produce", member_id=m["id"], rules=self.rules(m), title=self.state["title"],
                                  task=self.task_text(), human_notes=self.human_notes(), brief=self.brief(),
                                  research=self.research_md(), out_dir=str(out),
                                  feedback=f"## The lead's feedback on the previous version (fix this)\n{fb}" if fb else "",
                                  language=self.lang())
        with ThreadPoolExecutor(max_workers=len(workers)) as ex:
            results = list(ex.map(lambda m: (m, self.call("produce", m, prompt(m))), workers))
        if self.state["status"] != "running":
            return
        self._revert_readonly("A producer")   # repo files go back; the output folder is git-ignored and stays
        files = self._collect_outputs()
        ok = [(m, r) for m, r in results if r["ok"]]
        if not ok:
            return self.wait("error", "No one finished the deliverable. Check the step logs.", ["retry", "abort"])
        self.state["produce_reports"] = [{"member": m["id"], "text": r["text"]} for m, r in ok]
        self.event("status", f"Deliverable files: {', '.join(files[:12]) or 'none'}")
        self.go("lead_final")

    def _start_fix_mode(self):
        """Review task → the human wants the findings fixed: work on a local branch of the MR's code."""
        wt = Path(self.state["worktree"])
        local = f"brigade/{self.id}-fix"
        if git(wt, "rev-parse", "--abbrev-ref", "HEAD") != local:
            git(wt, "checkout", "-q", "-B", local)
        devs = [d["id"] for d in self.members("dev")]
        chosen = next((d for d in devs if d in (self.state.get("assignments") or {})), devs[0])
        hist = self.state.get("history") or []
        merged = (hist[-1].get("lead_final") if hist else None) or "(see the review findings in the task history)"
        self.state.update(fix_mode=True, fix_branch=local, chosen_dev=chosen,
                          approved_plan="Fix the findings of the review below on this merge request's code. The human's "
                                        "follow-up request decides which findings to fix; do not change anything else.\n\n"
                                        "## Merged review from the lead\n" + merged)
        self.event("status", f"Fix mode: {chosen} fixes the review findings on local branch {local} "
                             f"(pushed to {self.state['branch']} only after you confirm)")

    def _push_fixes(self):
        mr = self.settings.get("mr") or {}
        tool = (mr.get("tool") or "none") if mr.get("enabled") else "none"
        wt, src = Path(self.state["worktree"]), self.state["branch"]
        if tool == "none" or self.state.pop("push_skipped", False) or (self.wanted() and "mr" not in self.wanted()):
            self.event("status", f"Fixes kept on local branch {self.state.get('fix_branch')} (not pushed)")
            return self.go("lead_final")
        base = self.state.get("iter_base_sha") or self.state["base_sha"]
        if not self.state.get("push_ok"):
            n = int(git(wt, "rev-list", "--count", f"{base}..HEAD") or 0)
            log = git(wt, "log", "--oneline", f"{base}..HEAD")
            parents = git(wt, "rev-list", "--parents", "-n", "1", base).split()
            can_amend = base != self.state["base_sha"] and len(parents) == 2
            return self.wait("push_confirm", f"Push {n} commit(s) to branch {src}? This updates the existing merge request"
                             + (f" {self.state['mr_url']}" if self.state.get("mr_url") else "") + " for everyone.",
                             ["push", "skip_push", "abort"], commits=log, n_commits=n, can_amend=can_amend,
                             mr_last_commit=git(wt, "log", "-1", "--format=%h %s", base) if can_amend else "",
                             default_message=git(wt, "log", "--reverse", "--format=%B", f"{base}..HEAD").split("\n\n")[0].strip())
        self.state["push_ok"] = False
        mode, msg = self.state.pop("push_mode", "asis"), (self.state.pop("push_message", "") or "").strip()
        remote = mr.get("remote", "origin")
        cmd = ["git", "push", remote, f"HEAD:refs/heads/{src}"]
        if mode == "squash" and int(git(wt, "rev-list", "--count", f"{base}..HEAD") or 0) > 1:
            msg = msg or git(wt, "log", "--reverse", "--format=%B", f"{base}..HEAD").split("\n\n")[0].strip()
            git(wt, "reset", "-q", "--soft", base)
            git(wt, "commit", "-q", "--no-verify", "-m", msg)   # same content as the commits that passed the hooks
            self.event("status", f"Squashed this round into one commit: {msg.splitlines()[0]}")
        elif mode == "amend" and (base == self.state["base_sha"]
                                  or len(git(wt, "rev-list", "--parents", "-n", "1", base).split()) != 2):
            return self.wait("error", "Cannot fold into the MR's last commit: the MR has no plain commit of its own "
                             "before these fixes. Retry and choose another push option.", ["retry", "abort"])
        elif mode == "amend":
            keep = msg or git(wt, "log", "-1", "--format=%B", base)
            git(wt, "reset", "-q", "--soft", f"{base}^")
            git(wt, "commit", "-q", "--no-verify", "-m", keep)
            # rewrites the MR's last commit: only if nobody pushed on top of it meanwhile
            cmd = ["git", "push", f"--force-with-lease=refs/heads/{src}:{base}", remote, f"HEAD:refs/heads/{src}"]
            self.event("status", f"Folded the fixes into the MR's last commit ({keep.splitlines()[0]}); force push with lease")
        code, out = sh(wt, cmd)
        self.event("status", f"git push: {out[-500:]}")
        if code != 0:
            return self.wait("error", f"git push to {src} failed (someone may have pushed meanwhile; nothing was "
                             f"overwritten): {out[-800:]}", ["retry", "abort"])
        if self.state.get("mr_url") and tool == "glab" and mr.get("post_notes"):
            ups = self.state.get("followups") or []
            ask = (ups[-1]["text"].strip().splitlines() or [""])[0][:120] if ups else ""
            note = f"Fixes from review: {ask}\n\n{mr_summary(self.state.get('impl_report', ''))}".strip()
            sh(wt, ["glab", "mr", "note", src, "-m", note])
        self.go("lead_final")

    def wanted(self) -> list[str]:
        return [k for k in self.state.get("outputs_wanted") or [] if k in OUTPUT_KINDS]

    def outputs_md(self) -> str:
        w = self.wanted()
        if not w:
            return "(not specified: you decide what to deliver)"
        note = (self.state.get("output_note") or "").strip()
        return "\n".join(f"- **{k}**: {OUTPUT_KINDS[k]}" for k in w) + (f"\n\nThe human adds: {note}" if note else "")

    def _out_files(self, ext: tuple[str, ...]) -> list[str]:
        return [f for f in (self.state.get("outputs") or {}).get(str(self.iteration()), []) if f.lower().endswith(ext)]

    def _expose_worktree(self) -> str:
        """Move the task's worktree next to the repo (<repo>.worktrees/<branch>) so the human can open it."""
        if self.state.get("worktree_external"):
            return self.state["worktree"]
        top = Path(self.state["repo"])
        branch = git(Path(self.state["worktree"]), "rev-parse", "--abbrev-ref", "HEAD")
        if branch == "HEAD":
            raise RuntimeError("the worktree is not on a branch")
        base = top.parent / f"{top.name}.worktrees" / branch.split("/", 1)[-1].replace("/", "-")
        target, i = base, 2
        while target.exists():
            target, i = Path(f"{base}-{i}"), i + 1
        target.parent.mkdir(parents=True, exist_ok=True)
        git(top, "worktree", "move", self.state["worktree"], str(target))
        self.state.update(worktree=str(target), worktree_external=True)
        self._repair_extra_worktrees()
        self.event("status", f"Worktree ready for you at {target} (branch {branch})")
        return str(target)

    def _produce_missing_files(self) -> bool:
        """Report/dashboard asked for but not made (e.g. on a code task): one extra produce pass."""
        w = self.wanted()
        need = [k for k, ext in (("report", (".md",)), ("dashboard", (".html", ".htm"))) if k in w and not self._out_files(ext)]
        if not need or self.state.get("extra_produce") or not (self.members("dev") or self.members("researcher")):
            return False
        self.state["extra_produce"] = True
        self.state["redo_feedback"] = ("The human asked for these outputs as well: " + ", ".join(
            f"{k} ({OUTPUT_KINDS[k]})" for k in need) + ". Produce them about the work this task did.")
        self.event("status", f"Making the outputs you asked for: {', '.join(need)}")
        self.go("produce")
        return True

    def do_deliver(self):
        """Check the result against the outputs the human asked for, before reporting done."""
        w, it = self.wanted(), str(self.iteration())
        got = {}
        if "report" in w and not self._out_files((".md",)) and self.state.get("lead_final") \
                and self.ttype() in ("research", "review", "report"):
            dst = self.dir / "outputs" / f"round-{it}" / "report.md"
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_text(f"# {self.state['title']}\n\n{self.state['lead_final']}\n")
            self.state.setdefault("outputs", {}).setdefault(it, []).append("report.md")
        if self._produce_missing_files():
            return
        for k in w:
            if k == "mr":
                got[k] = {"ok": bool(self.state.get("mr_url")), "link": self.state.get("mr_url"),
                          "extra": [{"repo": r["name"], "link": r.get("mr_url"), "branch": r["branch"]}
                                    for r in self.state.get("extra_repos") or [] if r.get("mr_url") or self._commits_in(r)]}
            elif k == "worktree":
                try:
                    got[k] = {"ok": True, "path": self._expose_worktree(), "branch": self.state.get("branch"),
                              "extra": [{"repo": r["name"], "path": r["worktree"], "branch": r["branch"]}
                                        for r in self.state.get("extra_repos") or []]}
                except Exception as exc:
                    got[k] = {"ok": False, "detail": str(exc)}
            elif k == "report":
                files = self._out_files((".md",))
                got[k] = {"ok": bool(files), "files": files}
            elif k == "dashboard":
                files = self._out_files((".html", ".htm"))
                got[k] = {"ok": bool(files), "files": files}
            elif k == "review":
                got[k] = {"ok": bool(self.state.get("lead_final")) and bool(self.state.get("reviews"))}
            elif k == "answer":
                got[k] = {"ok": bool(self.state.get("lead_final"))}
        self.state["delivered"] = got
        missing = [k for k, v in got.items() if not v["ok"]]
        if missing:
            self.event("error", "Missing outputs you asked for: " + ", ".join(missing))
        self.go("done")

    def do_access(self):
        grants = self.state.get("tools") or []
        if not grants:
            return self.go(self.state.pop("after_access", None) or self.first_stage())
        # 1) orchestrator checks: credentials, expiry, check commands (no model calls)
        results = {}
        for g in grants:
            r = toolsmod.check_tool(g["id"], g["params"])
            results[g["id"]] = r
            left = f" · valid for ~{r['minutes_left']} min" if r.get("minutes_left") is not None else ""
            self.event("status" if r["ok"] else "error", f"[{g['id']}] {'OK' if r['ok'] else 'FAIL'}{left} · {r['detail']}")
        self.state["access"] = {"checked_at": time.strftime("%H:%M:%S"), "results": results, "lead": None}
        self.save()
        failed = [k for k, r in results.items() if not r["ok"]]
        if failed:
            return self.wait("access", "Some tools are not usable: " + ", ".join(failed) + ".",
                             ["recheck", "drop_failed", "abort"], failed=failed, logins=self._logins(failed))
        timeout_min = int(self.settings.get("step_timeout_min", 45))
        soon = [k for k, r in results.items() if r.get("minutes_left") is not None and r["minutes_left"] < timeout_min]
        if soon and not self.state.get("expiry_ack"):
            return self.wait("access", f"Credentials for {', '.join(soon)} expire in under {timeout_min} min "
                             "(less than the max time of one step). Sign in again before continuing.",
                             ["recheck", "continue_anyway", "abort"], failed=soon, logins=self._logins(soon))
        # 2) the lead verifies from inside its own agent
        lead = self.members("lead")[0]
        cat = toolsmod.catalog()
        checks = "\n".join(f"- `{g['id']}` ({cat[g['id']].get('label', g['id'])}): "
                           f"{toolsmod.fill(toolsmod.scoped(cat[g['id']], toolsmod.params_with_defaults(cat[g['id']], g['params'])).get('agent_check', 'Use the tool once and report.'), toolsmod.params_with_defaults(cat[g['id']], g['params']))}"
                           for g in grants)
        r = self.call("access", lead, render("access_check", member_id=lead["id"], title=self.state["title"],
                                             checks=checks, language=self.lang()))
        if self.state["status"] != "running":
            return
        if not r["ok"]:
            return self.wait("error", f"The lead could not check the tools: {r['error']}", ["retry", "abort"])
        verdicts = {m.group(1): m.group(2).upper() for m in
                    re.finditer(r"TOOL\s+`?([\w.-]+)`?\s*:\s*\**(OK|FAIL)", r["text"], re.I)}
        self.state["access"]["lead"] = {"text": r["text"], "verdicts": verdicts}
        bad = [g["id"] for g in grants if verdicts.get(g["id"]) != "OK"]
        if bad:
            return self.wait("access", "The lead reports these tools as not usable (or did not report them): " + ", ".join(bad) + ".",
                             ["recheck", "drop_failed", "continue_anyway", "abort"], failed=bad,
                             logins=self._logins(bad), report=r["text"])
        self.event("status", "All granted tools work ✔")
        self.go(self.state.pop("after_access", None) or self.first_stage())

    def do_plan(self):
        devs = self.members("dev")
        gate = self.gate()
        if gate == "skip":
            if self.state.get("chosen_dev") not in [d["id"] for d in devs]:
                self.state["chosen_dev"] = devs[0]["id"]
            self.state["approved_plan"] = "(No separate planning step. Implement the task directly.)"
            return self.go("implement")
        prompt = lambda m: render("plan", member_id=m["id"], rules=self.rules(m), title=self.state["title"],
                                  task=self.task_text(), human_notes=self.human_notes(), research=self.research_md(),
                                  language=self.lang())
        with ThreadPoolExecutor(max_workers=len(devs)) as ex:
            fresh = self.iteration() == 1
            results = list(ex.map(lambda m: (m, self.call("plan", m, prompt(m), fresh=fresh)), devs))
        plans = {m["id"]: r["text"] for m, r in results if r["ok"]}
        if self.state["status"] != "running":
            return
        if not plans:
            return self.wait("error", "No developer produced a plan. Check the step logs.", ["retry", "abort"])
        self.state["plans"] = plans
        self.go("lead_gate" if gate == "lead" else "human_plan")

    def _plans_md(self) -> str:
        return "\n\n".join(f"### Plan from {dev}\n{text}" for dev, text in self.state["plans"].items())

    def do_lead_gate(self):
        lead = self.members("lead")[0]
        followup = self.state.pop("lead_followup", None)
        if followup and self.state["sessions"].get(lead["id"]):
            prompt = render("lead_after_human", human_answer=followup)
        else:
            can = self.can_research()
            prompt = render("lead_gate", member_id=lead["id"], rules=self.rules(lead), title=self.state["title"],
                            task=self.task_text(), human_notes=self.human_notes(), plans=self._plans_md(),
                            research=self.research_md(), research_choice=" | RESEARCH" if can else "",
                            research_hint=(" Use RESEARCH when the plans rest on assumptions nobody verified or the problem "
                                           "needs outside knowledge (papers, libraries, data checks); the team's researcher "
                                           "answers your QUESTIONS, then you decide again.") if can else "",
                            language=self.lang(), dev_ids=", ".join(self.state["plans"]))
        r = self.call("lead_gate", lead, prompt)
        if self.state["status"] != "running":
            return
        if not r["ok"]:
            return self.wait("error", f"Lead step failed: {r['error']}", ["retry", "abort"])
        decision = (parse_block(r["text"], "DECISION") or "").upper()
        chosen = (parse_block(r["text"], "CHOSEN") or "").strip(" `*")
        if chosen not in self.state["plans"]:
            chosen = next(iter(self.state["plans"]))
        feedback = parse_block(r["text"], "FEEDBACK") or ""
        self.state["chosen_dev"] = chosen
        self.state["lead_assessment"] = r["text"]

        if decision.startswith("APPROVE"):
            self.state["lead_notes"] = feedback
            brief = parse_block(r["text"], "BRIEF") or ""
            if brief and brief.lower() not in ("none", "n/a"):
                self.state["brief"] = brief
                self.artifact("brief", brief)
            self.state["approved_plan"] = self.state["plans"][chosen]
            self.go("implement")
        elif decision.startswith("REVISE"):
            if self.state.get("plan_round", 0) >= int(self.settings.get("max_plan_rounds", 2)):
                return self.wait("plan_approval", "Lead is still not satisfied after the maximum plan rounds. "
                                 "Approve a plan, ask for another revision, or abort.",
                                 ["approve", "revise", "abort"], plans=list(self.state["plans"]))
            self.state["plan_round"] = self.state.get("plan_round", 0) + 1
            self.state["revise_feedback"] = feedback
            self.go("plan_revise")
        elif decision.startswith("RESEARCH") and self.can_research():
            self.state["research_questions"] = parse_block(r["text"], "QUESTIONS") or feedback or r["text"]
            self.event("status", "Lead asked the researcher to investigate before deciding")
            self.go("research")
        elif decision.startswith("ASK"):
            q = parse_block(r["text"], "QUESTIONS") or r["text"]
            self.wait("lead_question", "Lead has questions for you.", ["answer", "abort"], questions=q)
        else:
            self.wait("plan_approval", "Could not read the lead's decision. Decide yourself.",
                      ["approve", "revise", "abort"], plans=list(self.state["plans"]))

    def do_plan_revise(self):
        dev = self.member(self.state["chosen_dev"])
        prompt = render("plan_revise", feedback=self.state.pop("revise_feedback", ""), research=self.research_md(),
                        human_notes=self.human_notes(), language=self.lang())
        r = self.call("plan_revise", dev, prompt)
        if self.state["status"] != "running":
            return
        if not r["ok"]:
            return self.wait("error", f"Plan revision failed: {r['error']}", ["retry", "abort"])
        self.state["plans"][dev["id"]] = r["text"]
        self.go("lead_gate" if self.gate() == "lead" else "human_plan")

    def do_human_plan(self):
        self.wait("plan_approval", "Plans are ready. Pick one and approve, or ask for a revision.",
                  ["approve", "revise", "abort"], plans=list(self.state["plans"]))

    def _autocommit(self, label: str, no_verify: bool = False):
        for name, ctx in self._repos():
            wt = Path(ctx["worktree"])
            if not wt.exists() or not git(wt, "status", "--porcelain", env=self.env()):
                continue
            git(wt, "add", "-A", env=self.env())
            argv = ["git", "commit", "-q", "-m", self._conv_message(label, ctx)]
            if no_verify:
                argv.append("--no-verify")
            code, out = sh(wt, argv, env=self.env())
            if code != 0:
                raise CommitError((f"[repo {name}] " if self.multi() else "") + out[-4000:])
            self.event("status", f"Auto-committed leftover changes after {label}" + (f" in {name}" if self.multi() else "")
                       + (" (--no-verify)" if no_verify else ""))

    def _conv_message(self, label: str, ctx: dict | None = None) -> str:
        """Message for a commit Brigade makes itself, in the style of the MR title (type(scope): … (TICKET))."""
        title = (ctx or {}).get("mr_title") or self.state.get("mr_title") or ""
        m = re.match(r"^(\w+)(\([^)]*\))?!?:\s*(.*?)\s*(\(([A-Z][A-Z0-9]+-\d+)\))?\s*$", title)
        kind = "test" if "test" in label else (m.group(1) if m else "chore")
        scope = (m.group(2) or "") if m else ""
        ticket = f" ({m.group(5)})" if m and m.group(5) else ""
        what = {"tests by the tester": "add tests"}.get(label, label.replace("implement", "implement the change"))
        return f"{kind}{scope}: {what}{ticket}"

    def _check_history(self, label: str):
        """Warn when the dev moved a branch away from its base (reset/rebase onto another branch)."""
        for name, ctx in self._repos():
            wt = Path(ctx["worktree"])
            p = subprocess.run(["git", "merge-base", "--is-ancestor", ctx["base_sha"], "HEAD"], cwd=str(wt),
                               capture_output=True, env=self.env())
            if p.returncode != 0:
                mb = git(wt, "merge-base", ctx["base_sha"], "HEAD", check=False)
                self.event("error", f"After {label}, {'repo ' + name + ': ' if self.multi() else ''}the branch no longer "
                                    f"contains its base {ctx['base_sha'][:10]} (the agent reset or rebased it). Diffs now "
                                    f"start from the merge-base {mb[:10]}; check the MR target before merging.")
                ctx["history_rewritten"] = True

    def _commit_with_dev_fix(self, dev: dict, label: str, report: str = "") -> bool:
        """Commit leftovers; if hooks reject them, let the dev fix and retry. False = waiting for human."""
        attempts = int(self.settings.get("hook_fix_attempts", 2))
        for i in range(attempts + 1):
            try:
                self._autocommit(label, no_verify=self.state.pop("commit_no_verify", False))
                self._check_history(label)
                return True
            except CommitError as exc:
                out = str(exc)
                self.event("error", f"git commit blocked by pre-commit hook (attempt {i + 1})")
                if i == attempts:
                    self.state["commit_pending"] = {"stage": self.state["stage"], "label": label, "report": report}
                    self.wait("commit_failed",
                              f"Commit is still blocked by pre-commit hooks after {attempts} fix attempts by the dev.",
                              ["retry", "commit_no_verify", "abort"], hook_output=out)
                    return False
                r = self.call(f"hookfix{i + 1}", dev, render("hook_fix", output=out, language=self.lang()))
                if self.state["status"] != "running":
                    return False
                if not r["ok"]:
                    self.wait("error", f"The dev could not fix the hook failure: {r['error']}", ["retry", "abort"])
                    return False
        return False

    def _diff_block(self, full: bool = False) -> tuple[str, str]:
        parts = []
        for name, ctx in self._repos():
            wt = Path(ctx["worktree"])
            base = ctx["base_sha"] if full else (ctx.get("iter_base_sha") or ctx["base_sha"])
            # base...HEAD = diff from the merge-base: correct even if the branch was moved onto another history
            parts.append((name, ctx, base, git(wt, "diff", "--stat", f"{base}...HEAD", check=False),
                          git(wt, "diff", f"{base}...HEAD", check=False)))
        if not self.multi():
            _, _, base, stat, diff = parts[0]
            if len(diff) <= DIFF_EMBED_LIMIT:
                return stat, f"Diff `{base[:10]}...HEAD`:\n\n```diff\n{diff}\n```"
            return stat, (f"The diff is large. Summary:\n```\n{stat}\n```\n"
                          f"Read it yourself with `git diff {base}...HEAD` (and per file).")
        big = sum(len(p[4]) for p in parts) > DIFF_EMBED_LIMIT
        stat_all, blocks = [], []
        for name, ctx, base, stat, diff in parts:
            where = "." if ctx is self.state else f"{REPOS_DIR}/{name}"
            stat_all.append(f"[{name}]\n{stat or '(no changes)'}")
            if not diff:
                blocks.append(f"### Repo `{name}`: no changes")
            elif big:
                blocks.append(f"### Repo `{name}` (in `{where}`)\n```\n{stat}\n```\n"
                              f"Read it with `git -C {where} diff {base}...HEAD`.")
            else:
                blocks.append(f"### Repo `{name}` (in `{where}`), diff `{base[:10]}...HEAD`\n\n```diff\n{diff}\n```")
        return "\n".join(stat_all), "\n\n".join(blocks)

    def do_implement(self):
        if self.state.get("chosen_dev") not in [d["id"] for d in self.members("dev")]:
            self.state["chosen_dev"] = self.members("dev")[0]["id"]
        dev = self.member(self.state["chosen_dev"])
        plan = (self.state.get("approved_plan") or self.state["plans"].get(dev["id"], "")
                or "(No separate planning step. Implement the task directly.)")
        self.state["approved_plan"] = plan
        prompt = render("implement", brief=self.brief(), base_branch=self.state["base_branch"], plan=plan, lead_notes=self.state.get("lead_notes") or "(none)",
                        human_notes="", rules=self.rules(dev), branch=self.state["branch"],
                        language=self.lang())
        if self.gate() == "skip" or self.ttype() == "quickfix" or self.fix_mode():
            prompt = f"## Task: {self.state['title']}\n{self.task_text()}\n\n" + self.research_md() + "\n\n" + prompt
        pending = self.state.pop("commit_pending", None)
        if pending and pending.get("stage") == "implement":
            r = {"ok": True, "text": pending.get("report", "")}  # code is done; only the commit was pending
        else:
            r = self.call("implement", dev, prompt)
        if self.state["status"] != "running":
            return
        if not r["ok"]:
            return self.wait("error", f"Implementation failed: {r['error']}", ["retry", "abort"])
        if not self._commit_with_dev_fix(dev, "implement", r["text"]):
            return
        stat, _ = self._diff_block()
        if not stat:
            self.state["impl_report"] = r["text"]
            return self.wait("no_changes", "The developer finished but there are no changes on the branch.",
                             ["retry", "ask_lead", "abort"],
                             questions="**Developer's report** (Retry sends your note to the developer; Ask the lead "
                                       "lets the lead decide what to do):\n\n" + r["text"][:5000])
        self.state["impl_report"] = r["text"]
        if self.members("tester") and self.ttype() == "build":
            return self.go("tests")
        if not self._test_gate(dev):
            return
        self._to_review_or_mr()

    # ---- tester ----------------------------------------------------------
    def _keep_only_tests(self, pre: str):
        """Undo anything the tester changed outside test files (and un-commit if it committed)."""
        wt = Path(self.state["worktree"])
        if git(wt, "rev-parse", "HEAD") != pre:
            git(wt, "reset", "-q", "--soft", pre)
        git(wt, "reset", "-q")
        dropped = []
        raw = subprocess.run(["git", "status", "--porcelain", "-uall", "-z"], cwd=str(wt), capture_output=True,
                             text=True, env=clean_env()).stdout
        for line in [x for x in raw.split("\0") if len(x) > 3]:
            path = line[3:]
            if TEST_FILE_RE.search(path):
                continue
            dropped.append(path)
            if line.startswith("??"):
                (wt / path).unlink(missing_ok=True)
            else:
                git(wt, "checkout", "-q", pre, "--", path, check=False)
        if dropped:
            self.event("status", f"Tester changed non-test files; reverted: {', '.join(dropped[:8])}")

    def do_tests(self):
        tester = self.members("tester")[0]
        dev = self.member(self.state["chosen_dev"])
        pending = self.state.pop("commit_pending", None)
        if pending and pending.get("stage") == "tests":
            r = {"ok": True, "text": pending.get("report", "")}
        else:
            stat, _ = self._diff_block()
            pre = git(Path(self.state["worktree"]), "rev-parse", "HEAD")
            r = self.call("tests", tester, render("tests", member_id=tester["id"], rules=self.rules(tester),
                                                  title=self.state["title"], task=self.task_text(), brief=self.brief(),
                                                  plan=self.state.get("approved_plan", ""), stat=stat, language=self.lang()))
            if self.state["status"] != "running":
                return
            if not r["ok"]:
                return self.wait("error", f"The tester failed: {r['error']}", ["retry", "abort"])
            self._keep_only_tests(pre)
        if not self._commit_with_dev_fix(tester, "tests by the tester", r["text"]):
            return
        self.state["tester_report"] = r["text"]
        if not self._test_gate(dev):
            return
        self._to_review_or_mr()

    # ---- researcher --------------------------------------------------------
    def do_research(self):
        rs = self.members("researcher")
        if not rs:
            return self.go("plan" if self.ttype() != "research" else "lead_final")
        q = self.state.pop("research_questions", None) or (
            "Investigate the whole task: what is known, what are the options, and what is the best way to do it here?")
        rnd = 1 + len({x["round"] for x in self._research_items()})
        ctx = ("## Current plans from the developers (context; check their assumptions)\n" + self._plans_md()) if self.state.get("plans") else ""
        prev = self.research_md()
        prompt = lambda m: render("research", member_id=m["id"], rules=self.rules(m), title=self.state["title"],
                                  task=self.task_text(), human_notes=self.human_notes(), questions=q,
                                  context=(ctx + ("\n\n" + prev if prev else "")).strip(), language=self.lang())
        with ThreadPoolExecutor(max_workers=len(rs)) as ex:
            results = list(ex.map(lambda m: (m, self.call("research", m, prompt(m))), rs))
        if self.state["status"] != "running":
            return
        self._revert_readonly("A researcher")
        ok = [(m, r) for m, r in results if r["ok"]]
        if not ok:
            return self.wait("error", "No researcher finished. Check the step logs.", ["retry", "abort"])
        for m, r in ok:
            self.state.setdefault("research", []).append({"iter": self.iteration(), "round": rnd, "member": m["id"],
                                                          "questions": q, "text": r["text"]})
            self.artifact(f"research-{m['id']}-{rnd}", r["text"])
        if self.ttype() == "research":
            self._collect_outputs()
            return self.go("lead_final")
        if self.ttype() == "report":
            return self.go("produce")
        if self.ttype() in ("review", "quickfix") or self.fix_mode():
            return self.go("implement" if self.fix_mode() or self.ttype() == "quickfix" else "review")
        self.go("lead_gate" if self.state.get("plans") and self.gate() == "lead" else "plan" if not self.state.get("plans") else "human_plan")

    def _reviews_md(self, rnd: int | None = None) -> str:
        items = [x for x in self.state["reviews"] if x.get("iter", 1) == self.iteration()
                 and (rnd is None or x["round"] == rnd)]
        return "\n\n".join(f"### Round {x['round']} · {x['member']} · {x['verdict']}\n{x['text']}" for x in items)

    def do_review(self):
        rnd = self.state.get("review_round") or 1
        self.state["review_round"] = rnd
        reviewers = self.members("reviewer")
        _, diff_block = self._diff_block()
        prev = ""
        if rnd > 1:
            prev = ("## Previous round (check that these were addressed)\n" + self._reviews_md(rnd - 1)
                    + "\n\n### Developer's fix report\n" + (self.state["fix_reports"][-1] if self.state["fix_reports"] else ""))
        fresh = bool(self.settings.get("reviewer_fresh_session", True))
        test_gate = self.test_gate_md()
        prompt = lambda m: render("review", member_id=m["id"], round=rnd, rules=self.rules(m), brief=self.brief(),
                                  test_gate=test_gate,
                                  title=self.state["title"],
                                  task=self.task_text() + ("\n\n" + self._mr_context() if self.ttype() == "review" else "")
                                  + self._snapshot_note(),
                                  plan=self.state.get("approved_plan") or ("(Reviewing an existing change; there is no plan. "
                                       "Judge it against the task.)" if self.ttype() == "review" else ""),
                                  impl_report=(self.state.get("impl_report") or "(none: someone else wrote this change)")
                                  + (f"\n\n### Tester's report\n{self.state['tester_report']}" if self.state.get("tester_report") else ""),
                                  prev_reviews=prev, diff_block=diff_block, language=self.lang())
        with ThreadPoolExecutor(max_workers=len(reviewers)) as ex:
            results = list(ex.map(lambda m: (m, self.call(f"review{rnd}", m, prompt(m), fresh=fresh)), reviewers))
        if self.state["status"] != "running":
            return
        self._revert_readonly("A reviewer")
        verdicts = []
        for m, r in results:
            v = parse_verdict(r["text"]) if r["ok"] else None
            if r["ok"] and v is None:
                self.event("status", f"{m['id']} gave no VERDICT line; counted as CHANGES", member=m["id"])
            verdict = v or ("CHANGES" if r["ok"] else "ERROR")
            verdicts.append(verdict)
            self.state["reviews"].append({"iter": self.iteration(), "round": rnd, "member": m["id"], "verdict": verdict,
                                          "text": r["text"] if r["ok"] else f"(review failed: {r['error']})"})
        if all(v == "ERROR" for v in verdicts):
            self.state["reviews"] = [x for x in self.state["reviews"]
                                     if not (x["round"] == rnd and x.get("iter", 1) == self.iteration())]
            return self.wait("error", "All reviewers failed. Check the step logs.", ["retry", "abort"])
        if self.ttype() == "review" and not self.fix_mode():
            return self.go("lead_final")
        if all(v == "APPROVE" for v in verdicts if v != "ERROR"):
            self.event("status", f"Review round {rnd}: approved; the lead checks the work")
            return self.go("lead_check")
        limit = int(self.settings.get("max_review_rounds", 3)) + self.state.get("extra_review_rounds", 0)
        repeated = self._repeated_findings(rnd)
        if rnd >= limit or repeated:
            why = (f"the same findings came back in two rounds ({', '.join(sorted({x.split(':')[0] for x in repeated})[:3])})" if repeated and rnd < limit
                   else f"reviewers still request changes after {rnd} rounds")
            if self.state.get("arbitrations", 0) < int(self.settings.get("max_arbitrations", 1)):
                self.state["arbitration_reason"] = why
                self.event("status", f"Escalating to the lead: {why}")
                return self.go("arbitrate")
            return self.wait("review_exhausted", f"After the lead's arbitration, {why}.",
                             ["approve_anyway", "more_round", "abort"],
                             lead=(self.state.get("arbitration") or {}).get("text"))
        self.go("fix")

    def _revert_readonly(self, who: str):
        """Reviewers and the lead must not change code: undo anything they touched (in every repo of the task)."""
        for name, ctx in self._repos():
            wt = Path(ctx["worktree"])
            if wt.exists() and git(wt, "status", "--porcelain", check=False):
                git(wt, "reset", "-q", "--hard", "HEAD")
                git(wt, "clean", "-qfd")      # git-excluded folders (.brigade-repos, …) are kept
                self.event("status", f"{who} modified files{' in ' + name if self.multi() else ''}; changes were reverted.")

    @staticmethod
    def _serious(text: str) -> set[str]:
        """BLOCKER/MAJOR findings keyed by 'path:line' (line rounded so small shifts still match)."""
        out = set()
        for m in re.finditer(r"\[(BLOCKER|MAJOR)\]\**\s*`?([\w./-]+\.\w+)(?::(\d+))?", text or ""):
            ln = m.group(3)
            out.add(f"{m.group(2)}:{int(ln) // 10 * 10}" if ln else m.group(2))
        return out

    def _repeated_findings(self, rnd: int) -> list[str]:
        if rnd < 2:
            return []
        cur = [x for x in self.state["reviews"] if x.get("iter", 1) == self.iteration()]
        now = set().union(*[self._serious(x["text"]) for x in cur if x["round"] == rnd]) if cur else set()
        before = set().union(*[self._serious(x["text"]) for x in cur if x["round"] == rnd - 1]) if cur else set()
        return sorted(now & before)

    def _test_gate(self, dev: dict) -> bool:
        """Run the team's test command after a dev commit. One automatic fix attempt; never blocks the run.
        Returns False only when the run must wait (commit failure / step error)."""
        cmd = (self.settings.get("test_command") or "").strip()
        if not cmd:
            self.state["test_gate"] = None
            return True
        wt = Path(self.state["worktree"])
        timeout = int(self.settings.get("test_timeout_min", 20)) * 60
        attempts = int(self.settings.get("test_fix_attempts", 1))
        for i in range(attempts + 1):
            self.event("status", f"Test gate: running `{cmd}`")
            try:
                p = subprocess.run(["bash", "-lc", cmd], cwd=str(wt), capture_output=True, text=True,
                                   env=self.env(), timeout=timeout)
                ok, out = p.returncode == 0, (p.stdout + "\n" + p.stderr).strip()
            except subprocess.TimeoutExpired:
                ok, out = False, f"(timed out after {timeout // 60} min)"
            self.state["test_gate"] = {"cmd": cmd, "ok": ok, "output": out[-6000:], "at": time.strftime("%H:%M:%S")}
            self.artifact("test_gate", f"$ {cmd}\n\n{out}")
            self.event("status" if ok else "error", f"Test gate {'passed ✔' if ok else 'FAILED'}: {cmd}")
            self.save()
            if ok or i == attempts:
                return True
            r = self.call(f"testfix{i + 1}", dev, render("test_fix", cmd=cmd, output=out[-6000:], language=self.lang()))
            if self.state["status"] != "running":
                return False
            if not r["ok"]:
                self.event("error", f"The dev could not fix the failing tests: {r['error']}")
                return True
            if not self._commit_with_dev_fix(dev, f"test fix {i + 1}", r["text"]):
                return False
        return True

    def do_fix(self):
        dev = self.member(self.state["chosen_dev"])
        rnd = self.state["review_round"]
        arb = self.state.pop("arbitration_accepted", None)
        lead_fb = self.state.pop("lead_feedback", None)
        reviews = self._reviews_md(rnd)
        if lead_fb:
            arb = None
            reviews = ("## The lead checked the work and sends it back. Do exactly this\n" + lead_fb
                       + "\n\n<details><summary>Last reviews, for context</summary>\n\n" + reviews + "\n</details>")
            self.state["extra_review_rounds"] = self.state.get("extra_review_rounds", 0) + 1
        if arb:
            reviews = ("## Decision from the lead (fix ONLY these; the lead rejected the other findings)\n" + arb
                       + "\n\n<details><summary>Original reviews, for context</summary>\n\n" + reviews + "\n</details>")
        prompt = render("fix", brief=self.brief(), round=rnd, reviews=reviews, human_notes="",
                        language=self.lang())
        pending = self.state.pop("commit_pending", None)
        if pending and pending.get("stage") == "fix":
            r = {"ok": True, "text": pending.get("report", "")}
        else:
            r = self.call(f"fix{rnd}", dev, prompt)
        if self.state["status"] != "running":
            return
        if not r["ok"]:
            return self.wait("error", f"Fix step failed: {r['error']}", ["retry", "abort"])
        if not self._commit_with_dev_fix(dev, f"fix round {rnd}", r["text"]):
            return
        self.state["fix_reports"].append(r["text"])
        if not self._test_gate(dev):
            return
        if not self.members("reviewer") or not self.builds():
            return self.go("lead_check")
        self.state["review_round"] = rnd + 1
        self.go("review")

    def do_arbitrate(self):
        lead = self.members("lead")[0]
        rnd = self.state["review_round"]
        stat, _ = self._diff_block()
        fixes = self.state.get("fix_reports") or []
        prompt = render("arbitrate", member_id=lead["id"], round=rnd, brief=self.brief(), title=self.state["title"],
                        task=self.task_text(), reviews=self._reviews_md(),
                        fix_reports="\n\n".join(f"### Fix round {i + 1}\n{t}" for i, t in enumerate(fixes)) or "(none)",
                        test_gate=self.test_gate_md(), stat=stat, language=self.lang())
        prompt = f"Why you are asked: {self.state.pop('arbitration_reason', 'review did not converge')}.\n\n" + prompt
        r = self.call(f"arbitrate{rnd}", lead, prompt)
        if self.state["status"] != "running":
            return
        self._revert_readonly("The lead")
        if not r["ok"]:
            return self.wait("review_exhausted", f"Review did not converge and the lead could not arbitrate: {r['error']}",
                             ["approve_anyway", "more_round", "abort"])
        self.state["arbitrations"] = self.state.get("arbitrations", 0) + 1
        decision = (parse_block(r["text"], "DECISION") or "").upper()
        accepted = parse_block(r["text"], "ACCEPTED") or ""
        self.state["arbitration"] = {"round": rnd, "decision": decision.split()[0] if decision else "?", "text": r["text"]}
        self.artifact(f"arbitration-{rnd}", r["text"])
        if decision.startswith("SHIP"):
            self.event("status", "Lead decided the review is done: remaining findings rejected")
            return self.go("lead_check")
        if decision.startswith("FIX") and accepted.strip().lower() not in ("", "none"):
            self.state["arbitration_accepted"] = accepted
            self.state["extra_review_rounds"] = self.state.get("extra_review_rounds", 0) + 1
            self.event("status", "Lead kept some findings; one more fix round on those only")
            return self.go("fix")
        q = parse_block(r["text"], "QUESTIONS") or r["text"]
        self.wait("review_exhausted", "Review did not converge and the lead wants your decision.",
                  ["approve_anyway", "more_round", "abort"], questions=q, lead=r["text"])

    # ---- lead check: the gate before any push or merge request ------------------

    def _git_facts(self) -> str:
        out = []
        for name, ctx in self._repos():
            wt = Path(ctx["worktree"])
            base = ctx["base_sha"]
            log = git(wt, "log", "--format=%h %s", f"{base}..HEAD", check=False) or "(no commits)"
            target = ctx.get("mr_target") or ctx["base_branch"]
            lines = ([f"### Repo `{name}`" + (" (primary)" if ctx is self.state else f" (in `{REPOS_DIR}/{name}`)")]
                     if self.multi() else [])
            lines += [f"- Working branch: `{ctx['branch']}`",
                      f"- Base: `{ctx['base_branch']}` at {base[:10]} (the task's commits start after this)",
                      f"- MR target if opened now: `{target}`",
                      f"- Merge request: {ctx.get('mr_url') or 'not opened yet'}",
                      f"- Commits of this task:\n```\n{log}\n```"]
            if ctx.get("history_rewritten"):
                lines.append("- The branch history was rewritten in this task; pushing needs the human's OK (force push).")
            out.append("\n".join(lines))
        ctx = self._mr_context()
        if ctx and "no merge request" not in ctx.lower():
            out.append(ctx)
        if self.multi():
            out.append("Several repositories: in GIT, prefix an operation with `@<repo>` to apply it to that repo "
                       f"(no prefix = `{self.primary_name()}`); MR_TARGET can be `<repo>=<branch>, <repo>=<branch>`.")
        return "\n\n".join(out)

    def do_lead_check(self):
        lead = self.members("lead")[0]
        n = self.state.get("lead_checks", 0) + 1
        limit = int(self.settings.get("max_lead_checks", 4))
        rnd = self.state.get("review_round") or 0
        _, diff_block = self._diff_block(full=True)
        arb = self.state.get("arbitration")
        hist = "\n\n".join(f"### Check {i + 1}: {h['verdict']}\n{h['text'][:2500]}"
                           for i, h in enumerate(self.state.get("lead_check_history") or [])) or "(this is your first check)"
        prompt = render("lead_check", member_id=lead["id"], title=self.state["title"], task=self.task_text(),
                        brief=self.brief(), git_facts=self._git_facts(), conventions=self._conventions(),
                        test_gate=self.test_gate_md(), tester_report=self.state.get("tester_report") or "(no tester on this task)",
                        dev_report=((self.state.get("fix_reports") or [None])[-1] or self.state.get("impl_report") or "(none)")[:6000],
                        reviews=self._reviews_md(rnd) if rnd else "(no review step)",
                        arbitration=(f"## Your arbitration of the review\n{arb['text']}" if arb else ""),
                        history=hist, diff_block=diff_block, language=self.lang())
        notes = self.human_notes()
        if notes:
            prompt = notes + "\n\n" + prompt
        r = self.call(f"leadcheck{n}", lead, prompt)
        if self.state["status"] != "running":
            return
        self._revert_readonly("The lead")
        if not r["ok"]:
            return self.wait("error", f"The lead could not check the work: {r['error']}", ["retry", "abort"])
        text = r["text"]
        verdict = (parse_block(text, "VERDICT") or "").upper().split(" ")[0].strip("*`.") or "ASK_HUMAN"
        table = re.sub(r"\s*```\s*$", "", text.split("VERDICT:")[0].strip())
        reason = ""
        if verdict == "DONE" and ("❌" in table or "⚠" in table):
            verdict, reason = "ASK_HUMAN", "The lead answered DONE but some criteria are not ✅."
        if verdict == "DONE" and self.state.get("test_gate") and not self.state["test_gate"]["ok"]:
            verdict, reason = "ASK_HUMAN", "The lead answered DONE but the test gate is failing."
        self.state["lead_checks"] = n
        self.state.setdefault("lead_check_history", []).append({"verdict": verdict, "text": text})
        self.artifact(f"lead-check-{n}", text)
        for key, field in (("MR_TITLE", "mr_title"), ("MR_DESCRIPTION", "mr_description")):
            v = _none_to_empty(parse_block(text, key) or "")
            if v:
                self.state[field] = v.split("\n")[0].strip("`* ") if key == "MR_TITLE" else v
        tgt = _none_to_empty((parse_block(text, "MR_TARGET") or "").split("\n")[0].strip("`* "))
        if tgt:
            self._set_targets(tgt)
        self.state["lead_check"] = {"n": n, "verdict": verdict, "text": text}
        if verdict == "DONE":
            self.event("status", f"Lead check {n}: everything is green ✔")
            return self.go("mr")
        if verdict in ("FIX", "GIT") and n >= limit:
            verdict, reason = "ASK_HUMAN", f"Still not green after {n} lead checks."
        if verdict == "FIX":
            fix = _none_to_empty(parse_block(text, "FIX") or "")
            if not self.members("dev"):
                verdict, reason = "ASK_HUMAN", "The lead wants code changes but no dev is on this task."
            else:
                self.state["lead_feedback"] = fix or text
                self.event("status", f"Lead check {n}: back to the developer")
                return self.go("fix")
        if verdict == "GIT":
            ok, report = self._git_ops(_none_to_empty(parse_block(text, "GIT") or ""))
            self.state.setdefault("lead_check_history", [])[-1]["text"] += f"\n\n**Orchestrator ran the git operations:**\n{report}"
            if not ok:
                verdict, reason = "ASK_HUMAN", f"A git operation failed (the branch was restored):\n{report}"
            else:
                dev = self.member(self.state["chosen_dev"]) if self.state.get("chosen_dev") else (self.members("dev") or [None])[0]
                if dev and not self._test_gate(dev):
                    return
                return self.go("lead_check")
        q = _none_to_empty(parse_block(text, "QUESTIONS") or "")
        self.wait("lead_check_human", (reason + " " if reason else "") + "The lead needs you before the merge request.",
                  ["answer", "send_to_dev", "accept_anyway", "abort"], questions=(q + "\n\n---\n\n" if q else "") + table.strip())

    def _set_target(self, branch: str, ctx: dict | None = None):
        ctx = ctx if ctx is not None else self.state
        branch = branch.removeprefix("origin/").removeprefix(f"{(self.settings.get('mr') or {}).get('remote', 'origin')}/")
        cur = ctx.get("mr_target") or ctx["base_branch"]
        if branch and branch != cur:
            ctx["mr_target"] = branch
            if ctx.get("mr_created"):
                ctx["mr_retarget"] = True
            name = next((n for n, c in self._repos() if c is ctx), "")
            self.event("status", f"MR target{' (' + name + ')' if self.multi() else ''} set to {branch}")

    def _set_targets(self, spec: str):
        """MR_TARGET from the lead: `branch` (primary repo) or `repo=branch, repo=branch`."""
        if "=" not in spec:
            return self._set_target(spec)
        for part in re.split(r"[,;\n]+", spec):
            if "=" in part:
                name, br = (x.strip(" `*") for x in part.split("=", 1))
                c = self._ctx(name)
                if c is not None and br:
                    self._set_target(br, c)

    def _git_ops(self, ops: str) -> tuple[bool, str]:
        """Branch work the lead asked for (the developer may not rebase). Local only, with a backup to restore.
        `@<repo> OP …` applies to another repo of the task; without a prefix, to the primary repo."""
        remote = (self.settings.get("mr") or {}).get("remote", "origin")
        env = self.env()
        k = self.state.get("git_ops_count", 0) + 1
        self.state["git_ops_count"] = k
        keys = ("base_sha", "base_branch", "mr_target", "mr_retarget", "history_rewritten")
        snap = {}       # repo name -> (ctx, head, backup, saved fields), taken before the first change to that repo
        done = []

        def touch(name: str, ctx: dict):
            if name not in snap:
                wt = Path(ctx["worktree"])
                head = git(wt, "rev-parse", "HEAD")
                backup = f"brigade-backup/{self.id}-{k}"
                git(wt, "branch", "-f", backup, head)
                snap[name] = (ctx, head, backup, {x: ctx.get(x) for x in keys})

        def restore(msg: str) -> tuple[bool, str]:
            for name, (ctx, head, backup, saved) in snap.items():
                wt = Path(ctx["worktree"])
                sh(wt, ["git", "rebase", "--abort"], env=env)
                git(wt, "reset", "-q", "--hard", backup)
                ctx.update(saved)
            where = ", ".join(f"{n} → {h[:10]}" for n, (_, h, _, _) in snap.items())
            return False, "\n".join(done + [msg, f"(restored: {where}; backup branch brigade-backup/{self.id}-{k})"])

        for line in [x.strip(" -*`") for x in ops.splitlines() if x.strip(" -*`")]:
            m = re.match(r"(?:@([\w.-]+)\s+)?(REBASE_ONTO|SQUASH|TARGET)\s+(.+)$", line)
            if not m:
                return restore(f"Unknown operation: {line}")
            rname, op, arg = m.group(1) or self.primary_name(), m.group(2), m.group(3).strip().strip("`\"'")
            ctx = self._ctx(rname)
            if ctx is None:
                return restore(f"Unknown repo @{rname}")
            tag = f"[{rname}] " if self.multi() else ""
            wt = Path(ctx["worktree"])
            pushed = bool(git(wt, "rev-parse", "--verify", "-q", f"refs/remotes/{remote}/{ctx['branch']}", check=False))
            if op == "REBASE_ONTO":
                touch(rname, ctx)
                if arg.startswith(f"{remote}/"):
                    sh(wt, ["git", "fetch", "-q", remote, arg[len(remote) + 1:]], env=env)
                new_base = git(wt, "rev-parse", "--verify", "-q", arg, check=False)
                if not new_base:
                    return restore(f"{tag}REBASE_ONTO {arg}: no such branch or commit")
                old_branch = ctx["base_branch"]
                code, out = sh(wt, ["git", "rebase", "--onto", new_base, ctx["base_sha"]], env=env)
                if code != 0:
                    return restore(f"{tag}REBASE_ONTO {arg} failed (conflicts?):\n{out[-1500:]}")
                ctx["base_sha"] = new_base
                ctx["base_branch"] = arg.removeprefix(f"{remote}/")
                ctx["history_rewritten"] = ctx.get("history_rewritten") or pushed
                if not ctx.get("mr_target") or ctx.get("mr_target") == old_branch:
                    self._set_target(ctx["base_branch"], ctx)
                done.append(f"- {tag}REBASE_ONTO {arg}: ok, base is now {new_base[:10]}")
            elif op == "SQUASH":
                if (git(wt, "rev-list", "--count", f"{ctx['base_sha']}..HEAD") or "0") == "0":
                    return restore(f"{tag}SQUASH: no commits to squash")
                touch(rname, ctx)
                git(wt, "reset", "-q", "--soft", ctx["base_sha"])
                code, out = sh(wt, ["git", "commit", "-q", "-m", arg], env=env)
                if code != 0:
                    return restore(f"{tag}SQUASH failed (pre-commit hook?):\n{out[-1500:]}")
                ctx["history_rewritten"] = ctx.get("history_rewritten") or pushed
                done.append(f"- {tag}SQUASH: ok, one commit \"{arg}\"")
            else:
                self._set_target(arg, ctx)
                done.append(f"- {tag}TARGET {arg}: ok")
        self.event("status", "Git operations by the lead:\n" + "\n".join(done))
        return True, "\n".join(done) or "(no operations)"

    def do_mr(self):
        if self.fix_mode():
            return self._push_fixes()
        mr = self.settings.get("mr") or {}
        tool = (mr.get("tool") or "none") if mr.get("enabled") else "none"
        if self.wanted() and "mr" not in self.wanted():
            if not self.state.get("branch_named") and not self.state.get("mr_url"):
                self._name_branch(f"{'fix' if self.ttype() == 'quickfix' else 'feat'}/{slugify(self.state['title'])}")
            self.event("status", f"No merge request asked for: the work stays on branch {self.state['branch']}")
            return self.go("lead_final")
        if not self.state.get("branch_named") and not self.state.get("mr_url"):   # no lead naming (no intake)
            prefix = "fix" if self.ttype() == "quickfix" else "feat"
            self._name_branch(f"{prefix}/{slugify(self.state['title'])}")
        desc = self.state.get("mr_description") or mr_summary(self.state.get("impl_report", ""))
        self.artifact("mr_description", desc)
        if tool == "none":
            self.state["mr_url"] = None
            self.event("status", f"MR disabled. Result is on local branch {self.state['branch']}")
            return self.go("lead_final")
        if self.state.pop("push_skipped", False):
            self.event("status", f"Not pushed: the work stays on local branch {self.state['branch']}")
            return self.go("lead_final")
        remote = mr.get("remote", "origin")
        # extra repos first (only those the team changed), the primary last so its MR can link to the others
        plan = []
        for name, ctx in self._repos()[1:] + self._repos()[:1]:
            primary = ctx is self.state
            if not primary and not ctx.get("mr_created") and not self._commits_in(ctx):
                continue
            wt, branch = Path(ctx["worktree"]), ctx["branch"]
            remote_sha = git(wt, "rev-parse", "--verify", "-q", f"refs/remotes/{remote}/{branch}", check=False)
            force = bool(remote_sha) and bool(ctx.get("history_rewritten")) and \
                subprocess.run(["git", "merge-base", "--is-ancestor", remote_sha, "HEAD"], cwd=str(wt),
                               capture_output=True).returncode != 0
            plan.append({"name": name, "ctx": ctx, "wt": wt, "branch": branch, "remote_sha": remote_sha, "force": force,
                         "target": ctx.get("mr_target") or ctx["base_branch"],
                         "retarget": bool(ctx.get("mr_created") and ctx.get("mr_retarget"))})
        risky = [p for p in plan if p["force"] or p["retarget"]]
        if risky and not self.state.get("mr_update_ok"):
            what, logs = [], []
            for p in risky:
                where = f" in {p['name']}" if self.multi() else ""
                if p["force"]:
                    what.append(f"force-push `{p['branch']}`{where} (its history was rewritten: rebase/squash); "
                                "refused if someone else pushed meanwhile")
                if p["retarget"]:
                    what.append(f"change the MR target{where} to `{p['target']}`")
                logs.append((f"[{p['name']}]\n" if self.multi() else "")
                            + git(p["wt"], "log", "--oneline", f"{p['ctx']['base_sha']}..HEAD"))
            return self.wait("mr_update_confirm", "Before updating the merge request, Brigade needs your OK to: "
                             + "; ".join(what) + ".", ["confirm_update", "skip_push", "abort"],
                             questions="Commits that will be on the branch:\n```\n" + "\n\n".join(logs) + "\n```")
        self.state["mr_update_ok"] = False
        for p in plan:
            argv = ["git", "push", "-u", remote, p["branch"]]
            if p["force"]:
                argv = ["git", "push", f"--force-with-lease=refs/heads/{p['branch']}:{p['remote_sha']}", "-u", remote, p["branch"]]
            code, out = sh(p["wt"], argv)
            self.event("status", f"git push{' (' + p['name'] + ')' if self.multi() else ''}: {out[-500:]}")
            if code != 0:
                return self.wait("error", f"git push failed{' in ' + p['name'] if self.multi() else ''}: {out[-800:]}",
                                 ["retry", "abort"])
            p["ctx"]["history_rewritten"] = False
            if p["retarget"]:
                argv = (["glab", "mr", "update", p["branch"], "--target-branch", p["target"]] if tool == "glab"
                        else ["gh", "pr", "edit", p["branch"], "--base", p["target"]])
                code, out = sh(p["wt"], argv)
                self.event("status" if code == 0 else "error",
                           f"MR target{' (' + p['name'] + ')' if self.multi() else ''} → {p['target']}: "
                           f"{'ok' if code == 0 else out[-300:]}")
                if code == 0:
                    p["ctx"]["mr_retarget"] = False
        title = self.state.get("mr_title") or self.state["title"]
        for p in plan:
            ctx, branch, wt = p["ctx"], p["branch"], p["wt"]
            if ctx.get("mr_created"):
                # Follow-up: the push already updated the existing MR; optionally add a short note for this round.
                if not mr.get("post_notes"):
                    self.event("status", f"MR updated by push{' (' + p['name'] + ')' if self.multi() else ''}")
                    continue
                ups = self.state.get("followups") or []
                ask = (ups[-1]["text"].strip().splitlines() or [""])[0][:120] if ups else ""
                note = f"Follow-up: {ask}\n\n{mr_summary(self.state.get('impl_report', ''))}".strip()
                argv = (["glab", "mr", "note", branch, "-m", note] if tool == "glab"
                        else ["gh", "pr", "comment", branch, "--body", note])
                code, out = sh(wt, argv)
                self.event("status", f"MR updated by push; note: {'ok' if code == 0 else out[-300:]}")
                continue
            body = desc
            if self.multi():
                others = [f"- {n}: {c['mr_url']}" for n, c in self._repos() if c is not ctx and c.get("mr_url")]
                body = desc + (f"\n\nPart of one change across several repositories (this MR: `{p['name']}`)."
                               + ("\n" + "\n".join(others) if others else ""))
            if tool == "glab":
                argv = ["glab", "mr", "create", "--source-branch", branch, "--target-branch", p["target"],
                        "--title", title, "--description", body, "--yes"] + (["--draft"] if mr.get("draft", True) else [])
            else:
                argv = ["gh", "pr", "create", "--head", branch, "--base", p["target"], "--title", title,
                        "--body", body] + (["--draft"] if mr.get("draft", True) else [])
            code, out = sh(wt, argv)
            self.event("status", f"{tool}{' (' + p['name'] + ')' if self.multi() else ''}: {out[-500:]}")
            if code != 0:
                return self.wait("error", f"Creating the MR{' in ' + p['name'] if self.multi() else ''} failed: "
                                 f"{out[-800:]}", ["retry", "abort"])
            urls = re.findall(r"https?://\S+", out)
            ctx["mr_url"] = urls[-1] if urls else None
            ctx["mr_created"] = True
        self.go("lead_final")

    def _lead_report(self):
        lead = self.members("lead")[0]
        if self.ttype() == "report":
            out = self._out_dir()
            files = self._collect_outputs()
            intro = ("Your team produced the deliverable below. Open and check the files yourself (read-only) before "
                     "you report: are they correct, complete and what the human asked for?")
            body = (self.research_md() + "\n\n## What the producers say\n"
                    + "\n\n".join(f"### {x['member']}\n{x['text'][:6000]}" for x in self.state.get("produce_reports") or [])
                    + f"\n\n## Files (in {out})\n" + ("\n".join(f"- {f}" for f in files) or "(none)"))
            redo_left = self.state.get("redo_count", 0) < int(self.settings.get("max_redo", 1))
            fmt = ("- **Deliverable**: which file to open first and what it shows\n- **Key findings / numbers**\n"
                   "- **Done criteria** from the brief: each met or not, with evidence\n- **Caveats**\n"
                   "Then end with:\n```\nVERDICT: DONE" + (" | REDO" if redo_left else "") +
                   "\nFEEDBACK: <for REDO: exactly what the producers must fix; otherwise none>\n```")
        elif self.ttype() == "research":
            intro = "The researchers finished. Turn their notes into one clear answer for the human."
            body = self.research_md() or "(no research notes)"
            fmt = ("- **Answer / recommendation** (short)\n- **Options considered**, with trade-offs\n"
                   "- **Evidence and sources** (keep the researchers' links)\n"
                   "- **Open questions / next step**: if this should become a Build task, say what to build")
        else:
            stat, _ = self._diff_block(full=True)
            mr = self._mr_facts() if self.state.get("mr_url") else f"Branch {self.state['branch']} vs {self.state['base_branch']}"
            intro = "The reviewers finished reviewing an existing change. Merge their reviews into one review."
            body = f"## The change\n{mr}\n```\n{stat}\n```\n\n## Reviews\n{self._reviews_md()}"
            fmt = ("- **What the change does** (2–3 bullets)\n- **Findings**: merged and de-duplicated, highest severity first, "
                   "as `[SEVERITY] path:line — problem — fix`; check doubtful ones in the code and drop those that are wrong\n"
                   "- **Verdict**: approve / approve with small fixes / request changes, with one sentence why")
        fmt += self._actions_prompt()
        r = self.call("lead_final", lead, render("lead_report", member_id=lead["id"], intro=intro, title=self.state["title"],
                                                 task=self.task_text(), human_notes=self.human_notes(), body=body,
                                                 format=fmt, language=self.lang()))
        if self.state["status"] != "running":
            return
        self._revert_readonly("The lead")
        if not r["ok"]:
            return self.wait("error", f"The lead could not write the report: {r['error']}", ["retry", "abort"])
        if self.ttype() == "report" and (parse_block(r["text"], "VERDICT") or "").upper().startswith("REDO") \
                and self.state.get("redo_count", 0) < int(self.settings.get("max_redo", 1)):
            self.state["redo_count"] = self.state.get("redo_count", 0) + 1
            self.state["redo_feedback"] = parse_block(r["text"], "FEEDBACK") or r["text"]
            self.artifact(f"lead-check-{self.state['redo_count']}", r["text"])
            self.event("status", "The lead sent the deliverable back for another pass")
            return self.go("produce")
        text = self._take_actions(r["text"])
        self.state["lead_final"] = re.sub(r"\n*```\s*\n\s*VERDICT:.*?```\s*$", "", text, flags=re.S).strip()
        self.go("deliver")

    def _mr_facts(self) -> str:
        """Ask glab/gh about the MR directly, so the lead does not need GitLab access itself."""
        mr = self.settings.get("mr") or {}
        tool = (mr.get("tool") or "none") if mr.get("enabled") else "none"
        branch = self.state["branch"]
        if tool == "none" or not self.state.get("mr_url"):
            return f"(no merge request; the result is on local branch {branch})"
        wt = Path(self.state["worktree"])
        if tool == "glab":
            code, out = sh(wt, ["glab", "mr", "view", branch, "--output", "json"])
        else:
            code, out = sh(wt, ["gh", "pr", "view", branch, "--json",
                                "url,state,isDraft,baseRefName,headRefName,title,body,statusCheckRollup,mergeable"])
        if code != 0:
            return f"URL: {self.state.get('mr_url') or '?'}\n(could not read MR details: {out[-300:]})"
        try:
            d = json.loads(out[out.index("{"):out.rindex("}") + 1])
        except ValueError:
            return f"URL: {self.state.get('mr_url') or '?'}\n{out[:1500]}"
        if tool == "glab":
            pipe = d.get("head_pipeline") or d.get("pipeline") or {}
            facts = {"URL": d.get("web_url"), "State": d.get("state"), "Draft": d.get("draft"),
                     "Source → target": f"{d.get('source_branch')} → {d.get('target_branch')}",
                     "Pipeline": f"{pipe.get('status')} {pipe.get('web_url') or ''}".strip() if pipe else "none",
                     "Merge status": d.get("detailed_merge_status") or d.get("merge_status"),
                     "Conflicts": d.get("has_conflicts")}
            body = d.get("description") or ""
        else:
            checks = d.get("statusCheckRollup") or []
            facts = {"URL": d.get("url"), "State": d.get("state"), "Draft": d.get("isDraft"),
                     "Source → target": f"{d.get('headRefName')} → {d.get('baseRefName')}",
                     "Checks": ", ".join(f"{c.get('name')}={c.get('conclusion') or c.get('status')}" for c in checks) or "none",
                     "Mergeable": d.get("mergeable")}
            body = d.get("body") or ""
        lines = [f"- {k}: {v}" for k, v in facts.items()]
        if facts.get("Source → target", "").split(" → ")[-1] != self.state["base_branch"]:
            lines.append(f"- WARNING: expected target branch {self.state['base_branch']}")
        self.state["mr_facts"] = facts
        return "\n".join(lines) + f"\n\nMR description as posted:\n```\n{body[:1500]}\n```"

    def do_lead_final(self):
        if self.ttype() in ("research", "report") or (self.ttype() == "review" and not self.fix_mode()):
            return self._lead_report()
        if self._produce_missing_files():   # make asked-for report/dashboard before the lead checks the result
            return
        chk = self.state.get("lead_check")
        if chk and (chk["verdict"] == "DONE" or self.state.get("accepted_by_human")):
            facts = self._mr_facts() if self.state.get("mr_url") else f"Branch `{self.state['branch']}` (not pushed)"
            for r in self.state.get("extra_repos") or []:
                facts += (f"\n- Repo `{r['name']}`: " + (r["mr_url"] or f"branch `{r['branch']}` (no merge request)")
                          if r.get("mr_url") or self._commits_in(r) else f"\n- Repo `{r['name']}`: no changes")
            head = "" if chk["verdict"] == "DONE" else "**You accepted this with the open items below.**\n\n"
            body = re.sub(r"\n*```\s*\n\s*VERDICT:.*?```\s*$", "", chk["text"], flags=re.S).strip()
            self.state["lead_final"] = head + body + "\n\n## Merge request\n" + facts
            return self.go("deliver")
        if not self.settings.get("lead_final_review", True):
            return self.go("deliver")
        lead = self.members("lead")[0]
        _, diff_block = self._diff_block(full=True)
        mr_info = self._mr_facts()
        files = (self.state.get("outputs") or {}).get(str(self.iteration()), [])
        if files:
            mr_info += (f"\n\nDeliverable files made for the human (in {Path(self.state['worktree']) / OUT_DIR}; open and "
                        "check them): " + ", ".join(files))
        if self.wanted():
            mr_info += "\n\nOutputs the human asked for:\n" + self.outputs_md()
        arb = self.state.get("arbitration")
        reviews = self._reviews_md() + (f"\n\n### Your arbitration (round {arb['round']})\n{arb['text']}" if arb else "")
        prompt = render("lead_final", brief=self.brief(), test_gate=self.test_gate_md(),
                        title=self.state["title"], task=self.task_text(),
                        plan=self.state.get("approved_plan", ""), reviews=reviews,
                        mr_info=mr_info, diff_block=diff_block, language=self.lang()) + self._actions_prompt()
        r = self.call("lead_final", lead, prompt)
        if self.state["status"] != "running":
            return
        self._revert_readonly("The lead")
        self.state["lead_final"] = self._take_actions(r["text"]) if r["ok"] else f"(lead final review failed: {r['error']})"
        self.go("deliver")

    # ---- external actions the lead proposes ---------------------------------

    def _actions_prompt(self) -> str:
        return actionsmod.prompt_md(actionsmod.available(self.state, self.settings))

    def _take_actions(self, text: str) -> str:
        clean, found = actionsmod.parse(text)
        allowed = set(actionsmod.available(self.state, self.settings))
        acts = self.state.setdefault("actions", [])
        for a in found:
            if a["kind"] not in allowed:
                continue
            acts.append({**a, "id": f"a{len(acts) + 1}", "iteration": self.iteration(), "status": "proposed",
                         "result": "", "label": actionsmod.KINDS[a["kind"]]})
        if found:
            self.event("status", f"The lead proposes {len(found)} action(s) for you to approve")
        return clean

    def act(self, action_id: str, op: str, body: str | None = None) -> dict:
        """Approve (perform) or dismiss one proposed action. Called from the server, outside the run loop."""
        a = next((x for x in self.state.get("actions") or [] if x["id"] == action_id), None)
        if not a:
            raise KeyError(action_id)
        if a["status"] == "done":
            raise RuntimeError("this action was already done")
        if body is not None and body.strip():
            a["body"] = body.strip()
        if op == "dismiss":
            a["status"] = "dismissed"
            self.event("human", f"[dismissed action] {a['label']} {a['target']}")
        elif op == "approve":
            try:
                a["result"] = actionsmod.execute(a, self.state, self.settings)
                a["status"] = "done"
                self.event("status", f"✔ {a['result']}")
            except Exception as exc:
                a["status"], a["result"] = "failed", str(exc)[:500]
                self.event("error", f"Action failed: {a['label']} {a['target']}: {a['result']}")
        a["at"] = time.strftime("%H:%M:%S")
        self.save()
        return a


# --------------------------------------------------------------------------- manager


class Manager:
    def __init__(self):
        RUNS_DIR.mkdir(exist_ok=True)
        self.runs: dict[str, Run] = {}
        for d in sorted(RUNS_DIR.iterdir()):
            if (d / "state.json").exists():
                run = Run(d.name)
                was_running = run.state["status"] == "running"
                # no agent survives a restart: steps still marked running were killed with the old server
                stale = [st for st in run.state.get("steps", []) if st.get("status") == "running"]
                steps = run.state.get("steps", [])
                for st in stale:
                    later = [x["started"] for x in steps[steps.index(st) + 1:] if x.get("started")]
                    st.update(status="error", ended=later[0] if later else st["started"],
                              error="Interrupted: Brigade was restarted while this step was running")
                if stale:
                    run.save()
                if was_running:  # server died mid-step
                    run.wait("error", "The server restarted while a step was running. Retry that step?",
                             ["retry", "abort"])
                self.runs[d.name] = run

    def create(self, *, team_name: str, repo: str, base_branch: str, title: str, task: str,
               grants: list | None = None, repo_venv: str = "", task_type: str = "auto",
               review_target: str = "", review_staffing: bool | None = None,
               outputs: list | None = None, output_note: str = "", resources: list | None = None,
               repos: list | None = None) -> Run:
        base_explicit = base_branch.strip()
        team = load_team(team_name)
        task_type = task_type if task_type in TASK_TYPES else "auto"
        missing = [r for r in TASK_NEEDS[task_type] if not any(m["role"] == r for m in team["members"])]
        if missing:
            raise RuntimeError(f"A {task_type} task needs at least one {', '.join(missing)} in the team")
        repo_path = Path(repo).expanduser().resolve()
        top = git(repo_path, "rev-parse", "--show-toplevel")
        review_ref, mr_url, snap = None, None, None
        run_id = f"{datetime.now():%Y%m%d-%H%M%S}-{slugify(title)}"
        if task_type == "review":
            if not review_target.strip():
                raise RuntimeError("Give the MR (URL, !number), branch, or worktree path to review")
            target, wip_path = normalize_review_target(top, review_target)
            review_ref, src, base_branch, base_ref, mr_url = resolve_review_target(top, target, base_branch.strip())
            if wip_path and git(wip_path, "status", "--porcelain", check=False):
                sha, n = snapshot_worktree(wip_path, f"refs/brigade/snapshots/{run_id}")
                snap = {"path": wip_path, "files": n, "commit": sha, "branch_ref": review_ref}
                review_ref = sha
            base_sha = git(top, "merge-base", base_ref, review_ref)
        else:
            base_branch = base_branch.strip() or git(top, "rev-parse", "--abbrev-ref", "HEAD")
            base_sha = git(top, "rev-parse", base_branch)
            if task_type == "research":  # read-only task: no new branch
                review_ref, src = base_sha, base_branch
        rdir = RUNS_DIR / run_id
        rdir.mkdir(parents=True)
        worktree = rdir / "worktree"
        if review_ref:
            branch = src
            git(top, "worktree", "add", "-q", "--detach", str(worktree), review_ref)
        else:
            branch = f"brigade/{run_id}"
            git(top, "worktree", "add", "-q", "-b", branch, str(worktree), base_sha)
        state = {
            "base_explicit": bool(base_explicit), "id": run_id, "title": title, "task": task, "repo": top, "base_branch": base_branch,
            "base_sha": base_sha, "branch": branch, "worktree": str(worktree), "team_name": team_name,
            "team": team, "created_at": datetime.now().isoformat(timespec="seconds"),
            "status": "running", "stage": "access" if grants else "plan", "waiting": None,
            "tools": grants or [], "access": None, "repo_venv": repo_venv.strip() or repo_python_env(top), "sessions": {}, "plans": {},
            "chosen_dev": None, "human_notes": [], "reviews": [], "fix_reports": [], "steps": [],
            "plan_round": 0, "review_round": 0, "mr_url": mr_url, "lead_final": None,
            "own_branch": None if review_ref else branch,
            "task_type": task_type, "review_ref": review_ref, "review_target": review_target.strip() or None,
            "review_snapshot": snap,
            "research": [], "auto": task_type == "auto", "forced_type": None if task_type == "auto" else task_type,
            "review_staffing": bool(team.get("settings", {}).get("review_staffing", False)
                                    if review_staffing is None else review_staffing),
            "staff": None, "outputs_wanted": [o for o in outputs or [] if o in OUTPUT_KINDS],
            "output_note": output_note.strip(),
        }
        (rdir / "state.json").write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
        run = Run(run_id)
        team_res = [{"path": p, "mode": "auto", "from_team": True}
                    for p in (team.get("settings", {}).get("resources") or []) if str(p).strip()]
        if resources or team_res:
            run.add_resources(team_res + list(resources or []))
        if repos and task_type != "review":
            try:
                run.add_repos(repos)
            except Exception:
                shutil.rmtree(rdir, ignore_errors=True)
                git(top, "worktree", "prune", check=False)
                raise
        if not grants:
            run.state["stage"] = run.first_stage()
            run.save()
        run.event("status", f"{task_type.capitalize()} task created · repo {top} · base {base_branch}@{base_sha[:8]} · "
                            f"{'reviewing' if task_type == 'review' else 'branch'} {branch}")
        self.runs[run_id] = run
        run.start()
        return run

    def get(self, run_id: str) -> Run:
        return self.runs[run_id]
