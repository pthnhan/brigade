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

    def task_text(self) -> str:
        """Original task, plus history and the current follow-up request when there is one."""
        text = self.state["task"]
        res = self.resources_md()
        if res:
            text = text + "\n\n" + res
        ups = self.state.get("followups") or []
        if not ups:
            return text
        parts = [text, "\n## What the team already delivered"]
        for h in self.state.get("history") or []:
            parts.append(f"### Round {h['iteration']}\n" + (h.get("lead_final") or h.get("impl_report") or "(no summary)")[:4000])
        cur = ups[-1]
        parts.append(f"\n## NEW follow-up request #{cur['iteration']} (this is what you must do now)\n{cur['text']}")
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
        self.event("status", "No review step for this task; going to the merge request")
        self.go("mr")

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
            if granted:
                key = self.state.setdefault("agent_key", secrets.token_urlsafe(24))
                agentproxy.register(key, self.id, {g["id"]: g["params"] for g in self.state.get("tools") or []})
                agent_env = {"BRIGADE_AGENT_SOCK": str(agentproxy.SOCK), "BRIGADE_AGENT_KEY": key}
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
            "access": self.do_access, "post_intake": self.do_post_intake, "plan": self.do_plan, "lead_gate": self.do_lead_gate, "plan_revise": self.do_plan_revise,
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
        if self.state.get("agent_key"):
            agentproxy.unregister(self.state["agent_key"])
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
        if note.strip():
            self.state.setdefault("human_notes", []).append({"stage": self.state["stage"], "text": note.strip()})
        self.state.update(status="running", waiting=None)
        self.event("human", f"[resume] {note.strip()}" if note.strip() else "[resume]")
        self.event("status", f"Resuming at stage '{self.state['stage']}'")
        self.save()
        self.start()

    def followup(self, text: str, plan_gate: str = "", reload_team: bool = False, grants: list | None = None,
                 review_staffing: bool | None = None, outputs: list | None = None, output_note: str = "",
                 resources: list | None = None):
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
        st = self.state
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
                  proposal=None, produce_reports=[], redo_count=0,
                  human_notes=[], status="running", waiting=None, expiry_ack=False, access=None)
        if grants is not None:
            st["tools"] = grants
        if review_staffing is not None:
            st["review_staffing"] = bool(review_staffing)
        if resources:
            self.add_resources(resources)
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
        if plan["worktree"]:
            git(top, "worktree", "remove", "--force", plan["worktree"], check=False)
        git(top, "worktree", "prune", check=False)
        for b in plan["delete_branches"]:
            git(top, "branch", "-D", b, check=False)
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
                self.go("mr")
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
                                             task=self.task_text(), human_notes=self.human_notes(), roster=roster,
                                             playbooks=books, forced=forced, conventions=self._conventions(),
                                             mr_context=self._mr_context(), outputs=self.outputs_md(),
                                             tools=self._tools_md(), language=self.lang()))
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
                "mr_title": _none_to_empty((parse_block(text, "MR_TITLE") or "").split("\n")[0].strip("`* ")), "why": _none_to_empty(parse_block(text, "WHY")),
                "brief": _none_to_empty(parse_block(text, "BRIEF")), "research": _none_to_empty(parse_block(text, "RESEARCH")),
                "staff": staff, "tools": self._parse_tool_requests(parse_block(text, "TOOLS") or "", team),
                "note": text}
        prop, problem = self._normalize_proposal(prop)
        self.state["proposal"] = prop
        if problem:
            return self.wait("team_problem", problem, ["reload_retry", "abort"])
        self.state["tool_requests_done"] = False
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
        """'- athena: res-1, dev — why' → [{id, roles, why}] for tools that are not yet granted to those roles."""
        cat = toolsmod.catalog()
        by_id = {m["id"]: m["role"] for m in team} | {self.members("lead")[0]["id"]: "lead"}
        granted = {g["id"]: set(g["roles"]) for g in self.state.get("tools") or []}
        out = []
        for line in block.splitlines():
            mm = re.match(r"\s*[-*]\s*`?([\w.-]+)`?\s*:\s*(.*)", line)
            if not mm or mm.group(1) not in cat:
                continue
            who, why = (re.split(r"\s+(?:—|–|-)\s+", mm.group(2), maxsplit=1) + [""])[:2]
            roles = set()
            for tok in re.split(r"[,\s]+", who.strip("`* ")):
                tok = tok.strip("`*.").lower()
                if tok in by_id:
                    roles.add(by_id[tok])
                elif tok.rstrip("s") in toolsmod.ROLES:
                    roles.add(tok.rstrip("s"))
            roles = roles or set(toolsmod.default_roles(cat[mm.group(1)]))
            missing = roles - granted.get(mm.group(1), set())
            if missing:
                out.append({"id": mm.group(1), "roles": sorted(granted.get(mm.group(1), set()) | roles),
                            "new_roles": sorted(missing), "why": _none_to_empty(why.strip())})
        return out

    def _tool_defaults(self, tid: str) -> dict:
        """Params for a tool the lead asks for: this task's grant, else the team's default tools, else the catalog."""
        for g in (self.state.get("tools") or []) + list(self.settings.get("tools") or []):
            if g.get("id") == tid:
                return dict(g.get("params") or {})
        return {}

    def do_post_intake(self):
        prop = self.state.get("proposal") or {}
        declined = set(self.state.get("tools_declined") or [])
        team = {m["id"]: m["role"] for m in self.team["members"]}
        working = {"lead"} | {team[k] for k in prop.get("staff") or {} if k in team}
        asks = []
        for t in prop.get("tools") or []:
            need = [r for r in t.get("new_roles") or t["roles"] if r in working]
            if t["id"] not in declined and need:
                asks.append({**t, "new_roles": need, "roles": sorted(set(t["roles"]) - (set(t.get("new_roles") or []) - set(need)))})
        if asks and not self.state.get("tool_requests_done"):
            cat = toolsmod.catalog()
            for t in asks:
                t["label"] = cat[t["id"]].get("label", t["id"])
                t["params"] = self._tool_defaults(t["id"])   # the UI adds catalog defaults and your last-used values
            return self.wait("tool_request", "The lead asks for tools for this task. Grant them, or continue without.",
                             ["grant_tools", "skip_tools", "abort"], requests=asks)
        if self.state.get("review_staffing"):
            return self.wait("staffing", "The lead proposes how to staff this task. Approve it, edit it, or send it back.",
                             ["approve", "edit", "revise", "abort"], proposal=prop,
                             roster=[{"id": m["id"], "role": m["role"], "provider": m["provider"], "model": m.get("model") or "",
                                      "focus": m.get("focus") or ""} for m in team],
                             playbooks={k: PLAYBOOKS[k] for k in allowed})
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
            self._name_branch(prop.get("branch", ""))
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

    def _conventions(self) -> str:
        """Recent branch names and commit titles of the repo, so the lead can follow its naming style."""
        top = self.state["repo"]
        refs = git(top, "for-each-ref", "--sort=-committerdate", "--count=80", "--format=%(refname:short)",
                   "refs/remotes", "refs/heads", check=False).splitlines()
        seen, names = set(), []
        for r in refs:
            n = r.split("/", 1)[1] if r.startswith("origin/") else r
            if n in seen or n in ("HEAD", "origin") or n.startswith(("outsource/", "brigade/", "mr/")):
                continue
            seen.add(n)
            names.append(n)
        titles = git(top, "log", "-15", "--no-merges", "--format=%s", self.state["base_sha"], check=False)
        return ("Branches (newest first): " + ", ".join(names[:25]) + "\n\nRecent commit titles:\n"
                + "\n".join(f"- {t}" for t in titles.splitlines()))

    def _name_branch(self, wanted: str):
        """Rename the task's working branch to the lead's convention-following name (only before it is pushed)."""
        wt, top = Path(self.state["worktree"]), self.state["repo"]
        cur = git(wt, "rev-parse", "--abbrev-ref", "HEAD")
        if not wanted or self.state.get("mr_url") or cur != self._own_branch() or self.state.get("branch_named"):
            return
        wanted = re.sub(r"[^\w./-]+", "-", wanted.strip()).strip("-/.").lower()
        name, i = wanted, 2
        exists = lambda b: any(subprocess.run(["git", "rev-parse", "--verify", "-q", ref], cwd=top, capture_output=True)
                               .returncode == 0 for ref in (f"refs/heads/{b}", f"refs/remotes/origin/{b}"))
        while exists(name):
            name, i = f"{wanted}-{i}", i + 1
        if subprocess.run(["git", "check-ref-format", "--branch", name], cwd=top, capture_output=True).returncode != 0:
            self.event("status", f"Lead's branch name {wanted!r} is not valid; keeping {cur}")
            return
        git(wt, "branch", "-m", name)
        self.state.update(branch=name, own_branch=name, branch_named=True)
        self.event("status", f"Branch named {name} (from the lead, following the repo's convention)")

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
        try:
            ref, src, tgt, base_ref, mr_url = resolve_review_target(top, target, "")
        except Exception as exc:
            return f"I could not find what to review ({exc}). Paste the MR link, !number or branch name."
        git(wt, "checkout", "-q", "--detach", ref)
        git(top, "branch", "-D", self._own_branch(), check=False)
        base_sha = git(top, "merge-base", base_ref, ref)
        self.state.update(review_ref=ref, branch=src, base_branch=tgt, base_sha=base_sha, iter_base_sha=base_sha,
                          mr_url=mr_url or self.state.get("mr_url"), review_target=target)
        self.event("status", f"Reviewing {src} → {tgt}" + (f" ({mr_url})" if mr_url else ""))
        return None

    def _ensure_build_branch(self):
        wt = Path(self.state["worktree"])
        if git(wt, "rev-parse", "--abbrev-ref", "HEAD") == "HEAD":   # detached (after a research/report round)
            git(wt, "checkout", "-q", "-B", self._own_branch())
            self.state["branch"] = self._own_branch()
            self.event("status", f"Working on branch {self._own_branch()}")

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

    def _git_exclude(self, name: str):
        """Keep a Brigade folder out of git (local exclude, never committed, survives git clean)."""
        wt = Path(self.state["worktree"])
        ex = Path(git(wt, "rev-parse", "--git-path", "info/exclude"))
        ex = ex if ex.is_absolute() else wt / ex
        ex.parent.mkdir(parents=True, exist_ok=True)
        if f"{name}/" not in (ex.read_text() if ex.exists() else ""):
            with ex.open("a") as fh:
                fh.write(f"\n{name}/\n")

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
                got[k] = {"ok": bool(self.state.get("mr_url")), "link": self.state.get("mr_url")}
            elif k == "worktree":
                try:
                    got[k] = {"ok": True, "path": self._expose_worktree(), "branch": self.state.get("branch")}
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
                           f"{toolsmod.fill(cat[g['id']].get('agent_check', 'Use the tool once and report.'), g['params'])}"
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
        wt = Path(self.state["worktree"])
        if not git(wt, "status", "--porcelain", env=self.env()):
            return
        git(wt, "add", "-A", env=self.env())
        argv = ["git", "commit", "-q", "-m", f"chore: {label} (changes the agent left uncommitted)"]
        if no_verify:
            argv.append("--no-verify")
        code, out = sh(wt, argv, env=self.env())
        if code != 0:
            raise CommitError(out[-4000:])
        self.event("status", f"Auto-committed leftover changes after {label}" + (" (--no-verify)" if no_verify else ""))

    def _check_history(self, label: str):
        """Warn when the dev moved the branch away from its base (reset/rebase onto another branch)."""
        wt = Path(self.state["worktree"])
        p = subprocess.run(["git", "merge-base", "--is-ancestor", self.state["base_sha"], "HEAD"], cwd=str(wt),
                           capture_output=True, env=self.env())
        if p.returncode != 0:
            mb = git(wt, "merge-base", self.state["base_sha"], "HEAD", check=False)
            self.event("error", f"After {label}, the branch no longer contains its base {self.state['base_sha'][:10]} "
                                f"(the agent reset or rebased it). Diffs now start from the merge-base {mb[:10]}; "
                                "check the MR target before merging.")
            self.state["history_rewritten"] = True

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
        wt = Path(self.state["worktree"])
        base = self.state["base_sha"] if full else (self.state.get("iter_base_sha") or self.state["base_sha"])
        # base...HEAD = diff from the merge-base: correct even if the branch was moved onto another history
        stat = git(wt, "diff", "--stat", f"{base}...HEAD")
        diff = git(wt, "diff", f"{base}...HEAD")
        if len(diff) <= DIFF_EMBED_LIMIT:
            block = f"Diff `{base[:10]}...HEAD`:\n\n```diff\n{diff}\n```"
        else:
            block = (f"The diff is large. Summary:\n```\n{stat}\n```\n"
                     f"Read it yourself with `git diff {base}...HEAD` (and per file).")
        return stat, block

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
            return self.wait("error", "The developer finished but there are no changes on the branch.",
                             ["retry", "abort"])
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
                                  task=self.task_text() + ("\n\n" + self._mr_context() if self.ttype() == "review" else ""),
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
            self.event("status", f"Review round {rnd}: approved")
            return self.go("mr")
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
        """Reviewers and the lead must not change code: undo anything they touched."""
        wt = Path(self.state["worktree"])
        if git(wt, "status", "--porcelain"):
            git(wt, "reset", "-q", "--hard", "HEAD")
            git(wt, "clean", "-qfd")
            self.event("status", f"{who} modified files; changes were reverted.")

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
        reviews = self._reviews_md(rnd)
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
            self.event("status", "Lead decided to ship: remaining findings rejected")
            return self.go("mr")
        if decision.startswith("FIX") and accepted.strip().lower() not in ("", "none"):
            self.state["arbitration_accepted"] = accepted
            self.state["extra_review_rounds"] = self.state.get("extra_review_rounds", 0) + 1
            self.event("status", "Lead kept some findings; one more fix round on those only")
            return self.go("fix")
        q = parse_block(r["text"], "QUESTIONS") or r["text"]
        self.wait("review_exhausted", "Review did not converge and the lead wants your decision.",
                  ["approve_anyway", "more_round", "abort"], questions=q, lead=r["text"])

    def do_mr(self):
        if self.fix_mode():
            return self._push_fixes()
        mr = self.settings.get("mr") or {}
        wt = Path(self.state["worktree"])
        tool = (mr.get("tool") or "none") if mr.get("enabled") else "none"
        if self.wanted() and "mr" not in self.wanted():
            if not self.state.get("branch_named") and not self.state.get("mr_url"):
                self._name_branch(f"{'fix' if self.ttype() == 'quickfix' else 'feat'}/{slugify(self.state['title'])}")
            self.event("status", f"No merge request asked for: the work stays on branch {self.state['branch']}")
            return self.go("lead_final")
        if not self.state.get("branch_named") and not self.state.get("mr_url"):   # no lead naming (no intake)
            prefix = "fix" if self.ttype() == "quickfix" else "feat"
            self._name_branch(f"{prefix}/{slugify(self.state['title'])}")
        desc = mr_summary(self.state.get("impl_report", ""))
        self.artifact("mr_description", desc)
        if tool == "none":
            self.state["mr_url"] = None
            self.event("status", f"MR disabled. Result is on local branch {self.state['branch']}")
            return self.go("lead_final")
        remote, branch, target = mr.get("remote", "origin"), self.state["branch"], self.state["base_branch"]
        code, out = sh(wt, ["git", "push", "-u", remote, branch])
        self.event("status", f"git push: {out[-500:]}")
        if code != 0:
            return self.wait("error", f"git push failed: {out[-800:]}", ["retry", "abort"])
        if self.state.get("mr_created"):
            # Follow-up: the push already updated the existing MR; optionally add a short note for this round.
            if not mr.get("post_notes"):
                self.event("status", "MR updated by push (no comment posted)")
                return self.go("lead_final")
            ups = self.state.get("followups") or []
            ask = (ups[-1]["text"].strip().splitlines() or [""])[0][:120] if ups else ""
            note = f"Follow-up: {ask}\n\n{mr_summary(self.state.get('impl_report', ''))}".strip()
            argv = (["glab", "mr", "note", branch, "-m", note] if tool == "glab"
                    else ["gh", "pr", "comment", branch, "--body", note])
            code, out = sh(wt, argv)
            self.event("status", f"MR updated by push; note: {'ok' if code == 0 else out[-300:]}")
            return self.go("lead_final")
        title = self.state.get("mr_title") or self.state["title"]
        if tool == "glab":
            argv = ["glab", "mr", "create", "--source-branch", branch, "--target-branch", target,
                    "--title", title, "--description", desc, "--yes"] + (["--draft"] if mr.get("draft", True) else [])
        else:
            argv = ["gh", "pr", "create", "--head", branch, "--base", target, "--title", title,
                    "--body", desc] + (["--draft"] if mr.get("draft", True) else [])
        code, out = sh(wt, argv)
        self.event("status", f"{tool}: {out[-500:]}")
        if code != 0:
            return self.wait("error", f"Creating the MR failed: {out[-800:]}", ["retry", "abort"])
        urls = re.findall(r"https?://\S+", out)
        self.state["mr_url"] = urls[-1] if urls else None
        self.state["mr_created"] = True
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
               outputs: list | None = None, output_note: str = "", resources: list | None = None) -> Run:
        team = load_team(team_name)
        task_type = task_type if task_type in TASK_TYPES else "auto"
        missing = [r for r in TASK_NEEDS[task_type] if not any(m["role"] == r for m in team["members"])]
        if missing:
            raise RuntimeError(f"A {task_type} task needs at least one {', '.join(missing)} in the team")
        repo_path = Path(repo).expanduser().resolve()
        top = git(repo_path, "rev-parse", "--show-toplevel")
        review_ref, mr_url = None, None
        if task_type == "review":
            if not review_target.strip():
                raise RuntimeError("Give the MR (URL, !number) or branch to review")
            review_ref, src, base_branch, base_ref, mr_url = resolve_review_target(top, review_target, base_branch.strip())
            base_sha = git(top, "merge-base", base_ref, review_ref)
        else:
            base_branch = base_branch.strip() or git(top, "rev-parse", "--abbrev-ref", "HEAD")
            base_sha = git(top, "rev-parse", base_branch)
            if task_type == "research":  # read-only task: no new branch
                review_ref, src = base_sha, base_branch
        run_id = f"{datetime.now():%Y%m%d-%H%M%S}-{slugify(title)}"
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
            "id": run_id, "title": title, "task": task, "repo": top, "base_branch": base_branch,
            "base_sha": base_sha, "branch": branch, "worktree": str(worktree), "team_name": team_name,
            "team": team, "created_at": datetime.now().isoformat(timespec="seconds"),
            "status": "running", "stage": "access" if grants else "plan", "waiting": None,
            "tools": grants or [], "access": None, "repo_venv": repo_venv.strip() or repo_python_env(top), "sessions": {}, "plans": {},
            "chosen_dev": None, "human_notes": [], "reviews": [], "fix_reports": [], "steps": [],
            "plan_round": 0, "review_round": 0, "mr_url": mr_url, "lead_final": None,
            "own_branch": None if review_ref else branch,
            "task_type": task_type, "review_ref": review_ref, "review_target": review_target.strip() or None,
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
