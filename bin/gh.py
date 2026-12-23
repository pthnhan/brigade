#!/usr/bin/env python3
"""Run a read-only `gh` command for a Brigade agent: python3 bin/gh.py pr view 12 --comments

Brigade runs gh for you with your login (outside any sandbox) and only lets read commands through.
Needs BRIGADE_AGENT_SOCK and BRIGADE_AGENT_KEY, set by Brigade for members granted GitHub.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _brigade_sock import run_cli  # noqa: E402

if __name__ == "__main__":
    run_cli("github", sys.argv[1:], __doc__)
