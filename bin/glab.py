#!/usr/bin/env python3
"""Run a read-only `glab` command for a Brigade agent: python3 bin/glab.py mr view 123 --comments

Brigade runs glab for you with your login (outside any sandbox) and only lets read commands through.
Needs BRIGADE_AGENT_SOCK and BRIGADE_AGENT_KEY, set by Brigade for members granted GitLab.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _brigade_sock import run_cli  # noqa: E402

if __name__ == "__main__":
    run_cli("gitlab", sys.argv[1:], __doc__)
