#!/usr/bin/env python3
"""Read Jira and Confluence for a Brigade agent (read-only; stdlib only).

Brigade holds your Atlassian sign-in; this script asks Brigade over its local socket, so no token is ever
in the agent's environment. Needs BRIGADE_AGENT_SOCK and BRIGADE_AGENT_KEY, set by Brigade for granted members.

Commands:
  me                              who Brigade is signed in as, and the sites it can see
  issue KEY [--all-fields]        ticket with description and comments
  search "JQL" [--limit N]        find tickets
  page ID_OR_URL                  Confluence page as markdown
  cql "CQL" [--limit N]           find Confluence pages
  tools                           every read tool available
  call TOOL '{"arg": "value"}'    any read tool from `tools` (cloudId is added for you)
"""
from __future__ import annotations

import http.client
import json
import os
import re
import socket
import sys


class _UnixConn(http.client.HTTPConnection):
    def __init__(self, path: str):
        super().__init__("localhost", timeout=180)
        self._path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(180)
        self.sock.connect(self._path)


def _post(path: str, payload: dict) -> dict:
    sock, key = os.environ.get("BRIGADE_AGENT_SOCK", ""), os.environ.get("BRIGADE_AGENT_KEY", "")
    if not sock or not key:
        sys.exit("Jira & Confluence is not granted to you for this task (ask the lead to request it).")
    c = _UnixConn(sock)
    try:
        c.request("POST", path, body=json.dumps(payload), headers={"Content-Type": "application/json", "X-Brigade-Key": key})
        r = c.getresponse()
        d = json.loads(r.read() or b"{}")
    except OSError as exc:
        sys.exit(f"Cannot reach Brigade's local socket ({exc}). Is Brigade still running?")
    if not d.get("ok"):
        sys.exit(d.get("text") or "failed")
    return d


def call(tool: str, args: dict) -> str:
    return _post("/atlassian/call", {"tool": tool, "arguments": args})["text"]


def _limit(a: list[str], default: int) -> int:
    return int(a[a.index("--limit") + 1]) if "--limit" in a else default


def main(argv: list[str]):
    if not argv:
        sys.exit(__doc__)
    cmd, a = argv[0], argv[1:]
    if cmd == "me":
        print(call("atlassianUserInfo", {}))
        print(call("getAccessibleAtlassianResources", {}))
    elif cmd == "issue" and a:
        fields = ["*all"] if "--all-fields" in a else ["summary", "description", "status", "issuetype", "priority",
                                                        "labels", "assignee", "reporter", "parent", "subtasks",
                                                        "issuelinks", "attachment", "comment", "created", "updated"]
        print(call("getJiraIssue", {"issueIdOrKey": a[0], "fields": fields, "responseContentFormat": "markdown"}))
    elif cmd == "search" and a:
        print(call("searchJiraIssuesUsingJql", {"jql": a[0], "maxResults": max(50, min(100, _limit(a, 50))),
                                                "responseContentFormat": "markdown"}))
    elif cmd == "page" and a:
        m = re.search(r"/pages/(\d+)", a[0]) or re.search(r"/x/([\w-]+)", a[0]) or re.fullmatch(r"([\w-]+)", a[0])
        if not m:
            sys.exit("give a Confluence page id or a page URL")
        print(call("getConfluencePage", {"pageId": m.group(1), "contentFormat": "markdown"}))
    elif cmd == "cql" and a:
        print(call("searchConfluenceUsingCql", {"cql": a[0], "limit": _limit(a, 25)}))
    elif cmd == "tools":
        for t in _post("/atlassian/tools", {})["tools"]:
            print(f"- {t['name']}({', '.join(t['args'])}): {t['description']}")
    elif cmd == "call" and a:
        print(call(a[0], json.loads(a[1]) if len(a) > 1 else {}))
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main(sys.argv[1:])
