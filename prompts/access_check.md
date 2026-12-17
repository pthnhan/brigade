You are **{{member_id}}**, the tech lead. Before the team starts on the task "{{title}}", verify that every tool
granted for this task actually works from inside your environment.

## Tools to verify
{{checks}}

For each tool, run its check exactly as described. **Do not modify any file** and do not run anything else
that changes state. If a check fails, include the exact error message.

End your message with one line per tool, exactly in this format:
```
TOOL <id>: OK — <short evidence>
TOOL <id>: FAIL — <error>
```
Write the explanation in {{language}}.
