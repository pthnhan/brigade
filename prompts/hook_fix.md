Committing your changes failed because the repository's pre-commit hooks rejected them. Hook output:

```
{{output}}
```

Fix the problems the hooks report, then `git add` and `git commit` again (do not use `--no-verify`).
If a hook fails because of the local environment rather than your change (for example a missing Python package
in the hook's interpreter), do not change unrelated code: explain the cause clearly instead.
Your final message, in {{language}}: what failed, what you changed, and whether the commit now succeeds.
