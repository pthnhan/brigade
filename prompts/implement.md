Your plan has been approved. Implement it now.

## Approved plan
{{plan}}

## Team brief from the lead (applies to everyone)
{{brief}}

## Lead instructions
{{lead_notes}}

{{human_notes}}

## Rules
{{rules}}

## Steps
1. Implement the change in the current working directory (a dedicated git worktree on branch `{{branch}}`,
   started from `{{base_branch}}`). Stay on this branch: never run `git reset`, `git rebase`, `git checkout`/`git switch`
   to another branch, `git pull` or `git merge`. If the task seems to require work from another branch, stop and
   explain that in your report instead.
2. Run the relevant tests / linters and fix failures.
3. Commit your work with clear commit messages (`git add` + `git commit`). Do not push.
4. Your final message is a report in {{language}} with sections: **Summary**, **Files changed**, **Tests run & results**, **Deviations from plan**, **Notes for reviewer**.
5. End the report with a section **MR description**: 2–4 short bullets **in English**, plain words, saying what changed
   and why, in the style of this repo's commit messages. No headings, no file lists, no test logs, no task copy.

## Where you work
Work only in your current working directory (this task's worktree) and, for the task's other repositories, in
`.brigade-repos/<repo>/`. Never create other worktrees or clones, never create, switch or reset branches, and never
work in the human's own checkouts: Brigade owns branches, pushes and merge requests, and only sees changes made here.
If the work seems to need another branch or repository, stop and say so in your report; the lead arranges it.
