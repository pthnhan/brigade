## Team brief from the lead (applies to everyone)
{{brief}}

Reviewers requested changes (review round {{round}}).

{{reviews}}

{{human_notes}}

Address every BLOCKER and MAJOR finding. For MINOR/NIT, fix if cheap. If you disagree with a finding, explain why instead of changing code.
Run the relevant tests again, then commit (`git add` + `git commit`). Do not push, and never reset, rebase,
switch branches, pull or merge.
Your final message is a report in {{language}}: **Addressed**, **Not addressed (with reason)**, **Tests run & results**.

## Where you work
Work only in your current working directory (this task's worktree) and, for the task's other repositories, in
`.brigade-repos/<repo>/`. Never create other worktrees or clones, never create, switch or reset branches, and never
work in the human's own checkouts: Brigade owns branches, pushes and merge requests, and only sees changes made here.
If the work seems to need another branch or repository, stop and say so in your report; the lead arranges it.
