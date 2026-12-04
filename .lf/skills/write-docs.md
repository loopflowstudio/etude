---
extends: lf:write-docs
---

When Etude workers and application or library threads share a machine, give
authors a tuning table. Show what each layer parallelizes, what observation
warrants raising its setting, and when to stop. Mark derived budgets explicitly.

Open architecture docs with a diagram of one run. Label the roles and what
passes between them. Follow that path into the records and APIs so readers can
stop at the level they need. Describe the current system and keep the history
of the change in the PR.
