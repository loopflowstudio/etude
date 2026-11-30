---
extends: lf:realign
---

When ship review sends back specific fixes, use those decisions to bound the
next pass. Leave dropped findings closed. Once the requested fixes are in,
start another pass only for a concrete correctness bug or an unmet acceptance
criterion. Record fresh polish under `## Deferred findings` and advance when
that is all that remains.
