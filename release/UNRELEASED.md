# Unreleased

These notes help existing Etude users upgrade their experiments to the next release.

## Larger `EvalJob` quotes and session outboxes

```text
$ uv run etude launch eval_suite.py --rent gpu-l4 --quote
eval_suite/tournament@0  rent NVIDIA L4 at $0.43/hour  planned rental cost $0.54
planned first-wave rental cost: $0.54; nothing rented

# Requests over the raised limits fail before upload with measured size and limit:
$ uv run etude launch huge_suite.py --rent gpu-l4 --quote
etude: payload_too_large: quote request is 16.1 MiB (limit 16 MiB)
```

Multi-hundred-match `EvalJob`s pass through `/api/quote` and session outbox
delivery without hitting the previous 1 MiB and 4 MiB ceilings:

| Surface | Previous | New | Behavior over limit |
| --- | --- | --- | --- |
| `POST /api/quote` (`etude launch --quote`) | 1 MiB | 16 MiB | Client refuses before upload with `quote request is X.Y MiB (limit 16 MiB)`; server returns `413 payload_too_large`. |
| Session outbox / `MachineReply` (`PUT /api/machines/{name}`) | 4 MiB | 32 MiB | Provisioner refuses before renting with `<runs>: session outbox is X.Y MiB (limit 32 MiB)`; host refuses oversized replies with `OSError` instead of truncating. |
| Heartbeat exchange allowance (`etude machine join`) | 5 s | 30 s | The final heartbeat and courier drain share a five-second allowance from the stop signal. A heartbeat already in flight can take up to 30 seconds to return. |

Launched runs also send their job config to a host once instead of twice:
hosted `AttemptGrant`s leave `context.config` unset so the config travels only
in `Work.config` and workers stop re-uploading it on every
`AttemptObservation`. The run page's Config tab reads launched configs from
`launcher_runs.spec` (sanitized at render); `POST /api/attempts` stays capped
at 8 MiB.

**Upgrading.** No Postgres migration is required. Upgrade joined hosts running
`etude-sdk` 0.7.0 or earlier (`uv sync --upgrade-package etude-sdk`) before
dispatching a session whose outbox exceeds 4 MiB, as earlier clients read at
most 4 MiB per heartbeat reply. Because each launched config now crosses once,
a ~2 MiB `EvalJob` seals an outbox that fits under 4 MiB on 0.7.0 hosts as
well. Rolling the server back to an earlier release leaves attempts observed
under the new server showing `No config received.` on the Config tab until
upgraded again (the config remains in `launcher_runs.spec`).
