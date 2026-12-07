# Rental offer refresh incident

## Impact and recovery

After the 0.7.0 rollout, `rp-pro6000-s8` and `rp-l40s-s6` retained offers dated 2026-12-06 23:02 UTC. Their missing VRAM made the scheduler reserve the whole machine for every 10 GiB job. The incident report identifies the Manabot four-arm probe and six-arm screen in 724cad, along with E2 curriculum quotes.

The earlier production workaround lowered each RunPod supply's maximum from two machines to one. The settings edit rewrote its body and cleared its offer. An update that repeats the current maximum skips the write. The report observed refreshed offers after the toggle. This investigation used read-only production requests.

At 20:46 UTC a read-only production query checked all seven on-demands:

| Supply | Stored `capacity` key | Offer |
| --- | --- | --- |
| `colab-g4-s8`, `colab-l4-4x-s2`, `colab-l4-4x-s3` | Absent on all three | No offer on any. Each row still has the shape the old equality fence rejects. |
| `msh4-card-perf` (Lium) | Present | Fresh, VRAM absent |
| `msh4-vast` (Vast) | Present | Fresh, 23.988 GiB VRAM |
| `rp-l40s-s6`, `rp-pro6000-s8` | Present | Fresh, VRAM absent on both |

By 20:50 UTC the PRO 6000 had an explicit 80 GiB capacity and the L40S still had neither configured nor cached VRAM. The RunPod supplies had no queued runs or active rentals at the allocation check. Colab G4 reported an independent HTTP 503 capacity refusal. There is no evidence yet that the Colab L4 supplies can obtain offers after the retention fix.

Raw status evidence is in `offer-refresh-production.log` and `offer-refresh-production-followup.log` in this directory. The database read used [Neon's HTTPS query endpoint](https://github.com/neondatabase/serverless/blob/main/CONFIG.md) with a read-only transaction after the direct Postgres connection failed with no route to host.

## Causes

1. `offers_due()` decoded persisted JSONB as `OnDemand`. Pydantic supplied new defaults such as `capacity=None`. `record_ondemand_offer()` serialized the model again and used the expanded JSON as its SQL write fence. A legacy row without that key can validate but can never match the newer serialization. The update affected zero rows, and the scheduler ignored the return value. The quoted offer timestamp stayed stale while the pass could still appear healthy. The review of predicates across `server/control.py` found this one full-body write fence. Other `body =` occurrences were assignments, not optimistic write predicates.
2. After RunPod offer timestamps resumed advancing, the adapter still read the GraphQL field `memoryInGb` from the REST v2 catalog response. A read-only catalog request found `memory: 48` for L40S and `memory: 96` for PRO 6000, with neither reporting `memoryInGb`. The [RunPod migration mapping](https://github.com/runpod/runpod-plugins-official/blob/main/plugins/runpod/skills/runpod-migrate/reference/graphql-to-v2.md) confirms the field name. With the corrected parser, the live L40S catalog gives 42.47 usable GiB after conversion and headroom. A 10 GiB request resolves to weight 0.235471 with that capacity and weight 1 with the current cached offer.

## Fix and verification

The new Alembic revision gives each on-demand a settings revision. A trigger advances the revision when the body changes, including changes from older writers. The scheduler reads the revision and settings together after taking the placement lease. Postgres only accepts an offer for that revision and only if its timestamp advances the cache. A rejected write records a supply-scoped diagnostic. The change preserves legacy bodies and cached offers during migration. The RunPod adapter reads `memory` while preserving decimal GB conversion and the existing headroom.

- `uv run pytest -q tests/test_provisioner.py -k refreshes_legacy_offer`. Before, the provisioner ran and left the legacy offer's timestamp unchanged, failing the assertion after the pass. After, the same fixture advances the timestamp, retains the original pre-0.7.0 body, and quotes two 10 GiB jobs on one machine with one provider offer call and zero creates. An edit during the next provider call rejects the in-flight observation and records the diagnostic.
- `uv run pytest -q tests/launch/test_runpod_api.py -k conservative_vram --tb=short`. Before, all four v2 fixtures decoded VRAM as `None`. After, all four passed with conservative per-GPU capacity for single- and dual-GPU requests.
- The existing upgrade fixture had verified that pre-0.7.0 settings could be read. It now also verifies that a new offer can be retained on that original row after upgrading. The Postgres admission test rejects a late observation after two edits restore the original settings within one transaction, and rejects an older observation for the current revision.

- The focused suite passed 252 tests. The network-isolated full suite finished with 1,866 passed and 13 skipped. Its two failures were server-supervision tests that macOS sandboxing prevented from invoking `/bin/ps`. Both passed outside that sandbox. Mypy, Ruff, the migration immutability check, and `git diff --check` passed.

The patch is in the workspace. Rollout requires the forward migration and a new provisioner. After deployment, check that a legacy Colab offer persists when the provider can answer, that RunPod offers carry VRAM, and that the original hosted quotes pack within budget. The production RunPod machine-limit workaround and later PRO 6000 override were left in place. Colab capacity availability remains a separate check.
