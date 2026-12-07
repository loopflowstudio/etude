# Kickoff Assumptions & Passed-Over Alternatives

1. **Plain JSON limit increases (16 MiB `/api/quote`, 32 MiB `MAX_MACHINE_REPLY_BYTES`, 32 MiB `MAX_OBSERVATION_BYTES`) over gzip compression.**
   - *Assumption:* ~7.6× headroom over the failing 2.1 MiB / >4 MiB 640-match Manabot `EvalJob` solves the real-world failure cleanly without changing `job_id` hashes, `ETUDE_CONFIG` readability, or introducing HTTP `Content-Encoding` / zip-bomb / reverse-proxy complexity.
   - *Reversible:* If EvalJobs later grow past 16 MiB quote / 32 MiB outbox, we can add `Accept-Encoding: gzip` negotiation on `MachineReply` or deduplicate `EvalGroup` / `AttemptContext.config` in a follow-up task.

2. **Also raising `MAX_OBSERVATION_BYTES` (8 MiB -> 32 MiB) and heartbeat exchange timeout (`5s -> 30s`) in `src/etude/join.py`.**
   - *Assumption:* Any single-run `EvalJob` admitted under the new 16 MiB `/api/quote` and 32 MiB outbox caps should also succeed when its worker pushes `AttemptObservation` (which carries `AttemptContext.config` + up to 1 MiB console) and when a joined host downloads a >4 MiB outbox over a WAN link. Clean shutdown stays capped at 5s via `_shutdown_allowance`.

3. **Keeping `POST /api/observation` and `POST /api/ondemands/{name}/rent` at 1 MiB.**
   - *Assumption:* Those routes previously reused `MAX_QUOTE_REQUEST_BYTES` only because it happened to be 1 MiB; neither carries `RunRequest` payloads, so keeping them at `_MAX_CONTROL_REQUEST_BYTES = 1024 * 1024` preserves tight bounds.
