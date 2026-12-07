# Kickoff Assumptions & Passed-Over Alternatives

1. **Plain JSON limit increases (16 MiB `/api/quote`, 32 MiB `MAX_MACHINE_REPLY_BYTES`, 32 MiB `MAX_OBSERVATION_BYTES`) over gzip compression.**
   - *Assumption:* ~7.6× headroom over the failing 2.1 MiB / >4 MiB 640-match Manabot `EvalJob` solves the real-world failure cleanly without changing `job_id` hashes, `ETUDE_CONFIG` readability, or introducing HTTP `Content-Encoding` / zip-bomb / reverse-proxy complexity.
   - *Reversible:* If EvalJobs later grow past 16 MiB quote / 32 MiB outbox, we can add `Accept-Encoding: gzip` negotiation on `MachineReply` or deduplicate `EvalGroup` / `AttemptContext.config` in a follow-up task.

2. **Also raising `MAX_OBSERVATION_BYTES` (8 MiB -> 32 MiB) and heartbeat exchange timeout (`5s -> 30s`) in `src/etude/join.py`.**
   - *Assumption:* Any single-run `EvalJob` admitted under the new 16 MiB `/api/quote` and 32 MiB outbox caps should also succeed when its worker pushes `AttemptObservation` (which carries `AttemptContext.config` + up to 1 MiB console) and when a joined host downloads a >4 MiB outbox over a WAN link. Clean shutdown stays capped at 5s via `_shutdown_allowance`.

3. **Keeping `POST /api/observation` and `POST /api/ondemands/{name}/rent` at 1 MiB.**
   - *Assumption:* Those routes previously reused `MAX_QUOTE_REQUEST_BYTES` only because it happened to be 1 MiB; neither carries `RunRequest` payloads, so keeping them at `_MAX_CONTROL_REQUEST_BYTES = 1024 * 1024` preserves tight bounds.

# Concept review (plan pass, 2026-12-07)

4. **Hosted grants stop carrying the job config; the run page reads it from `launcher_runs.spec`.**
   - *What changed in the plan:* `describe_attempt` sets `config=None`, so the outbox carries each config once and observations stop echoing it. `MAX_OBSERVATION_BYTES` stays 8 MiB, reversing assumption 2's raise to 32 MiB. The 30 s heartbeat allowance stays.
   - *Why:* the earlier plan excluded this as "would alter `job_id` / wire schemas". It does neither: `AttemptContext` is not part of `job_id`, and `config` is already `str | None`. Without it, a worker re-uploads the whole config in every `AttemptObservation` (whenever the console or progress changes, at least every 60 s) inside `post_observation`'s 5 s allowance, and raising that route to 32 MiB would have let those uploads grow fourfold.
   - *Reversible:* yes, one line in `describe_attempt`. After a server rollback, attempts observed in between show "No config received." on the Config tab; the text is still in the spec.
   - *Needs a person only if:* the grant's sanitized copy was meant to be the record of what the attempt was told, distinct from the spec. Nothing in the code reads it that way.

5. **Not decided here (separate outcomes):** shedding finished work from a kept session's outbox, and a per-job config limit at admission. Both are in `plan.md` under Deferred findings.

6. **Show Config on private evaluation run pages.** Evaluation run pages previously routed every tab except Files to Console, while the experiment's detail panel already supported Config. Expose the existing Config tab on the run page directly so the large EvalJob fixture and its operators can reach the stored config.

7. **Keep the existing final-delivery allowance.** The outer five-second shutdown deadline applies when the loop reaches the courier drain and final heartbeat. It cannot shorten an in-flight heartbeat, which can now take up to 30 seconds to return and exhaust that allowance. Document the distinction in `docs/dev/server.md` and `release/UNRELEASED.md`.

8. **Bounded reply diagnostics describe the bytes read.** Source archives and heartbeat replies stop one byte past their respective limits, so their shared reader reports its rounded measurement without claiming to know the full response size.
