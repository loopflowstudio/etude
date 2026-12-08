# Limits and sharp edges

This page is for authors deciding whether Etude fits their workload and what
failure recovery requires.

- Etude supplies execution, retention and reporting. Learning algorithms,
  games, search, sampling, model device selection and API clients are yours.
  Python 3.12 and uv are required; training/model dependencies are separate
  from Etude's machine-side client environment.
- A training attempt can run again. Register models, optimizers, counters and
  random state needed to resume. A lost machine loses work since the last
  delivered save. Etude cannot recover files that never left a destroyed disk.
- A spot machine can be taken back at any moment and gives no time to save.
  Each loss is retried without counting toward `max_attempts`; only the run's
  hours and dollars end a spot run that never reaches a save. `etude run --gpu`
  picks the cheapest rentable provider once before renting; Etude does not fall
  back from spot to the standard price or fail over to another provider after a
  create refusal or spot loss.
- Successful matches are reused by identity within one experiment and
  environment. A game/API call can execute again after process loss before
  its result was retained. External side effects need your own idempotency;
  match retention does not make a third-party API exactly-once.
- Code and environment source versions are provenance. Change identifying
  config or names when new behavior should be a new scientific condition.
  Keep published checkpoint contents fixed under their keys.
- Eval functions (`play`, `play_batch`) and player wrapper records must be
  importable top-level definitions from a `.py` module (not a notebook cell or
  file-less `__main__`). Matches run in persistent spawned eval
  workers; module state persists across batches and tournaments within a lane
  until the worker exits or is recycled after a batch failure. Your code owns
  model loading, device placement, accelerator memory residency and batching.
  Etude sizes default worker counts from hardware, CPUs and host RAM (80%
  budget, 2 GiB plus checkpoint bytes per checkpoint worker), not GPU memory;
  override with `workers=N` or `ETUDE_EVAL_WORKERS` when a model needs fewer or
  more workers. Setting `workers=N` on one `EvalJob` keeps it out of the
  machine-wide group of jobs that leave `workers=None`.
- A match must return rows to count as done. In `play`, an ordinary exception
  fails that match; in `play_batch`, call `emit(match, error)` to fail one
  match while finishing the batch. An uncaught exception escaping `play_batch`,
  returning with un-emitted matches, or passing an unknown or duplicate match
  to `emit` fails the un-emitted matches in that batch and recycles the worker;
  later waves of the bucket still run. If a worker crashes (OOM kill,
  segfault, unexpected exit), already-emitted matches stay stored and only
  un-emitted matches in its batch are recorded as retryable (`retry=True`).
  Ordinary game failures need `--retry-failed`. Raising or emitting
  `RetryRequested` interrupts the group and leaves unfinished matches eligible
  for automatic retry. Tournaments that already finished or failed keep their
  status.
- Logs, status, availability and the Etude Server show retained or pushed
  evidence, not live remote probes. Each read is one HTTP request to Etude
  Server with no provider or bucket call behind it and says how fresh its answer
  is. Only explicit waits watch remote work or fetch from buckets; expiry of a
  wait does not prove remote work was cancelled.
- The Etude Server (`etude server run`) requires Postgres and an encryption key
  (`ETUDE_SERVER_ENCRYPTION_KEY`, which accepts one 256-bit key or a
  comma-separated `NEW,OLD` keyring during rotation). With Python 3.12 on
  macOS and Linux x86_64, `etude server upgrade` (or `etude server up`) can
  create a private Unix-socket Postgres database at `$ETUDE_HOME/postgres`. Set
  `ETUDE_SERVER_DATABASE_URL` to use external Postgres, including on platforms
  without the bundled database. `etude server up` migrates whatever database it
  is pointed at, stores keys in `$ETUDE_HOME/server/` (`0600`), and supervises
  `web`, `provisioner` and optional `--join` as one single-user trust domain;
  run `etude server run` and `etude server provisioner` separately when Web must
  not hold cloud provider keys or `R2_API_TOKEN`.
  The UI has no login. Its default bind address is `127.0.0.1`. Put
  authentication or a private network in front of it when exposing it further.
  `uv add etude-sdk` gives terminal progress, local records, single-file HTML
  exports with `etude report`, and a stateless HTTP CLI for remote targets.
  Live browser curves, reports, owned-pool dispatch and cloud rentals use the
  [Etude Server](tracking.md#etude-server) (`etude-sdk[server]`).
  When `ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY` are set, both local CLI runs
  (`etude run`, `etude train`, `etude eval`) and launched workers push
  best-effort HTTP observations authenticated by attempt-scoped tokens. The
  scheduler numbers launched attempts. Postgres numbers local CLI attempts on
  first contact. The greatest accepted number owns the live stream, and the
  server rejects pushes from earlier attempts.
  Job child processes never receive `ETUDE_SERVER_*` and publishers refuse
  HTTP redirects. Pushed files are capped at 32 MiB and exclude weights, `out/`
  and `blobs.zip`. Evaluation `*.parquet` tables push before their `block.json`
  index and are staged from Postgres for sandboxed DuckDB reports (oversized
  files are skipped with a diagnostic and stay in the portable bucket or run
  directory). Install `etude-sdk[server]` on the server and provisioner hosts;
  `etude server run` needs `ETUDE_SERVER_DATABASE_URL`,
  `ETUDE_SERVER_ENCRYPTION_KEY`, and—only when serving storage-backed targets—object-only
  S3/R2 bucket environment variables to check and presign direct source archive
  uploads (never cloud provider keys, `R2_API_TOKEN`, `~/.aws`, AWS CLI or
  IMDS; storage-less pools need no bucket keys on Web). Every launched machine (owned pools and cloud rentals alike)
  connects outbound over HTTPS via `etude machine join` (`--ephemeral` on
  rentals), streams attempt state, console, sealed training metrics and
  evaluation files to Etude Server (with a 5-second closing retry within the
  delivery allowance), and runs an out-of-process local courier for S3/R2 bucket
  delivery when storage is configured.
  Local CLI runs write their console to the terminal. Launched runs stream
  retained console tails. The provisioner records each settled exit and its
  billing in one Postgres transaction. A Web outage does not block settlement,
  training or bucket delivery. Joined owned machines keep their session folder
  on disk and report the real job exit on the next heartbeat once the server
  returns; if a rented machine is deleted at its deadline during a Web outage,
  the provisioner recovers delivered exits from `<run>/attempts/<attempt>.json`
  in the bucket. Console written after the last accepted push is lost, but
  bootstrap can still send its log directly to the bucket. Evidence pushes
  missed while Web was unreachable are not replayed.
  Files over 32 MiB stay in the retained records and are absent
  from hosted reports. Use `etude report`, `etude.statsdb` or `etude.train.read`
  to read directly from the retained records.

  Spending limits, owned pools, queued runs and cloud rentals live in Postgres
  and are driven by the separate headless `etude server provisioner` process
  (`etude-sdk[server]`, including Google Colab), which reads cloud and bucket
  credentials fresh on each client build from secret files, environment
  variables or `etude.aws` credential sources and never writes them to
  Postgres. Renting cloud machines requires `ETUDE_SERVER_URL` to be set on the
  provisioner to an HTTPS origin reachable from rented machines (unset refuses
  before any provider call; an unreachable origin fails join and deletes the
  rental). A dispatch whose heartbeat reply would exceed 4 MiB is also refused
  before any provider call. For storage-backed targets, Web checks
  `source_uploads` or the bucket and mints short-lived presigned `PUT` links so
  the CLI uploads compressed source archives directly to S3 or R2 (uploading
  zero bytes on repeat launches of the same commit, and writing zero archive
  bytes to Postgres; missing Web bucket keys fail closed with
  `503 source_storage_unavailable`). Storage-less pools (and pre-0.8 servers)
  stage inline archives in Postgres, which Web serves to the assigned joined
  machine over authenticated HTTP; staged Postgres bytes expire when no
  unfinished run references them. Laptops still need no bucket write keys to
  launch.
  See [Postgres retention](dev/server.md#postgres-retention) for transfer
  limits. When `ETUDE_SERVER_URL` is configured, dispatch fails before
  starting work if the run owner has no active `admin` or `member` key.
  Browser **Cancel**, **Terminate**, **Off** and **On** buttons on
  `/experiments/NAME`, `/runs/UID` and `/machines` check same-origin headers.
  Roles limit a key, not a person: on a shared deployment, anyone who passes
  the authentication proxy can use them from the UI. Control-plane API routes
  require a `ControlGrant` from an `admin` or `member` key (configuring
  targets, spending limits and machine state requires `admin`; `member` keys
  can cancel or resume only their own runs).
  Live CPU, GPU and memory utilization samples are unavailable.
  `/machines` shows static hardware detected by `etude machine join`, live
  heartbeat/run status, `off` state, pool assignment and active cloud rentals
  (plus hosts seen only through active runs). A joined owned machine killed without
  `SIGINT`/`SIGTERM` reads `stale` after 120 seconds without a heartbeat (or
  `busy` while a run still pushes from it) and receives no new placement; rented
  cloud machines do not expire on the 120-second heartbeat window.
  `etude machine join --token` saves one membership record per host at
  `$ETUDE_HOME/machine.json` (mode `0600`) with a `machine`-scoped key limited
  to its pinned name; re-joining revokes earlier keys for the same name,
  `--ephemeral` keeps its rental key in memory only, and local `etude run` still
  reads `ETUDE_MACHINE` or the hostname rather than `machine.json`. On a storage-less
  owned pool, outputs stay on the joined machine's disk: `etude fetch` names
  that machine rather than transferring bytes, and retries or
  continuations needing that run folder wait for that machine.
  After the first tracking progress report or initial match tally, 10 minutes
  with unchanged clocks or tally while heartbeats continue reads **stalled**
  (console output does not count as progress, and a job that seals less often
  than every 10 minutes reads **stalled** between seals). After 10 minutes
  without a push, an attempt with no recorded exit reads **no end recorded**.
- Time/dollar caps bound admitted rental allocations, not provider bills.
  Outages can delay deletion. External storage/transfer/API costs are excluded.
  An EC2 machine reading or writing a bucket outside its AWS region (any R2
  bucket) pays AWS for that transfer, outside the quote.
  An experiment spending limit (`etude limit set`) bounds paid runs under that
  label across all clients sharing one Etude Server. Owned-pool launches add no
  commitment. Unlabelled runs, idle time on hand-rented machines (`etude rent`),
  and runs on other servers fall outside the limit.
  Rental windows cannot outlast scoped storage grants (7 days on R2, 36 hours
  on S3).
  Owned-pool work, cloud queues and detached or interrupted `etude run`
  invocations require `etude server provisioner` to keep advancing; otherwise a
  rented machine runs to its deadline guardian.
  On the hosted Status tab, `committed` includes hourly ledger spend and the
  unspent caps of unfinished rental runs. `in flight` shows the part still
  reserved. Cancel and Terminate record requests for the provisioner to settle.
- Etude requires TLS 1.3 for all S3/R2 storage traffic (tracking, reports,
  `etude sync`, `etude fetch`, the provisioner, workers and guardians),
  Etude's STS calls, provider APIs, log publication and Colab WebSockets. The TLS
  handshake selects the key exchange group from those supported by both peers.
  Signed storage links and grants given to a rented or storage-backed machine
  end at its deadline. See [rental startup](dev/providers.md#rental-startup) for
  expiry and bucket retention.
- Provider bills are fetched only by `etude server provisioner`, at most once an
  hour per process. An estimated (`~`)
  RunPod bill for a deleted rental closes on a sweep at least six hours after
  the later of the recorded session end and the end of the last published
  billing hour. Settlement stops billing polls for that rental, so rows
  published after settlement are omitted.
- `etude launch` caps the gzip-compressed source archive at 64 MiB.
  Storage-backed targets upload raw binary `.tar.gz` bytes directly to S3 or R2
  up to the full 64 MiB archive limit (no base64 expansion or Web proxy hop).
  Storage-less pools and older servers base64-encode the archive inside the
  64 MiB `POST /api/launch` JSON limit, leaving less than 48 MiB for compressed
  source alongside run metadata. Oversized launches fail locally before any
  network call with `413 payload_too_large` (for example,
  `etude: payload_too_large: source archive is 64.1 MiB (limit 64 MiB)`).
  Mark unneeded files `export-ignore` in `.gitattributes` to omit them.
  Submissions exceeding the experiment spending limit are rejected atomically
  before queuing.
- `availability` and `--quote` report cached offers refreshed by
  `etude server provisioner`, not a reservation. A provider can call hardware
  `rentable now` and refuse the create seconds later; the refusal records the
  provider's reason and rents nothing. Queued refusals retry once a minute
  without an attempt limit, retaining one machine, rental, session and attempt
  record per refusal (up to 1,440 asks and 5,760 records per on-demand per day).
- Logging uses a bounded queue. Check incomplete-row counters and warnings.
  Reports reading a bucket see only delivered files, and list the bucket on
  every build: a report from `--source s3://...` or `r2://...` needs the
  network and bucket credentials even when its data is cached. A report from a
  local runs directory needs neither. A final delivery wait can expire while an
  in-flight upload has not finished; expiry does not confirm cancellation or
  delivery.
- Released config panels and multi-game keys remain readable, alongside
  older player formats. Switching a stored tournament to indexed matches
  requires a fresh tournament name; old results are not silently reinterpreted.

Start with [the local prototype](getting-started.md), then read
[training](training.md), [evaluation](evaluation.md) or
[the launcher](launcher.md) for the relevant workflow. Maintainers changing
these guarantees use [the developer reference](dev/launcher.md).
