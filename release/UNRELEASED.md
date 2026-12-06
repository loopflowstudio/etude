# Unreleased

These notes help existing Etude users upgrade their experiments to the next release.

## Open-invite ladders, external entrants, public server mode, and checkpoint publishing

```python
from etude.eval.ladder import drain_ladder
from etude.eval.records import (
    AdaptivePairing,
    ContainerRuntime,
    Entrant,
    EntrantMetadata,
    Ladder,
    Panel,
    Qualifying,
    ResourceLimits,
    UvRuntime,
)
from etude.eval.sandbox import open_entrants
from etude.publish import publish_checkpoint
from etude.records import PinnedArtifact
from etude.report import BradleyTerry, Leaderboard, Report
```

```sh
# Publish a milestone checkpoint to Hugging Face Hub and get a commit-pinned artifact
uv run etude publish checkpoint weights.safetensors --to hf://org/repo/v4.safetensors --json

# Run a read-only public research portal behind a CDN (no /machines, console tails, or POST rebuilds)
uv run --extra server etude server run --public
```

- **Sandboxed external entrants (`Entrant`).** Seat external Python or container
  entrants alongside checkpoints and code baselines using `UvRuntime` or
  `ContainerRuntime` (`--network=none --read-only`), pinned `hf://owner/repo@rev/path`
  weights verified in `etude.cache`, and length-prefixed Unix-socket RPC via
  `open_entrants(entrants)`. Entrant identities hash only execution inputs, never
  display metadata or mirror URLs. Run `etude entrant verify MANIFEST` to validate
  an entrant's JSON and print its execution key.
- **Open-invite ladders (`Ladder`, `Qualifying`, `Panel`, `Leaderboard`).**
  Declare public, semi-private, or committed private panels with `Panel`,
  qualifying gates with `Qualifying`, and anchor-first / Swiss adaptive pairing
  with `AdaptivePairing`. Drain pending work explicitly via `drain_ladder(...)`
  (zero automated compute spend), compute seat-aware regularized Bradley-Terry
  Elo ratings with whole-block bootstrap 95% intervals via `fit_bradley_terry`,
  and render them in reports with `Leaderboard(tournament=..., rating=BradleyTerry(...))`
  or print them with `etude ladder standings EXPERIMENT --anchor NAME`.
- **Read-only `--public` Etude Server and public JSON API.** `etude server run --public`
  (or `ETUDE_SERVER_PUBLIC=1`) runs a strict read-only frontend serving CDN-cacheable
  `GET` views and JSON at `GET /api/public/v1/experiments` and
  `GET /api/public/v1/experiments/<name>/leaderboard` strictly from committed Postgres
  snapshots. It connects to Postgres read-only without an Etude encryption key.
  It hides `/machines`, machine hostnames, raw console tails, configs, and file lists,
  refuses browser `POST` rebuilds/controls with `403`, refuses all write/join/source/operator
  routes with `404`, and never triggers synchronous DuckDB rebuilds on anonymous `GET`s.
  Point workers and CLI commands at the private listener, which does not expose
  the public JSON routes.
- **Outbound machine telemetry.** `etude machine join` samples optional CPU load,
  RAM, and GPU/VRAM utilization (`Telemetry`) at most once every 30 s (1 s probe cap,
  reusing startup total RAM) on outbound `MachineHeartbeat` updates, stored via the
  additive `machine_telemetry` Postgres migration (`etude server upgrade`) and shown
  on private `/machines` without opening any inbound metrics port.
- **Checkpoint publishing (`publish_checkpoint`, `etude publish checkpoint`).**
  Uploads immutable weights (plus optional `.etude.json` provenance cards) to
  `hf://` (regular or LFS Hub Commit API over TLS 1.3), `r2://`, `s3://`, or
  `file://`. The returned `PinnedArtifact` pins the file's SHA-256 and byte length
  and includes the Hub commit for `hf://` destinations.
- **Compressed source archives and 64 MiB launch limit.** `etude launch`
  gzip-compresses git source archives (repeatable per client so repeated
  launches deduplicate by digest, while workers continue to extract legacy
  uncompressed `.tar` archives transparently), raises the `POST /api/launch`
  JSON limit from 32 MiB to 64 MiB (with client-side `413 payload_too_large`
  errors naming the request size and limit in MiB), lets storage-less joined
  machines fetch archives up to the 64 MiB launch bound, and raises the default
  `etude server run --request-timeout` from `10` to `60` seconds for large
  source uploads over slower uplinks. Pushed evidence files (`/api/files`) stay
  capped at 32 MiB.
