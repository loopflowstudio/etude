# Unreleased

These notes help existing Etude users upgrade their experiments to the next release.

## Open-source SDK / hosted server boundary

`etude-sdk` (MIT) now ships only the client, tracking, evaluation, standalone report
renderer, worker runtime, and stateless HTTP CLI (including `etude queue` and
`etude inquiry`). The `etude-sdk[server]` extra, `etude server` subcommands,
Postgres migrations, scheduler, and cloud provider drivers have moved out of this
repository into the separate `etude-server` package.

## Upgrading clients of Etude Server

```text
$ uv run etude status
etude: client_upgrade_required: Etude Server requires etude-sdk>=0.8.0; this client sent 0.7.0
$ uv sync --upgrade-package etude-sdk
```

This SDK sends `X-Etude-Client-Version` and accepts new fields in server
replies. Earlier clients may reject those fields. When a server raises its
minimum version, upgrade the affected clients and rejoin their machines.
An older client can also receive upgrade advice on a `422 invalid_request`.

Web, Public and Provisioner deploy in order after CI passes on `main`.
See [Hosted Fly deployment](../docs/dev/server.md#hosted-fly-deployment).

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
- `etude launch` gzip-compresses source archives and accepts up to 64 MiB per
  JSON request. Oversized launches report the request size and limit before
  upload. Joined machines can fetch larger archives, and workers can still run
  from legacy tar files. The default `etude server run --request-timeout` is
  now 60 seconds for slower uploads. `etude server upgrade` applies the
  `source_archive_limit` migration so Postgres stages archives up to 64 MiB.

## Granular VRAM, RAM and vCPU scheduling

```python
import etude

job = etude.TrainingJob(
    name="fork", train=train, config=config, max_hours=1, resources=etude.Resources(vram_gb=10)
)
```

`TrainingJob`, `EvalJob` and `Job` can now share an owned or rented machine.
Each run reserves its declared VRAM, RAM and vCPUs. When vCPUs are omitted,
Etude derives them from the requested memory share. Each run's largest
fractional reservation determines its share of the rental bill. Resizing a
job preserves its scientific identity.

Queued runs use that weighted share for attempt deadlines both on new rentals
and when joining active peers. A run no longer gets a solo-rate deadline on a
shared machine.

Run `etude server upgrade` and update joined workers before scheduling shared
jobs. Older workers ignore allocations and keep their old concurrency limits.
Existing jobs without `resources` reserve the whole machine. Historical
attempts retain a billing weight of 1.

| Setting | Upgrade |
| --- | --- |
| `pool add` or `ondemand add` with `--slots N` | Remove `--slots`. Etude infers capacity from hardware. Override individual limits with `--usable-vram-gb`, `--usable-ram-gb` and `--usable-vcpus`. |
| `Pool(slots=N)` or `OnDemand(slots=N)` | Omit `capacity` to infer it or pass `capacity=Capacity(...)`. |
| `"slots"` in a pool or on-demand HTTP request | Omit the field or send a `"capacity"` object with `vram_gb`, `ram_gb` or `vcpus`. Requests containing `"slots"` return `422`. |

The experiment Status tab shows why a selected run is waiting. The Machines
page shows a rental's observed hardware after its first heartbeat. For a
mixed-size quote and per-run thread and eval-worker sizing, see
[Sharing a machine](../docs/launcher.md#sharing-a-machine) and
[Workers and routing](../docs/evaluation.md#workers-and-routing).

## Editorial Markdown reports, revisit queries, and Colab notebooks

```python
from etude.notebook import build_notebook, open_experiment, publish_notebook
from etude.report import Curve, Markdown, Matches, Report, Score, Snippet, markdown_file
```

```sh
# Query published reports and structured revisit triggers from Etude Server
uv run etude reports --revisit "value head" --verdict rejected --json
uv run etude reports --server https://lab.manabot.gg --has-revisit

# Publish a Colab-ready .ipynb generated from report() to GitHub
uv run etude publish notebook experiments/study.py --repo org/lab-notebooks --server https://lab.manabot.gg
```

- **Editorial reports (`Report.lead`, `Report.body`, `Report.tier`, `Report.sources`, `Markdown`, `markdown_file`, `Snippet`).**
  `Report` now accepts `title`, `summary`, `tier` (`"milestone"`, `"digest"`, or
  `"experiment"`), `verdict`, `tags`, `sources` (experiment slugs synthesized by a
  digest or milestone), `revisit`, `colab_url`, up to one `lead` figure with a
  `caption` shown above the fold before deeper prose, and an ordered `body` of
  Markdown prose, typed panels (with optional pinned `opponent`, `filter`, `clock`,
  and `jobs`), and collapsible `Snippet` code cells.
  `markdown_file(path, slots={...})` reads a Markdown file relative to the experiment
  module, optionally slices or excludes sections, and splices typed Etude blocks at
  `<!-- etude:NAME -->` anchors with strict validation. Markdown is rendered server-side
  with strict HTML escaping and heading TOC extraction.
- **Structured report database, searchable `/reports`, and `etude reports`.**
  `etude server upgrade` applies the additive `report_metadata_and_revisit` and
  `report_tiers_and_sources` migrations storing `title`, `summary`, `tier`, `verdict`,
  `tags`, `sources`, `revisit`, `has_narrative`, and `colab_url` on `reports`.
  Milestones and digests sort ahead of individual experiments and automatically link
  bidirectionally to their child reports without rebuilding children. Query them via
  `GET /api/reports`, public `GET /api/public/v1/reports`, the searchable `/reports`
  ledger page, or
  `etude reports [--query TEXT] [--tier T] [--verdict V] [--tag T] [--summarizes EXP] [--revisit TEXT] [--has-revisit] [--written] [--json]`.
- **Python / Colab-native exploration (`open_experiment`, `build_notebook`, `publish_notebook`).**
  Public servers expose cached `Page` payloads at `GET /api/public/v1/experiments/<name>/page`
  and generated notebooks at `GET /experiments/<name>/report.ipynb` without running DuckDB.
  `etude.open_experiment(experiment, server=...)` returns an `ExperimentView` whose
  `.curve()`, `.matrix()`, `.scorecard()`, `.series()`, and `.report()` views render
  inline via `_repr_html_()`. `etude publish notebook FILE --repo OWNER/REPO` pushes
  the generated `.ipynb` to GitHub and returns a direct one-click Google Colab URL.
