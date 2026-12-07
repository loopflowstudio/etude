# v0.7.0

<!-- loopflow:release-notes=narrative;gate=safe -->

Machines are now shared by declared VRAM, RAM and vCPUs (`etude.Resources`) instead of fixed slot counts, queued runs get deadlines priced at their shared rental rate, `etude launch` gzip-compresses source archives up to 64 MiB, and Etude adds open-invite Ladders with sandboxed external Entrants, editorial Markdown reports with Marin-style tiers and Colab notebooks, Velvet Spine UI, thin `etude queue` / `etude inquiry` commands, and forward-compatible client/server versioning. [#182](https://github.com/loopflowstudio/etude/pull/182), [#186](https://github.com/loopflowstudio/etude/pull/186), [#188](https://github.com/loopflowstudio/etude/pull/188), [#189](https://github.com/loopflowstudio/etude/pull/189), [#190](https://github.com/loopflowstudio/etude/pull/190), [#192](https://github.com/loopflowstudio/etude/pull/192), [#193](https://github.com/loopflowstudio/etude/pull/193), [#194](https://github.com/loopflowstudio/etude/pull/194), [#195](https://github.com/loopflowstudio/etude/pull/195)

## Granular VRAM, RAM and vCPU scheduling

```python
import etude

job = etude.TrainingJob(
    name="fork", train=train, config=config, max_hours=1, resources=etude.Resources(vram_gb=10)
)
```

- **Resource-vector packing (`etude.Resources`).** `TrainingJob`, `EvalJob` and `Job` declare the VRAM, RAM and vCPUs they need. When `vcpus` is omitted, Etude derives it from the memory share (floor 1). Each run's largest fractional reservation determines its share of the rental bill, and resizing a job preserves its scientific identity. Existing jobs without `resources` reserve the whole machine. [#186](https://github.com/loopflowstudio/etude/pull/186)
- **Shared-rate queue deadlines.** Queued runs use their weighted resource share for attempt deadlines both on new rentals and when joining active peers, eliminating solo-rate deadline truncation on shared machines. [#192](https://github.com/loopflowstudio/etude/pull/192)
- **Breaking slot removal.** `--slots` is removed from `pool add` / `ondemand add`, `Pool(slots=...)` / `OnDemand(slots=...)` are replaced by hardware-inferred capacity or explicit `capacity=Capacity(...)` (`--usable-vram-gb`, `--usable-ram-gb`, `--usable-vcpus`), and HTTP requests containing `"slots"` return `422`. Run `etude server upgrade` and update joined workers before scheduling shared jobs. [#186](https://github.com/loopflowstudio/etude/pull/186)

## Compressed source archives, thin queue/inquiry CLI, and rolling upgrades

- **64 MiB gzipped source archives.** `etude launch` gzip-compresses source archives and accepts up to 64 MiB per JSON request (reporting oversized payloads before upload), with default `etude server run --request-timeout 60` and the `source_archive_limit` Postgres migration. [#188](https://github.com/loopflowstudio/etude/pull/188)
- **Forward-compatible server rollouts.** Clients send `X-Etude-Client-Version` and ignore unknown fields in server replies so Etude Server can roll ahead of older SDK clients without breaking responses. [#193](https://github.com/loopflowstudio/etude/pull/193)
- **Thin `etude queue` and `etude inquiry`.** Added thin HTTP CLI commands for queuing runs and inspecting server inquiries. [#194](https://github.com/loopflowstudio/etude/pull/194)

## Open-invite ladders, external entrants, public server mode, and checkpoint publishing

- **Sandboxed external entrants (`Entrant`).** Seat external Python or container entrants (`UvRuntime`, `ContainerRuntime` with `--network=none --read-only`) alongside checkpoints and code baselines via `open_entrants`, verified with `etude entrant verify`. [#182](https://github.com/loopflowstudio/etude/pull/182)
- **Open-invite ladders (`Ladder`, `Qualifying`, `Panel`, `Leaderboard`).** Declare public/semi-private/private panels, anchor-first or Swiss adaptive pairing (`AdaptivePairing`), `drain_ladder`, regularized Bradley-Terry Elo ratings (`fit_bradley_terry`), and `etude ladder standings`. [#182](https://github.com/loopflowstudio/etude/pull/182)
- **Read-only `--public` server, telemetry, and HF checkpoint publishing.** `etude server run --public` serves CDN-cacheable views and public JSON without write routes or encryption keys; `etude machine join` reports optional 30 s CPU/RAM/GPU telemetry; `publish_checkpoint` / `etude publish checkpoint` uploads immutable weights to `hf://`, `r2://`, `s3://`, or `file://`. [#182](https://github.com/loopflowstudio/etude/pull/182)

## Editorial Markdown reports, revisit queries, Velvet Spine UI, and Colab notebooks

- **Velvet Spine redesign & editorial reports.** `Report` supports `title`, `summary`, `tier` (`milestone`, `digest`, `experiment`), `verdict`, `tags`, `sources`, `revisit`, `colab_url`, `lead` figures, and ordered `body` blocks (`Markdown`, `markdown_file`, `Snippet`, typed panels), with duplicate-H1 and lineage fixes. [#189](https://github.com/loopflowstudio/etude/pull/189), [#190](https://github.com/loopflowstudio/etude/pull/190), [#195](https://github.com/loopflowstudio/etude/pull/195)
- **Searchable `/reports` & Colab notebooks.** Query reports and revisit triggers via `etude reports` or `/api/reports`, explore runs in Python via `etude.open_experiment`, and publish one-click Colab notebooks via `etude publish notebook`. [#190](https://github.com/loopflowstudio/etude/pull/190)
