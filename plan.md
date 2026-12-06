# Open Etude: Open-Invite Tournaments, Leaderboards & Public Research Labs

## What to build

Turn Etude into a **Marin-style open research lab and ARC-AGI-style verified tournament platform**: anyone can browse live experiments, training curves, checkpoints, leaderboards, and read-only game replays at near-zero serving cost (Cloudflare R2 + Hugging Face Hub + CDN-cached Etude Server), and anyone can package their own model code and weights as an immutable `Entrant` to compete in team-funded `Ladder` tournaments with qualifying gates, public/held-out panels, adaptive pairing, and strength-vs-compute leaderboards.

---

## The demo

1. **Public Open Lab (`lab.manabot.gg` / `manabot.gg`):**
   - A reader of Jack's launch essay clicks into the public Etude Server. Without logging in, they browse live training curves, every ablation report, downloadable milestone checkpoints (hosted on Hugging Face Hub / zero-egress R2), and the **Season 0: TLA Limited** `Ladder`.
   - The `Leaderboard` page shows `manabot/w384l8`, `ryansaxe/jace`, `manabot/mirror-search`, and `heuristic-v4` ranked by **seat-aware Bradley-Terry Elo ± 95% deal-bootstrap CI**, plotted on an **ARC-AGI strength × decision-latency efficiency frontier**, alongside a clickable **head-to-head payoff matrix**.
   - Clicking any matchup cell opens a **read-only static Academy replay** of a real bot-vs-bot game (both hands, policy probabilities, value curve, turn-by-turn board) served straight from immutable CDN blobs — zero server compute, zero live play, WotC Fan Content Policy clean.

2. **Submitting your own bot (CoGames DX × Academy `Policy` × isolated execution):**
   ```bash
   # Author tests their own repo/model/weights locally against the public panel
   uv run etude entrant check ./entrant.toml --ladder tla-limited-s0
   # Builds/runs the isolated runtime, plays public dev deals, verifies replay
   # determinism, measures peak RSS/VRAM and p95 latency, prints unofficial score,
   # and writes a content-addressed submission manifest.

   # Submit to the open tournament (PR manifest or authenticated GitHub CLI ask)
   uv run etude enter ./entrant.toml --ladder tla-limited-s0
   ```
   - On team-funded compute, an operator (or budgeted auto-admit rule) approves the submission.
   - Etude runs **Qualifying** in a `--network=none`, cgroup-capped container against `heuristic-v4` under a strict dollar/minute ceiling. Passing emits an immutable `AdmissionReceipt` and enters the entrant into the **Semi-Private standing panel**.
   - Etude's **Ladder** scheduler spends the entrant's funded allowance (`per_entrant_max_usd`) on anchor matches + uncertainty-targeted neighbor pairs, reusing 100% of prior sealed matches by content key.
   - Standings, efficiency plot, payoff matrix, and showcase replays update publicly as blocks seal.

---

## Locked decisions (2026-12-04)

- **1a — Runtime isolation:** Support both `UvRuntime` (isolated `uv` venv subprocess — works immediately on Apple Silicon MLX, Colab, and RunPod without Docker) and `ContainerRuntime` (`--network=none`, `--read-only` OCI container via Docker/Podman for untrusted submissions), both speaking the same framed Unix-socket `EntrantChannel`.
- **2 — Explicit operator-driven drain (zero automated compute spend):** No submission, webhook, or web request ever launches a machine or spends money. Submissions only enqueue immutable `Entrant` manifests; an operator explicitly launches compute under a bounded `--max-hours` / `--max-usd` allowance and tells that machine to drain the pending Qualifying + Ladder queue (`etude ladder run` / drain).
- **3a — 100% read-only, zero-key public Etude Server:** `etude server run --public` serves strictly read-only, CDN-cacheable scientific views (`/`, `/experiments/*`, `/runs/*` curves + checkpoints, `/reports`, `/ladders/*`, public JSON for `manabot.gg`, `/replays/*`). It stores **zero** provider API keys and **zero** browser mutation endpoints; every action happens via the CLI, and operational views (`/machines`, raw console tails, controller spend) stay private.
- **4a — Hugging Face Hub scope:** Native `hf://owner/repo@rev/path` read support in `etude.cache` (commit-pinned + SHA-256 verified) plus `etude publish checkpoint --to hf://...` for clean milestone releases.
- **5a — Build order:** Keystone first (Slice 1: `Entrant` + `PinnedArtifact` / `hf://` staging + `etude.eval.sandbox` `EntrantChannel` — done in `etude`; then `Ladder` + `Leaderboard` + `--public` server + `managym.policy_wire`).
- **Outbound telemetry & core-team privileges:** Extend Etude's existing outbound heartbeats (`etude machine join` narrow `machine`-scoped key on `PUT /api/machines/{name}` and `AttemptGrant` on `POST /api/attempts`) with live CPU/GPU/VRAM utilization rather than running an inbound metrics server on each box. Core-team privileges (Loopflow Studio via WorkOS → scoped `operator` keys attributed by `owner`) gate CLI launches, `/machines`, raw console logs, and queue draining; the public site stays 100% read-only and zero-key.

---

## Considered direction (what anchors this design)

- **Marin is the model; CoGames is a lesson (and partly an antimodel):** The intent is an **open posture and transparent culture with a small, tight core team doing basically all the training**. The real draw is an honest, live open research lab (experiments, failed ablations, live curves, downloadable HF/R2 checkpoints, verified TCEC-style standings & replays) on a beloved hard domain—not a gamified "agent arcade" with dozens of empty leagues and prompt-tweaked scripts. Take CoGames's hard-won architectural lesson (never load external entrants in-process; isolate behind a clean wire protocol + local dry-run), and skip its platform bloat.
- **Marin model for openness & serving cost:** All scientific records (experiments, curves, reports, checkpoints, replays) are open-read by default; compute, fleet management (`/machines`), write grants, and private test panels stay team-only. Large public weights live on **Hugging Face Hub** ($0 storage, $0 egress, git-commit pinning, lets external authors host their own weights) and working/live Etude records live on **Cloudflare R2** ($0 egress, ~$0.015/GB-mo) behind Cloudflare CDN.
- **ARC-AGI model for funded verification:** Host funds a bounded compute allowance per verified submission, splits evaluation into **Public** (local dev / `--dry-run`), **Semi-Private** (standing verified leaderboard), and **Private** (blind Season finals / zero-shot new-set eval), and elevates **compute efficiency** (decision latency / GPU-seconds per game) alongside raw strength.
- **CoGames (pre-LLM pivot) × Academy `Policy` for BYO-model DX:** Authors keep full freedom over model architecture, training framework (PyTorch, JAX, MLX, Rust, C++), and search by implementing `managym.policy.Policy` (or speaking its framed wire protocol) and packaging code + pinned weights. The exact same bundle runs locally in `managym watch` / Academy / `etude entrant check` and remotely in the isolated tournament worker.
- **Etude stays game-agnostic:** `Entrant`, `Ladder`, `Submission`, `Leaderboard`, isolated runtime execution, HF/R2 publishing, and public read-only Etude Server belong in Etude. Magic rules, `managym.policy` wire RPC, crossed paired deals, and static Academy replay UI belong in `managym` / `manabot`.

---

## Architecture & Serving Economics

```text
Author machine (any framework)               Team compute (Controller + Workers)
  entrant.toml + code + HF weights             etude worker (owns Env, seeds, replay)
        │                                        ├── isolated container A (--network=none)
        ├─ local: etude entrant check            └── isolated container B (--network=none)
        │   (runs public panel + replay check)          │
        └─ submit manifest (PR / GitHub OAuth)          ├─ sealed Parquet + replay blobs ──▶ Cloudflare R2 ($0 egress)
                        │                               ├─ milestone weights ──────────────▶ Hugging Face Hub ($0 egress)
                        ▼                               └─ push evidence (grant-signed) ───▶ Etude Server (Postgres)
              Submission (pending_review)                                                          │
              [team approves compute]                                            Cloudflare CDN (public GET cache)
                        │                                                                          │
                        └─ Qualifying gate ─▶ Admitted ─▶ Ladder pool ────────────────────▶ Public Lab + manabot.gg
```

**Why this stays cheap even under viral traffic:**
- **Checkpoints & external weights:** Hugging Face Hub (`hf://org/repo@commit/file`) costs $0 to store and $0 to serve; R2 costs ~$0.015/GB-mo with $0 egress (1,000 × 50 MB `w384l8` bf16 checkpoints ≈ $0.75/mo).
- **Replay blobs:** Content-addressed `.jsonl.gz` files served from R2 with `Cache-Control: public, max-age=31536000, immutable`.
- **Etude Server:** Public `GET` routes serve pre-projected curves and cached HTML/JSON reports behind Cloudflare CDN (`public, max-age=30, stale-while-revalidate=300`). Anonymous visitors can **never** trigger DuckDB rebuilds, read `/machines`, or touch controller state.

---

## Data structures

All records are frozen Pydantic `Record` models in `etude.eval.records`, `etude.report`, and `etude.server`.

### 1. External Entrant (`etude.eval.records`)

A new `Player` union member alongside `CheckpointPlayer`, `Code`, and `Composition`:

```python
class PinnedArtifact(Record):
    """Immutable external file staged read-only before match start."""
    name: str                        # mounted at /entrant/artifacts/<name>
    uri: str                         # hf://owner/repo@rev/path, r2://..., s3://..., https://...
    sha256: Digest
    bytes: int = Field(ge=0)

class UvRuntime(Record):
    """Reproducible Python entrant built into a locked image by the host."""
    kind: Literal["uv"] = "uv"
    source: str                      # git URL or archive URI
    revision: str                    # full git commit SHA or archive SHA-256
    entrypoint: str                  # e.g. "jace.policy:build" or "managym:provider=jace"
    lock_sha256: Digest              # pinned uv.lock digest
    python: str = "3.12"

class ContainerRuntime(Record):
    """Universal OCI image entrant (Rust, C++, JAX, custom CUDA)."""
    kind: Literal["container"] = "container"
    image: str                       # registry/repo
    digest: Digest                   # immutable sha256:... image digest
    command: tuple[str, ...] = ()

type EntrantRuntime = Annotated[UvRuntime | ContainerRuntime, Field(discriminator="kind")]

class EntrantMetadata(Record):
    """Display provenance; excluded from player.key so docs/mirrors never invalidate matches."""
    repo: str | None = None
    license: str | None = None
    description: str | None = None
    submitted_at: datetime | None = None

class Entrant(Record):
    """Versioned external competitor with its own code, dependencies, and weights."""
    kind: Literal["entrant"] = "entrant"
    author: Name                     # GitHub handle / team slug
    name: Name                       # bot family name (e.g. "jace")
    release: Name                    # immutable release tag (e.g. "v4"); .version -> Version provenance
    runtime: EntrantRuntime
    artifacts: tuple[PinnedArtifact, ...] = ()
    config: Config = {}
    compute_class: Name              # e.g. "raw-gpu", "search-5s", "cpu-scripted"
    metadata: EntrantMetadata = EntrantMetadata()
```

- **`Entrant.key`:** `digest({"kind": "entrant", "runtime": runtime_identity, "artifacts": sorted((a.name, a.sha256, a.bytes)), "config": config, "compute_class": compute_class})`.
- Moving weights from R2 to Hugging Face or editing `metadata.description` keeps the exact same `key` and reuses every sealed match.

### 2. Open-Invite `Ladder` (`etude.eval.records`)

A third `TournamentDefinition` alongside `Benchmark` and `RoundRobin`:

```python
class ResourceLimits(Record):
    max_wall_seconds: float | None = None
    max_decision_seconds: float | None = None
    max_memory_mb: int | None = None
    max_vram_mb: int | None = None
    network: Literal["none"] = "none"

class Qualifying(Record):
    """Cheap admission gate run before spending rated pool compute."""
    opponents: tuple[Player, ...]
    config: Config = {}
    base_seed: int = 0
    games: int = Field(ge=1)
    limits: ResourceLimits
    min_score: float | None = None
    max_usd: Decimal | None = None

class Panel(Record):
    """ARC-AGI style evaluation tier."""
    name: Name                       # "public", "standing", "finals"
    visibility: Literal["public", "semi_private", "private"]
    config: Config | None = None     # omitted in public declarations for semi_private/private
    config_sha256: Digest            # commitment to exact held-out deals/decks & base_seed
    base_seed: int | None = None     # host-only when visibility != "public"
    games_per_pair: int = Field(ge=1)
    publish_replays: int = 0         # max showcase replay blobs exported per pair (0 for private)

class RoundRobinPairing(Record):
    kind: Literal["round_robin"] = "round_robin"

class AdaptivePairing(Record):
    """Anchor-first, uncertainty-targeted pairing bounded by per-entrant compute budget."""
    kind: Literal["adaptive"] = "adaptive"
    anchor_games: int = Field(ge=1)
    target_ci_width: float = Field(gt=0)      # Elo half-width stop target (e.g. 25.0)
    max_opponents: int = Field(ge=1)          # cap distinct opponents per entrant
    min_games_per_pair: int = Field(ge=1)
    per_entrant_max_usd: Decimal | None = None

type PairingPolicy = Annotated[RoundRobinPairing | AdaptivePairing, Field(discriminator="kind")]

class Ladder(Record):
    """An open, growing competitive league with qualifying, tiered panels, and adaptive pairing."""
    kind: ClassVar[Literal["ladder"]] = "ladder"
    name: str = Field(min_length=1, max_length=200)
    environment: Environment
    rollups: tuple[Rollup, ...] = ()
    anchors: tuple[Player, ...]               # fixed reference players (e.g. heuristic-v4)
    anchor_origin: tuple[str, float]          # (player_key_or_name, rating), e.g. ("heuristic-v4", 1000.0)
    qualifying: Qualifying
    panels: tuple[Panel, ...]                 # must include at least one "standing" panel
    pairing: PairingPolicy = RoundRobinPairing()
    divisions: tuple[Name, ...] = ()          # compute classes; empty means single open division
```

### 3. Submission & Admission Records (`etude.eval.ladder` / Postgres)

```python
type SubmissionStatus = Literal[
    "pending_review", "qualifying", "admitted", "rejected", "withdrawn"
]

class AdmissionReceipt(Record):
    submission_id: str
    passed: bool
    eval_run_uid: str
    score: float | None = None
    p95_decision_ms: float | None = None
    peak_memory_mb: int | None = None
    replay_verified: bool
    reason: str | None = None
    finished_at: datetime

class Submission(Record):
    id: str
    ladder: str
    entrant: Entrant
    submitted_by: str
    submitted_at: datetime
    status: SubmissionStatus
    receipt: AdmissionReceipt | None = None
```

### 4. `Leaderboard` Panel (`etude.report`)

```python
class BradleyTerry(Record):
    kind: Literal["bradley_terry"] = "bradley_terry"
    anchor: str
    origin: float = 1000.0
    scale: float = 400.0
    seat_aware: bool = True
    bootstrap_replicates: int = 1000
    seed: int = 0

class Leaderboard(Record):
    """Ranked population standings, efficiency frontier, payoff matrix, and replay links."""
    kind: Literal["leaderboard"] = "leaderboard"
    tournament: str
    title: str = "Leaderboard"
    panel: Name = "standing"
    rating: BradleyTerry
    efficiency_column: TableIdentifier | None = None   # e.g. "mean_decision_ms"
    efficiency_label: str = "ms / decision"
    group_by_author: bool = True
    replay_blob: str | None = None                     # blob key prefix for read-only replay links
    replay_viewer_url: str | None = None               # e.g. "https://manabot.gg/replay/{digest}"
```

### 5. Isolated Entrant Channel (`etude.eval.sandbox`)

Etude stays game-agnostic by passing a live `EntrantChannel` (length-prefixed byte frames over a Unix domain socket mounted into the entrant's container/subprocess) rather than knowing anything about Magic:

```python
class EntrantChannel(Protocol):
    entrant: Entrant
    def request(self, payload: bytes, *, timeout: float | None = None) -> bytes: ...
    def stats(self) -> EntrantUsage: ...   # wall time, peak RSS/VRAM, call counts
```

In `managym`, a companion `managym.policy_wire` module speaks a tiny versioned RPC over `EntrantChannel` (`hello`, `admit`, `load`, `observe`, `choose`, `choose_batch`, `close`) backed by any `managym.policy.Policy`, and ships `managym serve-policy <spec>` so Python authors write zero networking code while Rust/C++ authors can implement the wire protocol directly.

---

## Key functions & CLI

**Python API (`etude`):**
- `Entrant`, `UvRuntime`, `ContainerRuntime`, `PinnedArtifact`, `Ladder`, `Qualifying`, `Panel`, `AdaptivePairing`, `Leaderboard`, `BradleyTerry` exported from `etude` (and `etude.eval.records` / `etude.report`).
- `etude.eval.ladder.plan_ladder(ladder, submissions, played, *, panel="standing") -> list[Match]`: deterministic next-wave planner. For `RoundRobinPairing`, returns unplayed pairs; for `AdaptivePairing`, fits current Bradley-Terry Elo + bootstrap CIs from `played`, pairs unanchored entrants against `anchors`, then selects highest-information overlapping-CI pairs within `per_entrant_max_usd`.
- `etude.eval.sandbox.open_entrants(entrants, *, limits, cache) -> AbstractContextManager[dict[str, EntrantChannel]]`: stages pinned artifacts (verifying SHA-256 via `etude.cache`), launches one isolated process/container per unique `Entrant.key` in the bucket (reused across the worker's homogeneous batch!), enforces `--network=none` and cgroup memory/VRAM/time limits, and surfaces clean `EntrantFault` records on crash or timeout (forfeiting the offending entrant's leg without crashing the worker).
- `etude.publish.publish_checkpoint(ref, *, destination: str, include_summary: bool = True) -> PinnedArtifact`: explicit upload to `hf://...` or `r2://...` returning the immutable `PinnedArtifact` and recording its public mirror URL in the run record.

**CLI commands (thin wrappers, explicit read / ask / wait classification):**
- `etude entrant check FILE --ladder NAME` *(wait, local)*: builds/runs the entrant locally in the exact isolated runtime against the Ladder's `public` panel; prints replay verification, resource usage, and unofficial anchor score.
- `etude enter FILE --ladder NAME` *(ask)*: records a `Submission(status="pending_review")` (or writes a PR-ready manifest JSON).
- `etude ladder submissions NAME` *(read)*: lists submissions and statuses from Postgres / storage.
- `etude ladder admit SUBMISSION_ID` *(ask, team-only)*: approves team compute for Qualifying → Standing.
- `etude ladder run FILE --ladder NAME [--panel standing|finals]` *(wait, team-only)*: schedules and runs pending Qualifying + Ladder matches on owned/rented compute using Etude's existing scheduler & `EvalJob` worker pool.
- `etude publish checkpoint RUN_OR_REF --to hf://...` *(wait, explicit)*: mirrors clean weights + metadata to Hugging Face Hub or public R2.
- `etude server run --public` *(daemon)*: runs Etude Server in Marin-style open-lab mode (public CDN-cacheable scientific `GET`s + gated operator/write routes).
- `etude export-site FILE --out DIR` *(wait, optional)*: writes a static HTML/JSON/replay bundle for hosting on Cloudflare Pages / R2 with zero origin server.

---

## Constraints (choices that force a rewrite if guessed wrong)

1. **Content-addressed `Entrant.key` excludes mirrors & display metadata.** Moving weights from R2 to Hugging Face or renaming a bot's description must never invalidate thousands of funded tournament games.
2. **Never trust entrant code inside the authoritative game process.** Even for trusted Phase 0 friends, running `manabot` and `jace` across `EntrantChannel` avoids dependency collisions and proves the exact wire/batching contract needed for untrusted `--network=none` containers later.
3. **Commit held-out panels by digest without leaking seeds.** `Panel(visibility="semi_private" | "private")` stores `config_sha256` publicly while keeping the actual deal seeds/decklists in a host-only secret config file so the experiment declaration itself can stay open-source in git.
4. **Public Etude Server must never run DuckDB on an anonymous HTTP `GET`.** All public reads hit pre-built cached Postgres/R2 artifacts with `Cache-Control` headers; rebuilds happen only in background workers triggered by authenticated pushes or operator `POST`s.
5. **Unscored failures never silently disappear from ratings.** Matching Manabot's rating contract: a worker/infra crash retries (`retry=True`), while an entrant crash/timeout/illegal action records an explicit entrant fault (counted transparently on the leaderboard, never quietly dropped to inflate win rate).
6. **Batched RPC (`choose_batch`) is first-class from day one.** Single-decision round trips would throttle 64-slot vectorized GPU evals; letting `play_batch` send all ready observations for an entrant in one frame keeps GPU utilization near native speed across container boundaries.
7. **WotC Fan Content Policy hygiene.** Public replay exports show recorded bot-vs-bot games only; static Academy replay mode strips all live-play controls and WebSockets.

---

## Done when

1. **Etude headless proof (synthetic 2-entrant Ladder):**
   ```bash
   uv run pytest tests/eval/test_entrant.py tests/eval/test_ladder.py tests/server/test_public_mode.py
   ```
   - Two distinct `Entrant` runtimes (separate isolated processes speaking `EntrantChannel`) qualify against an anchor, enter an adaptive `Ladder`, reuse cached matches when a third entrant joins, produce a Bradley-Terry `Leaderboard` with bootstrap CIs and efficiency frontier, and render cleanly on `--public` Etude Server while blocking anonymous access to `/machines`, raw console logs, and `POST` rebuilds.
2. **Real Magic Season 0 proof (`manabot` + `jace` + `heuristic-v4`):**
   - `uv run etude entrant check` passes locally for both `manabot` and `jace` on the public TLA dev panel with 100% BLAKE3 replay verification.
   - Running `etude ladder run` on team compute produces a public **Season 0** leaderboard with Elo ± CI, latency frontier, head-to-head matrix, and clickable static Academy replays served from R2 CDN.

---

## Delete — do not maintain

- **No parallel "second tournament" storage format:** `Ladder` reuses Etude's existing `EvalRun`, sealed Parquet `Block`s, match-key deduplication, and `TournamentRun` assembly — do not invent a separate match store or second rating table beside `statsdb`.
- **No unauthenticated ad-hoc report rebuilds on public routes:** When `--public` is enabled, remove the fallback in `etude.server.pages` that triggers a synchronous report rebuild on an anonymous `GET` (serve the cached report or a static "building" state instead).
- **Keep intact:** All existing `Benchmark`, `RoundRobin`, `CheckpointPlayer`, `Code`, `Composition`, private-network Etude Server default behavior, and existing launcher/migration guarantees remain unchanged.

---

## Slices (additive series — keystone first)

1. **Slice 1 — Keystone: `Entrant` + isolated `EntrantChannel` + `managym.policy_wire` (proves the riskiest boundary):**
   - Add `Entrant`, `UvRuntime`, `ContainerRuntime`, `PinnedArtifact` to `etude.eval.records` (with `hf://` + `r2://` fetch into `etude.cache`).
   - Add `etude.eval.sandbox` (subprocess/venv + OCI container runner with `--network=none`, resource limits, and framed `EntrantChannel`).
   - In `managym`, add `managym.policy_wire` (`observe`/`choose`/`choose_batch`) + `managym serve-policy`.
   - *Proves:* `manabot` and Ryan's `jace` can play crossed paired deals in one Etude eval run with zero shared Python dependencies and full GPU batching.

2. **Slice 2 — `Ladder` + `Qualifying` + `Leaderboard` panel:**
   - Add `Ladder`, `Qualifying`, `Panel` (public / semi-private / private commitments), `RoundRobinPairing`, `AdaptivePairing`, and `plan_ladder`.
   - Add `Leaderboard` panel to `etude.report` & `etude.page`: seat-aware Bradley-Terry Elo + deal-bootstrap CIs, ARC-AGI strength-vs-latency frontier plot, head-to-head payoff matrix, author grouping toggle, and replay blob links.
   - Add `etude entrant check` for local public-panel validation.

3. **Slice 3 — Marin-style Public Etude Server + HF/R2 Publishing:**
   - Add `--public` mode to `etude.server`: CDN `Cache-Control`/`ETag` headers, public `/ladders/<name>` & `/replays/<digest>` routes, strict gating of `/machines`, raw console tails, and `POST` rebuilds.
   - Add `etude publish checkpoint --to hf://...` (clean weight export + provenance + public locator recorded on run).
   - Add static read-only Academy replay viewer bundle in `manabot` reading immutable R2 replay blobs directly in the browser.

4. **Slice 4 — Open Submissions & Hosted Qualifying Queue:**
   - Add `Submission` & `AdmissionReceipt` Postgres tables (via a new migration), GitHub-backed PR / OAuth `etude enter`, `etude ladder admit`, and automated Qualifying → Standing scheduling with per-entrant `max_usd` budgets.
   - Add `etude export-site` so `manabot.gg` can mirror/embed Season standings in the WUBRG/Velvet aesthetic with zero origin load.

5. **Slice 5 — Season Finals & Zero-Shot Set Drops:**
   - Support blind `private` panels (e.g., an unseen Limited set or fresh held-out trophy pool) scored once at Season close, publishing final trophies and verified replays.
