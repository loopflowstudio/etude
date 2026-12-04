# Etude Direction & Medium-Term Roadmap Ideas (`f4109f`)

A complete synthesis of every idea explored across Rounds 1–5 (including both independent `claude:fable` and `Neon` explorations, the zero-copy rollout plane deep dive, the `fdba33` cloud app review, and the Softmax / robotics / real-time music discussions).

**Framing:**
- **Primary center of gravity:** Etude as an **experiment-data-model + work-planning cloud app (`fdba33`) + automated research lab** for people (and coding agents working for them) who **actually train and evaluate real neural models** on real hardware.
- **Secondary branches (lesser emphasis):** Possible further specializations built on top of that core — **Manabot / competitive neural arenas (diverging sharply from Softmax)**, **real-time music AI**, and **robotics / VLA policy eval**.
- **Evaluation lens:** Build cost is intentionally ignored here. Every medium-term roadmap tradeoff is weighed strictly on **product coherence, API minimalism, architectural coupling, positioning clarity, and strategic lock-in**.

---

## 0 · Strategic Identity (The Filter Everything Passes Through)

Two non-negotiable positioning stakes recorded in this exploration:
1. **Grounded empirical engineering, zero sci-fi philosophy:** Models are functions and weights, not living beings. Every claim is backed by deterministic paired seeds, confidence intervals, GPU utilization stats, and reproducible receipts.
2. **Real neural training & checkpoint evaluation — not LLM-written player scripts:** Unlike platforms that pivoted toward coding agents writing heuristic/prompt scripts over WebSockets, Etude exists for the hard problem: **resumable GPU training, continuation coordinates, checkpoint lineage, and GPU-saturated batch evaluation of real learned weights** (PyTorch, MLX, JAX). Coding agents are *research operators* that check configs, run sweeps within a human budget, and analyze results — never a substitute for training real models.

---

## Part I · Core Direction: Experiment Data Model, Work-Planning Cloud App & Auto-Research Lab

This is the main trunk of Etude. Ideas are grouped into four layers: **Data Model & Compute Plane**, **Author Surface**, **Work-Planning Cloud App**, and **Auto-Research Lab**.

---

### 1. Experiment Data Model & Zero-Copy Eval Plane

*Already decided / in motion as fixed foundation:* `EXP-77` (`async def play`, `play_many`, zero-delay barrier), `310ac1` (Apple Silicon shared GPU), `6db832` (Design 1: in-process `LocalForwardBus`, mechanical Design 2 boundary, MLX first-class), and `fddc05` (Design 2: POSIX `/dev/shm` + macOS `shm_open` 3-slot crash-isolated, cross-venv tensor ring bus).

| Idea | What it adds to the core model | Reasons to include in medium-term roadmap | Medium-term tradeoffs (ignoring build cost) |
|---|---|---|---|
| **Design 2: Cross-venv `/dev/shm` + `shm_open` Ring Bus (`fddc05`)** | Crash-isolated, multi-process, cross-venv (`PyTorch ↔ JAX ↔ MLX ↔ C++`) zero-copy transport behind `ForwardBus`. | Preserves warm VRAM when native engines crash (`2d1933`), unlocks cross-experiment warm serving (`EXP-72`), and makes cross-framework evals possible without WebSocket/pickle overhead. | Adds process-lifecycle & epoch-fencing state to debug; slightly stricter slab-schema rules than in-process Python objects. |
| **Warm Cross-Experiment Eval Pool + VRAM-Affinity Waves (`EXP-72`)** | Standing warm GPU/Mac inference pool shared across experiments; schedules matches in VRAM-fitting checkpoint waves instead of loop order. | Eliminates per-experiment cold eval boots and checkpoint cache thrashing; makes continuous auto-research eval loops feel instantaneous. | Introduces multi-experiment resource/cost attribution questions (who pays for a shared warm box?); shifts mental model from pure stateless per-experiment jobs to a standing shared service. |
| **Adaptive Sequential Match Allocation (`EXP-60`: TrueSkill / Paired SPRT)** | Dynamically routes eval rollouts to close matchups where confidence intervals overlap, stopping early on clearly dominated checkpoints. | 5×–20× fewer wasted GPU/API rollouts across *every* domain (RL, LLMs, music, robotics) with zero model restrictions; huge multiplier for autonomous research loops deciding "did this change win?". | **Statistical trust risk:** researchers distrust early-stopped win rates unless stopping uses anytime-valid confidence sequences / e-values and clearly distinguishes adaptive ratings from fixed-panel benchmarks. |
| **Domain-Neutral `Result(tables, blobs)` + Latency Telemetry** | First-class typed `blobs` (audio, video, replays, trajectories) alongside DuckDB `Tables`, plus p50/p95/p99 step-latency & deadline-miss metrics in `batches.json`. | Keeps Etude's core data model universal across RL, LLMs, music AI, and robotics without leaking game-only concepts (`win_rate`, `Elo`) into core schemas. | Needs explicit storage/size caps on blobs so media artifacts don't bloat bucket syncs or the Postgres push app (`fdba33` currently caps pushed files at 32 MiB and excludes `blobs.zip`). |
| **Weight-Stacked Multi-Policy Execution (`vmap` / Grouped GEMM + CUDA Graphs)** | Stacks weights of same-architecture checkpoints into one fused GPU kernel launch. | Maximizes tensor-core occupancy in huge same-arch round-robins where each checkpoint has only 4–8 active seats. | **Severe API/framework constraint:** breaks arbitrary Python `load()` callables by forcing homogeneous `nn.Module` / exported-graph contracts; completely irrelevant for heterogeneous models, MLX, or 1-vs-baseline panels. **Better kept out of medium-term core.** |

---

### 2. Author Surface & Programming Model

*The core tension:* Etude currently takes **127 lines, 8 module imports, and 7 hooks** for `examples/prototype.py` — fine for coding agents, painful for humans writing or reading files by hand.

| Idea | Mechanism | Reasons to include in medium-term roadmap | Medium-term tradeoffs (ignoring build cost) |
|---|---|---|---|
| **Plain-Function Minimalism + Smart Defaults** *(lazy `import etude`, `Code(fn=...)`, `forward.batch(arr)` / `forward.one(x)`, optional `training_jobs`/`eval_jobs`/`report`)* | Pure subtraction on Etude's existing API: keeps one way to do each thing, shrinks the 80% prototype from 127 lines to ~32 lines. | 100% faithful to Etude's "one concept, one way" philosophy; removes `build()` boilerplate and `[batch]` list wrapping without inventing a second paradigm. | Lazy top-level `import etude` requires a scoped exception to the "empty `__init__.py`" rule (or using `import etude.sdk as etude`); implicit function-name discovery (`train`/`load`/`play`) can feel slightly magical if overdone. |
| **Imperative Python `Experiment` / `Arena` Value** *(inline `arena.score(ckpt)`, notebook `.df()`, Colab hero)* | Inverts control back to user Python (`main()` stays yours) while keeping match dedup, caching, and remote dispatch underneath. | **Huge unlock for auto-research & RL:** makes live curricula, self-play opponent promotion, and interactive Jupyter/Colab analysis ordinary Python `if` statements; honors "Python is the interface." | **Tension with static planning:** imperative loops cannot easily produce an upfront `--quote` across a whole multi-stage DAG; spawned game processes still forbid defining `play`/`load` inside notebook cells (must live in `.py`), creating a sharp edge for notebook users. |
| **Modal-Style `etude.App` & Decorators** *(`@app.train`, `@app.policy`, `@app.eval`)* | Familiar Modal/FastAPI declarative facade compiling down to `TrainingJob` / `EvalJob` / `Report`. | Instant recognition for Modal users; explicit `@app.policy(module="...")` cleanly enforces heavy-import separation. | **Two ways to do one thing:** risks splitting docs, examples, and agent prompts between decorator style and `training_jobs()`/`eval_jobs(state)` unless decorators *replace* the old surface outright (which hurts dynamic `eval_jobs(state)` expressiveness). |
| **Self-Describing Checkpoints** *(`etude.Policy` recording `(module:qualname, config, weights)`)* | Makes even `load()` optional for standard PyTorch/MLX models so minimal files are literally 2 functions (`train` + `play`). | Closest possible realization of a pure 2-function contract for beginners. | **Fragility across git refactors:** renaming or editing a model class later can silently break loading older checkpoints unless pinned strictly to git snapshots. Worth keeping optional, never the primary contract. |

---

### 3. Work-Planning Cloud App (`fdba33` → Research Hub)

*Starting point:* `fdba33` (PR #140) already gives Etude a push-fed Postgres web app (Fly + Neon) receiving HMAC-signed HTTP pushes of attempts, consoles, metric blocks, checkpoint records, and eval Parquet tables while keeping weights in your bucket.

| Idea | What it turns the Cloud App into | Reasons to include in medium-term roadmap | Medium-term tradeoffs (ignoring build cost) |
|---|---|---|---|
| **Work-Planning & Experiment Lineage Hub** *(not just a passive viewer)* | Organizes experiments as living research plans: hypothesis/direction, active & queued runs, cross-run comparisons, coverage gaps, budget burn, and next-step decisions in one Postgres-backed app. | Moves Etude out of "yet another W&B loss-curve clone" into the actual cockpit where humans and auto-research agents plan, judge, and steer multi-day experimental arcs. | **Scope gravity:** a work-planning app invites auth, multi-user permissions, annotations, and state mutation (shifting `fdba33` from a read-only projection of pushed files into a system of record that must never diverge from bucket truth). |
| **Human Control Tower for Autonomous Runs** *(live consoles, spot-loss timelines, budget & allowance status)* | Single URL where a human checks what their coding agents launched, how much rental budget is allocated/spent, and whether spot retries recovered cleanly. | Uses `fdba33`'s existing `AttemptPublisher` immediately; builds the human trust required to let an auto-research lab run overnight. | Requires clear freshness & discrepancy semantics when a lost machine fails to flush its final HTTP push (bucket remains canonical truth). |
| **Direct SDK Push (`track`/`eval` without launcher)** | Lets plain local runs, Colab notebooks, and imperative `arena.score()` scripts push live metrics & evals straight to the cloud app. | Unifies local laptop/Colab workflows with the cloud app (today `fdba33` only receives pushes from `launch/worker/attempts.py`). | Introduces HTTP/credential handling into the SDK path (today deliberately isolated inside `launch/worker/publisher.py`), so it must remain strictly non-blocking and optional so offline/local runs never break. |
| **Public Receipts & `--publish` Permalinks** *(+ `etude new NAME` runnable gallery)* | Explicit command to publish a read-only report + cost/wall-time receipt (e.g. "Killed mid-run" spot recovery) while keeping weights private in your bucket. | Modal's real growth engine was runnable examples; published receipts turn Etude's caps, paired CIs, and zero-replay resumption into shareable proof. | **Honesty constraint (`docs/limits.md`):** receipts must state *admitted rental allocation* (not final provider invoice) until provider billing reconciliation exists; publishing adds a new explicit consequential action to govern. |
| **Org-Internal Shared Leagues / Cross-Experiment Leaderboards** | Joins pushed eval Parquet blocks across experiments inside one organization's `fdba33` app (e.g. Manabot's live Elo & cross-play matrix across branches). | Eliminates manual cross-experiment baseline plumbing and gives teams one canonical leaderboard updated automatically as checkpoints land. | Requires crisp policy-key & environment versioning rules so stale/incompatible rule changes never silently pollute one leaderboard. |

---

### 4. The Auto-Research Lab (Coding Agents + Fast Iteration + Guarded Compute)

*The core thesis:* An autonomous research lab (humans directing coding agents to propose hypotheses, edit training/eval code, run ablations, read statistical outcomes, and iterate overnight) breaks on every existing ML cloud because of **uncheckable errors, unbounded agent spend, and 2-minute cold-boot loops**.

| Idea | Mechanism | Reasons to include in medium-term roadmap | Medium-term tradeoffs (ignoring build cost) |
|---|---|---|---|
| **Offline Compiler-Style Checker (`etude check`) + `etude guide` + `--format json` (`EXP-59`)** | Validates experiment files, signatures, async/vector contracts, heavy-import hygiene, and match counts offline — printing the **exact fix inline** and structured JSON results. | Turns Etude's explicit typed Python into a massive advantage for coding agents (and humans); catches bugs in 0.2s before spending a cent on GPUs. | Requires keeping checker rules tightly synchronized with runtime validation so `etude check` never gives false green lights or drifts into a second validator. |
| **Human-Locked Standing Allowance (`etude allowance`)** | Stored spending ceiling per experiment/org set by a person that **no agent `--max-usd` flag can raise**. | *"Give your agent a GPU budget, not your credit card."* Solves the #1 blocker to unattended overnight auto-research; a crisp differentiator Modal does not own. | Must be worded honestly against `docs/limits.md` (bounds admitted rental allocations, not provider outages/egress/third-party LLM API fees unless `EXP-74` API budgets are unified under the same ledger). |
| **2-Second Warm Dev Loop (`etude dev --gpu --idle 15m`)** *(deferred — not for us right now)* | Holds a guarded warm GPU lease (Vast/RunPod/Mac Mini), rsyncs changed `.py` files in ~200 ms, keeps venv & VRAM checkpoints hot, isolates outputs under `dev/`, and auto-deletes on idle timeout. | **Kills the 2-minute Slurm cold-boot tax** for both human debugging and rapid auto-research smoke/ablation cycles — delivering Modal-speed iteration at Vast/Spot GPU prices. | **Always-rented GPU mismatch + provenance risk:** implies keeping a GPU rented continuously during dev sessions (appealing for some customers, not the right policy for us right now); uncommitted dirty edits also need strict `dev/` quarantine. |
| **Zero-Config Remote CLI (`etude run --gpu 4090`) + Cross-Provider Failover (`9dcf56`, `2daf03`)** | Collapses the 9-command setup (`database upgrade`, `storage add`, `provider set`, `ondemand add`, two-pass `launch; wait`) into env-discovered credentials, canonical GPU names, and automatic provider/spot failover. | Removes the steepest onboarding cliff for both humans and autonomous agents (agents shouldn't have to memorize RunPod vs. Vast GPU spelling tables or manually re-run `launch` after training finishes). | Hiding provider/storage configuration behind auto-discovery can reduce explicitness when something goes wrong (must always print the resolved provider, bucket, and quote clearly). |
| **Managed Zero-Account Cloud (`etude.dev` Pooled GPUs + Managed Storage)** | `uvx etude login` + `--cloud` with pre-warmed container snapshots and per-second billing — zero AWS/S3/RunPod accounts required. | The *literal* mechanism behind Modal's viral 60-second adoption; removes cloud IAM/bucket friction completely. | **Business-model fork:** turns Etude from a clean open-source BYO-cloud tool into operating a multi-tenant GPU cloud (untrusted code sandboxing, crypto-mining abuse, GPU liquidity, billing support). Should remain a later commercial layer on top of the BYO-cloud core, never a medium-term prerequisite. |

---

## Part II · Possible Further Specializations (Lesser Emphasis)

These are **downstream domain wedges** that can sit cleanly on top of Part I — or distract from it if pulled into core too early.

---

### Specialization A · Competitive Neural Arenas & Divergence from Softmax (Manabot Tournaments)

*Ideas:* **"Submit your own Manabot"** Magic: The Gathering tournaments (`etude enter`), public **Open Verifiable Arena** (`play` and `load` owned by different people, paired seeds joining local Parquet runs across labs), shipped **PettingZoo / Gymnasium / PufferLib `play_many` adapters**, and optional **`wandb` tracking shim**.

- **Why it's compelling:**
  - **Zero cold start & sharp divergence from Softmax:** Magic already has massive organic passion and forces real neural RL + search + LLM strategy (not scripted gridworld bots or "organic alignment" philosophy).
  - **Organic growth loop:** Every tournament bracket and paired win-rate table hosted on Manabot's `fdba33` deployment markets Etude naturally — and gives **Design 2 (`fddc05` cross-venv bus)**, **`EXP-15` (human seat)**, and **`EXP-70` (LLM/API seats)** a magnetic flagship showcase.
  - **1-function onboarding for standard RL envs:** A shipped PufferLib/PettingZoo `play_many` adapter lets external RL researchers write only `load()`.
- **Medium-term roadmap tradeoffs:**
  - **Public untrusted `load()` execution:** Running strangers' code safely requires container sandboxing and verification reruns — a completely different security problem than a single team's auto-research lab. *(Mitigation: keep Manabot tournaments on trusted/curated entrants or Phase 1 org-internal leagues in the medium term.)*
  - **Adapter maintenance & scope drift:** Shipping PettingZoo/Gymnasium game loops slightly bends "you own the game rules" and bets on which third-party RL ecosystem matters most (and does nothing for Manabot itself). Keep all env adapters strictly as optional edge packages/examples, never core dependencies.
  - **Brand risk:** Positioning Etude primarily as a "game tournament platform" risks hiding its broader value as an experiment-data-model + auto-research lab for *any* trained model. Better to make **Manabot** the flagship tournament brand and **Etude** the serious engine powering it.

---

### Specialization B · Real-Time Music AI Training & Eval

*Ideas:* **Causal frame-stepping offline co-play adapter** (backing-track/MIDI `play_many`), **live real-time jam adapter** (CoreAudio / MIDI / OSC via `EXP-15`), **inline playable audio/MIDI `blobs` + blind paired A/B listening UI in `fdba33`**, and **Apple Silicon MLX + p95/p99 frame deadline-miss telemetry**.

- **Why it's compelling:**
  - **Uncannily natural architectural fit:** Real-time interactive music AI is a paired, multi-agent, latency-bounded streaming evaluation problem — using the exact same `ForwardBus` (MLX on Mac + CUDA training), `match.seed` pairing, `Tables` + `blobs`, and `fdba33` cloud app.
  - **Completely uncrowded niche:** Almost nobody has built rigorous, reproducible paired eval + live-latency + blind A/B listening infrastructure for real-time neural audio/MIDI models.
  - **Zero conflict with core:** Every underlying primitive it asks for (**MLX first-class**, **inline media `blobs` in `fdba33`**, **p95/p99 latency in `batches.json`**, **human seats `EXP-15`**) makes the core auto-research lab strictly better for RL and robotics too!
- **Medium-term roadmap tradeoffs:**
  - **Audio/MIDI domain surface:** CoreAudio/MIDI/codec tooling and audio-specific metrics (FAD, beat lock, harmonic adherence) do not belong in Etude's core repo; they should live in the music project (`cadenza`/`kata`) calling Etude's core primitives.
  - **Media UI complexity in `fdba33`:** Supporting inline audio players and blind A/B human voting workflows in the cloud app expands `fdba33` from automated telemetry into interactive human-evaluation UX. Great medium-term win *if* kept generic ("render typed `blobs` + collect human ratings into `Tables`"), risky if bespoke to one audio format.

---

### Specialization C · Robotics & VLA Policy Evaluation

*Ideas:* **Design 3 (`CudaIpcStepBus` — pre-exported VRAM ring + CUDA IPC / DLPack for 0-PCIe GPU vision tensors)**, **Deterministic Multi-Rate RTC (Real-Time Chunking) Runtime** (50 Hz control + 5 Hz VLA + Armory-style chunk-starvation GPU batching + simulated hardware latency), **GPU Physics State Snapshots**, and **Standalone `etude-bus` (Rust polyglot daemon — "vLLM for RL & Robotics")**.

- **Why it's compelling:**
  - **Huge real gap in 2026 robotics:** Labs train on 1 sim (Isaac Lab *or* MJX) but evaluate across 2–4 suites (LIBERO, SimplerEnv, Isaac Lab-Arena, internal MJX) with mismatched JAX ↔ PyTorch venvs, currently duct-taped over slow 1-robot OpenPI/LeRobot WebSocket servers.
  - **Defensible deep-systems moat:** Zero-copy cross-venv CUDA IPC/DLPack + deterministic multi-rate RTC serving is genuinely hard infra individual labs won't rebuild.
  - **Standalone `etude-bus` wedge:** Shipping the zero-copy bus as an independent drop-in replacement for OpenPI/LeRobot WebSockets could pull an entire high-budget market into Etude.
- **Medium-term roadmap tradeoffs:**
  - **Zero benefit to CPU-sim RL (Manabot) or audio/MIDI:** CUDA IPC / DLPack only pays off when *both* simulator and policy live on the same Linux NVIDIA GPU moving hundreds of MB/step of RGB-D pixels; it adds Linux-only CUDA driver/sticky-error complexity with 0% speedup for Manabot or Apple Silicon MLX.
  - **Fast-moving incumbents & fragmentation:** NVIDIA (Isaac Lab-Arena + GR00T + Jetson Thor) and Physical Intelligence (OpenPI + RTC) churn protocols rapidly. Committing to robotics-specific RTC/snapshot contracts in the medium term without 2–3 active robotics design partners risks maintaining brittle adapters nobody is pulling on yet.
  - **Best medium-term stance:** Preserve the clean `ForwardBus` slab boundary in Design 1 (`6db832`) and Design 2 (`fddc05`) so Design 3 (`CudaIpcStepBus`) remains a zero-rewrite drop-in later, without pulling robotics-specific runtimes into the medium-term roadmap prematurely.

---

## Summary: Medium-Term Inclusion Matrix

| Bucket | Recommended Medium-Term Stance | Primary Reason |
|---|---|---|
| **Core Data Model & Eval Engine** (`EXP-77`, `6db832` MLX/CUDA, `fddc05` SHM ring, `EXP-72` warm pool, `EXP-60` adaptive allocation, generic `blobs` + latency percentiles) | **Include in core** *(defer `vmap`/CUDA-Graph fusion)* | Compounds directly across every workload (Manabot, auto-research, music, future robotics) without locking the model contract. |
| **Auto-Research Lab & Cloud App** (`fdba33` work-planning hub, `etude check` + `guide` + `--format json`, human-locked `etude allowance`, `etude dev --gpu --idle`, zero-config `etude run --gpu` + failover, Receipts + direct SDK push) | **Include as primary product focus** *(defer zero-account managed GPU cloud)* | Directly delivers the **experiment-data-model + work-planning app + auto-research lab** vision and differentiates sharply from both Modal and Softmax. |
| **Author Surface Simplification** (plain-function minimalism, lazy `import etude`, `Code(fn=)`, `forward.batch()`, imperative `Experiment`/`Arena` value) | **Include clean subtraction + imperative Python value** *(skip second decorator facade)* | Fixes human DX and unlocks imperative RL/music loops while keeping Etude's "one way to do each thing" intact. |
| **Manabot Neural Tournaments & Org Leagues** (Phase 1 org leagues in `fdba33`, `EXP-15` human seat, `EXP-70` LLM seats, curated Manabot tournament) | **Include Phase 1 org leagues & flagship Manabot showcase** *(defer untrusted public Open Arena)* | Zero cold-start flagship proof of real trained neural agents without taking on untrusted-code sandboxing too early. |
| **Real-Time Music AI** (generic playable `blobs` + blind A/B voting in `fdba33`, MLX first-class, `EXP-15`, latency stats; music-specific adapters live outside core) | **Enable cleanly through core primitives** | Keeps the real-time music AI door 100% open with zero core bloat — every primitive it needs also strengthens RL & auto-research. |
| **Robotics / VLA & Standalone `etude-bus`** (Design 3 CUDA IPC, multi-rate RTC, sim snapshots, Rust daemon) | **Keep architectural door open; defer from medium-term core** | Preserve clean `ForwardBus` abstraction so it plugs in later if robotics partners pull for it, without diluting focus today. |
