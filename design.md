# Zero-Copy Rollout Plane — Design Direction (`f4109f`)

Latest interactive exploration: [scratch/explore.html](scratch/explore.html) (Round 3).

## Recorded decisions (Jack Heart, 2026-11-26)

- Focused exploration on the **Zero-Copy Rollout Plane** mechanism after Rounds 1–2 and the robotics inference landscape review:
  > "ok. lets focus on Zero-Copy Rollout Plane for now"
- Confirmed Design 2 over Design 3 for pure Manabot (CPU-resident `RolloutPool` + CUDA / Apple Silicon MPS), and chose to stage **Design 1 now → Design 2 as the target**:
  > "ok, so lets start with design 1 but look at design 2 as the current goal?"
  > "yeah, lets file design 2 for later but start esign 1 now"
  > "and make sure we do esign 1 in a way that enfrced the desing 2 data baounary"
  > "is this going to work for mlx?" → confirmed steering `6db832` and updating `fddc05` so `StepBus` is framework-agnostic (buffer protocol / NumPy / DLPack, no `torch` assumption), materializes lazy MLX outputs on the inference thread, detects Apple Silicon without importing `torch`, and uses POSIX `shm_open` on macOS for Design 2.

## Child Tasks

- **Design 1 (started, `moving`):** `6db832` — In-process zero-copy `StepBus` (`LocalStepBus`) and pipelined GPU inference, stacking on `EXP-77` (`lf sync EXP-77`), mechanically enforcing Design 2's data boundary (strict inference-thread ownership of `Forwards`/models, separate descriptor vs bulk tensor payloads, slot ownership without aliasing, transport-agnostic `StepBus` contract tests).
- **Design 2 (filed for later, `unstarted`):** `fddc05` — POSIX `/dev/shm` 3-slot tensor ring bus (`ShmStepBus`) swapping behind the same `StepBus` contract.

## Chosen architecture: Design 1 now, Design 2 as target, Design 3 drop-in later

### The invariant connecting all stages (`StepBus`)

Design 1 runs in-process for immediate velocity on Manabot (`MTG-497`) and Apple Silicon MPS (`310ac1`), **but enforces Design 2's clean data boundary from day one**:

1. **One typed bus contract (`StepBus`):** Observations and actions cross a typed tensor/buffer boundary (`numpy` / `torch` / buffer-protocol views for the zero-copy fast path, with automatic fallback for small arbitrary Python objects/dicts). Game code never shares mutable Python state or closures with loaded models.
2. **Author surface stays on `EXP-77`'s async contract:** `load(checkpoint) -> ModelForward` plus `async def play(match, agents)` and `async def play_many(matches)` — no `DLPack`, ring-buffer, or CUDA-stream plumbing leaks into experiment files.
3. **Failure attribution stays inside the bus:** Per-match/per-call `ForwardError` and checkpoint-loading failures are recorded before control returns to game code, preserving Etude's invariant that catching a forward error in `play` never forges a valid match result.

### Staged plan

1. **Prerequisite already in flight (`EXP-77`, `310ac1`):**
   - `EXP-77` replaces synchronous 1-match `play` with `async def play`, `play_many`, `Matches`, `Forward`/`ModelForward`/`ForwardError`, zero-delay barrier flushing, and per-stage `batches.json` timings (currently over Unix sockets + `ForkingPickler`, deferring pipelined I/O, pinned buffers, and SHM under finding F9).
   - `310ac1` enables shared GPU batch inference on Apple Silicon (MPS).
2. **Step 1 — Start now: Design 1 (`LocalStepBus` — In-Process Zero-Copy + Pipelined GPU Thread):**
   - Stacks on `EXP-77` (`lf sync EXP-77`).
   - Runs 1 process per GPU for same-venv workloads (`Manabot`, `PufferLib`, local MPS): an async event loop or `play_many` pool hands pre-collated pinned host buffers by pointer (ping-pong double-buffered) to a dedicated GPU inference thread overlapping async H2D/D2H (`CUDA` streams) with forward execution.
   - Zero `ForkingPickler`, zero Unix socket copies, works identically on Linux CUDA and Apple Silicon MPS, keeps `StepBus` cleanly isolated so Design 2 swaps underneath with zero author-code changes.
3. **Step 2 — Filed for later: Design 2 (`ShmStepBus` — POSIX `/dev/shm` 3-Slot Tensor Ring Bus):**
   - Replaces `LocalStepBus` with a pre-allocated 3-slot pinned `/dev/shm` tensor arena + 64-byte epoch-fenced ring descriptors across separate game and agent processes.
   - Unlocks crash isolation (a segfaulting native sim fails only its held match IDs while loaded checkpoints stay warm in VRAM, `2d1933`), cross-venv execution (e.g., PyTorch sim ↔ JAX policy), warm cross-experiment sharing (`EXP-72`), and unified-memory zero-copy on Apple Silicon MPS.
4. **Future (only when GPU-native robotics sims pull for it): Design 3 (`CudaIpcStepBus`):**
   - Pre-exported VRAM ring slab + `CUDA IPC` event sync + `DLPack` behind the exact same `StepBus` interface, moving 0 bytes over PCIe for GPU-resident RGB-D sims (Isaac Lab / MJX ↔ OpenPI / GR00T).

## Open threads in `f4109f` (still open, not yet decided)

- Collapsing the broader experiment authoring surface (`examples/prototype.py` 123 lines / 8 imports → minimal 2-function facade + unified `etude run`).
- Positioning, marketing copy, and 60-second hero demo for Etude vs Modal.
- Onboarding / zero-config cloud UX vs hosted `etude.dev` cloud roadmap.
