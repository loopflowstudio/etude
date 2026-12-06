# Plan: Resource-Vector Scheduling (Task 7d3458)

Replace fixed integer `--slots` everywhere with a `(vram_gb, ram_gb, vcpus, exclusive)` resource-vector scheduling model so one hardware-class on-demand (`colab-g4`, `rp-l40s`, etc.) or owned pool dynamically bin-packs mixed-footprint `TrainingJob` and `EvalJob` runs with dominant-resource weighted cost attribution, automatic capacity inference, uncapped worker concurrency, and CPU thread isolation.

**Locked design decisions** (settled in `.lf/scratch/questions.md`):
- **Cost attribution:** Dominant-resource weighted split (`weight = max(vram/cap_vram, ram/cap_ram, vcpu/cap_vcpu)`, `Decimal(1)` for exclusive).
- **Capacity precedence:** Explicit `--usable-vram-gb` / `--usable-ram-gb` / `--usable-vcpus` on `ondemand add` and `pool add` > observed `MachineHardware` (post-boot) > provider `Offer` hardware (pre-boot), applying default headroom (`5%` VRAM, `10%` RAM) to raw observed/offered values. An explicit value replaces the default headroom and is bounded by the machine's raw observed hardware once it reports (`min(explicit, observed raw)` per dimension): a supply-level number never claims more than one of its machines has, which keeps a mixed pool and a mistyped flag from overcommitting (concept review; assumption in `questions.md`).
- **Partial `Resources(...)` defaults:** Omitted `resources=None` defaults to `exclusive=True`. For partial non-exclusive requests (e.g. `Resources(vram_gb=10)`), omitted `vcpus` derives proportionally from VRAM (or RAM if VRAM omitted): `max(1, floor(cap.vcpus * share))`; omitted `ram_gb` and `vram_gb` reserve nothing and stay `None` in the stored allocation (arithmetic reads `None` as `0`), so `ETUDE_ALLOCATED_*` is exported only for a dimension the run actually reserved.
- **Multi-GPU hosts (`gpu_count > 1`):** Aggregate machine vector `(vram_gb, ram_gb, vcpus)` in v1; per-GPU `CUDA_VISIBLE_DEVICES` packing is deferred as an optional v3 follow-up. Observed-peak worker sampling is deferred to a separate v2 Task.

**Key probe finding (synced onto `main` / `#181`):**
Cloud rentals now boot into `etude machine join --ephemeral` (`99bd70c5`), so BOTH owned machines and rented machines ALREADY probe `MachineHardware` on startup and persist it directly into `machines.hardware` via heartbeat (`src/etude/server/store.py`). Bucket `bootstrap.json`/`inbox.json`/`out/receipt` polling is retired — so no `StartReceipt`, no `courier.py` hardware probe, and no `BucketJournal` receipt changes are needed!

---

## Outcome & Demo

**User-visible outcome:** One hardware-class on-demand packs mixed 20 GiB Scene Transformers, 10 GiB warm forks, and 2 GiB evals onto live VMs without `-s2`/`-s4`/`-s8` template sprawl, splits hourly rental bills proportionally to dominant resource share, refuses oversized jobs before renting, surfaces capacity blocks in both CLI and the experiment's Status tab, and isolates co-tenant CPU threads and eval pool lanes.

**Concrete headless acceptance check:**

```bash
# 1. Focused acceptance checks (mixed packing, weighted billing, oversize refusal, Status tab, worker isolation)
uv run pytest tests/launch/test_packing.py tests/launch/test_worker_attempts.py tests/eval/test_pool.py \
    tests/test_server.py tests/test_control_plane.py tests/test_machines.py tests/test_jobs.py \
    tests/test_eval_groups.py tests/launch/test_layout.py tests/test_public.py

# 2. Full repository verification gates (network-denied tests, types, lint, format, immutable migrations)
uv run pytest
uv run mypy
uv run ruff check .
uv run ruff format --check .
uv run python scripts/check_migrations.py
```

Acceptance scenario, covered by focused headless checks across Postgres, the scheduler, Web, the worker, eval and the CLI:
1. Configure `etude ondemand add colab-g4 --provider colab --gpu G4 --usable-vram-gb 90 --usable-ram-gb 140 --usable-vcpus 24 --max 2`.
2. Quote and launch a mixed batch:
   - `2x TrainingJob(..., resources=Resources(vram_gb=20, ram_gb=24, vcpus=6))`
   - `4x TrainingJob(..., resources=Resources(vram_gb=10))` (`vcpus -> floor(24 * 10/90) = 2`)
   - `4x EvalJob(..., resources=Resources(vram_gb=2, ram_gb=4, vcpus=1))`
   All 10 runs (`88 GiB <= 90 GiB`, `24 vCPUs <= 24`) pack onto **1** rental (`max_machines=2` rents only 1), with ~6:1 dominant-resource billing split between 20 GiB and 2 GiB co-tenants (vCPU dominates for both) and 100% USD conservation.
3. Quote/launch an oversized job (`Resources(vram_gb=120)`) on `colab-g4` -> refused before renting (`409` on explicit capacity; `PlacementWait(blocked=True)` with zero rentals on offer/observed-only capacity).
4. **Experiment Status tab check (`/experiments/<exp>`):** When a resource capacity limit or machine limit blocks/queues a run (including work admitted before its runs appear), `Pages.experiment_status` displays both the experiment's committed/limit context (`spend.format_committed()`) and the active `Waiting · <placement_wait>` limit explanation (stating the supply's usable capacity limit and requested/occupied resources).
5. On a live worker, co-packed attempts receive `OMP_NUM_THREADS=<their allocated vcpus>` (plus `OPENBLAS`/`MKL`/`NUMEXPR`/`VECLIB`/`BLIS`) with author `environment=` overrides winning, plus Etude-owned `ETUDE_ALLOCATED_VCPUS`, `ETUDE_ALLOCATED_RAM_GB`, `ETUDE_ALLOCATED_VRAM_GB`; `eval/pool.py` clamps lanes to allocated vCPUs and RAM. On an unconfigured rental template whose offer reports no size (Colab), the pre-boot run is allocated the whole machine (`exclusive=True`, weight `1`); once its ephemeral heartbeat populates `machines.hardware` (**0** extra S3 requests), every later placement on that supply co-packs, starting on that machine when the exclusive run ends.

---

## Source of Truth & Affected Surfaces

### 1. Author & Job Layer (`src/etude/spec.py`, `src/etude/jobs.py`, `src/etude/__init__.py`)
- **`Resources(Record)`** in `src/etude/spec.py` (re-exported by `etude` and pinned in `tests/test_public.py`):
  - `vram_gb: float | None = Field(default=None, ge=0, allow_inf_nan=False)`
  - `ram_gb: float | None = Field(default=None, ge=0, allow_inf_nan=False)`
  - `vcpus: int | None = Field(default=None, ge=1)`
  - `exclusive: bool = False`
  - Validator `_nonempty`: raises `ValueError` if `not exclusive` and no dimension is positive.
- **`Job.resources: Resources | None = None`** (`None` means `Resources(exclusive=True)`; `exclusive=True` with dimensions set acts as minimum machine fit floors while reserving the whole machine).
  - `job_id(job)` **excludes** `resources` (resizing never changes scientific identity).
  - `jobs._JobOptions` adds `resources: Resources | None` (automatically forwarded by `_options()` in `TrainingJob.plain()` and `EvalJob.lower()`).
  - `jobs._group_key(job, spec)` **includes** `"resources"` in `shared` so evals with different footprints never merge into one `EvalGroup`.
  - Historical `launcher_runs.spec` JSON without `"resources"` decodes as `resources=None` (`exclusive=True`).

### 2. Capacity, Hardware & Allocation Records (`src/etude/launch/records.py`, `src/etude/launch/schemas.py`)
- **`Capacity(Record)`** in `src/etude/launch/records.py` (added to `etude.launch.records.__all__` and `tests/test_public.py`):
  - `vram_gb: float | None = Field(default=None, ge=0, allow_inf_nan=False)`
  - `ram_gb: float | None = Field(default=None, gt=0, allow_inf_nan=False)`
  - `vcpus: int | None = Field(default=None, ge=1)`
- **`Pool` & `OnDemand`:** replace `slots: int` with `capacity: Capacity | None = None`.
- **`GPU`:** add `vram_gb: float | None = Field(default=None, ge=0, allow_inf_nan=False)`, memory of **each** GPU, the same unit as observed `MachineGPU.memory_gb` (the machine total is `count * vram_gb` on both paths; `memory_gb` is taken on `GPU` by the host-RAM floor `min_memory_gb`):
  - `providers/runpod/api.py`: `float(row["memoryInGb"])` when `"memoryInGb"` is present and `> 0`.
  - `providers/vast/api.py`: optional `gpu_ram: Decimal | None = None` on `VastOffer` / `Instance` -> `float(self.gpu_ram) / 1024` when present and `> 0`.
  - `providers/ec2/api.py`: `gpuInfo/totalGpuMemoryInMiB` -> `float(mib) / 1024 / count` when present and `> 0`.
  - Colab offers carry only the accelerator name (`GPU(id="G4")`), so an unconfigured Colab on-demand has unknown capacity until its machine boots.
  - Optional on all providers so existing fixtures/offers without VRAM continue decoding cleanly.
- **`Machine`:** add `observed_hardware: MachineHardware | None = None`. It owns the host's report: `Machine.accelerator` becomes a property reading `observed_hardware.accelerator`, and its separate `m.hardware ->> 'accelerator'` projection in `_MACHINES` is deleted.
  - **Probe finding:** `machines.hardware` in Postgres is `NOT NULL DEFAULT '{}'::jsonb`, updated by heartbeats for both joined and ephemeral rented machines. `_MACHINES` SQL in `control.py` MUST project `NULLIF(m.hardware, '{}'::jsonb) AS observed_hardware` so unprobed rentals stay `None` and `add_machine()`'s `self.machine(name) == machine` equality invariant holds.
- **`RunAttempt`:** add `resources: Resources | None = None` (immutable placement-time resolved reservation) and `cost_weight: Decimal = Decimal(1)` (`> 0`).
- **`QuotedMachine`:** replace `slots: int` with `resources: Resources | None = None` and `capacity: Capacity | None = None` (keep `alongside: tuple[str, ...]`).
- **`Work`:** add `resources: Resources | None = None`, the attempt's stored allocation verbatim (`None`: whole machine, as on a historical attempt). One record names a reservation on `Job`, `RunAttempt` and `Work`; a defaulted nested field is as rolling-upgrade safe as flat ones. Delete `Packet.slots`.

### 3. Resource arithmetic already built

`src/etude/launch/scheduler/resources.py` owns `effective_capacity(explicit, observed=..., offer=...)`, `resolve_allocation(request, cap, supply_name=...)` (either `ResolvedAllocation(resources, cost_weight)` or `PlacementWait`), and `UsageVector.from_attempts`, `reserve`, `can_fit(resources, cap)` and `dominant_utilization`. Use that same vector in placement and under the Postgres lock.

### 4. Weighted Cost Attribution (`src/etude/launch/scheduler/costs.py`, `src/etude/server/billing.py`, `src/etude/launch/scheduler/loop.py`)
- Pass resolved weights to the new `weights=` parameter of `group_shares` and `shared_limits`. `Place.from_attempt` and the hourly ledger already read the stored weight. Retries on the same rental continue to hold one billable share per run.
- `Scheduler._record_price` in `loop.py`: **Probe finding:** for initially unquoted rentals (Colab), reprice pending attempts using `price * attempt.cost_weight / total_weight` instead of `price / len(pending)`.

### 5. Bin-Packing Scheduler & Postgres Control Plane (`placement.py`, `loop.py`, `control.py`, `store.py`, `migrations/`)
- **Alembic migration `src/etude/server/migrations/versions/resource_vector_scheduling.py`** (`down_revision = "admin_member_roles_and_cleanup"`):
  - `ALTER TABLE pools ADD COLUMN capacity jsonb, ALTER COLUMN slots SET DEFAULT 1;` (expand-before-contract: old writers still pass `slots`, new writers omit `slots`).
  - `UPDATE ondemands SET body = body - 'slots' WHERE body ? 'slots';`
  - `ALTER TABLE launcher_attempts ADD COLUMN resources jsonb, ADD COLUMN cost_weight numeric NOT NULL DEFAULT 1 CHECK (cost_weight > 0);`
- **Persist `sessions.hardware` in `plan()`:** **Probe finding:** `PostgresLauncherStore.plan()` currently omits `sessions.hardware`. Passing `hardware=placement.hardware` in `_make_rental` and inserting it in `plan()` ensures the atomic Postgres `_place()` fence immediately knows offer-derived capacity even on supplies without explicit `--usable-*` flags.
- **Atomic Postgres capacity fence (`PostgresLauncherStore._place`):**
  - Each plan or placement targets one machine. Lock it (`SELECT ... FROM machines WHERE name=%s FOR UPDATE`) before its session, matching heartbeat lock order.
  - Load supply (`Pool` or `OnDemand`), `NULLIF(m.hardware, '{}'::jsonb)`, and the session's persisted offer or provider-reported `hardware` to compute `effective_capacity`.
  - Load open attempts' `resources` using the existing partial index `open_attempts_by_machine` (`WHERE machine=%s AND outcome IS NULL`), verify each incoming `attempt` via `usage.can_fit(attempt.resources, cap)`, advance `usage`, else raise `Stale(f"machine {attempt.machine!r} has insufficient capacity")`. Recheck the request's exclusive floors against fresh capacity under the lock if hardware may have changed since planning.
  - Insert `resources` and `cost_weight` into `launcher_attempts`.
- **Admission & Quote oversize refusal (`control._prepare_order` + `placement.py`):**
  - In `_prepare_order`, if a run exceeds the explicit `supply.capacity` of every supply in `target`, both launch and quote return `409 capacity_exceeded`.
  - In `funded_group` / `rental_wave` / `_capacity`, check against full `effective_capacity` (explicit + observed + offer); permanent oversize returns `PlacementWait(message=..., blocked=True)` so no unusable VM is ever rented.
- **Bin-packing & consolidation (`placement.py`, `loop.py`):**
  - `funded_group` replaces `free: int` with `capacity: Capacity, used: UsageVector, *, supply_name: str = ""`.
    - One ordering everywhere: queue order, skipping a run that does not fit (first fit), on new rentals and live sessions alike. Skipping lets small runs backfill, and it also means a large run can keep waiting behind a stream of small ones on a supply at its machine limit; `docs/launcher.md` says so and its `Waiting ·` line names the occupied resources. Largest-first sorting and a reservation for the queue head are deferred until a measured batch shows first fit renting an extra machine or starving a run.
    - When dropping an underfunded run (`unfunded` -> min `dollars[k] / weights[k]`; over-budget -> max `shares[k] - budget.usd`), releases its vector from `usage` and continues considering remaining candidates that fit the freed capacity.
    - `PlannedRun` carries `resources: Resources` (resolved snapshot) and `cost_weight: Decimal`.
  - `rental_wave`: packs each new VM with `used=UsageVector()`. Extension math for leftover waiting runs uses dominant resource load: `requested = ceil(sum(w_placed) + sum(w_pending))`, `weighted_work = sum(float(w) * seconds)`, `seconds = min(longest, startup_reserve + weighted_work / machines)` (reduces identically to legacy `slots` math when weights are uniform `1/S`).
  - `_open_sessions(supply, now)` returns `(session, machine, capacity, usage)` sorted by `(-usage.dominant_utilization(capacity), session.planned_at)` (consolidating onto tightest-fit busy sessions so emptier ones drain and terminate).
  - `_idle_sessions(supply, now)`: `usage.open_count == 0`.
  - Owned session `kept` / `finish`: `kept=False` (`finish=True`) when a single `exclusive` attempt runs on an owned machine; `kept=True` when non-exclusive attempts run on a machine with known capacity.

### 6. Worker Execution & Eval Pool (`worker/attempts.py`, `eval/pool.py`)
- `attempts.py`:
  - Replace `ThreadPoolExecutor(packet.slots)` with per-attempt `threading.Thread`s (`errors` dict checked by `check()`). **Probe finding:** keep an enclosing `finally:` that joins all started threads before `remove_tree(session / "sources")` so `SIGTERM` / unhandled exceptions still let in-flight attempts finish cleanup cleanly before `ended` is written.
  - In `_lay_out`:
    - Read `work.resources`. Before `work.environment`, if it is a share (`not exclusive`) with `vcpus` set, set the 6 thread-hint vars (`OMP_NUM_THREADS`, `OPENBLAS_NUM_THREADS`, `MKL_NUM_THREADS`, `NUMEXPR_NUM_THREADS`, `VECLIB_MAXIMUM_THREADS`, `BLIS_NUM_THREADS`) to `str(vcpus)` so author overrides win.
    - After `work.environment`, for a share set Etude-owned `ETUDE_ALLOCATED_VCPUS`, `ETUDE_ALLOCATED_RAM_GB`, `ETUDE_ALLOCATED_VRAM_GB` for each reserved (non-`None`) dimension. An unreserved dimension exports nothing, so the eval pool keeps sizing from the host.
- `eval/pool.py`: `_lanes` clamps `cpus` by `ETUDE_ALLOCATED_VCPUS` and `memory_bytes()` by `int(float(ETUDE_ALLOCATED_RAM_GB) * 1024**3)` when set and valid.

### 7. CLI, HTTP, Web UI, Listing & Docs (`cli.py`, `listing.py`, `server/pages.py`, `server/machines.py`, `server/http.py`, `server/keys.py`, `docs/`)
- `server/http.py`: `PUT /api/pools/{name}` and `PUT /api/ondemands/{name}` already validate with `extra="forbid"`, so replacing `slots` with `capacity` automatically accepts `capacity` and rejects `slots` with 422.
- `launch/cli.py`: replace `--slots` on `pool add` and `ondemand add` with `--usable-vram-gb` (`float | None`), `--usable-ram-gb` (`float | None`), `--usable-vcpus` (`int | None`) (omitting all three sets `capacity=None`).
- `launch/listing.py`: format usable capacity on `show_pools` / `show_ondemands`; in `show_quote`, show per-run requested resources when non-exclusive and `with <peers>` when co-packed.
- `server/pages.py`: in `experiment_status`, render `<p role="status">Waiting · {escape(found.placement_wait)}</p>` when `found.launcher_state == "queued" and found.placement_wait` is set (matching `Pages.run`), right alongside `spend.format_committed()` so capacity/machine limits and what counts toward them are visible on the experiment's Status tab.
- `server/machines.py`: on `/machines`, display observed `MachineHardware` for booted rentals when `m.hardware != '{}'` (falling back to `rental_hardware` before boot).
- `docs/launcher.md` states the two limits of v1 packing in one place: on a machine with several GPUs Etude sums their memory and assigns no device, so the job chooses its GPU; and an omitted `ram_gb` reserves no host memory.
- Update `server/keys.py` hint, `launch/rental.py` docstring, `tests/test_public.py` `SURFACE`, `docs/{launcher,getting-started,tracking}.md`, `docs/dev/{providers,server}.md`, `src/etude/guide.md`, and `release/UNRELEASED.md`.

---

## Boundaries & Security

- **Concurrency & atomicity:** `PostgresLauncherStore._place` takes `FOR UPDATE` on target `machines` rows (sorted by name to prevent deadlocks) before checking `UsageVector` and inserting `launcher_attempts`, guaranteeing concurrent schedulers never overcommit a machine.
- **I/O & latency bounds:** Observed hardware for both owned and rented machines rides on the existing `MachineHeartbeat` (`machines.hardware`) from `#181` with **0** extra S3 or provider calls.
- **Floating-point precision:** Derived capacities round to 3 decimals (~1 MB); fit checks use `_EPS = 1e-6` so equal-fraction splits (`3 * 1/3`) never suffer IEEE-754 drift.
- **Rolling upgrades:** Historical `launcher_runs.spec` without `resources`, historical `launcher_attempts` (`resources=NULL, cost_weight=1`), older workers ignoring new defaulted `Work` fields, and older servers inserting `pools.slots` all remain compatible.
- **Security:** No new auth/grant types, secrets, or outbound destinations. `ETUDE_ALLOCATED_*` is applied after `work.environment` so jobs cannot spoof Etude variables, while `OMP_NUM_THREADS` etc. are applied before so author overrides work. No `lf security-review` is needed.

---

## What Goes (Deleted in This Change) & Exclusions

**Delete in this change:**
- `Pool.slots`, `OnDemand.slots`, `QuotedMachine.slots`, `Packet.slots`.
- `--slots` CLI flag and `Slots` type alias in `src/etude/launch/cli.py`.
- `ThreadPoolExecutor(packet.slots)` in `src/etude/launch/worker/attempts.py`.
- Slot-queue simulation `free = [session.created_at] * session.packet.slots` and `slots=` parameter in `tests/launch/fake.py`.
- Slot-count formatting in `src/etude/launch/listing.py`, `--slots 1` hint in `src/etude/server/keys.py`, and `--slots` documentation across `docs/`, `src/etude/guide.md`, and `release/UNRELEASED.md`.

**Must survive / explicitly excluded:**
- `etude.eval.records.CheckpointSlot` and relative tournament slots (`Earlier`, `Fraction`, `At`, `Final`, `Aligned`).
- HTTP `--request-limit` connection slots in `docs/dev/server.md`.
- `MachineTemplate.vcpus`, `memory_gb`, `disk_gb` (provider purchase minimums, including Colab's refusal of `--vcpus`).
- `ALTER TABLE pools DROP COLUMN slots` (deferred 1 release per `AGENTS.md` expand-before-contract).
- v2 worker peak resource telemetry and v3 per-GPU `CUDA_VISIBLE_DEVICES` assignment.

---

## Passes

1. **Done · `9e616cd`.** Author requests, hardware projection, reservation arithmetic and weighted costs, with 19 focused tests passing, including two Postgres cases. Mixed fixture weighs the large and small attempts 6:1 because both are vCPU-dominant. Live placement and persisted weights still use the previous scheduling path until pass 2.
2. **Done · `065553c3`.** Live first-fit packing, tightest-fit consolidation, explicit capacity admission, the Postgres migration and row-locked fence, weighted Colab repricing, provider VRAM, CLI/listing cutover and uncapped dispatch. The ten-run fixture uses one rental and bills 6:1 with spend conserved. A concurrent heartbeat invalidates a stale reservation, and EXPLAIN confirms the open-attempt index. Unknown offer capacity remains exclusive until that reservation ends. The real worker ran two admitted attempts together. Focused tests, scoped types/lint/format and immutable migration checks passed.
3. **Done · `b5703a55`.** Workers use the stored share for thread defaults and allocation variables. Real child processes verify author overrides, omitted dimensions, CPU/RAM lane caps (including explicit worker counts), and SIGTERM cleanup before session completion. Whole-machine eval overrides still work. Focused tests, scoped types and lint/format passed.
4. **Done · `fd37d02`.** Status shows the selected queued run's wait beside committed spend and clears it after placement. Machines replaces offer hardware on the first rental heartbeat without adding a query. Six targeted tests, scoped types/lint/format, and the documented L40S quote ($0.50/$0.25/$0.25, no rental) passed. Repository-wide and wheel checks remain with CI.

---

## Review targets

From the built concept review (`.lf/scratch/concept-review.page.html`), decision pass 1.

1. **Advertised GPU size is a lower bound in GiB, so capacity never shrinks at boot.** `GPU.vram_gb` is documented as GiB but RunPod's `memoryInGb` (24 for an L4, 48 for an L40S) and EC2's nominal `totalGpuMemoryInMiB` (24576 for an L4) are advertised sizes. Today `effective_capacity(None, offer=...)` gives 22.8 GiB usable on an L4 that measures 22.49 GiB (23034 MiB) and 45.6 on an L40S that measures 44.99 (46068 MiB), so the pre-boot first wave can reserve more declared VRAM than the card has; the first heartbeat then drops capacity to 21.369 / 42.739 below what is already held.
   - Convert at each provider boundary, where the unit is known: `providers/runpod/api.py` stores `memoryInGb * 10**9 / 2**30`; `providers/ec2/api.py` applies the same factor to its nominal figure. Vast's `gpu_ram` is measured MiB and stays. No second headroom constant and no change to `effective_capacity`.
   - Check: for RunPod L4 and L40S and the EC2 L4 fixture, `effective_capacity(None, offer=offer).vram_gb <= effective_capacity(None, observed=booted).vram_gb`, with `booted` built from 23034 and 46068 MiB. Update `tests/launch/test_runpod_api.py`, `tests/launch/test_ec2.py` and any packing fixture that assumed the unconverted size.
   - `docs/launcher.md` (usable capacity, source 3) and `docs/dev/providers.md` say offer sizes are advertised lower bounds and that capacity can grow at first heartbeat.

## Deferred findings

For `ship-review`; none blocks the outcome.

- **Silent whole-machine on an unsized supply.** A share request on an offer with no size (Colab; VRAM on Lambda and Lium, whose offers set no `vram_gb`) resolves exclusive, so ten shares with `--max 2` rent two machines and eight wait. Settled and documented; the quote line and `PlacementWait` do not name the cause or `--usable-vram-gb`. Small separate outcome.
- **Vast host RAM** is decimal GB read as GiB (`int(cpu_ram / 1000)`); the 10% RAM headroom covers the 7%. Note.
- **Owned session kept state is derived twice**: `Packet.kept` from the first packet, and a per-tick attempt scan in `Scheduler._open_sessions` (`loop.py`, "the exclusive owned packet exits on its own"). One stored fact would remove a query per idle pool session per tick. Separate outcome.
- **Wait reason matched by text**: `_plan` appends the capacity wait only when the rental wait `startswith("at its machine limit")`. Small separate outcome.
- **Exclusive floors on an unsized rental** are not rechecked when hardware reports. Speculative note.
- **`Resources` carries two readings**: floors on an exclusive request, a capacity snapshot on a stored whole-machine allocation. Works; note.
- **CI still owes** the repository-wide `uv run pytest`, `uv run mypy`, ruff and the wheel smoke (deferred by pass 4).

---

## Docs Written Before Implementation

Edited in place for the implementation passes to match. The `etude.Resources` export and inventory were verified in Pass 1.

- `docs/launcher.md`
- `docs/evaluation.md`
- `docs/getting-started.md`
- `docs/tracking.md`
- `src/etude/guide.md`
- `docs/dev/launcher.md`
- `docs/dev/providers.md`
- `docs/dev/server.md`
- `release/UNRELEASED.md`

Public-API question retired by the built review: `Resources.exclusive` stays a field. The Task brief names `exclusive=True`, the settled decisions keep it, and the stored whole-machine allocation depends on it; `Capacity` stays a separate record.
