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

End-to-end scenario verified headlessly against real Postgres + `Scheduler` + `Pages` + `attempts.py` + `eval/pool.py` + CLI:
1. Configure `etude ondemand add colab-g4 --provider colab --gpu G4 --usable-vram-gb 90 --usable-ram-gb 140 --usable-vcpus 24 --max 2`.
2. Quote and launch a mixed batch:
   - `2x TrainingJob(..., resources=Resources(vram_gb=20, ram_gb=24, vcpus=6))`
   - `4x TrainingJob(..., resources=Resources(vram_gb=10))` (`vcpus -> floor(24 * 10/90) = 2`)
   - `4x EvalJob(..., resources=Resources(vram_gb=2, ram_gb=4, vcpus=1))`
   All 10 runs (`88 GiB <= 90 GiB`, `24 vCPUs <= 24`) pack onto **1** rental (`max_machines=2` rents only 1), with ~10:1 dominant-resource billing split between 20 GiB and 2 GiB co-tenants and 100% USD conservation.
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
  - Validator `_nonempty`: raises `ValueError` if `not exclusive` and all three dimensions are `None`.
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

### 3. Pure Resource Arithmetic (`src/etude/launch/scheduler/resources.py` — single owner)
Imported by `placement.py`, `loop.py`, and `server/control.py` (all public symbols, respecting `test_layout.py`: no imports of `executor`, `worker`, `provisioner`, `loop`, `client`, `cli`, `storage`, `train`):
- Constants: `DEFAULT_VRAM_RESERVE = 0.05`, `DEFAULT_RAM_RESERVE = 0.10`, `_EPS = 1e-6`.
- `capacity_from_observed(hw: MachineHardware) -> Capacity`:
  - `vram_gb`: `0.0` when `hw.accelerator == "cpu"`; `round(sum(g.count * g.memory_gb) * 0.95, 3)` when `hw.gpus` have known `memory_gb`; `None` for Apple Silicon `metal` unified memory where `gpu.memory_gb is None`.
  - `ram_gb`: `round(hw.memory_gb * 0.90, 3)` when `hw.memory_gb` is set.
  - `vcpus`: `hw.cpus`.
- `capacity_from_offer(hw: Hardware | None) -> Capacity`:
  - `GPU`: `vram_gb = round(hw.vram_gb * 0.95, 3)` if set, `ram_gb = round(hw.min_memory_gb * 0.90, 3)` if set, `vcpus = hw.min_vcpus`.
  - `CPU`: `vram_gb = 0.0`, `ram_gb = None`, `vcpus = hw.vcpus`.
- `effective_capacity(supply: Supply, *, observed: MachineHardware | None = None, offer: Hardware | None = None) -> Capacity`:
  - Per dimension: `min(supply.capacity, observed raw)` when both are known; else `supply.capacity` -> `capacity_from_observed(observed)` -> `capacity_from_offer(offer)` -> `None`.
- `resolve_allocation(request: Resources | None, cap: Capacity, *, supply_name: str = "") -> ResolvedAllocation | FitRefusal`:
  - `request is None`: `exclusive=True`, `weight=Decimal(1)`, `allocated = Resources(vram_gb=cap.vram_gb, ram_gb=cap.ram_gb, vcpus=cap.vcpus, exclusive=True)`.
  - `request.exclusive`: verify optional floor dimensions against known dimensions of `cap` (`req > cap + _EPS` -> `FitRefusal(blocked=True, message=...)`), else return `exclusive=True`, `weight=Decimal(1)`, `allocated = Resources(vram_gb=cap.vram_gb, ram_gb=cap.ram_gb, vcpus=cap.vcpus, exclusive=True)`.
  - Non-exclusive:
    - Any explicitly requested dimension (`> 0`) exceeding a known `cap.<dim> + _EPS` -> `FitRefusal(blocked=True, message=f"job requests {req} {unit}, but {label} has {cap} usable {unit}")`.
    - Any explicitly requested dimension (`> 0`) where `cap.<dim> is None` -> the run is allocated the whole machine, exactly as an exclusive request (`exclusive=True`, `weight=Decimal(1)`, stored that way). There is no third "shared but alone" state: an allocation is a share with a weight below one or the whole machine at weight one, so a stored weight is always true of what the run holds.
    - Proportional `vcpus` when `request.vcpus is None`: if `request.vram_gb` (`> 0`) and `cap.vram_gb` and `cap.vcpus`: `max(1, math.floor(cap.vcpus * (request.vram_gb / cap.vram_gb) + _EPS))`; else if `request.ram_gb` (`> 0`) and `cap.ram_gb` and `cap.vcpus`: `max(1, math.floor(cap.vcpus * (request.ram_gb / cap.ram_gb) + _EPS))`; else `1` if `cap.vcpus` else `None`.
    - Omitted `ram_gb` / `vram_gb` stay `None` (nothing reserved); `UsageVector` reads `None` as `0`.
    - Dominant-resource weight: `max(Decimal(str(req)) / Decimal(str(cap)) for each dim with req > 0 and cap > 0)`, quantized to 6 decimal places (floor `Decimal("0.000001")`), defaulting to `Decimal(1)` when no positive ratio is known.
- `UsageVector` (frozen dataclass): `(used_vram_gb, used_ram_gb, used_vcpus, has_exclusive, open_count)` with:
  - `from_attempts(attempts: Iterable[Resources | None]) -> UsageVector`
  - `can_fit(resolved: ResolvedAllocation, cap: Capacity) -> bool` (handles `has_exclusive`, `resolved.exclusive` requiring `open_count == 0`, and `used + req <= cap + _EPS` on every known dimension).
  - `can_fit_stored(resources: Resources | None, cap: Capacity) -> bool` (used by Postgres `_place()` fence against already-resolved `attempt.resources`).
  - `dominant_utilization(cap: Capacity) -> float` (for tightest-fit live consolidation).

### 4. Weighted Cost Attribution (`src/etude/launch/scheduler/costs.py`, `src/etude/server/billing.py`, `src/etude/launch/scheduler/loop.py`)
- `Place.weight: Decimal = Decimal(1)` (`Place.from_attempt` reads `attempt.cost_weight`).
- `occupied_intervals(places)` yields `(start, end, weights: dict[str, Decimal])` (exact `Decimal` add/subtract by `place.weight`, deleting keys at `Decimal(0)`).
- `run_share` and `group_shares`: `total = sum(weights.values(), Decimal(0))`, share = `cost * weights[run] / total`. `group_shares` accepts `weights: Mapping[str, Decimal] | None = None` (default `Decimal(1)`).
- `shared_limits`: accepts `weights: Mapping[str, Decimal] | None = None`. Orders dollar-only runs by `dollars[run] / weight[run]` (exact water-filling because cumulative cost per unit weight is identical across surviving peers). **Probe finding:** `exceeds_cap` MUST check `any(shares[run] > dollars[run] for run in same_cap)` (comparing each run against its own dollar budget, NOT against the grouped ratio key!).
- `billing_hours` in `src/etude/server/billing.py`: swap `Counter` int counts for `dict[str, Decimal]` weights (exact 100% cost conservation).
- `Scheduler._record_price` in `loop.py`: **Probe finding:** for initially unquoted rentals (Colab), reprice pending attempts using `price * attempt.cost_weight / total_weight` instead of `price / len(pending)`.

### 5. Bin-Packing Scheduler & Postgres Control Plane (`placement.py`, `loop.py`, `control.py`, `store.py`, `migrations/`)
- **Alembic migration `src/etude/server/migrations/versions/resource_vector_scheduling.py`** (`down_revision = "ephemeral_rental_join"`):
  - `ALTER TABLE pools ADD COLUMN capacity jsonb, ALTER COLUMN slots SET DEFAULT 1;` (expand-before-contract: old writers still pass `slots`, new writers omit `slots`).
  - `UPDATE ondemands SET body = body - 'slots' WHERE body ? 'slots';`
  - `ALTER TABLE launcher_attempts ADD COLUMN resources jsonb, ADD COLUMN cost_weight numeric NOT NULL DEFAULT 1 CHECK (cost_weight > 0);`
- **Persist `sessions.hardware` in `plan()`:** **Probe finding:** `PostgresLauncherStore.plan()` currently omits `sessions.hardware`. Passing `hardware=placement.hardware` in `_make_rental` and inserting it in `plan()` ensures the atomic Postgres `_place()` fence immediately knows offer-derived capacity even on supplies without explicit `--usable-*` flags.
- **Atomic Postgres capacity fence (`PostgresLauncherStore._place`):**
  - Lock each target machine (`SELECT ... FROM machines WHERE name=%s FOR UPDATE`) in sorted machine-name order (deadlock-free).
  - Load supply (`Pool` or `OnDemand`), `NULLIF(m.hardware, '{}'::jsonb)`, open session's `hardware`, and fallback `ondemands.offer` hardware to compute `effective_capacity`.
  - Load open attempts' `resources` (`WHERE machine=%s AND outcome IS NULL`), verify each incoming `attempt` via `usage.can_fit_stored(attempt.resources, cap)`, advance `usage`, else raise `Stale(f"machine {attempt.machine!r} has insufficient capacity")`.
  - Insert `resources` and `cost_weight` into `launcher_attempts`.
- **Admission & Quote oversize refusal (`control._prepare_order` + `placement.py`):**
  - In `_prepare_order`, if a run exceeds the explicit `supply.capacity` of every supply in `target`, fail fast with `LauncherError` (`409` on quote / refusal on launch).
  - In `funded_group` / `rental_wave` / `_capacity`, check against full `effective_capacity` (explicit + observed + offer); permanent oversize returns `PlacementWait(message=..., blocked=True)` so no unusable VM is ever rented.
- **Bin-packing & consolidation (`placement.py`, `loop.py`):**
  - `funded_group` replaces `free: int` with `capacity: Capacity, used: UsageVector, *, supply_name: str = ""`.
    - One ordering everywhere: queue order, skipping a run that does not fit (first fit), on new rentals and live sessions alike. Skipping lets small runs backfill, and it also means a large run can keep waiting behind a stream of small ones on a supply at its machine limit; `docs/launcher.md` says so and its `Waiting ·` line names the occupied resources. Largest-first sorting and a reservation for the queue head are deferred until a measured batch shows first fit renting an extra machine or starving a run.
    - When dropping an underfunded run (`unfunded` -> min `dollars[k] / weights[k]`; over-budget -> max `shares[k] - budget.usd`), releases its vector from `usage` and continues considering remaining candidates that fit the freed capacity.
    - `PlannedRun` carries `resources: Resources` (resolved snapshot) and `cost_weight: Decimal`.
  - `rental_wave`: packs each new VM with `used=UsageVector.empty()`. Extension math for leftover waiting runs uses dominant resource load: `requested = ceil(sum(w_placed) + sum(w_pending))`, `weighted_work = sum(float(w) * seconds)`, `seconds = min(longest, startup_reserve + weighted_work / machines)` (reduces identically to legacy `slots` math when weights are uniform `1/S`).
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

1. **Core resource & weighted cost math** (`spec.py`, `jobs.py`, `launch/records.py`, `launch/scheduler/resources.py`, `launch/scheduler/costs.py`, `server/billing.py`):
   Add `Resources`, `Capacity`, `GPU.vram_gb`, `Machine.observed_hardware`, `RunAttempt.resources`/`cost_weight`, `resources.py` (capacity resolution, proportional vCPU defaults, dominant-resource weights, `UsageVector`, float tolerance), weighted `occupied_intervals` / `run_share` / `group_shares` / `shared_limits` / `billing_hours`, and `job_id` / `_group_key` updates. Prove with pure unit tests (mixed-size weights, exact 100% cost conservation, `1/N` equivalence, partial defaults, exclusive floors, `shared_limits` equal-ratio/different-budget edge case, `job_id` invariance, `EvalGroup` separation).
2. **Postgres migration, atomic fence, bin-packing scheduler & provider VRAM** (`migrations/versions/resource_vector_scheduling.py`, `launch/store.py`, `server/control.py`, `launch/scheduler/placement.py`, `launch/scheduler/loop.py`, `providers/{runpod,vast,ec2}/api.py`, `tests/launch/fake.py`, `tests/launch/test_packing.py`):
   Land the Alembic revision (`down_revision = "ephemeral_rental_join"`), `NULLIF` observed hardware projection, `sessions.hardware` persistence in `plan()`, row-locked capacity fence in `_place()`, explicit-capacity oversize checks in `_prepare_order()`, first-fit packing with tightest-fit live consolidation in `funded_group` / `rental_wave` / `_open_sessions`, weighted `_record_price`, owned `kept`/`finish` semantics, and RunPod/Vast/EC2 VRAM extraction. Prove with Postgres concurrency race test (`Stale`), mixed-size 10-run 1-VM packing + consolidation test, oversize refusal test, ephemeral-heartbeat test (pre-boot run stored exclusive, later placements co-pack), mixed-pool test (explicit capacity never exceeds a machine's observed hardware), Colab weighted repricing test, and `tests/launch/test_slots.py` renamed `tests/launch/test_packing.py`.
3. **Worker concurrency, thread hints & eval pool clamping** (`launch/schemas.py`, `launch/worker/attempts.py`, `eval/pool.py`):
   Delete `Packet.slots`, add `Work.resources`, replace `ThreadPoolExecutor(packet.slots)` with joined per-attempt threads preserving clean shutdown cleanup, inject `OMP_NUM_THREADS` / `ETUDE_ALLOCATED_*` in `_lay_out`, and clamp `eval/pool.py` lanes to allocated vCPUs and RAM. Prove with worker thread-hint & override tests, clean shutdown test, and eval lane-capping tests.
4. **CLI, Web Status & Machines UI, public surface & docs** (`launch/cli.py`, `launch/listing.py`, `launch/rental.py`, `server/keys.py`, `server/pages.py`, `server/machines.py`, `__init__.py`, `tests/test_public.py`, `docs/`, `src/etude/guide.md`, `release/UNRELEASED.md`, remaining tests):
   Replace `--slots` with `--usable-vram-gb`/`--usable-ram-gb`/`--usable-vcpus`, update `listing.py` output, render `placement_wait` on `Pages.experiment_status` (verified by a Status tab acceptance test for blocked capacity + admitted spending limits), show observed rental hardware on `/machines`, pin `Resources` & `Capacity` in `tests/test_public.py`, verify docs match final CLI output, and pass the full verification suite (`pytest`, `mypy`, `ruff check`, `ruff format --check`, `check_migrations.py`).

---

## Docs Written Before Implementation

Edited in place (ready for implementation passes to match; note `tests/test_public.py` will pass once `etude.Resources` is exported in Pass 4):

- `docs/launcher.md`
- `docs/evaluation.md`
- `docs/getting-started.md`
- `docs/tracking.md`
- `src/etude/guide.md`
- `docs/dev/launcher.md`
- `docs/dev/providers.md`
- `docs/dev/server.md`
- `release/UNRELEASED.md`

Open public-API question (carried from `.lf/scratch/questions.md`):
- **Is `Resources.exclusive` a field or the absence of a request?** Keeping `exclusive: bool = False` supports exclusive-with-floors (`Resources(vram_gb=40, exclusive=True)`) alongside a separate `Capacity` record; dropping it would let `Resources` type `Pool.capacity` and `OnDemand.capacity` directly and delete `Capacity`. Docs follow the settled plan (`exclusive` field + `Capacity`).
