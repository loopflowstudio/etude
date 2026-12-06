# Design Decisions (Task 7d3458)

All open design questions resolved with Jack Heart on 2026-12-05:

1. **Cost attribution:** Dominant-resource weighted split (`max(vram/cap_vram, ram/cap_ram, vcpu/cap_vcpu)`, `1.0` for exclusive).
2. **Capacity configuration & inference:** Explicit usable capacity flags (`--usable-vram-gb`, `--usable-ram-gb`, `--usable-vcpus`) on `ondemand add` / `pool add`, with automatic fallback to provider `Offer` hardware (pre-boot) and observed `MachineHardware` (post-boot) minus default headroom (`5%` VRAM, `10%` RAM).
3. **Partial `Resources(...)` defaults:** Omitted `resources=None` defaults to `exclusive=True`. For partial non-exclusive requests like `Resources(vram_gb=10)`, derive `vcpus = max(1, floor(cap.vcpus * vram_gb / cap.vram_gb))`; leave omitted `ram_gb` unconstrained (`0`).
4. **Multi-GPU (`gpu_count > 1`) in v1:** Aggregate machine vector `(vram_gb, ram_gb, vcpus)` in v1; per-GPU `CUDA_VISIBLE_DEVICES` packing deferred as optional follow-up.

No open blockers remaining.

## Concept review, 2026-12-05 (plan review, before code)

Assumptions taken headlessly and applied to `plan.md`; each is reversible before release.

- **Explicit capacity is bounded by the machine.** `--usable-*` replaces the default headroom but never exceeds a machine's raw observed hardware (`min(explicit, observed)` per dimension). Decision 2 said explicit wins outright; outright lets one supply-level number overcommit the smaller machines of a mixed pool.
- **Unknown capacity means the whole machine.** A request naming a dimension the machine cannot size yet (unconfigured Colab before boot) is stored as an exclusive allocation at weight 1. The earlier plan stored it as a share at weight 1 and let neighbours join after boot, which billed it about ten times an identical later neighbour. Alternative not taken: re-resolve open allocations when hardware first arrives, as `_record_price` does for prices.
- **One packing order.** First fit in queue order everywhere; largest-first sorting and a reservation for the queue head wait for a measured batch that needs them. A large run can wait behind small ones on a supply at its machine limit.
- **`GPU.vram_gb` is per GPU**, matching observed `MachineGPU.memory_gb`.
- **`Work.resources`** carries the stored allocation instead of four flat fields; an unreserved dimension stays `None` and exports no `ETUDE_ALLOCATED_*`.

Open, for a person (public API, fixed once released):

1. **Is `exclusive` a field or the absence of a request?** `resources=None` already means the whole machine. Without `Resources.exclusive`, `Resources` is a plain vector that could also type `Pool.capacity` and `OnDemand.capacity`, deleting `Capacity`. The cost is exclusive-with-floors (`Resources(vram_gb=40, exclusive=True)`): a benchmark could no longer demand both a large enough machine and no neighbours. The plan keeps the settled field; say so if the floors are not worth a second type.

## Implementation pass 1

- Kept the settled `exclusive` field for minimum hardware floors. A shared request needs a positive quantity on some axis; a zero-only request cannot be billed as a share and reserves nothing.
- Retrying a run on the same rental still holds one billable share, at the largest of its overlapping held weights. The old scheduler already billed one share per run, but the hourly ledger sometimes counted both attempts.
- Reused `PlacementWait` for a known oversize request. `effective_capacity` takes `Capacity | None` so quote, pool/rental placement and the Postgres fence can all use it without another supply-shaped record. Switch the supply fields with the migration and live scheduler, without introducing a second input in the meantime.

## Implementation pass 2

- The existing store boundary places one session at a time, so the fence locks one machine before its session, matching heartbeat lock order. Do not infer an already rented machine's capacity from the supply's later, possibly different offer. New sessions persist the offer they used. A legacy session without known hardware keeps the unknown-capacity exclusive rule.
- Explicit oversize returns `409 capacity_exceeded` for launch and quote. A worker that was started as exclusive on an owned host can exit by itself. A later exclusive reservation on an already-kept session still excludes neighbors, and the normal idle cleanup closes the session.
- The slot cap, CLI flags and their callers were removed in this pass because leaving them on the new placement path would strand admitted work. Thread hints and eval sizing are still the next pass.

## Sync with main

- Keep main's `ControlGrant` roles and the branch's capacity request fields. Put the unmerged resource migration after main's issuer-role migration to preserve one Alembic head without editing a merged revision.

## Implementation pass 3

- An explicit eval worker count still overrides ordinary host sizing, but not a shared run's reserved vCPUs or RAM. Keep the existing one-worker floor because sizing estimates cannot prove that a match will not fit. Treat missing or invalid allocation hints as unreserved. Strip author-supplied allocation values even on whole-machine runs or for omitted dimensions.

## Implementation pass 4

- Keep wire decoding compatible during upgrade, and document updating joined workers before sending shared jobs. A prior worker ignores `Work.resources` and keeps its previous concurrency and thread behavior.

## Concept review, decision pass 1 (built)

- Retired open question 1: `Resources.exclusive` stays a field, as the Task brief and settled decisions say. It becomes fixed public API at release.
- Pass 5 treats advertised RunPod GPU sizes and the nominal EC2 rating as decimal GB for pre-boot sizing. EC2 labels the response field MiB, so applying the decimal factor is a conservative estimate, not a claim about the API's units. A card that reports its full nominal size in GiB at boot can recover about 7% at first heartbeat. Alternative not taken: larger offer-only headroom in `effective_capacity`.

## Concept review, decision pass 2 (built)

- Advance. The provider VRAM target is met and nothing new reached the review-target bar. Public and stored shapes fixed at release, all as settled: `Resources` with `exclusive`, `Capacity`, `--usable-*`, `launcher_attempts.resources` and `cost_weight`, `Work.resources`.

## Compression pass

- Keep the public records, stored fields and CLI unchanged. Combine the internal fit check and reservation, keep lazy budget reads in queue order, and make the launcher guide the source for the worked sharing example.

## Sync with main after v0.6.0

- Keep main's unreleased notes and append only the resource-scheduling entry, leaving the v0.6.0 history in the shipped release.
- Keep wait reasons and committed spending on private pages. Keep joined-host utilization and show observed hardware for booted rentals. Put the unmerged resource revision after main's source-archive revision to keep one migration head.
