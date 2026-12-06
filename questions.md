# Design Decisions (Task 7d3458)

All open design questions resolved with Jack Heart on 2026-12-05:

1. **Cost attribution:** Dominant-resource weighted split (`max(vram/cap_vram, ram/cap_ram, vcpu/cap_vcpu)`, `1.0` for exclusive).
2. **Capacity configuration & inference:** Explicit usable capacity flags (`--usable-vram-gb`, `--usable-ram-gb`, `--usable-vcpus`) on `ondemand add` / `pool add`, with automatic fallback to provider `Offer` hardware (pre-boot) and observed `MachineHardware` (post-boot) minus default headroom (`5%` VRAM, `10%` RAM).
3. **Partial `Resources(...)` defaults:** Omitted `resources=None` defaults to `exclusive=True`. For partial non-exclusive requests like `Resources(vram_gb=10)`, derive `vcpus = max(1, floor(cap.vcpus * vram_gb / cap.vram_gb))`; leave omitted `ram_gb` unconstrained (`0`).
4. **Multi-GPU (`gpu_count > 1`) in v1:** Aggregate machine vector `(vram_gb, ram_gb, vcpus)` in v1; per-GPU `CUDA_VISIBLE_DEVICES` packing deferred as optional follow-up.

No open blockers remaining.
