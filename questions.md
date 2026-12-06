# Open Questions — Resolved (2026-12-04)

All five design choices are locked into `plan.md`:

1. **Runtime isolation:** **1a** — Both `UvRuntime` (isolated `uv` venv subprocess) and `ContainerRuntime` (`--network=none` OCI container) behind `EntrantChannel`.
2. **Public submission intake:** **2b** — CLI + GitHub OAuth queue on Etude Server (`etude enter` → `POST /api/submissions` → `etude ladder admit`).
3. **Public lab & leaderboard hosting:** **3a** — Public Etude Server (`--public` behind Cloudflare CDN) + public JSON API for `manabot.gg`.
4. **Hugging Face Hub scope:** **4a** — Native `hf://` read transport in `etude.cache` + `etude publish checkpoint --to hf://...`.
5. **First build slice:** **5a** — Keystone first (Slice 1: `Entrant` + `PinnedArtifact`/`hf://` + `etude.eval.sandbox` `EntrantChannel`, then `managym.policy_wire` in `manabot`).

## Sync assumptions

- The tournament branch's unpublished telemetry migration follows main's
  `retention_gc` revision. Main's migration chain stays unchanged.
- `--public` exposes scientific reads only. Publication, machine grants, and
  control requests stay on the private listener, following the branch's
  keyless public-store change.
- The v0.6.0 release reset takes precedence for already-released notes. Carry
  only the tournament branch's unreleased section forward.
