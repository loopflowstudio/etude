# v0.5.3

<!-- loopflow:release-notes=narrative;gate=safe -->

Etude can now quote and launch Lium GPUs, with more time for cold starts and boot progress in the run log. On Colab, training and evaluation jobs can set a dollar cap without an hour limit and resume from a checkpoint if the VM is reclaimed. Both paths keep a finite rental deadline. [#167](https://github.com/loopflowstudio/etude/pull/167), [#171](https://github.com/loopflowstudio/etude/pull/171)

## Rent Lium GPUs and follow them through startup

Lium cold starts can outlast the old 15-minute startup reserve. Etude reserves 30 minutes by default on Lium and 15 minutes on other providers, and reports Lium’s boot phase in `etude logs --run RUN`. [#167](https://github.com/loopflowstudio/etude/pull/167)

- Etude checks matching Lium offers from cheapest to most expensive and stops at the first fit. For an offer with uncapped disk, it checks the requested size against the node’s free disk scaled by the allocation’s share. [#167](https://github.com/loopflowstudio/etude/pull/167)
- Set `OnDemand.startup_seconds` to choose both the paid startup reserve and the cutoff for a machine that has yet to start. With the field unset, an unstarted machine can use the remaining rental window. Lium bills by the second, and Etude reserves whole hours for its fallback removal timer. [#167](https://github.com/loopflowstudio/etude/pull/167)

## Run Colab jobs on a dollar cap

Set `max_usd` and omit `max_hours` on a Colab training or evaluation job. The job can use the time left on a live VM. A new automatic rental uses the storage grant window, shortened when the observed compute-unit rate and rental budget fund less time. [#171](https://github.com/loopflowstudio/etude/pull/171)

- The scheduler prices queued attempts before assignment, including after a lost assignment reply. A funded attempt ends as `over_budget` when its dollar cap binds. On a priced account with an unknown rate, status warns that Etude cannot enforce `max_usd`. At $0 per compute unit, the account balance governs availability. [#171](https://github.com/loopflowstudio/etude/pull/171)
- If the rental window ends or Colab reclaims the VM, a started job without an hour limit uses one of its `max_attempts` and can resume from its checkpoint while attempts remain. Automatic rentals retire when the queue drains. Live execution of a Colab job without an hour limit is still unverified. [#171](https://github.com/loopflowstudio/etude/pull/171)
- `etude check` flags declarations without `max_hours` as Colab-only for scheduled work and suggests getting a quote when a Colab rental is configured. Owned pools and other rental providers still require `max_hours`. [#171](https://github.com/loopflowstudio/etude/pull/171)

## Operational notes

- Replace `OnDemand.setup_seconds` with `OnDemand.startup_seconds` in declarations. On an existing launcher database, `etude database upgrade` exports the old on-demand records before removing the retired field. [#167](https://github.com/loopflowstudio/etude/pull/167)
- Launcher storage transfers and log uploads require TLS 1.3. Provider API requests use a TLS 1.2 minimum, preserving Vast.ai compatibility. [#168](https://github.com/loopflowstudio/etude/pull/168)
- Replace legacy `ssh-rsa` keys in `LIUM_SSH_PUBLIC_KEY`. Etude connects to Lium with agent forwarding disabled and records the first host key in a private per-session `known_hosts` file. RunPod bootstrap serves only an Ed25519 host key. [#167](https://github.com/loopflowstudio/etude/pull/167), [#168](https://github.com/loopflowstudio/etude/pull/168)

## Small changes

- Invalid Lium responses identify the offending field without retaining the provider’s value. Etude also retains sanitized Lium SSH errors for diagnosis. [#167](https://github.com/loopflowstudio/etude/pull/167)
- The release workflow pins each GitHub Action to a specific commit. [#168](https://github.com/loopflowstudio/etude/pull/168)