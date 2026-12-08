# Etude

Etude is for people building training and multi-agent evaluations: run your
Python locally, on machines you own behind NAT, or on rented GPUs, keep results
in your own storage, and resume unfinished work. You own the learning algorithm
and game rules.

Use these commands in your uv project with a declared experiment, such as the
prototype in the getting-started guide. Local commands need no server or
database. For owned pools and rented GPUs, point `ETUDE_SERVER_URL` and
`ETUDE_SERVER_KEY` at a local or team Etude Server.

```sh
uv add etude-sdk                                       # Python 3.12, in your project
uv run etude check experiment.py                       # validate declarations offline
uv run etude run experiment.py                         # train and evaluate locally
uv run etude report experiment.py --open               # export and open one HTML report
uv run etude limit set experiment --max-usd 2          # set the experiment spending ceiling
uv run etude run experiment.py --gpu L4                # same file on a rented GPU via Etude Server
```

Use `etude launch experiment.py --rent NAME` to queue work on a configured
on-demand without waiting for capacity. Use `etude wait` to wait for submitted
runs.

An experiment evaluates with synchronous `play(match)` or
`play_batch(matches, emit)`.

For a local recipe you can run with `etude run recipe.py`, define only `train(config)`:

```python
from pydantic import BaseModel

import etude


class Config(BaseModel):
    updates: int = 3


def train(config: Config) -> None:
    with etude.track(config=config) as run:
        for update in run.steps("updates", to=config.updates):
            run.log({"example": update})
```

Replace the logged example with your learning step. Add `eval_jobs(state)`
to play matches with `uv run etude eval experiment.py`. Etude supplies run
identity, checkpoints, deterministic match seeds and storage. Your code
supplies models and games. When a script owns its evaluation loop, open
`evaluating(...)` from `etude.eval.tournament`; see
[Owning the loop](docs/evaluation.md#owning-the-loop).

Etude has two installable roles. The base `etude-sdk` install runs local
experiments, executes jobs as **workers** on joined owned machines or rented
compute, and acts as a stateless HTTP CLI against Etude Server (S3 and R2 bucket
reads and syncs are in base too). The **server** (`etude-sdk[server]` and
Postgres, local or external) runs as two processes: `etude server run` serves
the browser UI, evidence ingest and API (no cloud provider keys; optional
object-only bucket env keys for presigned direct source uploads), and
`etude server provisioner` runs the scheduler that dispatches work to joined
owned machines and rented GPUs (including Google Colab).

For a local server, run `uv run --extra server etude server up` (add `--join` to
also enroll this host in a `local` pool) and export the printed
`ETUDE_SERVER_URL` and `ETUDE_SERVER_KEY`. For a shared deployment with isolated
credentials, run `etude server upgrade`, `etude server run` and
`etude server provisioner` separately. Each run prints a `server:` link to its
curves, config, checkpoints and report.

Start with [a complete runnable experiment](docs/getting-started.md). Continue
with [training](docs/training.md), [evaluation](docs/evaluation.md),
[tracking, server and reports](docs/tracking.md), [renting machines](docs/launcher.md),
and [limits](docs/limits.md). [Hanabi](docs/hanabi.md) is a cooperative PyTorch
example. Use `import etude` for common author names; import report panels,
relative seats, storage and launcher helpers from their defining modules
(`__all__`). Run `uv run etude guide` for an offline summary of conventions, a
minimal experiment file and the command list.

For Etude development, read [the architecture](docs/dev/launcher.md#layout-and-dependency-rules),
[server architecture](docs/dev/server.md), [testing](TESTING.md) and
[conventions](AGENTS.md). Licensed under [MIT](LICENSE).
