# Etude

Etude is for people building training and multi-agent evaluations: run your
Python on local, SSH or rented machines, keep results in your own storage,
and resume unfinished work. You own the learning algorithm and game rules.

Use these commands in your uv project with a declared experiment, such as the
prototype in the getting-started guide. Renting also needs provider and bucket
credentials.

```sh
uv add 'etude-sdk[eval]'                              # Python 3.12, in your project
uv run etude check experiment.py                      # validate declarations offline
uv run etude run experiment.py --open                 # train, eval and report locally
uv add 'etude-sdk[eval,s3]'                            # S3 or R2 delivery for --gpu
export ETUDE_STORAGE=s3://YOUR_BUCKET/etude/demo       # delivery bucket for --gpu
uv run etude limit set experiment --max-usd 2         # set the experiment spending ceiling
uv run etude run experiment.py --gpu L4               # same file on a rented GPU
uv run etude view experiment.py --source "$ETUDE_STORAGE"
```

An experiment evaluates with synchronous `play(match)` or
`play_batch(matches, emit)`.

For a local recipe you can run with `etude run recipe.py`, define only `train(config)`:

```python
from pydantic import BaseModel
from etude.train.tracking import track


class Config(BaseModel):
    updates: int = 3


def train(config: Config) -> None:
    with track(config=config) as run:
        for update in run.steps("updates", to=config.updates):
            run.log({"example": update})
```

Replace the logged example with your learning step. Etude supplies identity,
checkpoints, deterministic match seeds and storage; your code supplies models
and games.

Leave the view running in one terminal. In another, `etude run` (or `etude train`)
prints a link to the run's curves, config and checkpoints.

Start with [a complete runnable experiment](docs/getting-started.md). Continue
with [training](docs/training.md), [evaluation](docs/evaluation.md),
[tracking, live view and reports](docs/tracking.md), [renting machines](docs/launcher.md),
and [limits](docs/limits.md). [Hanabi](docs/hanabi.md) is a cooperative PyTorch
example. Import supported names from their defining modules; each module's
`__all__` lists its public surface. Run `uv run etude guide` for an offline
summary of conventions, a minimal experiment file and the command list.

For Etude development, read [the architecture](docs/dev/launcher.md#layout-and-dependency-rules),
[server architecture](docs/dev/server.md), [testing](TESTING.md) and
[conventions](AGENTS.md). Licensed under [MIT](LICENSE).
