# Etude

Etude is for people building training and multi-agent evaluations: run your
Python on local, SSH or rented machines, keep results in your own storage,
and resume unfinished work. You own the learning algorithm and game rules.

```sh
uv add 'etude-sdk[eval]'                 # Python 3.12, in your project
uv run etude check experiment.py         # validate declarations offline
uv run etude train experiment.py         # your train(config), locally
uv run etude eval experiment.py          # your play(match) or play_batch(matches, emit), locally
uv run etude report experiment.py --open
```

The smallest training file (`experiment.py`) is:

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
supplies models and games. When you want to own `main()` for a curriculum,
a self-play loop or a notebook, use `etude.Experiment` and `Arena` from Python.

Run `uv run etude view experiment.py` for a live view. In another terminal,
`etude train` prints a link to the run's curves, config and checkpoints.

Start with [a complete runnable experiment](docs/getting-started.md). Continue
with [training](docs/training.md), [evaluation](docs/evaluation.md),
[tracking, live view and reports](docs/tracking.md), [renting machines](docs/launcher.md),
and [limits](docs/limits.md). [Hanabi](docs/hanabi.md) is a cooperative PyTorch
example. Use `import etude` for common author names; import report panels,
relative seats, storage and launcher helpers from their defining modules
(`__all__`). Run `uv run etude guide` for an offline summary of conventions, a
minimal experiment file and the command list.

For Etude development, read [the architecture](docs/dev/launcher.md#layout-and-dependency-rules),
[testing](TESTING.md) and [conventions](AGENTS.md). Licensed under [MIT](LICENSE).
