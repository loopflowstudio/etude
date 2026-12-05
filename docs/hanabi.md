# Train and evaluate a Hanabi team

This guide is for authors trying a small cooperative PyTorch/OpenSpiel learner.

```sh
uv run --with torch --with 'open-spiel==2.0.2' etude train examples/hanabi.py --config '{"updates":20}'
# Ctrl-C once after a few episodes: the current episode completes and saves (exit 75).
uv run --with torch --with 'open-spiel==2.0.2' etude train examples/hanabi.py --resume
uv run --with torch --with 'open-spiel==2.0.2' etude eval examples/hanabi.py
uv run --with torch --with 'open-spiel==2.0.2' etude report examples/hanabi.py --open
```

Use `--experiment NAME` for a fresh variant on train and eval; `--resume --until updates=200` trains the same team further. `ETUDE_HOME=/path/to/demo` keeps these runs apart
from your other work; set it for every command. Run from this checkout's root.
PyTorch and OpenSpiel are example dependencies, supplied via `--with` rather than
installed by `etude-sdk` or its offline test environment.

[`examples/hanabi.py`](../examples/hanabi.py) uses OpenSpiel's C++ Hanabi and
PyTorch on the CPU: two players, one color, three ranks, two cards per hand.
Both seats share a linear policy. Each optimizer update follows one complete
team episode, with its loss, score and cumulative decision count logged.
The default is twenty episodes, a demonstration of the API rather than a
competitive Hanabi learner. No JAX or PufferLib is used.

`run.resume` registers the policy, Adam state and cumulative transition count.
`run.steps` checks `run.should_stop` between episodes; `run.save()` publishes a
whole save each episode. Episode randomness follows the absolute update, so
there is no game in flight or random stream to reconstruct after a saved stop.
A second Ctrl-C interrupts immediately. Resume with no `--config` uses the
stored config, including any overrides from the first command.

`arena(config: ArenaConfig) -> Benchmark` is pure. It seats the checkpoint as
both teammates, then with a random teammate. `play(match)` uses the shared
indexed `match.seed`, loads checkpoints from `player.checkpoint.path` (cached
in module state), and plays the `Code(name="random")` teammate directly.
Its rows name group `all`, the cooperative team, rather than claiming that one
seat won. Evaluation chooses the first and final checkpoint of each run and
plays only matches not yet stored. A repeated eval pass prints zero new matches.

```python
import etude

with etude.statsdb("hanabi") as db:
    print(db.sql("select avg(score), count(*) from teams").fetchall())
```

With the [Etude Server](tracking.md#etude-server) configured (`ETUDE_SERVER_URL`
and `ETUDE_SERVER_KEY`), `etude train` and `etude eval` push live curves and
the report automatically; use `etude push experiment examples/hanabi.py` to
update the report after editing `report()`.

OpenSpiel 2.0.2 provides macOS arm64 and Linux wheels on
[PyPI](https://pypi.org/project/open-spiel/2.0.2/). This example's Hanabi bindings
were imported on macOS arm64 and in a Linux container before using them here.
