"""Two tournaments comparing greedy and sampled players over one checkpoint.

uv run etude eval examples/agents.py --source /tmp/agents
"""

from agent_game import Sampled, build, checkpoint, play
from agent_models import load

import etude


def eval_jobs(state: etude.ExperimentState) -> list[etude.EvalJob]:
    agents = etude.Agents(load=load, build=build)
    small = checkpoint("small")
    return [
        etude.EvalJob(
            tournament=etude.RoundRobin(
                name=name, environment=etude.environment("agents"), config={"lane": name}, games=1
            ),
            enter=(
                small,
                etude.compose(Sampled(over=small)),
                etude.compose(Sampled(over=small, temperature=0.5)),
            ),
            play=play,
            agents=agents,
            max_hours=0.1,
        )
        for name in ("ladder", "gauntlet")
    ]
