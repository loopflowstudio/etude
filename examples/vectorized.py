"""Play variable-length matches with a pre-collated forward per step.

ETUDE_TRACK_DIR=/tmp/vectorized uv run etude eval examples/vectorized.py
"""

from agent_game import checkpoint
from vector_game import play_many
from vector_models import load

import etude


def eval_jobs(state: etude.ExperimentState) -> etude.EvalJob:
    model = checkpoint("small")
    return etude.EvalJob(
        tournament=etude.Benchmark(
            name="vector",
            environment=etude.environment("vectorized"),
            seatings=(etude.Seating(name="self play", players=(model, model), games=8),),
        ),
        play_many=play_many,
        agents=etude.Agents(load=load, devices=("cpu",), max_batch=4),
        max_hours=0.1,
    )
