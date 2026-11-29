"""Declared sampling choices and the game-side objects that choose actions."""

from collections.abc import Mapping, Sequence
from hashlib import sha256
from math import exp
from pathlib import Path
from random import Random
from typing import cast

from pydantic import Field

import etude
from etude.eval.records import Seat
from etude.records import ArtifactRef


class Sampled(etude.Record):
    """The declared player: these fields, including temperature, define its identity."""

    over: Seat
    temperature: float = Field(default=1.0, gt=0, allow_inf_nan=False)


class Sampler:
    """The built object: play calls choose, and owns its random stream."""

    def __init__(self, forward: etude.Forward, temperature: float | None) -> None:
        self.forward = forward
        self.temperature = temperature

    async def choose(self, observation: object, random: Random) -> int:
        # This game owns the logits shape returned by its loading module.
        logits = cast(list[float], await self.forward.one(observation))
        if self.temperature is None:
            return max(range(len(logits)), key=logits.__getitem__)
        weights = [exp((value - max(logits)) / self.temperature) for value in logits]
        return random.choices(range(len(logits)), weights=weights)[0]


def build(player: object, leaves: Mapping[str, etude.Forward]) -> Sampler:
    if isinstance(player, Sampled) and isinstance(player.over, etude.CheckpointPlayer):
        return Sampler(leaves[player.over.checkpoint.key], player.temperature)
    raise TypeError(f"unknown player {type(player).__name__}")


async def play(match: etude.Match, agents: Sequence[etude.Forward | Sampler]) -> etude.Tables:
    random = Random(match.seed)
    players = [agent if isinstance(agent, Sampler) else Sampler(agent, None) for agent in agents]
    # A two-action bandit: action 1 earns a reward, action 0 does not.
    return {
        "scores": [
            {"seat": seat, "score": await player.choose(None, random)}
            for seat, player in enumerate(players)
        ]
    }


def checkpoint(name: str) -> etude.CheckpointPlayer:
    path = Path(__file__).with_name("agent.txt").resolve()
    data = path.read_bytes()
    return etude.checkpoint_player(
        etude.CheckpointRef(
            address=name,
            artifact=ArtifactRef(
                uri=path.as_uri(), sha256=sha256(data).hexdigest(), size_bytes=len(data)
            ),
        )
    )
