"""A `play_many` stream's requests to its parent for more matches."""

from __future__ import annotations

import asyncio
from pathlib import Path

from etude.eval.game import Grant, MatchStream
from etude.eval.records import Code, Match

PLAYER = Code(name="heuristic", source=[Path(__file__).with_name("games.py")])


def test_a_stream_at_its_share_asks_again_only_after_a_held_match_finishes() -> None:
    first = Match(players=(PLAYER,), config={"deal": 1})
    second = Match(players=(PLAYER,), config={"deal": 2})
    grants = [
        Grant(matches=(first,), drained=False),
        Grant(matches=(), drained=False),
        Grant(matches=(second,), drained=True),
    ]
    requests: list[int] = []

    async def request(count: int) -> Grant:
        requests.append(count)
        return grants.pop(0)

    async def drive() -> list[int]:
        stream: MatchStream = MatchStream(request, Match, None, None, target_matches=2)
        taken = [len(await stream.take(2))]
        # A vectorized engine asks on every step while a slot is free.
        taken += [len(await stream.take(1)) for _ in range(5)]
        stream._release(first)
        taken.append(len(await stream.take(2)))
        taken.append(len(await stream.take(1)))
        return taken

    assert asyncio.run(drive()) == [1, 0, 0, 0, 0, 0, 1, 0]
    assert requests == [2, 1, 2]
