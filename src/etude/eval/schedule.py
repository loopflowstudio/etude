"""Checkpoint locality for tournament ordering and parallel lanes.

`ordered` finds a sequential order for a tournament. `Router` uses the same
stack-distance cost and tracks which batches peers hold. Match keys and seeds
stand on their own schedule, regardless of where or when the matches play.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, field

from etude.call import Function
from etude.checkpoints import CheckpointId
from etude.eval.records import Match, player_checkpoints, player_entrants


def checkpoints(match: Match) -> frozenset[CheckpointId]:
    """The checkpoints a match seats; one checkpoint at two configs is one checkpoint."""
    return frozenset(_find_checkpoints(match))


def _find_checkpoints(match: Match) -> list[CheckpointId]:
    """The checkpoints seated by a match, in seat order."""
    return [checkpoint.key for player in match.players for checkpoint in player_checkpoints(player)]


def _find_entrants(match: Match) -> list[str]:
    """The external entrants seated by a match, in seat order."""
    return [entrant.key for player in match.players for entrant in player_entrants(player)]


def _find_resources(match: Match) -> list[str]:
    """Checkpoint and entrant locality keys seated by a match, in seat order."""
    return [*_find_checkpoints(match), *_find_entrants(match)]


def ordered(matches: Sequence[Match]) -> Iterator[Match]:
    """Order matches so consecutive matches are likely to reuse checkpoints.

    Each match counts as using its checkpoints once it is yielded. A caller
    cutting its own batches should cut contiguous runs of this order.
    """
    # Matches seating the same checkpoints/entrants, each group in the caller's order.
    groups: dict[frozenset[str], deque[tuple[int, Match]]] = {}
    for index, match in enumerate(matches):
        groups.setdefault(frozenset(_find_resources(match)), deque()).append((index, match))
    # Resources by when they were last used, least recent first.
    used: dict[str, None] = {}
    while groups:
        # How many resources were used since each one: its stack distance.
        since = _distances(used)

        def cost(group: frozenset[str]) -> tuple[int, ...]:
            cold, warm, distance = _affinity(group, since)
            return (len(cold), warm, distance, groups[group][0][0])

        group = min(groups, key=cost)
        waiting = groups[group]
        _, match = waiting.popleft()
        if not waiting:
            del groups[group]
        # Seat order gives recency the same tie break in every process.
        _remember(used, _find_resources(match))
        yield match


def _distances(used: dict[str, None]) -> dict[str, int]:
    return {key: len(used) - 1 - at for at, key in enumerate(used)}


def _affinity(keys: frozenset[str], since: dict[str, int]) -> tuple[frozenset[str], int, int]:
    warm = [since[key] for key in keys if key in since]
    return keys.difference(since), -len(warm), max(warm, default=0)


def _remember(used: dict[str, None], keys: Iterable[str]) -> None:
    for key in keys:
        used.pop(key, None)
        used[key] = None


@dataclass(frozen=True)
class Scheduled:
    """One scheduled match. Tournament indices are local to the group."""

    tournament: int
    match: Match


@dataclass(frozen=True)
class BucketKey:
    play: Function
    batch: bool
    environment: str
    checkpoints: frozenset[CheckpointId]
    entrants: frozenset[str] = frozenset()

    @property
    def resources(self) -> frozenset[str]:
        return frozenset((*self.checkpoints, *self.entrants))

    def __str__(self) -> str:
        items = sorted((*self.checkpoints, *self.entrants))
        seats = ", ".join(items) if items else "code only"
        return f"{self.play} ({seats})"


@dataclass
class Bucket:
    key: BucketKey
    matches: deque[Scheduled]
    checkpoint_bytes: int = 0
    shared: bool = False
    wave: int = 1
    owner: int | None = None


def bucket_matches(
    matches: Iterable[tuple[Function, bool, str, Scheduled]],
) -> tuple[Bucket, ...]:
    """Group homogeneous matches in first-seen order and measure their checkpoint/entrant footprint."""
    buckets: dict[BucketKey, Bucket] = {}
    for play, batch, environment, scheduled in matches:
        sizes: dict[CheckpointId, int] = {}
        entrant_sizes: dict[str, int] = {}
        for player in scheduled.match.players:
            for ref in player_checkpoints(player):
                sizes[ref.key] = max(sizes.get(ref.key, 0), ref.artifact.size_bytes or 0)
            for entrant in player_entrants(player):
                footprint = sum(artifact.bytes for artifact in entrant.artifacts)
                entrant_sizes[entrant.key] = max(entrant_sizes.get(entrant.key, 0), footprint)
        key = BucketKey(play, batch, environment, frozenset(sizes), frozenset(entrant_sizes))
        if key not in buckets:
            buckets[key] = Bucket(key, deque())
        bucket = buckets[key]
        bucket.matches.append(scheduled)
        bucket.checkpoint_bytes = max(
            bucket.checkpoint_bytes, sum(sizes.values()) + sum(entrant_sizes.values())
        )
    return tuple(buckets.values())


@dataclass(frozen=True)
class Batch:
    key: BucketKey
    matches: tuple[Scheduled, ...]


@dataclass
class _Seat:
    used: dict[str, None] = field(default_factory=dict)
    last: BucketKey | None = None
    active: Batch | None = None


_WAVE = 64


class Router:
    """Plan a lane once, then route eligible buckets by checkpoint locality.

    Owned buckets stay with their first taker until it exits. The router keeps
    each active batch until completion. The pool tracks its outstanding replies.
    """

    def __init__(self, buckets: Sequence[Bucket], workers: int) -> None:
        self._buckets = {bucket.key: bucket for bucket in buckets}
        self._seats = [_Seat() for _ in range(workers)]
        fair = self._share(self.pending, workers)
        for bucket in buckets:
            count = len(bucket.matches)
            bucket.shared = (
                not bucket.key.resources or len(buckets) < workers or count > fair + _WAVE
            )
            if bucket.key.batch:
                share = count
                if bucket.shared:
                    share = self._share(count, workers) if len(buckets) < workers else fair
                bucket.wave = min(share, _WAVE)

    @staticmethod
    def _share(total: int, workers: int) -> int:
        return (total + workers - 1) // workers

    @property
    def pending(self) -> int:
        return sum(len(bucket.matches) for bucket in self._buckets.values())

    @property
    def buckets(self) -> int:
        return len(self._buckets)

    @property
    def tournaments(self) -> list[int]:
        return sorted(
            {item.tournament for bucket in self._buckets.values() for item in bucket.matches}
        )

    def active(self, worker: int) -> Batch | None:
        return self._seats[worker].active

    def take(self, worker: int) -> Batch | None:
        seat = self._seats[worker]
        if seat.active is not None:
            return None
        since = _distances(seat.used)
        peers = [peer for index, peer in enumerate(self._seats) if index != worker]
        peer_active = {peer.active.key for peer in peers if peer.active is not None}
        peer_last = {peer.last for peer in peers if peer.last is not None}
        peer_held = {resource for key in peer_active | peer_last for resource in key.resources}

        def cost(bucket: Bucket) -> tuple[int, bool, int, int, int]:
            cold, warm, distance = _affinity(bucket.key.resources, since)
            return (len(cold), bucket.key in peer_active, len(cold & peer_held), warm, distance)

        # Dict order breaks ties by the first match that formed the bucket.
        eligible = (
            bucket
            for bucket in self._buckets.values()
            if bucket.shared or bucket.owner in (None, worker)
        )
        bucket = min(eligible, key=cost, default=None)
        if bucket is None:
            return None
        if not bucket.shared:
            bucket.owner = worker
        assigned: list[Scheduled] = []
        deferred: deque[Scheduled] = deque()
        seen: set[str] = set()
        while bucket.matches and len(assigned) < bucket.wave:
            item = bucket.matches.popleft()
            key = item.match.key
            if key in seen:
                deferred.append(item)
            else:
                seen.add(key)
                assigned.append(item)
        bucket.matches.extendleft(reversed(deferred))
        if not bucket.matches:
            del self._buckets[bucket.key]
        seat.active = Batch(bucket.key, tuple(assigned))
        return seat.active

    def finish(self, worker: int, *, startup_failed: bool = False) -> None:
        seat = self._seats[worker]
        batch, seat.active = seat.active, None
        assert batch is not None
        if not startup_failed:
            # The last match touches every checkpoint/entrant in the homogeneous batch.
            _remember(seat.used, _find_resources(batch.matches[-1].match))
            seat.last = batch.key

    def release(self, worker: int) -> None:
        self._seats[worker] = _Seat()
        for bucket in self._buckets.values():
            if bucket.owner == worker:
                bucket.owner = None

    def abort(self, tournament: int) -> None:
        for key, bucket in list(self._buckets.items()):
            bucket.matches = deque(item for item in bucket.matches if item.tournament != tournament)
            if not bucket.matches:
                del self._buckets[key]

    def drop(self, play: Function) -> Iterator[Scheduled]:
        for key in tuple(self._buckets):
            if key.play == play:
                yield from self._buckets.pop(key).matches

    def drain(self) -> Iterator[Scheduled]:
        for key in tuple(self._buckets):
            yield from self._buckets.pop(key).matches
