"""Contract, counting and equivalence tests for `ForwardBus` transports."""

from __future__ import annotations

import asyncio
import errno
import fcntl
import gc
import json
import mmap
import os
import socket
import subprocess
import sys
import threading
import weakref
from array import array as fd_array
from collections.abc import AsyncIterator, Buffer, Callable, Iterable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from multiprocessing import Pipe
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal, cast

import numpy as np
import pytest

from etude.checkpoints import CheckpointRef
from etude.controller.declarations import asked
from etude.controller.experiment import read_experiment
from etude.errors import EtudeError, RetryRequested
from etude.eval.agent_process import _run_agents, running_agents
from etude.eval.agents import Forward, ForwardError, ModelForward
from etude.eval.batching import Batch, _Batches, _BatchReport
from etude.eval.bus import (
    BusReport,
    Flight,
    ForwardBus,
    ForwardCall,
    ForwardOutcome,
    arrays,
    normalize_inputs,
)
from etude.eval.composition import build_agents
from etude.eval.game import GameReport, MatchStream, _Forwarder
from etude.eval.local_bus import LocalForwardBus
from etude.eval.match import environment
from etude.eval.query import statsdb
from etude.eval.records import Match, compose
from etude.eval.resources import TournamentQueue, place, resources
from etude.eval.result import Tables
from etude.eval.shm_bus import (
    _REPLY,
    _REPLY_INFO,
    _SEGMENT,
    ShmForwardBus,
    _Channel,
    _Frame,
    _frame,
    _open_segment,
    _Payload,
    _Peer,
    _ReceivedCall,
    _stage,
)
from etude.eval.tournament import evaluating
from etude.jobs import Agents, EvalGroup, ExperimentState, evaluation_group, hold_group
from tests.eval import mirror as mirror_panel
from tests.eval.arithmetic import checkpoint
from tests.eval.playing import wait_for_games
from tests.test_eval_groups import group, job, wire_failures

type _Transport = Literal["direct", "shared"]


@pytest.fixture(params=("direct", "shared"))
def transport(request: pytest.FixtureRequest) -> _Transport:
    return cast(_Transport, request.param)


@asynccontextmanager
async def _open_bus(
    transport: _Transport,
    load: Callable[[CheckpointRef], object],
    *,
    max_batch: int = 32,
    memory: int = 1024 * 1024,
    artifacts: Path | None = None,
) -> AsyncIterator[ForwardBus]:
    if transport == "direct":
        bus: ForwardBus = LocalForwardBus(
            load, max_batch=max_batch, memory=memory, artifacts=artifacts
        )
        try:
            yield bus
        finally:
            await bus.close()
        return

    # Short temp dir under /tmp so AF_UNIX path length stays well under macOS limits.
    with TemporaryDirectory(dir="/tmp", prefix="etude-bus-") as scratch:
        address = scratch + "/agents.sock"
        parent, child = Pipe()
        with parent, child:
            server = threading.Thread(
                target=_run_agents,
                args=(address, load, None, max_batch, memory, child, scratch),
            )
            server.start()
            try:
                assert parent.poll(5), "socket listener did not start"
                parent.recv()
                bus = await ShmForwardBus.connect(address)
                try:
                    yield bus
                finally:
                    await bus.close()
            finally:
                parent.send(None)
                server.join(5)
                assert not server.is_alive(), "socket listener did not stop"


class _LazyBuffer:
    """Buffer-protocol exporter recording the threads that read and release its view."""

    def __init__(self, data: np.ndarray) -> None:
        self._data = data
        self.read_threads: list[int] = []
        self.release_threads: list[int] = []

    def __buffer__(self, flags: int) -> memoryview:
        self.read_threads.append(threading.get_ident())
        return memoryview(self._data)

    def __release_buffer__(self, view: memoryview) -> None:
        self.release_threads.append(threading.get_ident())


class _CpuDlpack:
    """CPU DLPack exporter without the buffer protocol."""

    def __init__(self, data: np.ndarray) -> None:
        self._data = data

    def __dlpack__(self, stream: int | None = None) -> object:
        return self._data.__dlpack__(stream=stream)

    def __dlpack_device__(self) -> tuple[int, int]:
        return self._data.__dlpack_device__()


class _NonCpuDlpack:
    """Simulated GPU/MPS DLPack tensor whose CPU export fails."""

    def __dlpack__(self, stream: int | None = None) -> object:
        raise BufferError("Unsupported device in DLTensor")

    def __dlpack_device__(self) -> tuple[int, int]:
        return (2, 0)


class _CudaArrayOnly:
    """Simulated CUDA array exposing only __cuda_array_interface__."""

    __cuda_array_interface__ = {
        "shape": (4,),
        "typestr": "<f4",
        "data": (0, False),
        "version": 3,
    }


@dataclass(frozen=True)
class _Action:
    mask: np.ndarray
    ids: np.ndarray


@dataclass
class _Cycle:
    values: np.ndarray
    link: _Cycle | None = None


@dataclass
class _Prepared:
    """Shaped like a game's prepared step: nested dataclasses, dicts and lists of arrays."""

    observation: dict[str, np.ndarray]
    action: _Action
    rows: list[np.ndarray]
    count: int
    totals: dict[str, float] = field(init=False, default_factory=dict)


def _prepared(rows: int) -> _Prepared:
    return _Prepared(
        observation={"cards": np.ones((rows, 64), dtype=np.float32)},
        action=_Action(
            mask=np.ones((rows, 8), dtype=np.bool_), ids=np.zeros((rows, 8), dtype=np.int64)
        ),
        rows=[np.full(16, float(row), dtype=np.float32) for row in range(2)],
        count=rows,
    )


def _prepared_arrays(prepared: _Prepared) -> list[np.ndarray]:
    action = prepared.action
    return [prepared.observation["cards"], action.mask, action.ids, *prepared.rows]


def _has_no_external_owner(array: np.ndarray) -> bool:
    """Verify an output ndarray pins no PyCapsule, lazy buffer, or model object via .base."""
    cur: object = array.base
    while cur is not None:
        if type(cur) is np.ndarray:
            cur = cur.base
        elif isinstance(cur, memoryview):
            cur = cur.obj
        else:
            return False
    return True


def test_splits_merged_batch_back_to_each_caller(transport: _Transport) -> None:
    cp = checkpoint("merge").checkpoint
    seen_sizes: list[int] = []

    def load(ref: CheckpointRef) -> ModelForward:
        def forward(inputs: list[object]) -> list[object]:
            seen_sizes.append(len(inputs))
            return [int(str(x)) * 10 for x in inputs]

        return forward

    async def run() -> None:
        async with _open_bus(transport, load, max_batch=8) as bus:
            bus.bind(cp)
            first, second = bus.submit(
                [ForwardCall(cp.key, [1, 2], 2), ForwardCall(cp.key, [3], 1)]
            )
            assert await first == [10, 20]
            assert await second == [30]

    asyncio.run(run())
    assert seen_sizes == [3]


def test_flight_lock_blocks_writes_until_answer_and_preserves_readonly(
    transport: _Transport,
) -> None:
    cp_a = checkpoint("alpha").checkpoint
    cp_b = checkpoint("beta").checkpoint
    entered_a = threading.Event()
    entered_b = threading.Event()
    release_a = threading.Event()
    release_b = threading.Event()

    def load(ref: CheckpointRef) -> ModelForward:
        def forward(inputs: list[object]) -> list[object]:
            if ref.key == cp_a.key:
                entered_a.set()
                release_a.wait(timeout=5.0)
            else:
                entered_b.set()
                release_b.wait(timeout=5.0)
            return [len(inputs) for _ in inputs]

        return forward

    async def run() -> None:
        async with _open_bus(transport, load) as bus:
            bus.bind(cp_a)
            bus.bind(cp_b)
            writable = np.arange(8, dtype=np.float32)
            readonly = np.arange(8, dtype=np.float32)
            readonly.flags.writeable = False

            fut_a, fut_b = bus.submit(
                [
                    ForwardCall(cp_a.key, [writable, readonly], 2),
                    ForwardCall(cp_b.key, [writable], 1),
                ]
            )
            assert await asyncio.to_thread(entered_a.wait, 5.0)
            with pytest.raises(ValueError, match="read-only"):
                writable[0] = 99.0

            release_a.set()
            assert await fut_a == [2, 2]
            assert await asyncio.to_thread(entered_b.wait, 5.0)
            # Still held by cp_b, so writable must remain locked.
            with pytest.raises(ValueError, match="read-only"):
                writable[0] = 99.0

            release_b.set()
            assert await fut_b == [1]
            writable[0] = 42.0
            assert writable[0] == 42.0
            assert not readonly.flags.writeable

    asyncio.run(run())


def test_model_inplace_write_fails_with_forward_error_and_leaves_game_array_intact(
    transport: _Transport,
) -> None:
    cp = checkpoint("mutator").checkpoint

    def load(ref: CheckpointRef) -> ModelForward:
        def forward(inputs: list[object]) -> list[object]:
            arr = cast(np.ndarray, inputs[0])
            arr /= 2.0
            return [arr]

        return forward

    async def run() -> None:
        async with _open_bus(transport, load) as bus:
            bus.bind(cp)
            obs = np.array([2.0, 4.0, 6.0], dtype=np.float32)
            [fut] = bus.submit([ForwardCall(cp.key, [obs], 1)])
            with pytest.raises(ForwardError, match="read-only") as info:
                await fut
            assert info.value.checkpoint == cp.key
            assert np.array_equal(obs, np.array([2.0, 4.0, 6.0], dtype=np.float32))
            assert obs.flags.writeable

    asyncio.run(run())


def test_forward_of_a_view_and_its_base_restores_both_arrays(transport: _Transport) -> None:
    cp = checkpoint("shared_base").checkpoint

    def load(ref: CheckpointRef) -> ModelForward:
        return lambda inputs: [int(cast(np.ndarray, array).sum()) for array in inputs]

    async def run() -> None:
        async with _open_bus(transport, load) as bus:
            bus.bind(cp)
            base = np.arange(4)
            view = base[1:3]
            [together] = bus.submit([ForwardCall(cp.key, [base, view], 2)])
            assert not base.flags.writeable and not view.flags.writeable
            assert await asyncio.wait_for(together, 5.0) == [6, 3]
            assert base.flags.writeable and view.flags.writeable

            first, second = bus.submit(
                [ForwardCall(cp.key, [view], 1), ForwardCall(cp.key, [base], 1)]
            )
            assert await asyncio.wait_for(first, 5.0) == [3]
            assert await asyncio.wait_for(second, 5.0) == [6]
            assert base.flags.writeable and view.flags.writeable

    asyncio.run(run())


def test_direct_bus_snapshots_a_view_whose_writeable_flag_cannot_be_restored() -> None:
    cp = checkpoint("stride_view").checkpoint

    def load(ref: CheckpointRef) -> ModelForward:
        return lambda inputs: [int(cast(np.ndarray, inputs[0]).sum())]

    async def run() -> BusReport:
        async with _open_bus("direct", load) as bus:
            bus.bind(cp)
            backing = np.arange(4)
            view = np.lib.stride_tricks.as_strided(backing, backing.shape, backing.strides)
            [answer] = bus.submit([ForwardCall(cp.key, [view], 1)])
            view[:] = 0
            assert await asyncio.wait_for(answer, 5.0) == [6]
            assert view.flags.writeable
            return await bus.close()

    report = asyncio.run(run())
    assert report.arrays == 0
    assert report.arrays_copied == 1


def test_outputs_never_share_memory_with_inputs(transport: _Transport) -> None:
    cp = checkpoint("alias").checkpoint

    def load(ref: CheckpointRef) -> ModelForward:
        def forward(inputs: list[object]) -> list[object]:
            results: list[object] = []
            for item in inputs:
                if isinstance(item, np.ndarray):
                    results.append(item)
                else:
                    row = cast(dict[str, np.ndarray], item)
                    results.append({"slice": row["obs"][:2], "tuple": (row["obs"],)})
            return results

        return forward

    async def run() -> None:
        async with _open_bus(transport, load) as bus:
            bus.bind(cp)
            top = np.arange(8, dtype=np.float32)
            nested = np.arange(8, dtype=np.float32)
            [fut] = bus.submit([ForwardCall(cp.key, [top, {"obs": nested}], 2)])
            out_top, out_nested = await fut
            assert isinstance(out_top, np.ndarray)
            assert not np.shares_memory(out_top, top)
            out_top[0] = -1.0
            assert top[0] == 0.0

            mapping = cast(dict[str, object], out_nested)
            out_slice = cast(np.ndarray, mapping["slice"])
            (out_tup,) = cast(tuple[np.ndarray], mapping["tuple"])
            assert not np.shares_memory(out_slice, nested)
            assert not np.shares_memory(out_tup, nested)
            out_slice[0] = -2.0
            assert nested[0] == 0.0

    asyncio.run(run())


def test_containers_are_not_shared_with_model(transport: _Transport) -> None:
    cp = checkpoint("containers").checkpoint
    observed: list[object] = []

    def load(ref: CheckpointRef) -> ModelForward:
        def forward(inputs: list[object]) -> list[object]:
            observed.extend(inputs)
            return ["ok" for _ in inputs]

        return forward

    async def run() -> None:
        async with _open_bus(transport, load) as bus:
            bus.bind(cp)
            inner_list = [1, 2]
            payload = {"items": inner_list, "arr": np.arange(4, dtype=np.float32)}
            [fut] = bus.submit([ForwardCall(cp.key, [payload, inner_list], 2)])
            assert await fut == ["ok", "ok"]
            received_dict = cast(dict[str, object], observed[0])
            received_list = observed[1]
            assert received_dict is not payload
            assert received_dict["items"] is not inner_list
            assert received_list is not inner_list

    asyncio.run(run())


def test_non_numpy_leaves_normalize_on_producing_thread_at_any_depth(
    transport: _Transport,
) -> None:
    cp = checkpoint("lazy").checkpoint
    model_threads: list[int] = []
    lazy_records: list[tuple[list[int], list[int], weakref.ReferenceType[_LazyBuffer]]] = []
    lazy_backings: list[np.ndarray] = []
    input_checks: list[bool] = []
    top_backing = np.array([1.0, 2.0, 3.0], dtype=np.float32)
    nested_backing = np.array([4.0, 5.0], dtype=np.float32)
    dl_backing = np.array([6.0, 7.0], dtype=np.float32)

    def load(ref: CheckpointRef) -> ModelForward:
        def forward(inputs: list[object]) -> list[object]:
            model_threads.append(threading.get_ident())
            top_in = inputs[0]
            nested_in = cast(dict[str, object], inputs[1])
            input_checks.append(
                isinstance(top_in, np.ndarray)
                and not np.shares_memory(top_in, top_backing)
                and isinstance(nested_in["buf"], np.ndarray)
                and not np.shares_memory(cast(np.ndarray, nested_in["buf"]), nested_backing)
                and isinstance(nested_in["dl"], np.ndarray)
                and not np.shares_memory(cast(np.ndarray, nested_in["dl"]), dl_backing)
            )
            backings = [
                np.array([10.0, 20.0], dtype=np.float32),
                np.array([30.0], dtype=np.float32),
                np.array([40.0, 50.0], dtype=np.float32),
                np.array([60.0], dtype=np.float32),
            ]
            lazy_backings.extend(backings)
            a, b, c, d = (_LazyBuffer(arr) for arr in backings)
            for lazy in (a, b, c, d):
                lazy_records.append((lazy.read_threads, lazy.release_threads, weakref.ref(lazy)))
            return [(a, b), {"logits": c, "value": d}]

        return forward

    async def run() -> None:
        async with _open_bus(transport, load) as bus:
            bus.bind(cp)
            [fut] = bus.submit(
                [
                    ForwardCall(
                        cp.key,
                        [
                            _LazyBuffer(top_backing),
                            {"buf": _LazyBuffer(nested_backing), "dl": _CpuDlpack(dl_backing)},
                        ],
                        2,
                    )
                ]
            )
            tup_out, dict_out = await fut
            logits_t, value_t = cast(tuple[object, object], tup_out)
            mapping = cast(dict[str, object], dict_out)
            leaves = [logits_t, value_t, mapping["logits"], mapping["value"]]
            expected = [
                np.array([10.0, 20.0], dtype=np.float32),
                np.array([30.0], dtype=np.float32),
                np.array([40.0, 50.0], dtype=np.float32),
                np.array([60.0], dtype=np.float32),
            ]
            for leaf, want, backing in zip(leaves, expected, lazy_backings, strict=True):
                assert isinstance(leaf, np.ndarray)
                assert np.array_equal(leaf, want)
                assert leaf.flags.writeable
                assert not np.shares_memory(leaf, backing)
                assert _has_no_external_owner(leaf)
                leaf[0] = -1.0
            gc.collect()
            assert all(ref() is None for _, _, ref in lazy_records)

    asyncio.run(run())
    assert input_checks == [True]
    assert len(model_threads) == 1
    assert all(
        read == [model_threads[0]] and released == [model_threads[0]]
        for read, released, _ in lazy_records
    )
    assert "torch" not in sys.modules
    assert "mlx" not in sys.modules


def test_model_reused_output_buffer_does_not_alias_game_answers(transport: _Transport) -> None:
    cp_top = checkpoint("reused_top").checkpoint
    cp_nested = checkpoint("reused_nested").checkpoint
    backing = np.zeros(4, dtype=np.float32)

    def load(ref: CheckpointRef) -> ModelForward:
        def forward(inputs: list[object]) -> list[object]:
            step = float(str(inputs[0]))
            backing[:] = step
            if ref.key == cp_top.key:
                return [backing]
            return [{"nested": backing, "tuple": (backing,)}]

        return forward

    async def run() -> None:
        async with _open_bus(transport, load) as bus:
            bus.bind(cp_top)
            bus.bind(cp_nested)
            [first_top_fut] = bus.submit([ForwardCall(cp_top.key, [1], 1)])
            [first_top] = await first_top_fut
            assert isinstance(first_top, np.ndarray)
            [first_nested_fut] = bus.submit([ForwardCall(cp_nested.key, [1], 1)])
            [first_nested] = await first_nested_fut
            first_map = cast(dict[str, object], first_nested)
            first_dict_arr = cast(np.ndarray, first_map["nested"])
            (first_tup_arr,) = cast(tuple[np.ndarray], first_map["tuple"])

            [second_fut] = bus.submit([ForwardCall(cp_top.key, [2], 1)])
            [second_top] = await second_fut
            assert isinstance(second_top, np.ndarray)

            assert np.all(first_top == 1.0)
            assert np.all(first_dict_arr == 1.0)
            assert np.all(first_tup_arr == 1.0)
            assert np.all(second_top == 2.0)
            assert not np.shares_memory(first_top, backing)
            assert not np.shares_memory(first_dict_arr, backing)
            assert not np.shares_memory(first_tup_arr, backing)
            assert first_top.flags.writeable and first_top.base is None
            assert first_dict_arr.flags.writeable and _has_no_external_owner(first_dict_arr)
            assert first_tup_arr.flags.writeable and _has_no_external_owner(first_tup_arr)

    asyncio.run(run())


def test_cpu_dlpack_outputs_arrive_writable_and_owned(transport: _Transport) -> None:
    cp_top = checkpoint("dlpack_top").checkpoint
    cp_nested = checkpoint("dlpack_nested").checkpoint
    top_backing = np.array([1.0, 2.0, 3.0], dtype=np.float32)
    nested_backing = np.array([4.0, 5.0], dtype=np.float32)

    def load(ref: CheckpointRef) -> ModelForward:
        if ref.key == cp_top.key:
            return lambda inputs: [_CpuDlpack(top_backing) for _ in inputs]
        return lambda inputs: [{"dl": _CpuDlpack(nested_backing)} for _ in inputs]

    async def run() -> None:
        async with _open_bus(transport, load) as bus:
            bus.bind(cp_top)
            bus.bind(cp_nested)
            [top_fut] = bus.submit([ForwardCall(cp_top.key, [0], 1)])
            [top_out] = await top_fut
            assert isinstance(top_out, np.ndarray)
            assert np.array_equal(top_out, top_backing)
            assert top_out.flags.writeable
            assert top_out.base is None
            assert not np.shares_memory(top_out, top_backing)
            top_out[0] = -1.0
            assert top_backing[0] == 1.0

            [nested_fut] = bus.submit([ForwardCall(cp_nested.key, [0], 1)])
            [nested_out] = await nested_fut
            nested_arr = cast(np.ndarray, cast(dict[str, object], nested_out)["dl"])
            assert isinstance(nested_arr, np.ndarray)
            assert np.array_equal(nested_arr, nested_backing)
            assert nested_arr.flags.writeable
            assert _has_no_external_owner(nested_arr)
            assert not np.shares_memory(nested_arr, nested_backing)
            nested_arr[0] = -2.0
            assert nested_backing[0] == 4.0

    asyncio.run(run())


@pytest.mark.parametrize("bad_factory", [_NonCpuDlpack, _CudaArrayOnly])
def test_non_cpu_tensor_outputs_and_inputs_fail_with_forward_error(
    transport: _Transport, bad_factory: Callable[[], object]
) -> None:
    cp_out = checkpoint("gpu_out").checkpoint
    cp_in = checkpoint("gpu_in").checkpoint

    def load(ref: CheckpointRef) -> ModelForward:
        if ref.key == cp_out.key:
            return lambda inputs: [{"logits": bad_factory()} for _ in inputs]
        return lambda inputs: ["ok" for _ in inputs]

    async def run() -> None:
        async with _open_bus(transport, load) as bus:
            bus.bind(cp_out)
            bus.bind(cp_in)

            [out_fut] = bus.submit([ForwardCall(cp_out.key, [1], 1)])
            with pytest.raises(ForwardError, match="CPU") as out_info:
                await out_fut
            assert out_info.value.checkpoint == cp_out.key

            arr = np.arange(4, dtype=np.float32)
            [in_fut] = bus.submit([ForwardCall(cp_in.key, [{"arr": arr, "gpu": bad_factory()}], 1)])
            with pytest.raises(ForwardError, match="CPU") as in_info:
                await in_fut
            assert in_info.value.checkpoint == cp_in.key
            assert arr.flags.writeable

    asyncio.run(run())


def test_bytearray_outputs_are_copied_not_shared(transport: _Transport) -> None:
    cp = checkpoint("bytes").checkpoint
    backing = bytearray(b"abcd")

    def load(ref: CheckpointRef) -> ModelForward:
        def forward(inputs: list[object]) -> list[object]:
            if inputs[0] == 2:
                backing[0] = ord("Z")
            return [backing, {"ba": backing}]

        return forward

    async def run() -> None:
        async with _open_bus(transport, load) as bus:
            bus.bind(cp)
            [first] = bus.submit([ForwardCall(cp.key, [1, 1], 2)])
            top1, nested1 = await first
            [second] = bus.submit([ForwardCall(cp.key, [2, 2], 2)])
            top2, _ = await second
            assert top1 == bytearray(b"abcd")
            assert cast(dict[str, object], nested1)["ba"] == bytearray(b"abcd")
            assert top2 == bytearray(b"Zbcd")

    asyncio.run(run())


def test_unpicklable_input_fails_only_that_call_and_unlocks_arrays(
    transport: _Transport,
) -> None:
    cp = checkpoint("unpicklable").checkpoint

    def load(ref: CheckpointRef) -> ModelForward:
        return lambda inputs: ["ok" for _ in inputs]

    async def run() -> None:
        async with _open_bus(transport, load) as bus:
            bus.bind(cp)
            arr = np.arange(4, dtype=np.float32)
            good_fut, bad_fut = bus.submit(
                [
                    ForwardCall(cp.key, [np.arange(4, dtype=np.float32)], 1),
                    ForwardCall(cp.key, [{"arr": arr, "fn": lambda: None}], 1),
                ]
            )
            assert await good_fut == ["ok"]
            with pytest.raises(ForwardError) as info:
                await bad_fut
            assert info.value.checkpoint == cp.key
            assert arr.flags.writeable

    asyncio.run(run())


def test_atomic_submit_rollback_when_later_call_is_unbound(transport: _Transport) -> None:
    cp = checkpoint("bound").checkpoint

    def load(ref: CheckpointRef) -> ModelForward:
        return lambda inputs: ["ok" for _ in inputs]

    async def run() -> None:
        async with _open_bus(transport, load) as bus:
            bus.bind(cp)
            arr = np.arange(4, dtype=np.float32)
            with pytest.raises(KeyError, match="unbound"):
                bus.submit(
                    [
                        ForwardCall(cp.key, [arr], 1),
                        ForwardCall("unbound", [arr], 1),
                    ]
                )
            assert arr.flags.writeable
            [fut] = bus.submit([ForwardCall(cp.key, [arr], 1)])
            assert await fut == ["ok"]
            assert arr.flags.writeable
            report = await bus.close()
            assert report.calls == report.answers == 1

    asyncio.run(run())


def test_incomplete_dataclass_releases_only_locks_acquired_by_that_call() -> None:
    @dataclass
    class Incomplete:
        missing: np.ndarray = field(init=False)

    flight = Flight()
    in_flight = np.arange(3)
    current = np.arange(2)
    previous = flight.lock([in_flight])
    with pytest.raises(AttributeError, match="missing"):
        flight.lock([Incomplete(), current, in_flight])
    assert current.flags.writeable and not in_flight.flags.writeable
    flight.unlock(previous)
    assert in_flight.flags.writeable


@pytest.mark.parametrize("eager_second", [False, True])
def test_play_locks_inputs_immediately_on_call_before_barrier_flush(
    transport: _Transport, eager_second: bool
) -> None:
    cp = checkpoint("play_lock").checkpoint
    first_entered = threading.Event()
    release_first = threading.Event()
    second_entered = threading.Event()
    release_second = threading.Event()
    calls = 0

    def load(ref: CheckpointRef) -> ModelForward:
        def forward(inputs: list[object]) -> list[object]:
            nonlocal calls
            calls += 1
            if calls == 1:
                first_entered.set()
                release_first.wait(timeout=5.0)
            elif calls == 2:
                second_entered.set()
                release_second.wait(timeout=5.0)
            return [float(cast(np.ndarray, item)[0]) for item in inputs]

        return forward

    async def run() -> None:
        async with _open_bus(transport, load, max_batch=8) as bus:
            forwarder = _Forwarder(bus, max_batch=8, eager=False)
            forward = forwarder.bind(cp)
            obs = np.array([5.0, 6.0], dtype=np.float32)
            readonly = np.array([7.0, 8.0], dtype=np.float32)
            readonly.flags.writeable = False

            # Locking happens synchronously on call, before the barrier flushes.
            first = forward([obs, readonly])
            with pytest.raises(ValueError, match="read-only"):
                obs[0] = 999.0

            async def await_first() -> list[object]:
                return await first

            first_task: asyncio.Task[list[object]] = asyncio.create_task(await_first())
            assert await asyncio.to_thread(first_entered.wait, 5.0)

            # Enqueue a second call sharing `obs` while call 1 is in flight, then
            # let call 1 finish while call 2 is held; `obs` stays locked throughout.
            forwarder.eager = eager_second
            second = forward([obs])
            release_first.set()
            try:
                assert await first_task == [5.0, 7.0]
                assert await asyncio.to_thread(second_entered.wait, 5.0)
                with pytest.raises(ValueError, match="read-only"):
                    obs[0] = 888.0
            finally:
                release_second.set()
            assert await second == [5.0]
            obs[0] = 42.0
            assert obs[0] == 42.0
            assert not readonly.flags.writeable

            report = await bus.close()
            assert report.calls == report.answers == 2
            if transport == "direct":
                assert report.arrays == 3
                assert report.arrays_copied == report.copied_bytes == 0
                assert report.pickled == report.pickled_bytes == report.wire_bytes == 0

    asyncio.run(run())


def test_play_barrier_unlocks_inputs_when_submit_raises(transport: _Transport) -> None:
    cp = checkpoint("play_submit_failure").checkpoint

    def load(ref: CheckpointRef) -> ModelForward:
        return lambda inputs: ["ok" for _ in inputs]

    async def run() -> None:
        async with _open_bus(transport, load) as bus:
            forwarder = _Forwarder(bus, max_batch=8)
            forward = forwarder.bind(cp)
            arr = np.arange(4, dtype=np.float32)
            valid = forward([arr])
            unbound = forwarder.call("unbound", [arr], rows=1)
            assert not arr.flags.writeable

            with pytest.raises(KeyError, match="unbound"):
                await unbound
            with pytest.raises(KeyError, match="unbound"):
                await valid
            assert arr.flags.writeable
            assert await forward([arr]) == ["ok"]

    asyncio.run(run())


def test_play_barrier_keeps_in_flight_inputs_locked_if_close_cannot_join(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cp = checkpoint("play_close").checkpoint
    entered = threading.Event()
    release = threading.Event()

    def load(ref: CheckpointRef) -> ModelForward:
        def forward(inputs: list[object]) -> list[object]:
            entered.set()
            release.wait(timeout=5.0)
            return ["done" for _ in inputs]

        return forward

    async def run() -> None:
        async with _open_bus("direct", load) as bus:
            forwarder = _Forwarder(bus, max_batch=8)
            forward = forwarder.bind(cp)
            running = np.arange(8, dtype=np.float32)
            staged = np.arange(4, dtype=np.float32)
            answer = forward([running])
            try:
                assert await asyncio.to_thread(entered.wait, 5.0)
                staged_answer = forward([staged])
                assert not staged.flags.writeable
                forwarder.clear_pending()
                assert staged.flags.writeable
                with pytest.raises(asyncio.CancelledError):
                    await staged_answer

                with monkeypatch.context() as patch:
                    patch.setattr("etude.eval.local_bus.seconds_left", lambda: 0.0)
                    report = await bus.close()
                assert report.calls == 1
                assert report.answers == 0
                assert not running.flags.writeable
                assert isinstance(bus, LocalForwardBus)
                assert bus.failure is not None
            finally:
                release.set()

            assert await asyncio.wait_for(answer, timeout=5.0) == ["done"]
            assert running.flags.writeable

    asyncio.run(run())


def test_cancelled_await_keeps_arrays_locked_until_completion(transport: _Transport) -> None:
    cp = checkpoint("cancel").checkpoint
    entered = threading.Event()
    release = threading.Event()

    def load(ref: CheckpointRef) -> ModelForward:
        def forward(inputs: list[object]) -> list[object]:
            entered.set()
            release.wait(timeout=5.0)
            return ["done" for _ in inputs]

        return forward

    async def run() -> None:
        async with _open_bus(transport, load) as bus:
            bus.bind(cp)
            arr = np.arange(8, dtype=np.float32)
            [fut] = bus.submit([ForwardCall(cp.key, [arr], 1)])
            assert await asyncio.to_thread(entered.wait, 5.0)
            fut.cancel()
            with pytest.raises(asyncio.CancelledError):
                await fut
            # Forward is still held; array must stay locked after cancellation.
            with pytest.raises(ValueError, match="read-only"):
                arr[0] = 1.0
            release.set()
            # A later call on the same FIFO bus completes only after the first reply unlocks arr.
            [sync] = bus.submit([ForwardCall(cp.key, ["sync"], 1)])
            assert await sync == ["done"]
            assert arr.flags.writeable
            arr[0] = 7.0
            assert arr[0] == 7.0

    asyncio.run(run())


def test_gc_referents_from_seat_agents_never_reach_loaded_model(transport: _Transport) -> None:
    player = checkpoint("isolated")
    loaded_ids: list[int] = []

    class _Model:
        def __call__(self, inputs: list[object]) -> list[object]:
            return [1 for _ in inputs]

    def load(ref: CheckpointRef) -> ModelForward:
        model = _Model()
        loaded_ids.append(id(model))
        return model

    async def run() -> None:
        async with _open_bus(transport, load) as bus:
            forwarder = _Forwarder(bus, max_batch=8)
            seats = build_agents((player,), forwarder.bind, None)
            forward = cast(Forward, seats[0])
            assert await forward([0]) == [1]
            assert len(loaded_ids) == 1

            seen: set[int] = set()
            stack: list[object] = list(seats)
            while stack:
                obj = stack.pop()
                oid = id(obj)
                if oid in seen:
                    continue
                seen.add(oid)
                assert oid != loaded_ids[0]
                for ref in gc.get_referents(obj):
                    if id(ref) not in seen and not isinstance(ref, type):
                        stack.append(ref)

    asyncio.run(run())


def _raising_load(ref: CheckpointRef) -> ModelForward:
    def forward(inputs: list[object]) -> list[object]:
        raise RuntimeError("fixture boom")

    return forward


async def _catches_forward_error(match: Match, agents: Sequence[Forward]) -> Tables:
    try:
        await agents[0]([1])
    except ForwardError as error:
        assert error.checkpoint == "boom"
    return {"scores": [{"seat": 0, "score": 1}]}


def test_raising_forward_fails_play_match_even_when_caught(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, transport: _Transport
) -> None:
    monkeypatch.setattr(
        "etude.eval.resources._detect_accelerator",
        lambda: "cuda" if transport == "shared" else "no accelerator detected",
    )
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 2)
    cp = checkpoint("boom")
    match = Match(players=(cp,), games=1)
    with (
        pytest.raises(EtudeError, match="fixture boom"),
        evaluating(
            environment("errors"),
            experiment="errors",
            matches=(match,),
            run=transport,
            directory=tmp_path,
        ) as active,
    ):
        active.play(_catches_forward_error, agents=Agents(load=_raising_load))
    db = statsdb("errors", tmp_path)
    try:
        assert db.sql("select state from matches").fetchall() == [("failed",)]
    finally:
        db.close()


def _identity_load(ref: CheckpointRef) -> ModelForward:
    return lambda inputs: inputs


def _readonly_echo_load(ref: CheckpointRef) -> ModelForward:
    def forward(inputs: list[object]) -> list[object]:
        for array in arrays(inputs):
            assert not array.flags.writeable
        return inputs

    return forward


async def _catches_unpicklable_input(match: Match, agents: Sequence[Forward]) -> Tables:
    try:
        await agents[0]([{"fn": lambda: None}])
    except ForwardError as error:
        assert error.checkpoint == "unpicklable"
    return {"scores": [{"seat": 0, "score": 1}]}


def test_unpicklable_input_in_play_fails_match_even_when_caught(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, transport: _Transport
) -> None:
    monkeypatch.setattr(
        "etude.eval.resources._detect_accelerator",
        lambda: "cuda" if transport == "shared" else "no accelerator detected",
    )
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 2)
    cp = checkpoint("unpicklable")
    match = Match(players=(cp,), games=1)
    with (
        pytest.raises(EtudeError),
        evaluating(
            environment("unpicklable_play"),
            experiment="unpicklable_play",
            matches=(match,),
            run=transport,
            directory=tmp_path,
        ) as active,
    ):
        active.play(_catches_unpicklable_input, agents=Agents(load=_identity_load))
    db = statsdb("unpicklable_play", tmp_path)
    try:
        assert db.sql("select state from matches").fetchall() == [("failed",)]
    finally:
        db.close()


def _selective_failing_load(ref: CheckpointRef) -> ModelForward:
    if ref.key == "broken":
        raise ValueError("fixture cancelled load error")
    return lambda inputs: [int(str(x)) + 1 for x in inputs]


async def _cancels_load_await(match: Match, agents: Sequence[Forward]) -> Tables:
    if match.index == 1:
        raise AssertionError("unstarted match must not run after cancelled load failure")

    async def call_broken() -> list[object]:
        return await agents[0]([1])

    task: asyncio.Task[list[object]] = asyncio.create_task(call_broken())
    # Let the zero-delay barrier submit "broken", then cancel the awaiting task.
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    # Awaiting a healthy checkpoint on the same FIFO bus guarantees "broken"'s
    # load-failure reply has already been delivered to `_Forwarder`.
    assert await agents[1]([1]) == [2]
    return {"scores": [{"seat": 0, "score": 1}]}


def test_cancelled_load_failure_fails_unstarted_matches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, transport: _Transport
) -> None:
    monkeypatch.setattr(
        "etude.eval.resources._detect_accelerator",
        lambda: "cuda" if transport == "shared" else "no accelerator detected",
    )
    monkeypatch.setattr(
        "etude.eval.resources.available_cpus", lambda: 2 if transport == "shared" else 1
    )
    broken = checkpoint("broken")
    healthy = checkpoint("healthy")
    matches = [
        Match(players=(broken, healthy), index=0, games=1),
        Match(players=(broken, healthy), index=1, games=1),
    ]
    with (
        pytest.raises(EtudeError, match="fixture cancelled load error"),
        evaluating(
            environment("loadfail"),
            experiment="loadfail",
            matches=matches,
            run=transport,
            directory=tmp_path,
        ) as active,
    ):
        active.play(_cancels_load_await, agents=Agents(load=_selective_failing_load, max_batch=1))
    db = statsdb("loadfail", tmp_path)
    try:
        rows = db.sql("select match, state, error from matches order by match").fetchall()
        assert len(rows) == 2
        assert all(
            state == "failed" and "fixture cancelled load error" in err for _, state, err in rows
        )
    finally:
        db.close()


def test_local_bus_counts_zero_pickle_and_zero_copy_for_contiguous_arrays() -> None:
    cp = checkpoint("fast").checkpoint

    def load(ref: CheckpointRef) -> ModelForward:
        return lambda inputs: [cast(np.ndarray, x) + 1.0 for x in inputs]

    async def run() -> BusReport:
        bus = LocalForwardBus(load, max_batch=8, memory=1024 * 1024)
        bus.bind(cp)
        for index in range(5):
            arr = np.full((64, 32), float(index), dtype=np.float32)
            [fut] = bus.submit([ForwardCall(cp.key, [arr], rows=64)])
            [out] = await fut
            assert isinstance(out, np.ndarray)
            assert np.all(out == float(index + 1))
        return await bus.close()

    report = asyncio.run(run())
    assert report.calls == report.answers == 5
    assert report.arrays == 5
    assert report.arrays_copied == 0
    assert report.copied_bytes == 0
    assert report.pickled == 0
    assert report.pickled_bytes == 0
    assert report.wire_bytes == 0


def test_local_bus_counts_non_contiguous_array_in_copy_tier() -> None:
    cp = checkpoint("strided").checkpoint

    def load(ref: CheckpointRef) -> ModelForward:
        return lambda inputs: [cast(np.ndarray, x).sum() for x in inputs]

    async def run() -> tuple[BusReport, int]:
        bus = LocalForwardBus(load, max_batch=8, memory=1024 * 1024)
        bus.bind(cp)
        base = np.arange(32, dtype=np.float32)
        strided = base[::2]
        assert not strided.flags.c_contiguous
        [fut] = bus.submit([ForwardCall(cp.key, [strided], rows=1)])
        [total] = await fut
        assert total == float(strided.sum())
        return await bus.close(), int(strided.nbytes)

    report, expected_bytes = asyncio.run(run())
    assert report.arrays == 0
    assert report.arrays_copied == 1
    assert report.copied_bytes == expected_bytes
    assert report.pickled == 0
    assert report.wire_bytes == 0


def test_local_bus_counts_dict_of_arrays_with_small_pickle_and_zero_array_copies() -> None:
    cp = checkpoint("dict").checkpoint

    def load(ref: CheckpointRef) -> ModelForward:
        return lambda inputs: [
            {"sum": float(cast(dict[str, np.ndarray], row)["obs"].sum())} for row in inputs
        ]

    async def run() -> BusReport:
        bus = LocalForwardBus(load, max_batch=8, memory=1024 * 1024)
        bus.bind(cp)
        for _ in range(4):
            obs = np.ones((128, 64), dtype=np.float32)
            mask = np.ones((128, 8), dtype=np.bool_)
            [fut] = bus.submit([ForwardCall(cp.key, [{"obs": obs, "mask": mask}], rows=128)])
            [out] = await fut
            assert out == {"sum": float(128 * 64)}
        return await bus.close()

    report = asyncio.run(run())
    assert report.calls == report.answers == 4
    assert report.pickled == 4
    assert 0 < report.pickled_bytes < 4 * 500
    assert report.arrays == 8
    assert report.arrays_copied == 0
    assert report.copied_bytes == 0
    assert report.wire_bytes == 0
    assert report.handoff_seconds > 0.0


def test_local_bus_passes_dataclass_arrays_by_pointer_and_locks_them_in_flight() -> None:
    cp = checkpoint("prepared").checkpoint
    entered = threading.Event()
    release = threading.Event()

    def load(ref: CheckpointRef) -> ModelForward:
        def forward(inputs: list[object]) -> list[object]:
            entered.set()
            release.wait(timeout=5.0)
            prepared = cast(_Prepared, inputs[0])
            leaves = _prepared_arrays(prepared)
            assert not any(leaf.flags.writeable for leaf in leaves)
            return [float(sum(leaf.sum() for leaf in leaves))]

        return forward

    async def run() -> BusReport:
        bus = LocalForwardBus(load, max_batch=8, memory=1024 * 1024)
        bus.bind(cp)
        prepared = _prepared(128)
        leaves = _prepared_arrays(prepared)
        try:
            [fut] = bus.submit([ForwardCall(cp.key, [prepared], rows=128)])
            assert await asyncio.to_thread(entered.wait, 5.0)
            assert normalize_inputs([prepared]).values[0] is prepared
            for leaf in leaves:
                with pytest.raises(ValueError, match="read-only"):
                    leaf[0] = 0
            release.set()
            assert await fut == [float(128 * 64 + 128 * 8 + 16)]
            assert all(leaf.flags.writeable for leaf in leaves)
        finally:
            release.set()
            report = await bus.close()
        return report

    report = asyncio.run(run())
    assert report.calls == report.answers == 1
    assert report.arrays == 5
    assert report.arrays_copied == 0
    assert report.copied_bytes == 0
    assert report.pickled == 1
    # Field names and class references only; the arrays alone are 41 KB.
    assert 0 < report.pickled_bytes < 1000
    assert report.wire_bytes == 0


def test_dataclass_inputs_are_read_only_to_the_model_and_outputs_are_owned(
    transport: _Transport,
) -> None:
    cp_write = checkpoint("dataclass_write").checkpoint
    cp_echo = checkpoint("dataclass_echo").checkpoint
    backing = np.zeros(8, dtype=np.bool_)

    def load(ref: CheckpointRef) -> ModelForward:
        def forward(inputs: list[object]) -> list[object]:
            prepared = cast(_Prepared, inputs[0])
            if ref.key == cp_write.key:
                np.add(prepared.action.ids, 1, out=prepared.action.ids)
            backing[:] = True
            return [_Action(mask=backing, ids=prepared.action.ids)]

        return forward

    async def run() -> None:
        async with _open_bus(transport, load) as bus:
            bus.bind(cp_write)
            bus.bind(cp_echo)
            prepared = _prepared(4)
            [written] = bus.submit([ForwardCall(cp_write.key, [prepared], 4)])
            with pytest.raises(ForwardError, match="read-only"):
                await written
            assert not prepared.action.ids.any()
            assert prepared.action.ids.flags.writeable

            [echoed] = bus.submit([ForwardCall(cp_echo.key, [prepared], 4)])
            [answer] = await echoed
            assert isinstance(answer, _Action)
            backing[:] = False
            assert answer.mask.all() and answer.mask.flags.writeable
            assert not np.shares_memory(answer.mask, backing)
            assert not np.shares_memory(answer.ids, prepared.action.ids)
            answer.ids[0, 0] = 7
            assert prepared.action.ids[0, 0] == 0

    asyncio.run(run())


def test_dataclass_buffer_leaves_normalize_into_a_copy_and_cycles_terminate() -> None:
    @dataclass
    class Node:
        data: object
        parent: Node | None = None

    source = np.arange(4, dtype=np.float32)
    read_only = np.arange(2, dtype=np.float32)
    read_only.flags.writeable = False
    root = Node(data=read_only)
    root.parent = root
    child = Node(data=_LazyBuffer(source))
    child.parent = child

    normalized = normalize_inputs([child, root])
    copied, kept = cast(list[Node], normalized.values)
    assert copied is not child and kept is root
    assert isinstance(copied.data, np.ndarray) and np.array_equal(copied.data, source)
    assert copied.parent is copied
    assert normalized.copied_bytes == source.nbytes
    assert len(list(arrays(normalized.values))) == 2


def test_split_forward_snapshots_cyclic_outputs_before_reusing_buffers(
    transport: _Transport,
) -> None:
    cp = checkpoint("cyclic_outputs").checkpoint
    result = _Cycle(np.zeros(4, dtype=np.float32))
    result.link = result

    def load(ref: CheckpointRef) -> ModelForward:
        def forward(inputs: list[object]) -> list[object]:
            [step] = inputs
            result.values.fill(cast(int, step))
            return [result]

        return forward

    async def run() -> None:
        async with _open_bus(transport, load, max_batch=1) as bus:
            bus.bind(cp)
            [future] = bus.submit([ForwardCall(cp.key, [1, 2], 2)])
            first, second = cast(list[_Cycle], await future)
            assert first.link is first and second.link is second
            assert np.all(first.values == 1) and np.all(second.values == 2)
            assert not np.shares_memory(first.values, result.values)
            assert not np.shares_memory(first.values, second.values)

    asyncio.run(run())


def test_local_bus_counts_fortran_contiguous_consistently_at_top_level_and_nested() -> None:
    cp = checkpoint("fortran").checkpoint

    def load(ref: CheckpointRef) -> ModelForward:
        def forward(inputs: list[object]) -> list[object]:
            top = cast(np.ndarray, inputs[0])
            nested = cast(dict[str, np.ndarray], inputs[1])["arr"]
            return [{"sum": float(top.sum())}, {"sum": float(nested.sum())}]

        return forward

    async def run() -> tuple[BusReport, int]:
        bus = LocalForwardBus(load, max_batch=8, memory=1024 * 1024)
        bus.bind(cp)
        f_top = np.asfortranarray(np.arange(12, dtype=np.float32).reshape(3, 4))
        f_nested = np.asfortranarray(np.arange(12, dtype=np.float32).reshape(3, 4))
        assert not f_top.flags.c_contiguous and f_top.flags.f_contiguous
        [fut_top, fut_nested] = bus.submit(
            [
                ForwardCall(cp.key, [f_top], rows=1),
                ForwardCall(cp.key, [{"arr": f_nested}], rows=1),
            ]
        )
        assert await fut_top == [{"sum": float(f_top.sum())}]
        assert await fut_nested == [{"sum": float(f_nested.sum())}]
        return await bus.close(), int(f_top.nbytes)

    report, nbytes = asyncio.run(run())
    assert report.calls == report.answers == 2
    assert report.arrays == 0
    assert report.arrays_copied == 2
    assert report.copied_bytes == 2 * nbytes
    assert report.pickled == 1
    assert report.handoff_seconds > 0.0


def test_disconnect_before_first_call_retries() -> None:
    async def run() -> None:
        client, peer = socket.socketpair()
        peer.close()
        bus = ShmForwardBus(client)
        try:
            ref = checkpoint("disconnected").checkpoint
            bus.bind(ref)
            [answer] = bus.submit([ForwardCall(ref.key, [1], 1)])
            with pytest.raises(RetryRequested, match="agent process exited"):
                await asyncio.wait_for(answer, 5)
        finally:
            await bus.close()

    asyncio.run(run())


def test_local_bus_thread_exit_fails_pending_and_future_calls_with_retry() -> None:
    cp = checkpoint("die").checkpoint

    def load(ref: CheckpointRef) -> ModelForward:
        def forward(inputs: list[object]) -> list[object]:
            raise SystemExit(1)

        return forward

    async def run() -> None:
        bus = LocalForwardBus(load, max_batch=8, memory=1024 * 1024)
        try:
            bus.bind(cp)
            arr = np.arange(4, dtype=np.float32)
            [first] = bus.submit([ForwardCall(cp.key, [arr], 1)])
            with pytest.raises(RetryRequested, match="inference thread exited"):
                await first
            assert arr.flags.writeable
            [later] = bus.submit([ForwardCall(cp.key, [arr], 1)])
            with pytest.raises(RetryRequested, match="inference thread exited"):
                await later
        finally:
            await bus.close()

    asyncio.run(run())


def test_local_bus_unwritable_report_fails_calls_and_says_why(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    cp = checkpoint("unwritable").checkpoint
    (tmp_path / f"batches-{os.getpid()}.json").mkdir()

    async def run() -> None:
        bus = LocalForwardBus(_identity_load, max_batch=8, memory=1024 * 1024, artifacts=tmp_path)
        try:
            bus.bind(cp)
            arr = np.arange(4, dtype=np.float32)
            [call] = bus.submit([ForwardCall(cp.key, [arr], 1)])
            with pytest.raises(RetryRequested, match="IsADirectoryError"):
                await call
            assert arr.flags.writeable
        finally:
            await bus.close()

    asyncio.run(run())
    assert "etude: agents: IsADirectoryError" in capsys.readouterr().err


def test_local_batch_report_keeps_complete_rows_after_a_partial_append(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cp = checkpoint("report").checkpoint

    append = _BatchReport.append

    def write_partial(report: _BatchReport, flushed: Sequence[Batch]) -> None:
        if report.file.tell() > 1:
            report.file.write(",{")
            report.file.flush()
            raise OSError("fixture append interrupted")
        append(report, flushed)

    monkeypatch.setattr(_BatchReport, "append", write_partial)

    async def run() -> RetryRequested | None:
        bus = LocalForwardBus(_identity_load, max_batch=8, memory=1024 * 1024, artifacts=tmp_path)
        await bus.wait_until_ready()
        bus.bind(cp)
        for inputs in ([1], [2, 3]):
            [call] = bus.submit([ForwardCall(cp.key, list(inputs), len(inputs))])
            assert await call == inputs
        await bus.close()
        return bus.failure

    # The last reply arrived before the append failed; closing still reports the loss.
    failure = asyncio.run(run())
    assert failure is not None
    assert "fixture append interrupted" in str(failure)
    (path,) = tmp_path.glob("batches-*.json")
    (first,) = json.loads(path.read_text())
    assert Batch.model_validate(first).rows == 1


def _load_example_group(path: Path) -> EvalGroup:
    definition = read_experiment(path)
    assert definition.eval is not None
    state = ExperimentState(experiment=definition.name)
    return EvalGroup(
        evaluations=tuple(
            spec
            for each in asked(definition.eval, state)
            for spec in evaluation_group(each.lower(state)).evaluations
        )
    )


def test_direct_and_shared_store_identical_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1. Seeded mirror panel under direct and shared inference.
    small = checkpoint("small")
    mirror = mirror_panel.Mirror(over=small)
    greedy = mirror.model_copy(update={"choice": "greedy"})
    mirror_results: dict[_Transport, list[tuple[object, ...]]] = {}
    transports: tuple[_Transport, ...] = ("direct", "shared")
    for transport in transports:
        monkeypatch.setattr(
            "etude.eval.resources._detect_accelerator",
            lambda t=transport: "cuda" if t == "shared" else "no accelerator detected",
        )
        monkeypatch.setattr(
            "etude.eval.resources.available_cpus", lambda t=transport: 3 if t == "shared" else 1
        )
        root = tmp_path / f"mirror-{transport}"
        selected = job(
            "mirror", Agents(load=mirror_panel.load, build=mirror_panel.build, max_batch=2)
        )
        selected = selected.model_copy(
            update={
                "play": mirror_panel.play,
                "enter": (compose(mirror), compose(greedy)),
                "tournament": selected.tournament.model_copy(
                    update={"config": {}, "configs": (), "games": 2}
                ),
            }
        )
        assert hold_group(group(selected), directory=root)[0].played == 2
        artifacts = root / "grouped/artifacts/agents"
        assert (artifacts / "batches.json").exists() == (transport == "shared")
        db = statsdb("grouped", root)
        try:
            mirror_results[transport] = db.sql(
                "select match, seat, decision, action from choices order by match, decision, seat"
            ).fetchall()
        finally:
            db.close()
    assert mirror_results["direct"] == mirror_results["shared"]
    assert len(mirror_results["direct"]) == 8

    # 2. examples/agents.py under direct and shared inference.
    eval_group = _load_example_group(Path("examples/agents.py"))
    example_results: dict[_Transport, list[tuple[object, ...]]] = {}
    for transport in transports:
        monkeypatch.setattr(
            "etude.eval.resources._detect_accelerator",
            lambda t=transport: "cuda" if t == "shared" else "no accelerator detected",
        )
        monkeypatch.setattr(
            "etude.eval.resources.available_cpus", lambda t=transport: 3 if t == "shared" else 1
        )
        root = tmp_path / f"agents-{transport}"
        results = hold_group(eval_group, directory=root)
        assert [r.played for r in results] == [3, 3]
        artifacts = root / "agents/artifacts/agents"
        reports = [
            GameReport.model_validate_json(path.read_bytes())
            for path in artifacts.glob("game-*.json")
        ]
        assert reports
        if transport == "direct":
            assert all(r.bus.wire_bytes == 0 for r in reports)
            assert list(artifacts.glob("batches-*.json"))
        else:
            assert all(r.bus.wire_bytes > 0 for r in reports)
            assert (artifacts / "batches.json").exists()
        db = statsdb("agents", root)
        try:
            example_results[transport] = db.sql(
                "select run, match, seat, score from scores order by run, match, seat"
            ).fetchall()
        finally:
            db.close()
    assert example_results["direct"] == example_results["shared"]
    assert len(example_results["direct"]) == 12


def test_play_many_submits_eagerly_and_merges_queued_calls_without_a_clock(
    transport: _Transport,
) -> None:
    cp = checkpoint("eager").checkpoint
    first_entered = threading.Event()
    release_first = threading.Event()
    batch_rows: list[int] = []

    def load(ref: CheckpointRef) -> ModelForward:
        def forward(inputs: list[object]) -> list[object]:
            total_rows = sum(int(cast(np.ndarray, x).shape[0]) for x in inputs)
            batch_rows.append(total_rows)
            if len(batch_rows) == 1:
                first_entered.set()
                release_first.wait(timeout=5.0)
            return [cast(np.ndarray, x) + 1.0 for x in inputs]

        return forward

    async def run() -> None:
        async with _open_bus(transport, load, max_batch=8) as bus:
            forwarder = _Forwarder(bus, max_batch=8, eager=True)
            forward = forwarder.bind(cp)
            a = np.array([1.0, 2.0], dtype=np.float32)
            b = np.array([3.0, 4.0], dtype=np.float32)
            c = np.array([5.0, 6.0], dtype=np.float32)

            # Submitting on the call reaches the inference thread before any await.
            pending_a = forward([a], rows=2)
            assert first_entered.wait(timeout=5.0)
            with pytest.raises(ValueError, match="read-only"):
                a[0] = 0.0

            # Game code runs and submits two more calls while forward A is still held.
            pending_b = forward([b], rows=2)
            pending_c = forward([c], rows=2)
            release_first.set()

            [out_a] = await pending_a
            [out_b] = await pending_b
            [out_c] = await pending_c
            assert np.array_equal(cast(np.ndarray, out_a), np.array([2.0, 3.0], dtype=np.float32))
            assert np.array_equal(cast(np.ndarray, out_b), np.array([4.0, 5.0], dtype=np.float32))
            assert np.array_equal(cast(np.ndarray, out_c), np.array([6.0, 7.0], dtype=np.float32))

    asyncio.run(run())
    # Calls b and c arrived during forward A and merged into one 4-row batch.
    assert batch_rows == [2, 4]


def test_play_barrier_runs_other_match_and_accepts_second_call_while_first_is_held(
    transport: _Transport,
) -> None:
    cp = checkpoint("play_overlap").checkpoint
    first_entered = threading.Event()
    release_first = threading.Event()
    calls_seen = 0

    def load(ref: CheckpointRef) -> ModelForward:
        def forward(inputs: list[object]) -> list[object]:
            nonlocal calls_seen
            calls_seen += 1
            if calls_seen == 1:
                first_entered.set()
                release_first.wait(timeout=5.0)
            return [int(str(x)) + 10 for x in inputs]

        return forward

    async def run() -> None:
        async with _open_bus(transport, load, max_batch=8) as bus:
            forwarder = _Forwarder(bus, max_batch=8, eager=False)
            forward = forwarder.bind(cp)
            match2_stepped_while_held = False

            async def match_one() -> list[object]:
                return await forward([1])

            async def match_two() -> list[object]:
                nonlocal match2_stepped_while_held
                assert await asyncio.to_thread(first_entered.wait, 5.0)
                # Another match's game code runs while match 1's forward is held.
                match2_stepped_while_held = True

                async def call_second() -> list[object]:
                    return await forward([2])

                second_task: asyncio.Task[list[object]] = asyncio.create_task(call_second())
                # Let the barrier flush match 2's call to the bus while match 1 is still held.
                await asyncio.sleep(0)
                await asyncio.sleep(0)
                release_first.set()
                return await second_task

            out1, out2 = await asyncio.gather(match_one(), match_two())
            assert match2_stepped_while_held
            assert out1 == [11]
            assert out2 == [12]

    asyncio.run(run())
    assert calls_seen == 2


@pytest.mark.parametrize(
    ("tournament", "mode"), [("vector", "direct"), ("vector_shared", "shared")]
)
def test_vectorized_example_records_both_transports(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tournament: str, mode: _Transport
) -> None:
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 16)
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 8 * 1024**3)
    monkeypatch.setattr("etude.eval.resources._detect_accelerator", lambda: "metal")
    wait_for_games(monkeypatch, processes=2)
    direct, shared = _load_example_group(Path("examples/vectorized.py")).evaluations
    assert {match.key for match in direct.matches}.isdisjoint(match.key for match in shared.matches)
    selected = direct if mode == "direct" else shared
    (result,) = hold_group(EvalGroup(evaluations=(selected,)), directory=tmp_path)
    assert result.played == 8
    artifacts = tmp_path / "vectorized/artifacts/agents"
    reports = [
        GameReport.model_validate_json(path.read_bytes()) for path in artifacts.glob("game-*.json")
    ]
    assert [report.matches for report in reports] == [4, 4]
    batch_files = {path.name for path in artifacts.glob("batches*.json")}
    assert batch_files == (
        {f"batches-{report.pid}.json" for report in reports}
        if mode == "direct"
        else {"batches.json"}
    )
    for report in reports:
        assert report.tournaments == (tournament,)
        assert report.inference == mode
        assert report.imports.heavy == ()
        assert report.bus.calls == report.bus.answers >= 2
        assert report.bus.arrays_copied == report.bus.copied_bytes == 0
        assert report.bus.pickled == report.bus.fallback_calls == 0
        if mode == "direct":
            assert report.bus.arrays == report.bus.calls
            assert report.bus.shared_bytes == report.bus.wire_bytes == 0
        else:
            assert report.bus.shared_bytes > 0
            assert report.bus.wire_bytes > 0


def test_unawaited_play_many_future_on_early_exit_emits_no_warning_and_unlocks(
    transport: _Transport,
) -> None:
    cp_bad = checkpoint("early_bad").checkpoint
    cp_slow = checkpoint("early_slow").checkpoint
    slow_entered = threading.Event()
    release_slow = threading.Event()
    loop_errors: list[dict[str, object]] = []

    def load(ref: CheckpointRef) -> ModelForward:
        if ref.key == cp_bad.key:
            raise ValueError("fixture early load failure")

        def forward(inputs: list[object]) -> list[object]:
            slow_entered.set()
            release_slow.wait(timeout=5.0)
            return ["ok" for _ in inputs]

        return forward

    async def run() -> None:
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda _loop, ctx: loop_errors.append(ctx))
        arr = np.arange(4, dtype=np.float32)
        async with _open_bus(transport, load, max_batch=8) as bus:
            forwarder = _Forwarder(bus, max_batch=8, eager=True)
            bad_forward = forwarder.bind(cp_bad)
            slow_forward = forwarder.bind(cp_slow)

            p1 = bad_forward([1])
            p2 = slow_forward([arr], rows=1)
            assert await asyncio.to_thread(slow_entered.wait, 5.0)
            with pytest.raises(ForwardError, match="fixture early load failure"):
                await p1
            # Exit without awaiting p2 while p2 is still in flight; drop local reference.
            del p2
            forwarder.clear_pending()
            release_slow.set()
            await bus.close()
            await asyncio.sleep(0)
            assert arr.flags.writeable
            [failure] = forwarder.drain_failures()
            assert isinstance(failure, ForwardError) and failure.checkpoint == cp_bad.key
        gc.collect()
        await asyncio.sleep(0)

    asyncio.run(run())
    assert not loop_errors


async def _early_exit_play_many(
    matches: MatchStream,
) -> AsyncIterator[tuple[Match, Tables]]:
    taken = await matches.take(2)
    assert taken
    forward = cast(Forward, taken[0][1][0])
    p1 = forward([1])
    _p2 = forward([2])
    await p1  # raises ForwardError; _p2 is abandoned unawaited
    yield taken[0][0], {"scores": [{"seat": 0, "score": 1}]}


def test_play_many_early_exit_with_unawaited_future_has_clean_stderr(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    cp = checkpoint("boom")
    matches = [Match(players=(cp,), index=index, games=1) for index in range(2)]
    with (
        pytest.raises(EtudeError, match="fixture boom"),
        evaluating(
            environment("early_exit"),
            experiment="early_exit",
            matches=matches,
            run="clean",
            directory=tmp_path,
        ) as active,
    ):
        active.play_many(_early_exit_play_many, agents=Agents(load=_raising_load, max_batch=1))
    stderr = capfd.readouterr().err
    assert "Future exception was never retrieved" not in stderr


class _ExplodingUnpickle:
    def __getstate__(self) -> dict[str, bool]:
        return {"trigger": True}

    def __setstate__(self, state: dict[str, bool]) -> None:
        raise RuntimeError("fixture decode error https://user:topsecret@example.com")


def test_undecodable_reply_fails_only_its_call(transport: _Transport) -> None:
    cp = checkpoint("bad_reply").checkpoint
    other = checkpoint("healthy_reply").checkpoint

    def load(ref: CheckpointRef) -> ModelForward:
        if ref.key == cp.key:
            return lambda inputs: [_ExplodingUnpickle() for _ in inputs]
        return lambda inputs: inputs

    async def run() -> None:
        async with _open_bus(transport, load) as bus:
            bus.bind(cp)
            bus.bind(other)
            arr = np.arange(4, dtype=np.float32)
            broken, healthy = bus.submit(
                [ForwardCall(cp.key, [arr], 1), ForwardCall(other.key, [7], 1)]
            )
            with pytest.raises(ForwardError, match="fixture decode error") as info:
                await asyncio.wait_for(broken, timeout=5)
            assert info.value.checkpoint == cp.key
            assert "topsecret" not in str(info.value)
            assert arr.flags.writeable
            assert await asyncio.wait_for(healthy, timeout=5) == [7]
            [later] = bus.submit([ForwardCall(other.key, [8], 1)])
            assert await asyncio.wait_for(later, timeout=5) == [8]

    asyncio.run(run())


def test_undecodable_request_fails_only_its_call(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 3)
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 2 * 1024**3)
    monkeypatch.setattr("etude.eval.resources._detect_accelerator", lambda: "cuda")
    definition = Agents(load=_identity_load).plain(None)
    placement = place(
        (TournamentQueue(2, streaming=True, uses_checkpoints=True),), loader=definition
    )
    cp = checkpoint("bad_request").checkpoint
    other = checkpoint("other_request").checkpoint

    async def run(address: str) -> None:
        healthy = await ShmForwardBus.connect(address)
        broken = await ShmForwardBus.connect(address)
        try:
            healthy.bind(cp)
            broken.bind(cp)
            broken.bind(other)
            [before] = healthy.submit([ForwardCall(cp.key, [1], 1)])
            assert await asyncio.wait_for(before, timeout=5) == [1]
            arr = np.arange(4, dtype=np.float32)
            bad, pending = broken.submit(
                [ForwardCall(cp.key, [_ExplodingUnpickle()], 1), ForwardCall(other.key, [arr], 1)]
            )
            with pytest.raises(
                ForwardError, match="agent request failed to decode: .*fixture decode error"
            ) as info:
                await asyncio.wait_for(bad, timeout=5)
            assert info.value.checkpoint == cp.key
            assert "topsecret" not in str(info.value)
            [output] = await asyncio.wait_for(pending, timeout=5)
            np.testing.assert_array_equal(output, arr)
            assert arr.flags.writeable
            [later] = broken.submit([ForwardCall(other.key, [3], 1)])
            assert await asyncio.wait_for(later, timeout=5) == [3]
            [after] = healthy.submit([ForwardCall(cp.key, [2], 1)])
            assert await asyncio.wait_for(after, timeout=5) == [2]
        finally:
            await broken.close()
            await healthy.close()

    with resources(tmp_path) as owned, running_agents(definition, None, owned, placement) as agent:
        asyncio.run(run(agent.address))


async def _broken_request_play(match: Match, agents: Sequence[Forward]) -> Tables:
    await agents[0]([_ExplodingUnpickle()])
    return {"scores": [{"seat": 0, "score": 0}]}


async def _retry_after_forward(match: Match, agents: Sequence[Forward]) -> Tables:
    assert await agents[0]([1]) == [1]
    raise RetryRequested("fixture game interrupted after inference")


def test_shared_batch_report_is_retained_on_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 3)
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 2 * 1024**3)
    monkeypatch.setattr("etude.eval.resources._detect_accelerator", lambda: "cuda")
    agents = Agents(load=_identity_load)
    interrupted = job("interrupted", agents, _retry_after_forward)
    sibling = job("sibling", agents)
    with pytest.raises(RetryRequested, match="fixture game interrupted after inference"):
        hold_group(group(interrupted, sibling), directory=tmp_path)
    batches = json.loads((tmp_path / "grouped/artifacts/agents/batches.json").read_bytes())
    assert batches and sum(batch["rows"] for batch in batches) >= 1


def test_shared_decode_error_stops_only_its_tournament(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 3)
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 2 * 1024**3)
    monkeypatch.setattr("etude.eval.resources._detect_accelerator", lambda: "cuda")
    agents = Agents(load=_identity_load)
    broken = job("broken", agents, _broken_request_play)
    healthy = job("healthy", agents)
    with pytest.raises(EtudeError, match="agent request failed to decode"):
        hold_group(group(broken, healthy), directory=tmp_path)

    db = statsdb("grouped", tmp_path)
    try:
        assert db.sql("select state from runs order by state").fetchall() == [
            ("failed",),
            ("finished",),
        ]
        assert db.sql("select retry from matches where state = 'failed'").fetchall() == [(False,)]
        assert db.sql("select score from scores").fetchall() == [(1,), (1,)]
    finally:
        db.close()


def test_spawned_shared_bus_warm_arrays_use_the_arena(tmp_path: Path) -> None:
    definition = Agents(load=_readonly_echo_load).plain(None)
    placement = place((TournamentQueue(1, uses_checkpoints=True),), loader=definition)
    ref = checkpoint("shared").checkpoint

    async def run(address: str) -> None:
        bus = await ShmForwardBus.connect(address)
        bus.bind(ref)
        value = np.arange(4096, dtype=">f4").reshape(64, 64)[:, ::2]

        async def echo(item: object) -> object:
            [future] = bus.submit([ForwardCall(ref.key, [item], 32)])
            [output] = await asyncio.wait_for(future, 5)
            return output

        def check(output: object) -> None:
            assert isinstance(output, np.ndarray)
            np.testing.assert_array_equal(output, value)
            assert output.flags.writeable and output.base is None
            assert output.dtype == value.dtype

        try:
            check(await echo(value))  # The first reply teaches the reservation size.
            initial = bus.report()
            check(await echo(value))
            typed = bus.report()
            assert typed.pickled == 0
            assert typed.shared_bytes - initial.shared_bytes == 2 * value.nbytes
            assert typed.wire_bytes - initial.wire_bytes < 1024

            nested = np.ascontiguousarray(value)
            nested.flags.writeable = False
            reply = await echo({"tensor": nested})
            assert isinstance(reply, dict)
            check(reply["tensor"])
            both = bus.report()
            assert both.pickled == 1
            assert both.shared_bytes - typed.shared_bytes == 2 * value.nbytes
            assert both.wire_bytes - typed.wire_bytes < 1024
            assert both.fallback_calls == 0
            assert both.calls == both.answers == 3
        finally:
            await bus.close()

    with resources(tmp_path) as owned, running_agents(definition, None, owned, placement) as agent:
        assert agent.process.pid != os.getpid()
        asyncio.run(run(agent.address))


def test_shared_array_layouts_preserve_values_and_ownership() -> None:
    ref = checkpoint("layouts").checkpoint
    annotated = np.dtype("f4", metadata={"name": "units"})
    values = [
        np.array([True, False]),
        np.array([1.5, 2], dtype="f2"),
        np.array(3, dtype=">i4"),
        np.empty((0, 2), dtype="i8"),
        np.empty((2, 0), dtype="f4"),
        np.arange(12, dtype="i2").reshape(3, 4).T,
        np.arange(6)[::2],
        np.array(["2026-01-01"], dtype="datetime64[D]"),
        np.array([(1, 2)], dtype=[("a", "i4"), ("b", "i4")]),
        np.array([1], dtype=annotated),
        np.array(["row", {"x": "y"}], dtype=object),
        np.ma.array([1, 2], mask=[False, True]),
    ]

    async def run() -> None:
        async with _open_bus("shared", _readonly_echo_load) as bus:
            bus.bind(ref)
            for value in values:
                for _ in range(2):
                    [answer] = bus.submit([ForwardCall(ref.key, [value], 1)])
                    [output] = await asyncio.wait_for(answer, 5)
                    assert isinstance(output, np.ndarray)
                    np.testing.assert_array_equal(output, value)
                    assert output.dtype == value.dtype
                    assert output.dtype.metadata == value.dtype.metadata
                    assert output.flags.writeable and output.base is None
                    if isinstance(value, np.ma.MaskedArray):
                        assert isinstance(output, np.ma.MaskedArray)
                        np.testing.assert_array_equal(output.mask, value.mask)

    asyncio.run(run())


@pytest.mark.skipif(sys.platform != "linux", reason="Linux memfd seals")
def test_memfd_stays_sealed_when_python_omits_constants(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("F_ADD_SEALS", "F_SEAL_SHRINK", "F_SEAL_GROW"):
        monkeypatch.delattr(fcntl, name, raising=False)

    size = mmap.PAGESIZE
    fd = _open_segment(size)
    try:
        for attempted_size in (0, 2 * size):
            with pytest.raises(PermissionError):
                os.ftruncate(fd, attempted_size)
        assert os.fstat(fd).st_size == size
        with mmap.mmap(fd, size) as mapping:
            mapping[0] = 42
            assert mapping[0] == 42
    finally:
        os.close(fd)


@pytest.mark.parametrize("error", [errno.ENOSPC, errno.ENOMEM, errno.EFBIG, errno.EPERM])
def test_shared_allocation_refusal_keeps_one_serialization_and_counts_inline_bytes(
    monkeypatch: pytest.MonkeyPatch, error: int
) -> None:
    def refuse(size: int) -> int:
        raise OSError(error, "fixture allocation refusal")

    monkeypatch.setattr("etude.eval.shm_bus._open_segment", refuse)
    ref = checkpoint("fallback").checkpoint
    value = np.arange(2048, dtype="f4")
    _CountedValue.serializations = 0

    def load(ref: CheckpointRef) -> ModelForward:
        return lambda inputs: [_CountedValue(cast(list[np.ndarray], item)[0]) for item in inputs]

    async def run() -> BusReport:
        async with _open_bus("shared", load) as bus:
            bus.bind(ref)
            [answer] = bus.submit([ForwardCall(ref.key, [_CountedValue(value)], 1)])
            [output] = await asyncio.wait_for(answer, 5)
            np.testing.assert_array_equal(output, [value])
            return await bus.close()

    report = asyncio.run(run())
    assert _CountedValue.serializations == 2
    assert report.calls == report.answers == report.fallback_calls == report.pickled == 1
    assert report.wire_bytes > 2 * value.nbytes
    assert report.shared_bytes == 0


class _CountedValue:
    serializations = 0

    def __init__(self, array: np.ndarray) -> None:
        self.array = array

    def __reduce__(self) -> tuple[type[list[object]], tuple[list[np.ndarray]]]:
        type(self).serializations += 1
        return list, ([self.array],)


def _growing_reply_load(ref: CheckpointRef) -> ModelForward:
    return lambda inputs: [np.arange(int(str(size)), dtype="f4") for size in inputs]


@pytest.mark.parametrize("cap", [None, 512])
def test_shared_reply_overflow_learns_size_up_to_cap(
    monkeypatch: pytest.MonkeyPatch, cap: int | None
) -> None:
    if cap is not None:
        monkeypatch.setattr("etude.eval.shm_bus._MAX_RESERVATION", cap)
    ref = checkpoint("growing").checkpoint

    async def run() -> BusReport:
        async with _open_bus("shared", _growing_reply_load) as bus:
            bus.bind(ref)
            for size in (10, 3000, 3000):
                [answer] = bus.submit([ForwardCall(ref.key, [size], 1)])
                [output] = await asyncio.wait_for(answer, 5)
                np.testing.assert_array_equal(output, np.arange(size, dtype="f4"))
            return await bus.close()

    report = asyncio.run(run())
    assert report.calls == report.answers == 3
    assert report.fallback_calls == (1 if cap is None else 2)
    assert report.shared_bytes == (3000 * 4 if cap is None else 0)


def _receive_call(peer: _Peer, calls: list[_ReceivedCall], frame: _Frame) -> None:
    call = peer.receive(frame)
    if call is not None:
        assert isinstance(call, _ReceivedCall)
        calls.append(call)


def test_shared_descriptor_on_partial_frame_and_multiple_segments(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class PartialWrite(socket.socket):
        split = True
        blocked = False

        def sendmsg(
            self,
            buffers: Iterable[Buffer],
            ancdata: Iterable[tuple[int, int, Buffer]] = (),
            flags: int = 0,
            address: object = None,
            /,
        ) -> int:
            assert address is None
            if self.split:
                self.split = False
                self.blocked = True
                buffers = [memoryview(next(iter(buffers)))[:1]]
            return super().sendmsg(buffers, ancdata, flags)

        def send(self, data: Buffer, flags: int = 0, /) -> int:
            if self.blocked:
                self.blocked = False
                raise BlockingIOError
            return super().send(data, flags)

    monkeypatch.setattr("etude.eval.shm_bus._MIN_SEGMENT", 128)

    async def run() -> None:
        tx, rx = socket.socketpair()
        bus = ShmForwardBus(PartialWrite(fileno=tx.detach()))
        peer = _Peer(rx)
        ref = checkpoint("partial").checkpoint
        bus.bind(ref)
        seen_segments: list[int] = []
        calls: list[_ReceivedCall] = []

        def receive(frame: _Frame) -> None:
            if frame.tag == _SEGMENT:
                assert frame.fd is not None and not os.get_inheritable(frame.fd)
                seen_segments.append(frame.id)
            _receive_call(peer, calls, frame)

        try:
            value = np.arange(16, dtype="f4")  # One 64-byte span.
            requests = [ForwardCall(ref.key, [value], 1)] * 3
            answers = bus.submit(requests)
            peer.channel.read(receive)
            assert not seen_segments and not calls
            bus._write()
            peer.channel.read(receive)
            assert seen_segments == [1, 2]
            assert len(peer.checkpoints) == 1
            assert len(calls) == 3
            for call in calls:
                peer.channel.queue(call.encode(call.id, ForwardOutcome(ref.key, call.inputs)))
            peer.channel.write()
            for answer in answers:
                [output] = await asyncio.wait_for(answer, 5)
                np.testing.assert_array_equal(output, value)

            assert bus._arena.live_bytes == 0
            # Larger learned reply reservations still fit without another segment.
            answers = bus.submit(requests)
            peer.channel.read(receive)
            assert len(calls) == 6 and seen_segments == [1, 2]
            for answer in answers:
                answer.cancel()
        finally:
            peer.close()
            await bus.close()

    asyncio.run(run())


def test_shared_truncated_descriptor_closes_received_fds() -> None:
    class Truncated(socket.socket):
        def recvmsg(
            self, bufsize: int, ancbufsize: int = 0, flags: int = 0
        ) -> tuple[bytes, list[tuple[int, int, bytes]], int, None]:
            return (
                b"\x01",
                [(socket.SOL_SOCKET, socket.SCM_RIGHTS, fd_array("i", [received]).tobytes())],
                socket.MSG_CTRUNC,
                None,
            )

    sender, receiver = socket.socketpair()
    with sender, receiver:
        received = os.dup(sender.fileno())
        with Truncated(fileno=receiver.detach()) as sock:
            channel = _Channel(sock)
            with pytest.raises(ValueError, match="truncated forward descriptor"):
                channel.read(lambda frame: pytest.fail("truncated frame was delivered"))
            with pytest.raises(OSError) as closed:
                os.fstat(received)
            assert closed.value.errno == errno.EBADF


def test_shared_cancel_keeps_span_and_peer_close_keeps_retained_view() -> None:
    async def run() -> None:
        game, agent = socket.socketpair()
        bus = ShmForwardBus(game)
        peer = _Peer(agent)
        ref = checkpoint("spans").checkpoint
        bus.bind(ref)
        calls: list[_ReceivedCall] = []
        try:
            first, second = (np.full(16, value, dtype="f4") for value in (1, 2))
            [cancelled] = bus.submit([ForwardCall(ref.key, [first], 1)])
            cancelled.cancel()
            [following] = bus.submit([ForwardCall(ref.key, [second], 1)])
            peer.channel.read(lambda frame: _receive_call(peer, calls, frame))
            assert len(calls) == 2
            assert len(peer.checkpoints) == len(peer.segments) == 1
            first_call, second_call = calls
            [view] = first_call.inputs
            assert isinstance(view, np.ndarray) and not view.flags.writeable
            np.testing.assert_array_equal(view, first)
            [next_view] = second_call.inputs
            np.testing.assert_array_equal(next_view, second)

            for call in calls:
                peer.channel.queue(call.encode(call.id, ForwardOutcome(ref.key, call.inputs)))
            peer.channel.write()
            [output] = await asyncio.wait_for(following, 5)
            np.testing.assert_array_equal(output, second)
            assert first.flags.writeable and second.flags.writeable
            assert bus._arena.live_bytes == 0

            mapping = weakref.ref(peer.segments[1])
            calls.clear()
            del call, first_call, second_call, next_view
            peer.close()
            assert mapping() is not None
            np.testing.assert_array_equal(view, first)
            del view
            assert mapping() is None
        finally:
            peer.close()
            await bus.close()

    asyncio.run(run())


def test_shared_failed_pack_releases_tentative_span(monkeypatch: pytest.MonkeyPatch) -> None:
    write = _Payload.write
    ref = checkpoint("pack").checkpoint

    def fail_once(payload: _Payload, mapping: mmap.mmap, start: int) -> None:
        monkeypatch.setattr(_Payload, "write", write)
        raise ValueError("fixture packing error")

    async def run() -> None:
        async with _open_bus("shared", _identity_load) as bus:
            assert isinstance(bus, ShmForwardBus)
            bus.bind(ref)
            value = np.arange(16)
            monkeypatch.setattr(_Payload, "write", fail_once)
            bad, good = bus.submit([ForwardCall(ref.key, [value], 1)] * 2)
            with pytest.raises(ForwardError, match="fixture packing error"):
                await bad
            [output] = await asyncio.wait_for(good, 5)
            np.testing.assert_array_equal(output, value)
            assert value.flags.writeable
            assert bus._arena.live_bytes == 0
            assert len(bus._arena.segments) == 1

    asyncio.run(run())


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ("encode_output", "could not encode outputs"),
        ("decode_output", "agent reply failed to decode"),
    ],
)
def test_shared_merged_bad_reply_preserves_sibling(value: str, message: str) -> None:
    ref = checkpoint("merged").checkpoint

    async def run() -> None:
        sockets = [socket.socketpair() for _ in range(2)]
        buses = [ShmForwardBus(game) for game, _ in sockets]
        peers = [_Peer(agent) for _, agent in sockets]
        batches = _Batches[bytes](wire_failures, 2, 1024)
        answers = []
        try:
            for bus, peer, item in zip(buses, peers, (value, 7), strict=True):
                bus.bind(ref)
                [answer] = bus.submit([ForwardCall(ref.key, [item], 1)])
                answers.append(answer)
                requests: list[_ReceivedCall] = []
                peer.channel.read(lambda frame: _receive_call(peer, requests, frame))
                [request] = requests
                batches.add(
                    peer.channel.queue,
                    request.id,
                    request.checkpoint,
                    request.inputs,
                    request.rows,
                    encode=request.encode,
                    peer=peer,
                )
            [batch] = batches.flush()
            assert (batch.rows, batch.requests, batch.forward_calls, batch.loads) == (2, 2, 1, 1)
            for peer in peers:
                peer.channel.write()
            bad, good = answers
            with pytest.raises(ForwardError, match=message):
                await asyncio.wait_for(bad, 5)
            assert await asyncio.wait_for(good, 5) == [7]
        finally:
            for peer in peers:
                peer.close()
            for bus in buses:
                await bus.close()

    asyncio.run(run())


def test_shared_peer_loss_during_merged_forward_releases_its_queued_work(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    checkpoint_ref = checkpoint("merged").checkpoint
    abandoned = checkpoint("abandoned").checkpoint
    staged, submitted, forwarding, disconnected = (threading.Event() for _ in range(4))
    retired: list[_Peer] = []
    flush = _Batches.flush

    def flush_merged(batches: _Batches[bytes], queue_wait_seconds: float = 0) -> list[Batch]:
        if abandoned.key not in batches.pending:
            return flush(batches, queue_wait_seconds)
        calls = batches.pending[checkpoint_ref.key]
        if len(calls) == 1:
            assert not staged.is_set(), "the sibling request did not reach the agent"
            staged.set()
            assert submitted.wait(5)
            return []  # Take the sibling's readable socket on the next selector turn.
        peer = cast(_Peer, calls[0].peer)
        assert peer.segments and batches.pending[abandoned.key][0].peer is peer
        result = flush(batches, queue_wait_seconds)
        assert not peer.segments
        retired.append(peer)
        return result

    def load(ref: CheckpointRef) -> ModelForward:
        def forward(inputs: list[object]) -> list[object]:
            if len(inputs) == 2:
                forwarding.set()
                assert disconnected.wait(5)
            return inputs

        return forward

    monkeypatch.setattr(_Batches, "flush", flush_merged)

    async def play(address: str) -> None:
        healthy = await ShmForwardBus.connect(address)
        try:
            healthy.bind(checkpoint_ref)
            value = np.arange(16, dtype="f4")
            [warm] = healthy.submit([ForwardCall(checkpoint_ref.key, [value], 1)])
            await asyncio.wait_for(warm, 5)
            broken = await ShmForwardBus.connect(address)
            try:
                broken.bind(checkpoint_ref)
                broken.bind(abandoned)
                for answer in broken.submit(
                    [ForwardCall(ref.key, [value], 1) for ref in (checkpoint_ref, abandoned)]
                ):
                    answer.cancel()
                assert await asyncio.to_thread(staged.wait, 5)
                [sibling] = healthy.submit([ForwardCall(checkpoint_ref.key, [value + 1], 1)])
                submitted.set()
                assert await asyncio.to_thread(forwarding.wait, 5)
            finally:
                await broken.close()
                disconnected.set()
            [output] = await asyncio.wait_for(sibling, 5)
            np.testing.assert_array_equal(output, value + 1)
            [after] = healthy.submit([ForwardCall(checkpoint_ref.key, [value + 2], 1)])
            [output] = await asyncio.wait_for(after, 5)
            np.testing.assert_array_equal(output, value + 2)
        finally:
            await healthy.close()

    with TemporaryDirectory(dir="/tmp", prefix="etude-bus-") as scratch:
        address = scratch + "/agents.sock"
        parent, child = Pipe()
        with parent, child:
            agent = threading.Thread(
                target=_run_agents, args=(address, load, None, 2, 1024, child, str(tmp_path))
            )
            agent.start()
            try:
                assert parent.poll(5) and parent.recv() is None
                asyncio.run(play(address))
            finally:
                submitted.set()
                disconnected.set()
                parent.send(None)
                agent.join(5)
            assert not agent.is_alive()

    assert len(retired) == 1
    report = json.loads((tmp_path / "batches.json").read_bytes())
    assert [(batch["checkpoint"], batch["requests"], batch["loads"]) for batch in report] == [
        (checkpoint_ref.key, 1, 1),
        (checkpoint_ref.key, 2, 0),
        (checkpoint_ref.key, 1, 0),
    ]


def test_shared_stalled_peer_allows_sibling_forward_and_shutdown() -> None:
    encoded_large_reply = threading.Event()

    class Reply:
        def __reduce__(self) -> tuple[type[bytes], tuple[bytes]]:
            encoded_large_reply.set()
            return bytes, (b"x" * (256 * 1024),)

    def load(ref: CheckpointRef) -> ModelForward:
        return lambda inputs: [Reply() if item == "large" else item for item in inputs]

    ref = checkpoint("stalled").checkpoint
    with TemporaryDirectory(dir="/tmp", prefix="etude-bus-") as scratch:
        address = scratch + "/agents.sock"
        parent, child = Pipe()
        with parent, child:
            server = threading.Thread(
                target=_run_agents, args=(address, load, None, 8, 1024, child, scratch)
            )
            server.start()

            async def run() -> None:
                paused: ShmForwardBus | None = None
                healthy: ShmForwardBus | None = None
                try:
                    assert parent.poll(5)
                    assert parent.recv() is None
                    paused = await ShmForwardBus.connect(address)
                    asyncio.get_running_loop().remove_reader(paused._channel.sock)
                    paused.bind(ref)
                    [large] = paused.submit([ForwardCall(ref.key, ["large"], 1)])
                    large.cancel()
                    assert await asyncio.to_thread(encoded_large_reply.wait, 5)
                    healthy = await ShmForwardBus.connect(address)
                    healthy.bind(ref)
                    [small] = healthy.submit([ForwardCall(ref.key, [7], 1)])
                    assert await asyncio.wait_for(small, 5) == [7]
                    parent.send(None)
                    await asyncio.to_thread(server.join, 5)
                    assert not server.is_alive()
                finally:
                    if healthy is not None:
                        await healthy.close()
                    if paused is not None:
                        await paused.close()

            try:
                asyncio.run(run())
            finally:
                if server.is_alive():
                    parent.send(None)
                    server.join(5)


def test_shared_cold_typed_reply_imports_numpy_on_demand() -> None:
    # A zero-size array needs no reserved reply span, even on the first call.
    ref = checkpoint("cold").checkpoint
    payload = _stage([np.empty((0, 2), dtype="f4")])
    reply = _frame(_REPLY, 1, ref.key, _REPLY_INFO.pack(0, 0, False), payload.control)
    program = """
import asyncio
import socket
import sys

from etude.checkpoints import CheckpointRef
from etude.eval.bus import ForwardCall
from etude.eval.shm_bus import ShmForwardBus

async def run() -> None:
    game, agent = socket.socketpair()
    ref = CheckpointRef.model_validate_json(sys.argv[1])
    bus = ShmForwardBus(game)
    try:
        assert "numpy" not in sys.modules
        bus.bind(ref)
        [answer] = bus.submit([ForwardCall(ref.key, [1], 1)])
        agent.sendall(bytes.fromhex(sys.argv[2]))
        [output] = await asyncio.wait_for(answer, 5)
        assert "numpy" in sys.modules
        assert output.shape == (0, 2)
        assert output.flags.writeable and output.base is None
        assert bus.report().shared_bytes == 0
    finally:
        agent.close()
        await bus.close()

asyncio.run(run())
"""
    subprocess.run(
        [sys.executable, "-c", program, ref.model_dump_json(), reply.hex()],
        check=True,
        timeout=10,
    )


class _OpaqueReply:
    def __init__(self, value: float) -> None:
        self.array = np.full(16, value, dtype="f4")


def test_shared_pickle_reply_detaches_buffers_hidden_in_opaque_objects() -> None:
    ref = checkpoint("opaque").checkpoint

    def load(ref: CheckpointRef) -> ModelForward:
        return lambda inputs: [_OpaqueReply(float(str(value))) for value in inputs]

    async def run() -> None:
        async with _open_bus("shared", load) as bus:
            bus.bind(ref)
            retained = []
            for index in (0, 1, 2):
                [answer] = bus.submit([ForwardCall(ref.key, [index], 1)])
                [reply] = await asyncio.wait_for(answer, 5)
                assert isinstance(reply, _OpaqueReply)
                retained.append(reply)
            np.testing.assert_array_equal(retained[1].array, np.full(16, 1, dtype="f4"))
            assert (await bus.close()).shared_bytes == 2 * retained[1].array.nbytes

    asyncio.run(run())
