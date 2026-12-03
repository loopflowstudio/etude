"""Explicitly publish one canonical run after a receiver outage.

Read the controller's allocation before reaching storage or the server. Use a
fresh repair grant for the original attempt and the normal evidence routes
for its files. The scheduler and browser never run this operation.
"""

from __future__ import annotations

import re
import time
from collections import deque
from contextlib import closing, suppress
from dataclasses import dataclass
from hashlib import sha256
from http.client import HTTPException
from itertools import pairwise
from pathlib import Path

from etude.block_file import parse, select
from etude.carriage import EVAL_BLOCK_PACK, open_regular_file
from etude.deadline import limit_time, remaining
from etude.errors import LauncherError
from etude.eval.block import Block
from etude.home import home
from etude.identity import run_address
from etude.launch.database import Database, launcher_file
from etude.launch.logging import LIMIT, TRUNCATED, Console
from etude.launch.records import RunAttempt
from etude.launch.schemas import AttemptRecord, build_exit, describe_attempt
from etude.publisher import LOCAL_ATTEMPT
from etude.push import (
    MAX_FILE_BYTES,
    AttemptContext,
    AttemptExit,
    BlockObject,
    ConsoleObservation,
    ServerGrantTarget,
    ServerSigner,
    SupersededAttempt,
    loopback,
    post_block,
    post_exit,
    post_file,
    split_run_key,
    validate_storage_root,
)
from etude.records import RunOutcome, RunRecord, RunWriter
from etude.storage import DirectoryStorage, ObjectVersion, Storage, storage_from_uri

__all__ = ("publish",)


@dataclass(frozen=True)
class _Allocation:
    uid: str
    attempt: RunAttempt
    context: AttemptContext
    root: str | None
    region: str | None


def publish(
    root: str | None = None, *, run: str | None = None, timeout: float | None = None
) -> str:
    """Publish one run's retained records and return its hosted UID."""
    signer = ServerSigner.configured()
    if signer is None:
        raise LauncherError("set ETUDE_SERVER_URL and ETUDE_SERVER_KEY to publish a run")
    try:
        with limit_time(timeout):
            return _publish(signer, root, run)
    except SupersededAttempt:
        raise LauncherError("the server already has a newer attempt for this run") from None
    except (ValueError, OSError, HTTPException) as error:
        raise LauncherError(str(error)) from None


def _load_allocation(run: str) -> _Allocation:
    with closing(Database(launcher_file(home()))) as db, db.reading():
        declaration = db.run(run)
        attempts = db.attempts(run=run)
        if not attempts or declaration.uid is None:
            raise LauncherError(f"{run} has no allocated attempt with a run UID")
        attempt = attempts[-1]
        session = db.session(attempt.session)
        name = db.session_storage(session)
        root = region = None
        if name is not None:
            place = db.storage(name)
            root, region = f"{place.uri}/{attempt.run}", place.region
        elif db.machine(session.machine).kind == "local":
            # The local pool's courier delivers beside its sessions, as the scheduler's grant says.
            root = (home() / "track" / attempt.run).resolve().as_uri()
        return _Allocation(
            uid=declaration.uid,
            attempt=attempt,
            context=describe_attempt(session, declaration),
            root=root,
            region=region,
        )


def _normalize_root(root: str) -> str:
    if root.startswith("file://"):
        directory = storage_from_uri(root)
        assert isinstance(directory, DirectoryStorage)
        root = directory.root.resolve().as_uri()
    elif not root.startswith(("s3://", "r2://")):
        root = Path(root).resolve().as_uri()
    return validate_storage_root(root.rstrip("/"))


def _publish(signer: ServerSigner, root: str | None, run: str | None) -> str:
    allocation = _load_allocation(run) if run is not None else None
    region = None
    if allocation is not None:
        if allocation.root is not None:
            if root is not None and _normalize_root(root) != _normalize_root(allocation.root):
                raise LauncherError(
                    f"the controller records {allocation.attempt.run} at {allocation.root}"
                )
            root = allocation.root
            region = allocation.region
        elif root is None or root.startswith(("s3://", "r2://")):
            raise LauncherError(
                "this attempt records to its machine's disk; supply its retained run directory"
            )
    if root is None:
        raise LauncherError("supply a run directory or bucket URI, or select a run with --run")
    root = _normalize_root(root)
    source = storage_from_uri(root, region=region)
    body: bytes | None
    record: RunRecord | None
    try:
        body = _read(source, "run.json", 0, MAX_FILE_BYTES + 1)
    except FileNotFoundError:
        if allocation is None:
            raise
        # A job can exit before it declares tracking. Only the ledger can speak for it.
        body = None
        record = None
        address, uid = allocation.attempt.run, allocation.uid
    else:
        if len(body) > MAX_FILE_BYTES:
            raise LauncherError("run.json exceeds the server's file limit")
        record = RunRecord.model_validate_json(body)
        stored_uid = record.uid
        if stored_uid is None or (allocation is not None and stored_uid != allocation.uid):
            raise LauncherError("stored run.json does not match the run UID")
        uid = stored_uid
        address = run_address(record.id, record.experiment)
        if run is not None and address != run:
            raise LauncherError("stored run.json does not match the run address")
    attempt: RunAttempt | None
    exited: AttemptExit | None
    if allocation is not None:
        attempt = allocation.attempt
        context = allocation.context
        exited = _stored_exit(source if record is not None else None, attempt, context)
    else:
        attempt = None
        exited = None
        context = AttemptContext(
            machine="stored run",
            hardware=None,
            max_attempts=None,
            until=None,
            source=None,
            config=None,
        )
    if record is None and exited is None:
        raise LauncherError(
            "the run has no retained run.json and the controller has no recorded exit"
        )
    shared = not root.startswith("file://") or loopback(signer.origin)
    target = signer.issue(
        run=address,
        run_uid=uid,
        attempt=attempt.id if attempt else _local_attempt(source, uid),
        attempt_number=attempt.number if attempt else None,
        expires=int(time.time()) + 3600,
        context=context,
        storage_root=root if record and shared else None,
        repair=True,
    )
    if record is None or body is None:
        assert exited is not None
        post_exit(target, exited, seconds=None)
        return uid
    versions = source.versions("")
    version = _version(versions, "run.json")
    assert version.modified is not None
    post_file(target, "run.json", body, version.modified, seconds=None)
    if exited is not None:
        post_exit(target, exited, seconds=None)
    _publish_files(target, source, record, versions, attempt.id if attempt else None)
    return uid


def _local_attempt(source: Storage, uid: str) -> str:
    if isinstance(source, DirectoryStorage):
        with suppress(FileNotFoundError):
            attempt = _read(source, LOCAL_ATTEMPT, 0, 33).decode()
            if not re.fullmatch(r"[0-9a-f]{32}", attempt):
                raise LauncherError("invalid local server attempt marker")
            return attempt
    # A root that never had a live publisher can be imported and replayed.
    return f"stored-{uid}"


def _stored_exit(
    source: Storage | None, attempt: RunAttempt, context: AttemptContext
) -> AttemptExit | None:
    if attempt.finished_at is None:
        return None
    receipt = None
    if source is not None and not isinstance(source, DirectoryStorage):
        with suppress(FileNotFoundError):
            receipt = AttemptRecord.model_validate_json(source.get(f"attempts/{attempt.id}.json"))
    return build_exit(
        attempt,
        attempt,
        context,
        started_at=receipt.started_at if receipt else None,
        console=_console(source, attempt.id, receipt) if source and receipt else None,
    )


def _console(source: Storage, attempt: str, receipt: AttemptRecord) -> ConsoleObservation | None:
    ends = receipt.log_ends
    if ends is None:
        return None
    end = ends[-1] if ends else 0
    start = max(0, end - LIMIT)
    skip_partial = start > 0
    lines = deque[str](maxlen=500)
    count = 0

    def retain(line: str) -> None:
        nonlocal count
        count += 1
        lines.append(line)

    console = Console("job", retain=retain)
    for key, (first, last) in zip(receipt.log_pieces(attempt), pairwise((0, *ends)), strict=True):
        offset = max(first, start)
        if last <= offset:
            continue
        chunk = source.get_range(key, offset - first, last - offset)
        if len(chunk) != last - offset:
            raise LauncherError("stored attempt log is shorter than its receipt")
        if skip_partial:
            _, newline, chunk = chunk.partition(b"\n")
            skip_partial = not newline
        console.write(chunk)
    complete = receipt.exited is not None and receipt.delivered
    if complete:
        console.write(b"", final=True)
    return ConsoleObservation(
        position=end,
        body="\n".join(lines),
        gaps=start > 0 or count > len(lines) or any(TRUNCATED in line for line in lines),
        complete=complete,
    )


def _read(source: Storage, key: str, start: int, length: int) -> bytes:
    remaining()
    if isinstance(source, DirectoryStorage):
        with open_regular_file(source.root / key) as stream:
            stream.seek(start)
            return stream.read(length)
    return source.get_range(key, start, length)


def _version(versions: dict[str, str], key: str) -> ObjectVersion:
    version = versions.get(key)
    if (
        isinstance(version, ObjectVersion)
        and version.modified is not None
        and version.size is not None
    ):
        return version
    raise LauncherError(f"{key} is missing from the run's storage listing")


def _publish_files(
    target: ServerGrantTarget,
    source: Storage,
    record: RunRecord,
    versions: dict[str, str],
    attempt: str | None,
) -> None:
    files: list[str] = []
    metrics = []
    seals: list[str] = []
    outcomes: list[str] = []
    members = {m for m in record.members or () if m + "/run.json" in versions}
    for key in sorted(versions):
        if key == "run.json":
            continue
        try:
            member, name = split_run_key(key)
        except ValueError:
            continue
        if member and member not in members:
            continue
        if name.startswith("blocks/"):
            seals.append(key)
        elif metric := parse(key):
            metrics.append(metric)
        elif name == "outcome.json":
            outcomes.append(key)
        else:
            files.append(key)
    # Publish declarations and prerequisites before the seals that need them.
    files.sort(key=lambda key: key.rpartition("/")[2] != "run.json")
    writers: set[str] = set()
    for key in (
        *files,
        *(metric.key for metric in select(metrics)),
        *seals,
        *outcomes,
    ):
        version = _version(versions, key)
        assert version.size is not None and version.modified is not None
        if version.size > MAX_FILE_BYTES:
            raise LauncherError(f"{key} exceeds the server's file limit")
        body = _read(source, key, 0, version.size + 1)
        if len(body) != version.size:
            raise LauncherError(f"{key} changed during publication")
        member, name = split_run_key(key)
        if attempt is not None:
            if name.startswith("metrics/") and name.endswith(".json"):
                if RunWriter.model_validate_json(body).attempt == attempt:
                    writers.add(key)
            if name == "outcome.json":
                outcome = RunOutcome.model_validate_json(body)
                prefix = member + "/" if member else ""
                # A reused bucket root can still hold a prior attempt's mutable outcome.
                if f"{prefix}metrics/{outcome.writer}.json" not in writers:
                    continue
        if not name.startswith("blocks/"):
            post_file(target, key, body, version.modified, seconds=None)
            continue
        if target.storage_root is None:
            raise LauncherError("publish evaluation objects from a bucket the server can read")
        block = Block.model_validate_json(body, context={"experiment": record.experiment})
        folder = key.rsplit("/", 1)[0]
        tournament = f"{member}/tournament.json" if member else "tournament.json"
        objects = tuple(
            _locate(
                source,
                f"{folder}/{name}",
                versions,
                block.pack.sha256 if name == EVAL_BLOCK_PACK and block.pack else None,
            )
            for name in block.files
        )
        post_block(
            target,
            key,
            body,
            version.modified,
            objects,
            requires_tournament=tournament in versions,
            seconds=None,
        )


def _locate(
    source: Storage, key: str, versions: dict[str, str], packed_digest: str | None
) -> BlockObject:
    version = _version(versions, key)
    assert version.size is not None and version.modified is not None
    if packed_digest is None:
        digest = sha256()
        for offset in range(0, version.size, LIMIT):
            wanted = min(LIMIT, version.size - offset)
            chunk = _read(source, key, offset, wanted)
            if len(chunk) != wanted:
                raise LauncherError(f"{key} changed during publication")
            digest.update(chunk)
        packed_digest = digest.hexdigest()
    return BlockObject(
        key=key, sha256=packed_digest, size_bytes=version.size, modified_at=version.modified
    )
