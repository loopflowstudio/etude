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
from hashlib import sha256
from http.client import HTTPException
from itertools import pairwise
from pathlib import Path

from etude.block_file import parse, select
from etude.carriage import EVAL_BLOCK_PACK, open_regular_file
from etude.deadline import limit_time, remaining
from etude.errors import LauncherError, sanitize
from etude.eval.block import Block
from etude.home import home
from etude.identity import run_address
from etude.launch.database import Database, launcher_file
from etude.launch.logging import LIMIT, TRUNCATED, Console
from etude.launch.records import RunAttempt
from etude.launch.schemas import AttemptRecord
from etude.publisher import LOCAL_ATTEMPT, SupersededAttempt, post_evidence, post_file
from etude.push import (
    MAX_FILE_BYTES,
    AttemptContext,
    AttemptExit,
    BlockObject,
    ConsoleObservation,
    SealedBlock,
    ServerGrantTarget,
    ServerSigner,
    loopback,
    split_run_key,
    validate_storage_root,
)
from etude.records import RunOutcome, RunRecord, RunWriter
from etude.storage import DirectoryStorage, ObjectVersion, Storage, storage_from_uri

__all__ = ("publish",)


def publish(root: str, *, run: str | None = None, timeout: float | None = None) -> str:
    """Publish one stopped run's retained records and return its hosted UID."""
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


def _controller(run: str, root: str) -> tuple[RunRecord, RunAttempt, AttemptContext, str | None]:
    with closing(Database(launcher_file(home()))) as db, db.reading():
        declaration = db.run(run)
        attempts = db.attempts(run=run)
        if not attempts or declaration.uid is None:
            raise LauncherError(f"{run} has no allocated attempt with a run UID")
        attempt = attempts[-1]
        session = db.session(attempt.session)
        storage_name = db.session_storage(session)
        region = None
        if storage_name is not None:
            place = db.storage(storage_name)
            if root != f"{place.uri}/{run}":
                raise LauncherError(f"publish from the attempt's configured root {place.uri}/{run}")
            region = place.region
        elif not root.startswith("file://"):
            raise LauncherError("this attempt records to disk; select its retained run directory")
        spec = declaration.launch.spec
        context = AttemptContext(
            machine=session.machine,
            hardware=str(session.hardware) if session.hardware else None,
            max_attempts=spec.max_attempts,
            until=spec.until,
            source=spec.revision,
            config=sanitize(spec.config) if spec.config else spec.config,
        )
        return declaration, attempt, context, region


def _publish(signer: ServerSigner, root: str, run: str | None) -> str:
    if root.startswith("file://"):
        directory = storage_from_uri(root)
        assert isinstance(directory, DirectoryStorage)
        root = directory.root.resolve().as_uri()
    elif not root.startswith(("s3://", "r2://")):
        root = Path(root).resolve().as_uri()
    root = validate_storage_root(root.rstrip("/"))
    region = expected_uid = None
    allocation = None
    context = AttemptContext(
        machine="stored run", hardware=None, max_attempts=None, until=None, source=None, config=None
    )
    if run is not None:
        declaration, allocation, context, region = _controller(run, root)
        expected_uid = declaration.uid
    source = storage_from_uri(root, region=region)
    body: bytes | None
    record: RunRecord | None
    try:
        body = _read(source, "run.json", 0, MAX_FILE_BYTES + 1)
    except FileNotFoundError:
        if allocation is None or expected_uid is None:
            raise
        # A job can exit before it declares tracking. Only the ledger can speak for it.
        body = None
        record = None
        address, uid = allocation.run, expected_uid
    else:
        if len(body) > MAX_FILE_BYTES:
            raise LauncherError("run.json exceeds the server's file limit")
        record = RunRecord.model_validate_json(body)
        stored_uid = record.uid
        if stored_uid is None or (expected_uid is not None and stored_uid != expected_uid):
            raise LauncherError("stored run.json does not match the run UID")
        uid = stored_uid
        address = run_address(record.id, record.experiment)
        if run is not None and address != run:
            raise LauncherError("stored run.json does not match the run address")
    exited = _exit(source if record else None, allocation, context) if allocation else None
    exit_body = exited.model_dump_json().encode() if exited else None

    attempt = allocation.id if allocation else _local_attempt(source, uid)
    shared = not root.startswith("file://") or loopback(signer.origin)
    target = signer.issue(
        run=address,
        run_uid=uid,
        attempt=attempt,
        attempt_number=allocation.number if allocation else None,
        expires=int(time.time()) + 3600,
        context=context,
        storage_root=root if record and shared else None,
        repair=sha256(exit_body).hexdigest() if exit_body is not None else "files",
    )
    if record is None or body is None:
        assert exit_body is not None
        _post_json(target, "/api/attempts/exit", exit_body)
        return uid
    versions = source.versions("")
    version = _version(versions, "run.json")
    assert version.modified is not None
    post_file(target, "run.json", body, version.modified, seconds=None)
    if exit_body is not None:
        _post_json(target, "/api/attempts/exit", exit_body)
    _publish_files(target, source, record, versions, allocation.id if allocation else None)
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


def _exit(source: Storage | None, attempt: RunAttempt, context: AttemptContext) -> AttemptExit:
    receipt = None
    if source is not None and not isinstance(source, DirectoryStorage):
        with suppress(FileNotFoundError):
            receipt = AttemptRecord.model_validate_json(source.get(f"attempts/{attempt.id}.json"))
    worker = receipt.exited if receipt else None
    # A received worker exit can resolve a controller's earlier infrastructure loss.
    facts = (
        worker
        if worker is not None and (attempt.finished_at is None or attempt.outcome == "lost")
        else attempt
    )
    if facts.finished_at is None or facts.outcome is None:
        raise LauncherError(f"{attempt.run} has an active attempt with no recorded exit")
    return AttemptExit(
        started_at=attempt.started_at or (receipt.started_at if receipt else None),
        finished_at=facts.finished_at,
        outcome=facts.outcome,
        cause=facts.cause,
        exit_code=facts.exit_code,
        clocks=facts.clocks,
        tally=facts.tally,
        context=context,
        console=_console(source, attempt.id, receipt) if source and receipt else None,
        delivered=receipt.delivered if receipt and worker else None,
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
    seals: set[str] = set()
    outcomes: set[str] = set()
    for key in sorted(versions):
        if key == "run.json":
            continue
        try:
            member, name = split_run_key(key)
        except ValueError:
            continue
        if member and (
            member not in (record.members or ()) or member + "/run.json" not in versions
        ):
            continue
        if name.startswith("blocks/"):
            seals.add(key)
        elif metric := parse(key):
            metrics.append(metric)
        elif name == "outcome.json":
            outcomes.add(key)
        else:
            files.append(key)
    # Publish declarations and prerequisites before the seals that need them.
    files.sort(key=lambda key: key.rpartition("/")[2] != "run.json")
    writers: set[str] = set()
    for key in (
        *files,
        *(metric.key for metric in select(metrics)),
        *sorted(seals),
        *sorted(outcomes),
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
            if key in outcomes:
                outcome = RunOutcome.model_validate_json(body)
                prefix = member + "/" if member else ""
                # A reused bucket root can still hold a prior attempt's mutable outcome.
                if f"{prefix}metrics/{outcome.writer}.json" not in writers:
                    continue
        if key not in seals:
            post_file(target, key, body, version.modified, seconds=None)
            continue
        if target.storage_root is None:
            raise LauncherError("publish evaluation objects from a bucket the server can read")
        block = Block.model_validate_json(body, context={"experiment": record.experiment})
        folder = key.rsplit("/", 1)[0]
        tournament = f"{member}/tournament.json" if member else "tournament.json"
        objects = [
            _locate(
                source,
                f"{folder}/{name}",
                versions,
                block.pack.sha256 if name == EVAL_BLOCK_PACK and block.pack else None,
            )
            for name in block.files
        ]
        seal = SealedBlock(
            key=key,
            sha256=sha256(body).hexdigest(),
            modified_at=version.modified,
            body=body.decode(),
            objects=tuple(objects),
            requires_tournament=tournament in versions,
        )
        _post_json(target, "/api/blocks", seal.model_dump_json().encode())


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


def _post_json(target: ServerGrantTarget, route: str, body: bytes) -> None:
    post_evidence(
        target,
        route,
        body,
        {"Content-Type": "application/json"},
        seconds=None,
    )
