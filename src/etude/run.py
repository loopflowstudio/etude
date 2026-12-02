"""Run identity, local files, delivery and discovery, shared by training and evaluation.

Run owns a live run's identity, stop signal and destinations. Declaration claims run.json
before a writer starts; delivery publishes complete files and discovery joins
historical copies by declared identity.
"""

from __future__ import annotations

import codecs
import json
import os
import secrets
import threading
import time
from bisect import bisect_left
from collections.abc import Callable, Collection, Container, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import Executor
from dataclasses import dataclass
from datetime import datetime
from functools import cached_property
from hashlib import file_digest, sha256
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from typing import Literal

from pydantic import TypeAdapter, ValidationError

from etude.block_file import parse
from etude.carriage import (
    EVAL_BLOCK_PACK,
    RUN_FILES,
    RecordedFile,
    checkpoint_file,
    immutable,
    older_saves,
    prune_state,
    publication,
    recorded_files,
    retired,
    save_name,
    save_number,
    save_pointer,
)
from etude.errors import EtudeError
from etude.identity import resume_conflicts, run_address
from etude.out import MEMBERSHIP, OutFile, OutFiles
from etude.records import (
    RESULT,
    Clock,
    Continuation,
    Record,
    RunCounters,
    RunOutcome,
    RunProgress,
    RunRecord,
    RunSubmission,
    RunWriter,
    Tally,
    closes_attempt,
    lock_records,
)
from etude.storage import (
    DirectoryStorage,
    ObjectVersion,
    Storage,
    run_directory,
    run_prefix,
    storage_from_uri,
    with_versions,
)


class Run:
    """A live run's identity, stop signal, local files and delivery destinations."""

    def __init__(
        self,
        *,
        experiment: str,
        name: str,
        root: Path,
        targets: Sequence[StorageDestination],
    ) -> None:
        self.experiment = experiment
        self.name = name
        self.files = RunFiles(root)
        record = self.files.run_file()
        self.address = record.id if record is not None else run_address(name, experiment)
        self._destinations = list(targets)
        self.problems: dict[str, str] = {}
        self._asked: float | None = None
        self._slowest = 0.0
        self._stop_requested = False

    @property
    def should_stop(self) -> bool:
        """Whether to save and stop: a request, or less than the slowest pass left.

        Ask between steps or matches. Once observed, a stop stays requested
        even if its file disappears or the deadline changes.
        """
        now = time.monotonic()
        if self._asked is not None:
            self._slowest = max(self._slowest, now - self._asked)
        self._asked = now
        stop = os.environ.get("ETUDE_STOP_FILE")
        deadline = os.environ.get("ETUDE_DEADLINE")
        self._stop_requested |= bool(stop and Path(stop).exists()) or bool(
            deadline and datetime.fromisoformat(deadline).timestamp() - time.time() <= self._slowest
        )
        return self._stop_requested

    def ship(self) -> bool:
        """Deliver to every destination once; retain each destination's failure reason."""
        for destination in self._destinations:
            reason = ship(self.files, self.address, destination)
            if reason is None:
                self.problems.pop(destination.name, None)
            else:
                self.problems[destination.name] = reason
        return not self.problems

    def _write_outcome(
        self,
        state: Literal["finished", "failed", "stopped"],
        *,
        counters: RunCounters,
        writer: str,
        attempt_number: int | None = None,
    ) -> None:
        outcome = RunOutcome(
            state=state, counters=counters, writer=writer, attempt_number=attempt_number
        )
        DirectoryStorage(self.files.root).put("outcome.json", outcome.model_dump_json().encode())


class RunFiles:
    """One run's local directory, and the markers of what each destination holds."""

    def __init__(self, root: Path, tail_age: float = 60.0) -> None:
        self.root = root
        self.tail_age = tail_age
        self.lock = threading.RLock()

    def run_file(self) -> RunRecord | None:
        return RunRecord.read(self.root)

    def _marker(self, destination: str, key: str) -> Path:
        return self.root / ".shipped" / destination / (key.replace("/", "__") + ".sent")

    def shipped(self, destination: str, key: str) -> str | None:
        marker = self._marker(destination, key)
        return marker.read_text() if marker.is_file() else None

    def mark(self, destination: str, key: str, fingerprint: str) -> None:
        marker = self._marker(destination, key)
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.write_text(fingerprint)


@dataclass(frozen=True)
class Delivery:
    key: str
    fingerprint: str
    body: bytes | Path


def _fingerprint(key: str, path: Path, recorded: Mapping[str, RecordedFile]) -> str:
    """Use recorded out digests; hash mutable files and send other immutable files once."""
    if key.startswith("out/") and key in recorded:
        return recorded[key].sha256
    if immutable(key):
        return "immutable"
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


class StorageDestination:
    """The author's directory or bucket: the same files, copied whole."""

    def __init__(self, storage: Storage) -> None:
        self.storage = storage
        self.name = storage.name

    def ship(self, files: RunFiles, run: str) -> None:
        prefix = run_prefix(run)
        receipt = self.name
        record = files.run_file()
        if record and record.id != run:
            receipt += "-" + sha256(prefix.encode()).hexdigest()
        # Freeze mutable objects together with the permanent-file listing. No
        # network I/O holds the writer's lock, and large immutable files stream.
        with TemporaryDirectory(prefix=".out-", dir=files.root) as staging:
            deliveries: list[Delivery] = []
            with files.lock:
                removed = retired(files.root)
                snapshot = publication(files.root, tail_seconds=files.tail_age)
                acknowledged = {
                    key: prior.encode()
                    for key in snapshot.pointers
                    if (prior := files.shipped(receipt, key)) is not None
                }
                keys = [key for key in snapshot.keys if key != MEMBERSHIP]
                recorded = recorded_files(files.root)
                out: list[OutFile] = []
                for index, key in enumerate(keys):
                    path = files.root / key
                    if (frozen := snapshot.frozen(key)) is not None:
                        fingerprint = sha256(frozen).hexdigest()
                        if key in snapshot.pointers:
                            out.append(OutFile(key=key, sha256=fingerprint, size_bytes=len(frozen)))
                            # Pruning needs the acknowledged save name.
                            fingerprint = frozen.decode()
                        if files.shipped(receipt, key) != fingerprint:
                            deliveries.append(Delivery(key, fingerprint, frozen))
                        continue
                    if key.startswith("out/"):
                        # Recipes save by atomic replacement. A link keeps the
                        # fingerprint and upload on that same inode, without a copy.
                        saved = Path(staging) / str(index)
                        saved.hardlink_to(path)
                        path = saved
                    fingerprint = _fingerprint(key, path, recorded)
                    if key.startswith("out/"):
                        out.append(
                            OutFile(
                                key=key,
                                sha256=fingerprint,
                                size_bytes=path.stat().st_size,
                            )
                        )
                    if files.shipped(receipt, key) == fingerprint:
                        continue
                    block = parse(key)
                    body = (
                        path
                        if checkpoint_file(key)
                        or key.startswith("out/")
                        or key.endswith("/" + EVAL_BLOCK_PACK)
                        or block is not None
                        and block.level >= 2
                        else (files.root / key).read_bytes()
                    )
                    deliveries.append(Delivery(key, fingerprint, body))
                if (files.root / "out").is_dir() or files.shipped(receipt, MEMBERSHIP) is not None:
                    membership = OutFiles(files=tuple(out)).model_dump_json()
                    if files.shipped(receipt, MEMBERSHIP) != membership:
                        # The same queue publishes membership only after all its files succeed.
                        deliveries.append(Delivery(MEMBERSHIP, membership, membership.encode()))
            for delivery in deliveries:
                # A missing file aborts the pass too: a concurrent sync/compaction may
                # have replaced it with a block that was not in this snapshot.
                if isinstance(delivery.body, Path):
                    self.storage.put_file(prefix + delivery.key, delivery.body)
                else:
                    self.storage.put(prefix + delivery.key, delivery.body)
                files.mark(receipt, delivery.key, delivery.fingerprint)
        # Acknowledgement of the pointer makes only older saves disposable.
        for key in (*_older_saves(files, acknowledged), *removed):
            if files.shipped(receipt, key) is not None and self.storage.delete(prefix + key):
                files._marker(receipt, key).unlink(missing_ok=True)


def _older_saves(files: RunFiles, acknowledged: Mapping[str, bytes]) -> list[str]:
    """Local save files numbered below the pointers a destination acknowledged."""
    return older_saves(
        (path.relative_to(files.root).as_posix() for path in files.root.glob("out/state/**/*")),
        acknowledged,
    )


def ship(files: RunFiles, run: str, destination: StorageDestination) -> str | None:
    """One delivery pass. Returns None when current, else a short reason."""
    try:
        destination.ship(files, run)
    except Exception as error:  # noqa: BLE001 - delivery must never raise into a run
        return f"unavailable: {type(error).__name__}"
    return None


def prune(files: RunFiles, destinations: Sequence[StorageDestination]) -> None:
    """Local saves wait until every destination has acknowledged their replacement."""
    with files.lock:
        snapshot = publication(files.root, tail_seconds=files.tail_age)
        acknowledged: dict[str, bytes] = {}
        for key, body in snapshot.pointers.items():
            confirmations = [files.shipped(destination.name, key) for destination in destinations]
            if not destinations:
                acknowledged[key] = body
            elif all(value is not None for value in confirmations):
                acknowledged[key] = min(
                    (value.encode() for value in confirmations if value is not None),
                    key=lambda value: save_number(save_name(value)) or 0,
                )
        obsolete = _older_saves(files, acknowledged)
        # Keep names needed to retry remote retirement. Delivery owns network I/O.
        waiting = {
            save_pointer(key)
            for key in obsolete
            if any(files.shipped(destination.name, key) is not None for destination in destinations)
        }
        acknowledged = {key: body for key, body in acknowledged.items() if key not in waiting}
        prune_state(files.root, acknowledged)


def destinations(root: Path, storages: Sequence[Storage]) -> list[StorageDestination]:
    """Each storage but the runs directory `root` itself, which already holds the files."""
    local = DirectoryStorage(root).name
    return [StorageDestination(storage) for storage in storages if storage.name != local]


def run_directories(directory: Path | str) -> Iterator[Path]:
    """Run roots at any depth; a run's own files are data, never nested runs."""
    for parent, folders, files in os.walk(directory):
        if "run.json" in files:
            folders[:] = sorted(
                name for name in folders if name not in RUN_DATA and not name.startswith(".")
            )
            yield Path(parent)
        else:
            folders[:] = sorted(name for name in folders if not name.startswith("."))


def sync(
    directory: Path | str,
    *,
    storages: Sequence[Storage] = (),
    stopped: bool = False,
) -> dict[str, dict[str, str]]:
    """Deliver every run under the runs `directory`. Idempotent; safe beside a live run.

    Only sealed blocks are sent. A tail waits until it is old enough that its
    writer has died, unless `stopped` says every writer has. Returns, per run,
    the destinations that are still not current and why.
    """
    base = Path(directory)
    undelivered: dict[str, dict[str, str]] = {}
    member_roots: set[Path] = set()
    shipped: set[Path] = set()
    targets = destinations(base, storages)
    for root in sorted(run_directories(base)):
        if root in member_roots:
            continue  # The parent ships these under its own address.
        files = RunFiles(root, tail_age=0.0 if stopped else 60.0)
        record = files.run_file()
        if (
            record
            and record.kind == "evaluation"
            and any(root.is_relative_to(parent) for parent in shipped)
        ):
            continue  # Nested eval runs leave with their enclosing run folder.
        if record and record.members:
            member_roots.update(root / member for member in record.members)
        run = record.id if record else root.name
        if record and record.kind == "evaluation" and record.members is None:
            # A legacy copy's physical prefix may be its only link to a retained
            # launch. Preserve it until a reader can resolve its ownership.
            relative = root.relative_to(base).as_posix()
            if relative.endswith("/" + run):
                run = relative
        prune(files, targets)
        for destination in targets:
            reason = ship(files, run, destination)
            if reason is not None:
                undelivered.setdefault(run, {})[destination.name] = reason
        shipped.add(root)
    return undelivered


@dataclass(frozen=True)
class Declared:
    """A declared run: its runs directory, its own folder and its declaration."""

    base: Path
    root: Path
    record: RunRecord

    @property
    def name(self) -> str:
        return self.root.name


def declare(
    *,
    experiment: str,
    clocks: Sequence[Clock] | None,
    run: str | None = None,
    kind: str | None = None,
    members: tuple[str, ...] | None = None,
    config: Mapping[str, object] | str | None = None,
    continues: Continuation | None = None,
    inherited_clocks: Sequence[Clock] = (),
    directory: Path | str | None = None,
    resume: bool = False,
    assigned: bool = True,
) -> Declared:
    """Claim a new run's `run.json`, or validate an explicitly resumed one.

    A resumed run's declaration is the stored one. Its job and seed are what
    the launcher handed the process (`ETUDE_JOB`, `ETUDE_SEED`); `run` defaults
    to `ETUDE_RUN`, else a new random name. Re-using a name
    is refused unless `resume`; its identity must match the first declaration.
    `config` given as text is kept byte for byte; a mapping is written as JSON.
    Inherited clocks seed a new child's axes without closing its resumed set.
    A standalone run inside another attempt uses `assigned=False`.
    """
    handed = os.environ if assigned else {}
    name = (run or handed.get("ETUDE_RUN") or secrets.token_hex(8)).removeprefix(experiment + "/")
    seed = int(handed["ETUDE_SEED"]) if "ETUDE_SEED" in handed else None
    address = run or handed.get("ETUDE_RUN_ADDRESS") or name
    base, root = run_directory(directory, experiment, address)
    text = (
        config if isinstance(config, str) or config is None else json.dumps(config, sort_keys=True)
    )
    out = handed.get("ETUDE_OUT")
    assigned_root = out is not None and Path(out).parent.absolute() == root.absolute()
    uid = handed.get("ETUDE_RUN_UID") if assigned_root else None
    number = int(handed.get("ETUDE_ATTEMPT_NUMBER", "0")) if assigned_root else 0
    # A job running under an older controller has no assigned UID. That
    # controller's database will issue the identity when it upgrades.
    legacy = assigned_root and bool(handed.get("ETUDE_ATTEMPT")) and uid is None
    raw_parents = handed.get("ETUDE_PARENTS")
    parents: dict[str, str] = {}
    if raw_parents:
        try:
            parsed = json.loads(raw_parents)
        except ValueError:
            raise EtudeError("invalid_run_parents", 422) from None
        if not isinstance(parsed, dict) or not all(
            isinstance(role, str) and isinstance(key, str) for role, key in parsed.items()
        ):
            raise EtudeError("invalid_run_parents", 422)
        parents = parsed
    files = RunFiles(root)
    prior = files.run_file()
    declaration = RunRecord(
        id=run_address(address, experiment),
        experiment=experiment,
        namespace="local",
        attempt_number=number,
        clocks=tuple(inherited_clocks if clocks is None else clocks),
        job=handed.get("ETUDE_JOB"),
        job_name=handed.get("ETUDE_JOB_NAME"),
        seed=seed,
        kind=kind,
        members=members,
        config=text,
        continues=continues,
        start=handed.get("ETUDE_START"),
        parents=parents,
    )
    if prior is not None:
        if prior.experiment != experiment:
            # Runs are kept by name alone, so a name belongs to one experiment.
            raise EtudeError("run_name_belongs_to_another_experiment", 409)
        if clocks is not None and {clock.name: clock.kind for clock in clocks} != {
            clock.name: clock.kind for clock in prior.clocks
        }:
            raise EtudeError("run_clock_conflict", 409)
        if not resume:
            raise run_name_taken(address)
        if prior.members != members:
            raise EtudeError("eval_group_members_conflict", 409)
        validate_resume(prior, config=text, seed=seed)
        if uid is not None and prior.uid not in (None, uid):
            raise run_name_taken(address)
        if not legacy and (prior.uid is None or number > prior.attempt_number):
            identified = RunRecord.allocate_attempt(root, uid=uid, number=number)
            if identified is None:
                raise ValueError("run declaration is missing")
            prior = identified
        return Declared(base, root, prior)
    root.mkdir(parents=True, exist_ok=True)
    declaration = declaration.model_copy(
        update={"uid": None if legacy else uid or secrets.token_hex(16)}
    )
    with (
        lock_records(files.root) as directory_fd,
        NamedTemporaryFile(mode="w", prefix=".run-", dir=root) as stream,
    ):
        stream.write(declaration.model_dump_json())
        stream.flush()
        os.fsync(stream.fileno())
        try:
            os.link(stream.name, root / "run.json")
            os.fsync(directory_fd)
        except FileExistsError:
            raise EtudeError("run_name_taken", detail=name) from None
    return Declared(base, root, declaration)


def run_name_taken(address: str) -> EtudeError:
    """The refusal of a new attempt at an existing run, naming both ways to carry on."""
    return EtudeError(
        "run_name_taken",
        detail=f"{address}; use --resume; to train further give --resume --until CLOCK=TARGET",
    )


def declare_clock(files: RunFiles, clock: Clock) -> RunRecord:
    """Add an axis atomically across the run's contexts, retaining existing labels."""
    with lock_records(files.root):
        prior = files.run_file()
        if prior is None:
            raise ValueError("run declaration is missing")
        updated = prior.with_clocks((clock,))
        if updated is not prior:
            with files.lock:
                DirectoryStorage(files.root).put("run.json", updated.model_dump_json().encode())
        return updated


def validate_resume(prior: RunRecord, *, config: str | None, seed: int | None) -> None:
    """Refuse changed config fields or seed before an attempt can write anything."""
    differences = resume_conflicts(
        config=config,
        seed=seed,
        prior_config=prior.config_json,
        prior_seed=prior.seed,
    )
    if differences:
        raise EtudeError(
            "run_identity_conflict",
            detail="; ".join(differences)
            + "; use --resume --until CLOCK=TARGET to train this run further; "
            "choose --experiment NAME for a changed config",
        )


def as_storage(source: Storage | Path | str) -> Storage:
    """A path or `s3://`/`r2://` URI is read as `storage_from_uri` reads it."""
    return storage_from_uri(source) if isinstance(source, (Path, str)) else source


# A folder is a run's when it holds one of these directly: its name is the run's.
# `environment.json`, `tournament.json` and `blocks` are an eval run's (`etude.eval`);
# `tables` and `matches` an eval run's of the per-file layout, kept until converted.
RUN_FOLDERS = ("metrics", "checkpoints", "blocks", "tables", "matches")
RUN_DATA = frozenset((*RUN_FOLDERS, "out", "artifacts"))


def run_folders(keys: Sequence[str]) -> dict[str, list[str]]:
    """Each run's folders, as prefixes, by run name, in the order `keys` lists them.

    A run's folder is named for the run and may sit at any depth, so one
    source can hold several copies of a run, one per machine that wrote to it,
    and a bucket can hold a launcher's other files beside them. Taking a
    listing already made lets a reader list a source once.
    """
    candidates: dict[str, str] = {}
    for key in keys:
        parts = key.split("/")
        for index in range(1, len(parts)):
            markers = RUN_FILES if index == len(parts) - 1 else RUN_FOLDERS
            if parts[index] in markers:
                candidates["/".join(parts[:index]) + "/"] = parts[index - 1]
                break

    result: dict[str, list[str]] = {}
    for folder, name in candidates.items():
        # A run.json below another run's out or artifacts is payload.
        parts = folder.rstrip("/").split("/")
        if any(
            part in RUN_DATA and "/".join(parts[:index]) + "/" in candidates
            for index, part in enumerate(parts[1:], start=1)
        ):
            continue
        result.setdefault(name, []).append(folder)
    return result


def under(keys: Sequence[str], prefix: str) -> Iterator[str]:
    """The keys under `prefix` of a sorted listing."""
    for position in range(bisect_left(keys, prefix), len(keys)):
        key = keys[position]
        if not key.startswith(prefix):
            return
        yield key


def runs(source: Storage | Path | str) -> list[tuple[str, str]]:
    """Every (experiment, run) under this directory or bucket, at any depth.

    A run is listed once its declaration, `run.json`, has arrived.
    """
    storage = as_storage(source)
    listing = RunListing.read(storage)
    return sorted({(run.file.experiment, run.name) for run in listing.declarations})


def run_key(record: RunRecord) -> str:
    """Join by the run's UID, with the full address for older declarations."""
    return record.uid or run_address(record.id, record.experiment)


_OUTCOME_FILES = ("outcome.json", "state.json")


@dataclass(frozen=True)
class _RunAllocation:
    run: str
    number: int
    members: tuple[str, ...] | None

    @classmethod
    def from_record(cls, record: RunRecord) -> _RunAllocation:
        return cls(run_key(record), record.attempt_number, record.members)


def _attempt_numbers(folders: Mapping[str, _RunAllocation]) -> dict[str, int]:
    """The greatest allocation for each run, including across copies of its group."""
    numbers: dict[str, int] = {}
    groups: dict[str, str] = {}
    for folder, allocation in folders.items():
        run = allocation.run
        numbers[run] = max(numbers.get(run, 0), allocation.number)
        for member in allocation.members or ():
            groups[folder + member + "/"] = run
    for folder, group in groups.items():
        if (member_allocation := folders.get(folder)) is not None:
            run = member_allocation.run
            numbers[run] = max(numbers[run], numbers[group])
    return numbers


def _evaluation_outcome(candidates: Iterable[bytes], attempt_number: int) -> RunOutcome | None:
    """Pick a completion for this allocation, preferring one that names its producer."""
    legacy = None
    for body in candidates:
        outcome = RunOutcome.model_validate_json(body)
        if closes_attempt(attempt_number, outcome.attempt_number):
            if outcome.attempt_number is not None:
                return outcome
            if legacy is None:
                legacy = outcome
    return legacy


class LocatedRun(Record):
    """A declared identity and all copies of its files under one source."""

    name: str
    file: RunRecord
    folders: tuple[str, ...]
    last_write: datetime | None = None
    # A push snapshot can have later seals while an earlier sequence is still missing.
    partial: bool = False

    @property
    def key(self) -> str:
        return run_key(self.file)


type DeclarationCache = dict[str, tuple[str | None, RunRecord | None]]


# RunRecord also consumes flat submission fields and historical declaration fields.
_RUN_RECORD_KEYS = frozenset(
    (
        *RunRecord.model_fields,
        *RunSubmission.model_fields,
        "declaration",
        "source_key",
        "config_json",
        "config_sha256",
    )
)
_DECLARATION_PROBE_THRESHOLD = 8 * 1024
_DECLARATION_PROBE_BYTES = 4 * 1024
_JSON_PREFIX = TypeAdapter(object)


def _may_be_run_record(prefix: bytes) -> bool:
    """Reject only what the bytes already rule out. A value or UTF-8 character can span the cut."""
    whitespace = " \t\r\n"
    try:
        text = codecs.getincrementaldecoder("utf-8-sig")().decode(prefix).lstrip(whitespace)
    except UnicodeDecodeError:
        return False
    if not text:
        return True
    if not text.startswith("{"):
        return False
    rest = text[1:].lstrip(whitespace)
    if rest.startswith("}"):
        return not rest[1:].strip(whitespace)
    decoder = json.JSONDecoder()
    while rest:
        if not rest.startswith('"'):
            return False
        try:
            key, end = decoder.raw_decode(rest)
            if key not in _RUN_RECORD_KEYS:
                return False
            rest = rest[end:].lstrip(whitespace)
            if not rest.startswith(":"):
                return not rest
            rest = rest[1:].lstrip(whitespace)
            _, end = decoder.raw_decode(rest)
        except (ValueError, RecursionError):
            break
        rest = rest[end:].lstrip(whitespace)
        if rest.startswith("}"):
            return not rest[1:].strip(whitespace)
        if not rest.startswith(","):
            # raw_decode may have stopped inside a number (for example 1e-).
            break
        rest = rest[1:].lstrip(whitespace)
    # The JSON reader can distinguish an unfinished value from broken syntax.
    try:
        _JSON_PREFIX.validate_json(text, experimental_allow_partial=True)
    except ValidationError:
        return False
    return True


def _read_declaration(storage: Storage, key: str, version: str | None) -> RunRecord | None:
    size = version.size if isinstance(version, ObjectVersion) else None
    if size is not None and size > _DECLARATION_PROBE_THRESHOLD:
        if not _may_be_run_record(storage.get_range(key, 0, _DECLARATION_PROBE_BYTES)):
            return None
    body = storage.get(key)
    try:
        record = RunRecord.model_validate_json(body)
        # Readers address every run; one that has no address is not a run
        # here, rather than an error for the whole source.
        run_address(record.id, record.experiment)
    except ValueError:
        return None
    return record


class RunListing:
    """One source discovery. Training copies share a declaration. Tournament copies
    keep their physical folder until the observer can identify their launch.
    A catalogued source can supply those folders directly."""

    def __init__(
        self,
        storage: Storage,
        objects: Mapping[str, str | None],
        *,
        run: str | None = None,
        missing: Callable[[str, FileNotFoundError], RunRecord | None] | None = None,
        known: DeclarationCache | None = None,
        executor: Executor | None = None,
        folders: dict[str, list[str]] | None = None,
        partial: bool = False,
    ) -> None:
        self.storage = storage
        self.objects = objects
        self.keys = sorted(objects)
        self._catalog = folders
        self._all_folders = run_folders(self.keys) if folders is None else folders
        self.folders = self._all_folders
        if run is not None:
            self.folders = {run: self.folders[run]} if run in self.folders else {}
        self._executor = executor
        self._partial = partial
        self._missing = missing
        self._known = {} if known is None else known
        if known is not None:
            for key in known.keys() - objects.keys():
                del known[key]

    @property
    def scoped(self) -> bool:
        """Whether historical parent labels are relative to this source."""
        return self._catalog is None

    def declaration(self, folder: str) -> RunRecord | None:
        """Read a folder's declaration once per version, including an invalid declaration."""
        key = folder + "run.json"
        if key not in self.objects:
            return None
        version = self.objects[key]
        kept = self._known.get(key)
        if kept is not None and kept[0] == version:
            return kept[1]
        try:
            record = _read_declaration(self.storage, key, version)
        except FileNotFoundError as error:
            # A later listing may recover the same version. Cache only completed reads.
            return self._missing(folder, error) if self._missing else None
        self._known[key] = version, record
        return record

    @cached_property
    def declarations(self) -> list[LocatedRun]:
        found: dict[str | tuple[str, str, str], tuple[RunRecord, list[str]]] = {}
        allocations: dict[str, _RunAllocation] = {}
        folders = [folder for copies in self.folders.values() for folder in copies]
        records = (
            self._executor.map(self.declaration, folders)
            if self._executor
            else map(self.declaration, folders)
        )
        for folder, file in zip(folders, records, strict=True):
            if file is not None:
                allocations[folder] = _RunAllocation.from_record(file)
                # A tournament name can occur in several independent launches.
                key = file.uid or (
                    file.experiment,
                    run_key(file),
                    folder if file.kind == "evaluation" else "",
                )
                if (prior := found.get(key)) is None:
                    found[key] = file, [folder]
                    continue
                retained, copies = prior
                copies.append(folder)
                if file.uid is not None:
                    merged = retained.with_clocks(file.clocks)
                    if file.attempt_number > retained.attempt_number:
                        merged = file.model_copy(update={"clocks": merged.clocks})
                    found[key] = merged, copies
        attempts = _attempt_numbers(allocations)
        return [
            LocatedRun(
                name=file.name,
                file=file.model_copy(update={"attempt_number": attempts[run_key(file)]})
                if attempts[run_key(file)] != file.attempt_number
                else file,
                folders=tuple(folders),
                last_write=self._last_write(folders),
                partial=self._partial,
            )
            for file, folders in sorted(found.values(), key=lambda item: item[0].name)
        ]

    @classmethod
    def read(
        cls,
        storage: Storage,
        *,
        run: str | None = None,
        experiments: Collection[str] | None = None,
        known: DeclarationCache | None = None,
    ) -> RunListing:
        """List the whole source, or only these experiments' runs.

        Scoping relies on Etude's own layout, where an experiment's runs are
        stored at `EXPERIMENT/...` or compactly at `EXPERIMENT@SEED/`.
        """
        if experiments is None:
            versions = storage.versions("")
        else:
            versions = {}
            for name in sorted(set(experiments)):
                versions |= storage.versions(f"{name}/") | storage.versions(f"{name}@")
        return cls(with_versions(storage, versions), versions, run=run, known=known)

    def versions_for(self, experiments: Collection[str]) -> dict[str, str]:
        """Versions of the files owned by these experiments in this listing."""
        return {
            key: version
            for run in self.declarations
            if run.file.experiment in experiments
            for key in self.keys_in(run.folders)
            if (version := self.objects[key]) is not None
        }

    def subset(self, objects: Mapping[str, str | None]) -> RunListing:
        """Keep the selected objects and the catalogued folders they declare."""
        folders = None
        if self._catalog is not None:
            folders = {
                name: selected
                for name, copies in self._catalog.items()
                if (selected := [folder for folder in copies if folder + "run.json" in objects])
            }
        return RunListing(
            self.storage, objects, known=dict(self._known), folders=folders, partial=self._partial
        )

    @cached_property
    def _members(self) -> dict[str, list[str]]:
        members: dict[str, list[str]] = {
            folder: [] for folders in self._all_folders.values() for folder in folders
        }
        for key in self.keys:
            if (folder := _owning_folder(key, members)) is not None:
                members[folder].append(key[len(folder) :])
        return members

    def keys_in(self, folders: Sequence[str]) -> Iterator[str]:
        """Visible keys owned by these copies, excluding nested runs and delivery bookkeeping."""
        for folder in folders:
            for name in self.names_in(folder):
                if not name.startswith(".") and "/." not in name:
                    yield folder + name

    def names_in(self, folder: str) -> Sequence[str]:
        """Every owned name, including hidden artifacts in historical per-file evals."""
        return self._members[folder]

    def _last_write(self, folders: Sequence[str]) -> datetime | None:
        versions = (self.objects[key] for key in self.keys_in(folders))
        return max(
            (
                v.modified
                for v in versions
                if isinstance(v, ObjectVersion) and v.modified is not None
            ),
            default=None,
        )


def _owning_folder(key: str, roots: Container[str]) -> str | None:
    """The nearest run folder containing this object."""
    parent = key.rpartition("/")[0]
    while parent:
        folder = parent + "/"
        if folder in roots:
            return folder
        parent = parent.rpartition("/")[0]
    return None


def report_progress(
    *,
    outputs: str | None,
    writer: RunWriter,
    clocks: dict[str, float],
    tally: Tally | None = None,
) -> None:
    """Merge this writer into its allocation's report, also when it has no rows.

    The output directory belongs to one allocation. Locking it serializes
    concurrent contexts without adding another persistent file or store.
    """
    if outputs is None:
        return
    with lock_records(Path(outputs)):
        path = Path(outputs) / RESULT
        previous = (
            RunProgress.model_validate_json(path.read_bytes()) if path.exists() else RunProgress()
        )
        writers = {record.writer: record for record in previous.writers}
        writers[writer.writer] = writer
        current = RunProgress(clocks=clocks, tally=tally, writers=tuple(writers.values()))
        DirectoryStorage(Path(outputs)).put(RESULT, current.model_dump_json().encode())
