"""Prepare bucket access for a session and read delivered run files."""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from functools import cache
from hashlib import sha256
from pathlib import Path

from etude.cache import Content, Fetched
from etude.carriage import (
    CHECKPOINTS,
    STORED,
    evaluation_files,
    older_saves,
    state_pointer,
)
from etude.errors import LauncherError
from etude.launch.logging import parse_log_line
from etude.launch.logs import snapshot_stream
from etude.launch.records import LogStream, Output, Storage
from etude.launch.schemas import AttemptRecord, Fetch, StorageDelivery, Work
from etude.launch.source import source_archive
from etude.launch.storage.download import Download, download
from etude.launch.storage.files import select_output
from etude.launch.usage import Transfer
from etude.out import MEMBERSHIP, OutFiles
from etude.s3 import GRANT_LIMIT, WEEK, Bucket, Grant
from etude.spec import Input
from etude.storage_timeout import StorageUnavailable
from etude.transport import attribute, deliver

# Only the recent conditional bootstrap log reads stay in memory.
_SESSIONS_KEPT = 64


def longest_grant(storage: Storage) -> int:
    """Seconds a machine's grant on this storage can last, and so the longest rental it serves.

    R2 issues temporary keys for up to a week; AWS federation keys last 36 hours.
    """
    return WEEK if storage.provider == "r2" else GRANT_LIMIT


def _grant_expiry(deadline: datetime | None = None) -> datetime:
    """Owned sessions and the launcher's own reads get 13 hours without a rental deadline."""
    return deadline or datetime.now(UTC) + timedelta(hours=13)


class BucketStorage:
    """One storage's run data, staged archives and rental bootstrap logs."""

    def __init__(
        self,
        storage: Storage,
        bucket: Bucket,
        *,
        source_storage: Callable[[str], BucketStorage] | None = None,
        input_storage: Callable[[Input], str | None] | None = None,
    ) -> None:
        self._storage, self._bucket = storage, bucket
        self._source_storage = None if source_storage is None else cache(source_storage)
        self._input_storage = input_storage
        self._sources: dict[tuple[str, str], Content] = {}
        self._logs: OrderedDict[str, Fetched] = OrderedDict()
        self._pruned: OrderedDict[str, str] = OrderedDict()

    def _run_prefix(self, run: str) -> str:
        return f"{self._storage.prefix}/{run}/"

    def _run_grant(self, run: str, until: datetime) -> Grant:
        """What a machine may write for one run: everything under its folder."""
        return self._bucket.grant(self._run_prefix(run), until, run)

    def _source(self, work: Work, run: str | None) -> BucketStorage:
        if run is None or (storage := work.read_from.get(run)) is None:
            return self
        return self._other_storage(storage)

    def _other_storage(self, storage: str) -> BucketStorage:
        if self._source_storage is None:
            raise LauncherError(f"no provisioner storage connection for {storage!r}")
        return self._source_storage(storage)

    def _input(self, work: Work, given: Input, until: datetime) -> Download:
        holder = self._source(work, given.run)
        key = holder._storage.input_key(given, within_run=holder is not self)
        if key is None and self._input_storage is not None:
            if source := self._input_storage(given):
                holder = self if source == self._storage.name else self._other_storage(source)
                key = holder._storage.input_key(given)
        if key is None:
            key = given.key if given.run is None else holder._run_prefix(given.run) + given.key
        return Download(
            url=holder._bucket.get_url(key, until), sha256=given.sha256, size_bytes=given.size_bytes
        )

    def prepare(
        self, session: str, works: Sequence[Work], deadline: datetime | None
    ) -> StorageDelivery:
        """Scope access to the assigned work. Unbounded owned sessions get 13 hours."""
        with attribute(session=session, purpose="control"):
            until = _grant_expiry(deadline)
            return StorageDelivery(
                runs={
                    run: self._run_grant(run, until) for run in dict.fromkeys(w.run for w in works)
                },
                fetch=self._fetch(works, until),
                restore=self._restore(works, until),
            )

    def stage(self, repo: str, commit: str) -> None:
        """Put a commit's source archive in storage unless it is there; safe to repeat.

        The launcher stages before renting, so no paid machine waits on the upload.
        """
        if (repo, commit) not in self._sources:
            with attribute(purpose="source"):
                archive = source_archive(repo, commit)
                content = Content.of(archive)
                key = self._storage.source_key(content.sha256)
                if key not in self._bucket.list(key):
                    self._bucket.put(key, archive)
            self._sources[repo, commit] = content

    def _fetch(self, works: Sequence[Work], until: datetime) -> Fetch:
        """Links to the files this work needs."""
        sources: dict[str, Download] = {}
        inputs: dict[str, Download] = {}
        for work in works:
            # Runs share sources and inputs; link each only once.
            name = work.source_name
            if work.repo is not None and work.commit is not None and name not in sources:
                assert name is not None
                archive = work.archive
                if archive is None:
                    self.stage(work.repo, work.commit)
                    archive = self._sources[work.repo, work.commit]
                key = self._storage.source_key(archive.sha256)
                sources[name] = Download(
                    url=self._bucket.get_url(key, until),
                    sha256=archive.sha256,
                    size_bytes=archive.size_bytes,
                )
            for given in work.inputs:
                # Named by digest, so attempts given the same file share one download.
                if given.sha256 not in inputs:
                    inputs[given.sha256] = self._input(work, given, until)
        return Fetch(sources=sources, inputs=tuple(inputs.values()))

    def _restore(self, works: Sequence[Work], until: datetime) -> dict[str, str]:
        """One listing per resumed run: read links to records, checkpoints and all out files."""
        links: dict[str, str] = {}
        for work in works:
            if not work.resumes:
                continue
            holder = self._source(work, work.run)
            bucket = holder._bucket
            folder = holder._run_prefix(work.run)
            with attribute(run=work.run, attempt=work.attempt, purpose="control"):
                listed = [key[len(folder) :] for key in bucket.list(folder)]
                # A group can stop before opening its first tournament. Only
                # training writes checkpoint records at the allocation root.
                evaluation: set[str] = set()
                if not any(key.startswith(CHECKPOINTS + "/") for key in listed):
                    declaration = bucket.get(folder + "run.json") if "run.json" in listed else None
                    if "run.json" in listed and declaration is None:
                        raise StorageUnavailable(
                            "listed run declaration disappeared during restore"
                        )
                    evaluation = evaluation_files(listed, declaration)
            for relative in listed:
                if (
                    relative in evaluation
                    or relative in ("run.json", MEMBERSHIP, STORED)
                    or relative.startswith(("checkpoints/", "out/"))
                ):
                    links[f"{work.run}/{relative}"] = bucket.get_url(folder + relative, until)
        return links

    def record(self, run: str, attempt: str) -> AttemptRecord | None:
        with attribute(run=run, attempt=attempt, purpose="control"):
            raw = self._bucket.get(f"{self._run_prefix(run)}attempts/{attempt}.json")
        return None if raw is None else AttemptRecord.model_validate_json(raw)

    def prune_state(self, run: str, digest: str) -> None:
        """Retire older saves only against the membership acknowledged by the courier."""
        if self._pruned.get(run) == digest:
            return
        folder = self._run_prefix(run)
        with attribute(run=run, purpose="control"):
            raw = self._bucket.get(folder + MEMBERSHIP)
            if raw is None or sha256(raw).hexdigest() != digest:
                return
            membership = OutFiles.model_validate_json(raw)
            pointers: dict[str, bytes] = {}
            for file in membership.files:
                if state_pointer(file.key):
                    body = self._bucket.get(folder + file.key)
                    if body is None or sha256(body).hexdigest() != file.sha256:
                        return
                    pointers[file.key] = body
            if pointers:
                keys = (key[len(folder) :] for key in self._bucket.list(folder + "out/state/"))
                for key in older_saves(keys, pointers):
                    self._bucket.delete(folder + key)
        self._pruned.pop(run, None)
        self._pruned[run] = digest
        if len(self._pruned) > _SESSIONS_KEPT:
            self._pruned.popitem(last=False)

    def bootstrap_log(self, session: str) -> LogStream:
        previous = self._logs.get(session)
        with attribute(session=session, purpose="control"):
            found = self._bucket.get_object(
                f"{self._storage.prefix}/sessions/{session}/out/bootstrap.log",
                kept=previous,
            )
        self._logs.pop(session, None)
        if found is not None:
            # Installation happens before the courier can journal transfers.
            if found != previous:
                for line in found.body.decode(errors="replace").splitlines():
                    parsed = parse_log_line(line)
                    if parsed is not None and parsed.operation == "transfer":
                        try:
                            event = Transfer.model_validate_json(parsed.message)
                        except ValueError:
                            continue
                        deliver(event.model_copy(update={"session": session}).model_dump_json())
            self._logs[session] = found
            if len(self._logs) > _SESSIONS_KEPT:
                self._logs.popitem(last=False)
        return snapshot_stream(
            session, None, "bootstrap", None if found is None else found.body, False
        )

    def fetch(self, session: str, run: str, attempt: str, name: str, destination: Path) -> Path:
        with attribute(session=session):
            return self._fetch_output(run, attempt, name, destination)

    def _fetch_output(self, run: str, attempt: str, name: str, destination: Path) -> Path:
        record = self.record(run, attempt)
        if record is None or record.exited is None or not record.delivered:
            raise LauncherError(f"run {run}'s latest attempt has not delivered its files yet")

        def read_out() -> OutFiles | None:
            raw = self._bucket.get(self._run_prefix(run) + MEMBERSHIP)
            return None if raw is None else OutFiles.model_validate_json(raw)

        expected = select_output(run, name, record.exited.outputs, read_out)
        relative = f"attempts/{attempt}/{name}" if isinstance(expected, Output) else expected.key
        key = self._run_prefix(run) + relative
        with attribute(run=run, attempt=attempt, purpose="result"):
            return download(
                Download(
                    url=self._bucket.get_url(key, _grant_expiry()),
                    sha256=expected.sha256,
                    size_bytes=expected.size_bytes,
                ),
                destination / Path(name).name,
                send=self._bucket.send,
            )
