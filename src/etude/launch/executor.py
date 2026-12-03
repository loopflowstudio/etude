"""Layer 2: acquire a machine, start its session and read its journal.

Only this composition joins machine lifecycle, startup and evidence transport.
The launcher depends on its public execution protocol, never on SSH or a provider.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Protocol

from etude.launch.errors import Refused
from etude.launch.provisioner.machines import (
    Allocation,
    Bill,
    MachineRequest,
    Machines,
    OwnedMachine,
    Safeguards,
    check_creation,
)
from etude.launch.records import (
    BootstrapLinks,
    LogStream,
    Machine,
    MachineTemplate,
    Offer,
    OnDemand,
    Session,
)
from etude.launch.schemas import Observation, Packet, Work
from etude.launch.startup import ProcessStart
from etude.launch.storage.disk import DirectoryJournal
from etude.push import ServerGrantTarget
from etude.storage_timeout import StorageUnavailable


class Execution(Protocol):
    def started(self, session_id: str) -> bool: ...
    def allocation(self, session_id: str) -> Allocation | None:
        """The provider's receipt for a rented machine: its charged price and hardware.

        None for a machine you own, and while no receipt is found.
        """
        ...

    def bill(self, session: Session, now: datetime) -> Bill | None: ...

    def offer(self) -> Offer:
        """What a rented machine created now would be, its US dollars per hour, and whether one can be had."""
        ...

    def create(
        self, packet: Packet, server_grants: dict[str, ServerGrantTarget] | None = None
    ) -> str:
        """Get the machine for this packet's working session and return the provider's name for it.

        Called at most once per packet. Raise Refused only when no machine was supplied.
        """
        ...

    def add(
        self,
        session_id: str,
        work: Work,
        server_grant: ServerGrantTarget | None = None,
        *,
        finish: bool = False,
    ) -> None:
        """Hand one more piece of work to a kept session. Safe to repeat."""
        ...

    def stage(self, repo: str, commit: str) -> None:
        """Put a commit's source where this execution's machines fetch it. Safe to repeat."""
        ...

    def find(self, session_id: str) -> str | None:
        """Recover the provider's name after a lost create reply.

        None confirms non-acquisition; uncertain lookup raises an operational error.
        """
        ...

    def observe(self, session_id: str) -> Observation: ...

    def held(self, run: str, key: str | None = None) -> dict[str, bytes]:
        """What a machine without this one's storage needs of a run's folder, by key.

        A retry elsewhere: `etude.carriage.restore_set`. With `key`, just that
        recorded file and its record (`etude.carriage.recorded_file`), as a
        job's input. Read from the storage this machine keeps records in, else
        from its disk. Raises while neither can be reached.
        """
        ...

    def hold(self, run: str, files: dict[str, bytes]) -> None:
        """Put a run's folder, relayed from the machine that held it, on this one. Safe to repeat."""
        ...

    def stop(self, session_id: str, attempt: str) -> None:
        """Ask one attempt to stop. Safe to repeat."""
        ...

    def end(self, session_id: str) -> datetime | None:
        """End the session and return when it ended, or None if that is not confirmed."""
        ...

    def finish(self, session_id: str) -> datetime | None:
        """Tell a kept session no more work will come, and return when it ended, if it has.

        It ends once its work is done, after delivering its final files and
        its end receipt; a rented machine then deletes itself. Safe to repeat.
        """
        ...

    def logs(
        self, session_id: str, attempt: str | None = None, *, producer: str = "job"
    ) -> LogStream: ...

    def fetch(self, session_id: str, attempt: str, name: str, destination: Path) -> Path:
        """Copy one output into the destination directory and return its path."""
        ...


class Journal(Protocol):
    def add(
        self,
        session_id: str,
        work: Work,
        server_grant: ServerGrantTarget | None = None,
        *,
        finish: bool = False,
    ) -> None: ...
    def stage(self, repo: str, commit: str) -> None: ...
    def observe(self, session_id: str) -> Observation: ...
    def held(self, run: str, key: str | None = None) -> dict[str, bytes]: ...
    def hold(self, run: str, files: dict[str, bytes]) -> None: ...
    def stop(self, session_id: str, attempt: str) -> None: ...
    def logs(
        self, session_id: str, attempt: str | None = None, *, producer: str = "job"
    ) -> LogStream: ...
    def fetch(self, session_id: str, attempt: str, name: str, destination: Path) -> Path: ...
    def started(self, session_id: str) -> bool: ...
    def claimed(self, session_id: str) -> bool:
        """Whether a start reached the machine, even if its worker is not running yet."""
        ...

    def ended(self, session_id: str) -> datetime | None: ...
    def prepare(
        self,
        packet: Packet,
        *,
        expires_at: datetime | None = None,
        server_grants: dict[str, ServerGrantTarget] | None = None,
    ) -> BootstrapLinks | None: ...
    def end(self, session_id: str) -> datetime | None: ...
    def finish(self, session_id: str) -> datetime | None: ...


class Starter(Protocol):
    def start(
        self,
        machine: Allocation,
        packet: Packet,
        bootstrap: BootstrapLinks | None,
        server_grants: dict[str, ServerGrantTarget] | None = None,
    ) -> None: ...


class Executor:
    def __init__(
        self,
        machines: Machines,
        starter: Starter | None,
        journal: Journal,
        *,
        control: Journal | None = None,
    ) -> None:
        self.machines, self.starter, self.journal = machines, starter, journal
        self.control = control or journal

    @property
    def track_directory(self) -> Path | None:
        if isinstance(self.journal, DirectoryJournal):
            return self.journal.track_directory
        return None

    def offer(self) -> Offer:
        return self.machines.offer()

    def create(
        self, packet: Packet, server_grants: dict[str, ServerGrantTarget] | None = None
    ) -> str:
        deadline = packet.deadline
        # Storage needs time to deliver its final evidence before the machine ends.
        if not self.machines.owned and packet.delivery_seconds is not None:
            assert deadline is not None
            life = max(0.0, (deadline - datetime.now(UTC)).total_seconds())
            packet = packet.model_copy(
                update={
                    "deadline": deadline - timedelta(seconds=min(packet.delivery_seconds, life))
                }
            )
        try:
            bootstrap = self.journal.prepare(
                packet, expires_at=deadline, server_grants=server_grants
            )
        except StorageUnavailable as error:
            # Nothing has been asked of the provider: no machine can exist. An R2
            # storage whose keys cannot be granted fails here, before any rental.
            raise Refused(f"storage could not prepare the session: {error}") from error
        check_creation()
        machine = self.machines.create(
            MachineRequest(
                session=packet.session,
                startup_deadline=packet.startup_deadline,
                deadline=deadline,
                cap_usd=packet.cap_usd,
                cap_units=packet.cap_units,
                max_units_per_hour=packet.max_units_per_hour,
                log_seconds=packet.log_seconds,
                bootstrap=bootstrap,
            )
        )
        if self.machines.owned:
            assert self.starter is not None
            self.starter.start(machine, packet, bootstrap, None if bootstrap else server_grants)

        return machine.id

    def find(self, session_id: str) -> str | None:
        if self.machines.owned:
            # The host itself answers, even where storage is the journal.
            return session_id if self.control.claimed(session_id) else None
        return self.machines.find(session_id)

    def observe(self, session_id: str) -> Observation:
        seen = self.journal.observe(session_id)
        alive = seen.alive and self.machines.alive(session_id)
        if alive and self.control is not self.journal:
            # Until storage confirms final delivery, check the process on the host.
            alive = self.control.observe(session_id).alive
        return seen.model_copy(update={"alive": alive})

    def started(self, session_id: str) -> bool:
        return self.journal.started(session_id)

    def allocation(self, session_id: str) -> Allocation | None:
        return None if self.machines.owned else self.machines.allocation(session_id)

    def bill(self, session: Session, now: datetime) -> Bill | None:
        return self.machines.bill(session, now)

    def end(self, session_id: str) -> datetime | None:
        if self.machines.owned:
            ended = self.control.end(session_id)
            # The worker can acknowledge shutdown while its courier is still uploading.
            if (
                ended is not None
                and self.control is not self.journal
                and self.journal.ended(session_id) is None
                and self.control.observe(session_id).alive
            ):
                return None
            return ended
        note = self.journal.ended(session_id)
        gone = self.machines.end(session_id)
        return (note or gone) if gone is not None else None

    def finish(self, session_id: str) -> datetime | None:
        return self.journal.finish(session_id)

    def add(
        self,
        session_id: str,
        work: Work,
        server_grant: ServerGrantTarget | None = None,
        *,
        finish: bool = False,
    ) -> None:
        self.journal.add(session_id, work, server_grant, finish=finish)

    def stage(self, repo: str, commit: str) -> None:
        self.journal.stage(repo, commit)

    def held(self, run: str, key: str | None = None) -> dict[str, bytes]:
        return self.journal.held(run, key)

    def hold(self, run: str, files: dict[str, bytes]) -> None:
        # The machine's own control reaches its disk even where storage is the journal.
        self.control.hold(run, files)

    def stop(self, session_id: str, attempt: str) -> None:
        self.journal.stop(session_id, attempt)

    def logs(
        self, session_id: str, attempt: str | None = None, *, producer: str = "job"
    ) -> LogStream:
        return self.journal.logs(session_id, attempt, producer=producer)

    def fetch(self, session_id: str, attempt: str, name: str, destination: Path) -> Path:
        return self.journal.fetch(session_id, attempt, name, destination)


def local(root: Path) -> Executor:
    return Executor(OwnedMachine(), ProcessStart(root), DirectoryJournal(root))


@dataclass(frozen=True)
class ProviderService:
    """Connect to a provider and check its template before opening any connection."""

    connect: Callable[[Machine | OnDemand], Execution]
    safeguards: Safeguards = Safeguards()
    stock_image: bool = True
    validate: Callable[[MachineTemplate], str | None] | None = None
    startup_seconds: int = field(kw_only=True)

    def __call__(self, held: Machine | OnDemand) -> Execution:
        return self.connect(held)
