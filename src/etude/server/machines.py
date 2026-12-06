"""Project joined hosts, held rentals and their active runs for the Machines page."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from html import escape
from itertools import groupby
from typing import Literal
from urllib.parse import quote

from psycopg import Connection
from psycopg.rows import dict_row

from etude.launch.records import Hardware
from etude.push import MachineHardware, Telemetry, run_path
from etude.server.markup import age, control_form, table
from etude.server.projection import ACTIVE_RUN, SILENT, RunLink
from etude.spec import Record, number

_STALE_HEARTBEAT = timedelta(seconds=120)
_HEARTBEAT_VISIBILITY = timedelta(days=14)

type _MachineState = Literal[
    "online", "off", "stale", "offline", "starting", "available", "busy", "terminating"
]


class _JoinedMachine(Record):
    labels: tuple[str, ...]
    telemetry: Telemetry | None = None
    seen_at: datetime
    ended_at: datetime | None
    off: bool  # takes no new work; what it holds finishes

    def idle_state(self, now: datetime) -> _MachineState:
        if self.ended_at is not None:
            return "offline"
        if now - self.seen_at >= _STALE_HEARTBEAT:
            return "stale"
        return "off" if self.off else "online"


class _MachineRun(RunLink):
    experiment: str
    managed: bool


class _ActiveRental(Record):
    deadline: datetime
    started_at: datetime | None
    terminate_requested_at: datetime | None
    rental_hardware: Hardware | None


@dataclass(frozen=True)
class MachineRow:
    """A machine with a heartbeat, a held rental, or active runs."""

    name: str
    observed_hardware: MachineHardware | None
    heartbeat: _JoinedMachine | None
    rental: _ActiveRental | None
    supply: str | None
    runs: tuple[_MachineRun, ...]


def read_machines(db: Connection, now: datetime) -> list[MachineRow]:
    with db.cursor(row_factory=dict_row) as cursor:
        rows = cursor.execute(
            f"""WITH held AS (
                    SELECT s.machine AS name,r.deadline,s.started_at,s.terminate_requested_at,
                           s.hardware AS rental_hardware
                    FROM sessions s JOIN rentals r USING (machine)
                    WHERE s.ended_at IS NULL AND s.refused_at IS NULL
                ), visible AS (
                    SELECT * FROM held
                    UNION ALL
                    SELECT name,NULL,NULL,NULL,NULL FROM machines
                    WHERE kind <> 'rented' AND seen_at >= %s
                ), active_runs AS (
                    SELECT e.uid,e.address,e.experiment,a.machine,true AS managed
                    FROM launcher_attempts a JOIN launcher_runs r ON r.id=a.run
                    JOIN runs e ON e.uid=r.run_uid WHERE a.outcome IS NULL
                    UNION ALL
                    SELECT e.uid,e.address,e.experiment,e.machine,false FROM runs e
                    WHERE {ACTIVE_RUN} AND e.machine <> ''
                      AND NOT EXISTS (SELECT FROM launcher_runs r WHERE r.run_uid=e.uid)
                )
                SELECT coalesce(v.name,a.machine) AS name,m.labels,m.telemetry,
                       NULLIF(m.hardware, '{{}}'::jsonb) AS observed_hardware,
                       CASE WHEN v.deadline IS NULL THEN m.seen_at END AS seen_at,m.ended_at,m.off,
                       coalesce(m.pool,m.ondemand) AS supply,
                       v.deadline,v.started_at,v.terminate_requested_at,v.rental_hardware,
                       a.uid,a.address,a.experiment,a.managed
                FROM visible v FULL JOIN active_runs a ON a.machine=v.name
                LEFT JOIN machines m ON m.name=v.name
                ORDER BY name,a.experiment,a.address,a.uid""",
            (now - _HEARTBEAT_VISIBILITY, now - SILENT),
        )
        machines = []
        for name, group in groupby(rows, lambda row: row["name"]):
            first, *rest = group
            observed = first["observed_hardware"]
            machines.append(
                MachineRow(
                    name=name,
                    observed_hardware=(
                        MachineHardware.model_validate(observed) if observed is not None else None
                    ),
                    heartbeat=_JoinedMachine.model_validate(first) if first["seen_at"] else None,
                    rental=_ActiveRental.model_validate(first) if first["deadline"] else None,
                    supply=first["supply"],
                    runs=tuple(
                        _MachineRun.model_validate(row) for row in (first, *rest) if row["uid"]
                    ),
                )
            )
    return sorted(machines, key=lambda row: (row.name.casefold(), row.name))


def render_machines(rows: list[MachineRow], now: datetime) -> str:
    if not rows:
        return (
            "<p>No machines yet. Hosts appear here while they push a run. "
            "Run <code>etude machine join</code> on a machine you own to list it when idle.</p>"
        )
    columns = (
        "Machine",
        "State",
        "Hardware",
        "Labels",
        "Heartbeat",
        "Active runs",
        "Supply",
        "Actions",
    )
    return f'<div class="machines">{table(columns, [_render_row(row, now) for row in rows])}</div>'


def _render_row(row: MachineRow, now: datetime) -> str:
    # An active run is stronger evidence than a missed heartbeat or a stopped join process.
    state = row.heartbeat.idle_state(now) if row.heartbeat and not row.runs else "busy"
    active = "".join(f"<li>{_run_links(run)}</li>" for run in row.runs)
    runs = f"<ul>{active}</ul>" if active else "—"
    hardware, labels, heartbeat = "—", "—", "seen through its runs"
    actions = "—"
    if row.observed_hardware is not None:
        hardware = _hardware(row.observed_hardware)
    if machine := row.heartbeat:
        if state != "offline" and machine.telemetry is not None:
            utilization = _telemetry(machine.telemetry)
            if utilization:
                hardware = f"{hardware}<small>{utilization}</small>"
        labels = escape(", ".join(machine.labels)) or "—"
        heartbeat = (
            f'<time datetime="{machine.seen_at.isoformat()}">{age(machine.seen_at, now)}</time>'
        )
        if row.supply is not None and row.rental is None:
            # A pool member: Off keeps new work away; what it holds finishes.
            turn = "on" if machine.off else "off"
            actions = control_form(
                f"/machines/{quote(row.name, safe='')}/{turn}", turn.title(), subject=row.name
            )
    if rental := row.rental:
        if row.observed_hardware is None and rental.rental_hardware is not None:
            hardware = escape(str(rental.rental_hardware))
        heartbeat = "—"
        if rental.terminate_requested_at is not None:
            state, actions = "terminating", "Termination requested"
        else:
            state = "starting" if rental.started_at is None else "busy" if row.runs else "available"
            count = sum(run.managed for run in row.runs)
            label = "Terminate"
            if count:
                label += f" and stop {count} {'run' if count == 1 else 'runs'}"
            actions = control_form(
                f"/machines/{quote(row.name, safe='')}/terminate",
                label,
                subject=f"on {row.name}" if count else row.name,
            )
    badge = f'<span class="pill"><i class="state-dot" data-state="{state}" aria-hidden="true"></i>{state}</span>'
    supply = escape(row.supply or "—")
    if rental is not None:
        deadline = rental.deadline.astimezone(UTC)
        supply += f'<small>Until <time datetime="{deadline.isoformat()}">{deadline:%b %d %H:%M UTC}</time></small>'
    return (
        f'<tr><th scope="row">{escape(row.name)}</th><td>{badge}</td><td>{hardware}</td>'
        f"<td>{labels}</td><td>{heartbeat}</td><td>{runs}</td>"
        f"<td>{supply}</td><td>{actions}</td></tr>"
    )


def _telemetry(telemetry: Telemetry) -> str:
    parts: list[str] = []
    if telemetry.gpu_util_percent is not None:
        parts.append(f"GPU {number(telemetry.gpu_util_percent)}%")
    if telemetry.gpu_memory_used_mb is not None and telemetry.gpu_memory_total_mb is not None:
        used_gb = telemetry.gpu_memory_used_mb / 1024.0
        total_gb = telemetry.gpu_memory_total_mb / 1024.0
        parts.append(f"VRAM {used_gb:.1f}/{total_gb:.1f} GB")
    if telemetry.memory_used_mb is not None and telemetry.memory_total_mb is not None:
        used_gb = telemetry.memory_used_mb / 1024.0
        total_gb = telemetry.memory_total_mb / 1024.0
        parts.append(f"RAM {used_gb:.1f}/{total_gb:.1f} GB")
    if telemetry.cpu_load_1m is not None:
        parts.append(f"load {telemetry.cpu_load_1m:.2f}")
    return escape(" · ".join(parts))


def _hardware(hardware: MachineHardware) -> str:
    accelerator = {"cuda": "CUDA", "metal": "Metal"}.get(hardware.accelerator or "", "")
    specs = []
    for gpu in hardware.gpus:
        details = [accelerator] if accelerator else []
        if gpu.memory_gb is not None:
            details.append(f"{number(gpu.memory_gb)} GB")
        suffix = f" ({', '.join(details)})" if details else ""
        specs.append(f"{gpu.count}× {gpu.name}{suffix}")
    if accelerator and not hardware.gpus:
        specs.append(accelerator)
    if hardware.cpus is not None:
        specs.append(f"{hardware.cpus} {'CPU' if hardware.cpus == 1 else 'CPUs'}")
    if hardware.memory_gb is not None:
        specs.append(f"{number(hardware.memory_gb)} GB")
    system = " ".join(part for part in (hardware.platform, hardware.arch) if part)
    return "<br>".join(escape(line) for line in (" · ".join(specs), system) if line) or "—"


def _run_links(run: _MachineRun) -> str:
    experiment = quote(run.experiment, safe="")
    return (
        f'<a href="{run_path(run.uid)}">{escape(run.address)}</a>'
        f'<small><a href="/experiments/{experiment}">{escape(run.experiment)}</a></small>'
    )
