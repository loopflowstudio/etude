"""Store machine inventory and join it with active runs for the server's Machines page."""

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from html import escape
from typing import Literal
from urllib.parse import quote

from psycopg import Connection
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from etude.push import MachineAnnouncement, MachineHardware, run_path
from etude.server.markup import age, table
from etude.server.projection import ACTIVE_RUN, SILENT, RunLink
from etude.spec import number

_STALE_HEARTBEAT = timedelta(seconds=120)


class _JoinedMachine(MachineAnnouncement):
    machine_id: str
    last_heartbeat_at: datetime


class _MachineRun(RunLink):
    experiment: str | None = None
    machine: str | None = None
    active: bool = True


@dataclass(frozen=True)
class MachineRow:
    name: str
    joined: _JoinedMachine | None
    runs: tuple[_MachineRun, ...]

    def state(
        self, now: datetime
    ) -> Literal["online", "busy", "draining", "stale", "offline", "not joined"]:
        if self.joined is None:
            return "not joined"
        if self.joined.state == "offline":
            return "offline"
        if now - self.joined.last_heartbeat_at >= _STALE_HEARTBEAT:
            return "stale"
        if self.joined.state == "draining":
            return "draining"
        return "busy" if self.runs else "online"


def announce_machine(db: Connection, machine_id: str, announcement: MachineAnnouncement) -> None:
    db.execute(
        """INSERT INTO machines
           (machine_id, name, provider, pool, labels, hardware, ephemeral,
            hourly_rate, state, active_runs, ended_at)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                   CASE WHEN %s = 'offline' THEN now() END)
           ON CONFLICT (machine_id) DO UPDATE SET
             name=excluded.name, provider=excluded.provider, pool=excluded.pool,
             labels=excluded.labels, hardware=excluded.hardware, ephemeral=excluded.ephemeral,
             hourly_rate=excluded.hourly_rate, state=excluded.state,
             active_runs=excluded.active_runs, last_heartbeat_at=excluded.last_heartbeat_at,
             ended_at=excluded.ended_at""",
        (
            machine_id,
            announcement.name,
            announcement.provider,
            announcement.pool,
            list(announcement.labels),
            Jsonb(announcement.hardware.model_dump(mode="json")),
            announcement.ephemeral,
            announcement.hourly_rate,
            announcement.state,
            Jsonb([run.model_dump(mode="json") for run in announcement.active_runs]),
            announcement.state,
        ),
    )


def read_machines(db: Connection, now: datetime) -> list[MachineRow]:
    with db.cursor(row_factory=dict_row) as cursor:
        joined: dict[str, _JoinedMachine] = {}
        names: dict[str, str] = {}
        reporters: dict[str, str] = {}
        for row in cursor.execute("""
            SELECT machine_id,name,provider,pool,labels,hardware,ephemeral,hourly_rate,
                   state,active_runs,last_heartbeat_at FROM machines ORDER BY machine_id
            """):
            machine = _JoinedMachine.model_validate(row)
            joined[machine.machine_id] = machine
            names.setdefault(machine.name, machine.machine_id)
            for report in machine.active_runs:
                reporters.setdefault(report.run_uid, machine.machine_id)
        # Separate the active window from reported UIDs so each can use its own index.
        cutoff = now - SILENT
        runs = [
            _MachineRun.model_validate(row)
            for row in cursor.execute(
                f"""SELECT uid,address,experiment,machine,true AS active FROM runs WHERE {ACTIVE_RUN}
                    UNION ALL
                    SELECT uid,address,experiment,machine,false AS active FROM runs
                    WHERE uid=ANY(%s) AND ({ACTIVE_RUN}) IS NOT TRUE
                    ORDER BY experiment,address,uid""",
                (cutoff, list(reporters), cutoff),
            )
        ]

    assigned: defaultdict[str, list[_MachineRun]] = defaultdict(list)
    for run in runs:
        reporter = reporters.pop(run.uid, None)
        if run.active:
            host = run.machine
            machine_id = host if host in joined else names.get(host or "") or reporter or host
            if machine_id:
                assigned[machine_id].append(run)
    for uid, machine_id in sorted(reporters.items()):
        assigned[machine_id].append(_MachineRun(uid=uid, address=uid))

    rows = [
        MachineRow(machine.name, machine, tuple(assigned.pop(machine_id, ())))
        for machine_id, machine in joined.items()
    ]
    rows.extend(MachineRow(host, None, tuple(runs)) for host, runs in assigned.items())
    return sorted(rows, key=lambda row: (row.name.casefold(), row.name))


def render_machines(rows: list[MachineRow], now: datetime) -> str:
    if not rows:
        return "<p>No machines yet. Run <code>etude worker join</code> to add one.</p>"
    columns = (
        "Machine",
        "State",
        "Hardware",
        "Provider / pool",
        "Rental",
        "Last seen",
        "Active runs",
    )
    return f'<div class="machine-inventory">{table(columns, [_render_row(row, now) for row in rows])}</div>'


def _render_row(row: MachineRow, now: datetime) -> str:
    state = row.state(now)
    badge = f'<span class="pill"><i class="state-dot" data-state="{state}" aria-hidden="true"></i>{state}</span>'
    active = "".join(f"<li>{_run_links(run)}</li>" for run in row.runs)
    runs = f"<ul>{active}</ul>" if active else "—"
    hardware, placement, rental, seen = "—", "—", "—", "—"
    if machine := row.joined:
        hardware = _hardware(machine.hardware)
        placement = escape(" · ".join(part for part in (machine.provider, machine.pool) if part))
        if machine.labels:
            placement += "<br>" + escape(", ".join(machine.labels))
        terms = ["Ephemeral"] if machine.ephemeral else []
        if machine.hourly_rate is not None:
            terms.append(f"${machine.hourly_rate:f}/h")
        rental = " · ".join(terms) or "—"
        heartbeat = machine.last_heartbeat_at
        seen = f'<time datetime="{heartbeat.isoformat()}">{age(heartbeat, now)}</time>'
    return (
        f'<tr><th scope="row">{escape(row.name)}</th><td>{badge}</td><td>{hardware}</td>'
        f"<td>{placement}</td><td>{rental}</td><td>{seen}</td><td>{runs}</td></tr>"
    )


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
    link = f'<a href="{run_path(run.uid)}">{escape(run.address)}</a>'
    if run.experiment is not None:
        experiment = quote(run.experiment, safe="")
        link += f'<small><a href="/experiments/{experiment}">{escape(run.experiment)}</a></small>'
    return link
