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
    name: str
    seen_at: datetime
    ended_at: datetime | None


class _MachineRun(RunLink):
    experiment: str
    machine: str | None


@dataclass(frozen=True)
class MachineRow:
    """A joined machine, or a host known only from active runs that push its name."""

    name: str
    joined: _JoinedMachine | None
    runs: tuple[_MachineRun, ...]

    def state(self, now: datetime) -> Literal["online", "busy", "stale", "offline"]:
        # A run pushing under the name is the strongest evidence the machine is up,
        # even when its join process died without announcing an end.
        if self.runs:
            return "busy"
        if self.joined is None or self.joined.ended_at is not None:
            return "offline"
        return "stale" if now - self.joined.seen_at >= _STALE_HEARTBEAT else "online"


def announce_machine(db: Connection, name: str, announcement: MachineAnnouncement) -> None:
    """Upsert the machine's row; a machine that announces after ending has joined again."""
    db.execute(
        """INSERT INTO machines (name, labels, hardware, ended_at)
           VALUES (%s, %s, %s, CASE WHEN %s THEN now() END)
           ON CONFLICT (name) DO UPDATE SET
             labels=excluded.labels, hardware=excluded.hardware, seen_at=excluded.seen_at,
             ended_at=excluded.ended_at,
             joined_at=CASE WHEN machines.ended_at IS NULL THEN machines.joined_at
                            ELSE excluded.joined_at END""",
        (
            name,
            list(announcement.labels),
            Jsonb(announcement.hardware.model_dump(mode="json")),
            announcement.ended,
        ),
    )


def read_machines(db: Connection, now: datetime) -> list[MachineRow]:
    with db.cursor(row_factory=dict_row) as cursor:
        joined = [
            _JoinedMachine.model_validate(row)
            for row in cursor.execute(
                "SELECT name,labels,hardware,seen_at,ended_at FROM machines ORDER BY name"
            )
        ]
        runs = [
            _MachineRun.model_validate(row)
            for row in cursor.execute(
                f"""SELECT uid,address,experiment,machine FROM runs WHERE {ACTIVE_RUN}
                    ORDER BY experiment,address,uid""",
                (now - SILENT,),
            )
        ]
    hosts: defaultdict[str, list[_MachineRun]] = defaultdict(list)
    for run in runs:
        if run.machine:
            hosts[run.machine].append(run)
    rows = [MachineRow(m.name, m, tuple(hosts.pop(m.name, ()))) for m in joined]
    rows.extend(MachineRow(host, None, tuple(runs)) for host, runs in hosts.items())
    return sorted(rows, key=lambda row: (row.name.casefold(), row.name))


def render_machines(rows: list[MachineRow], now: datetime) -> str:
    if not rows:
        return (
            "<p>No machines yet. Hosts appear here while they push a run. "
            "Run <code>etude machine join NAME</code> on a machine you own to list it when idle.</p>"
        )
    columns = ("Machine", "State", "Hardware", "Labels", "Heartbeat", "Active runs")
    return f'<div class="machine-inventory">{table(columns, [_render_row(row, now) for row in rows])}</div>'


def _render_row(row: MachineRow, now: datetime) -> str:
    state = row.state(now)
    badge = f'<span class="pill"><i class="state-dot" data-state="{state}" aria-hidden="true"></i>{state}</span>'
    active = "".join(f"<li>{_run_links(run)}</li>" for run in row.runs)
    runs = f"<ul>{active}</ul>" if active else "—"
    hardware, labels, heartbeat = "—", "—", "seen through its runs"
    if machine := row.joined:
        hardware = _hardware(machine.hardware)
        labels = escape(", ".join(machine.labels)) or "—"
        heartbeat = (
            f'<time datetime="{machine.seen_at.isoformat()}">{age(machine.seen_at, now)}</time>'
        )
    return (
        f'<tr><th scope="row">{escape(row.name)}</th><td>{badge}</td><td>{hardware}</td>'
        f"<td>{labels}</td><td>{heartbeat}</td><td>{runs}</td></tr>"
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
    experiment = quote(run.experiment, safe="")
    return (
        f'<a href="{run_path(run.uid)}">{escape(run.address)}</a>'
        f'<small><a href="/experiments/{experiment}">{escape(run.experiment)}</a></small>'
    )
