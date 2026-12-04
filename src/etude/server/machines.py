"""Store machine heartbeats and combine them with active runs for the Machines page."""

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
from etude.spec import Record, number

_STALE_HEARTBEAT = timedelta(seconds=120)
_HEARTBEAT_VISIBILITY = timedelta(days=14)


class _Heartbeat(Record):
    hardware: MachineHardware
    labels: tuple[str, ...]
    seen_at: datetime
    ended_at: datetime | None

    def idle_state(self, now: datetime) -> Literal["online", "stale", "offline"]:
        if self.ended_at is not None:
            return "offline"
        return "stale" if now - self.seen_at >= _STALE_HEARTBEAT else "online"


class _MachineRun(RunLink):
    experiment: str


@dataclass(frozen=True)
class MachineRow:
    """A joined machine, or a host known only from active runs that push its name."""

    name: str
    heartbeat: _Heartbeat | None
    runs: tuple[_MachineRun, ...]


def announce_machine(db: Connection, name: str, announcement: MachineAnnouncement) -> None:
    """Upsert the machine's row; a machine that announces after ending has joined again."""
    db.execute(
        """INSERT INTO machines (name, labels, hardware, ended_at)
           VALUES (%s, %s, %s, CASE WHEN %s THEN now() END)
           ON CONFLICT (name) DO UPDATE SET
             labels=excluded.labels, hardware=excluded.hardware, seen_at=excluded.seen_at,
             ended_at=excluded.ended_at,
             joined_at=CASE WHEN machines.ended_at IS NOT NULL AND excluded.ended_at IS NULL
                            THEN excluded.joined_at ELSE machines.joined_at END""",
        (
            name,
            list(announcement.labels),
            Jsonb(announcement.hardware.model_dump(mode="json")),
            announcement.ended,
        ),
    )


def read_machines(db: Connection, now: datetime) -> list[MachineRow]:
    with db.cursor(row_factory=dict_row) as cursor:
        heartbeats = {
            row["name"]: _Heartbeat.model_validate(row)
            for row in cursor.execute(
                "SELECT name,labels,hardware,seen_at,ended_at FROM machines WHERE seen_at >= %s",
                (now - _HEARTBEAT_VISIBILITY,),
            )
        }
        runs: defaultdict[str, list[_MachineRun]] = defaultdict(list)
        for row in cursor.execute(
            f"""SELECT uid,address,experiment,machine FROM runs WHERE {ACTIVE_RUN} AND machine <> ''
                ORDER BY experiment,address,uid""",
            (now - SILENT,),
        ):
            runs[row["machine"]].append(_MachineRun.model_validate(row))
    names = sorted(heartbeats.keys() | runs.keys(), key=lambda name: (name.casefold(), name))
    return [MachineRow(name, heartbeats.get(name), tuple(runs.get(name, ()))) for name in names]


def render_machines(rows: list[MachineRow], now: datetime) -> str:
    if not rows:
        return (
            "<p>No machines yet. Hosts appear here while they push a run. "
            "Run <code>etude machine join</code> on a machine you own to list it when idle.</p>"
        )
    columns = ("Machine", "State", "Hardware", "Labels", "Heartbeat", "Active runs")
    return f'<div class="machine-inventory">{table(columns, [_render_row(row, now) for row in rows])}</div>'


def _render_row(row: MachineRow, now: datetime) -> str:
    # An active run is stronger evidence than a missed heartbeat or a stopped join process.
    state = row.heartbeat.idle_state(now) if row.heartbeat and not row.runs else "busy"
    badge = f'<span class="pill"><i class="state-dot" data-state="{state}" aria-hidden="true"></i>{state}</span>'
    active = "".join(f"<li>{_run_links(run)}</li>" for run in row.runs)
    runs = f"<ul>{active}</ul>" if active else "—"
    hardware, labels, heartbeat = "—", "—", "seen through its runs"
    if machine := row.heartbeat:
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
