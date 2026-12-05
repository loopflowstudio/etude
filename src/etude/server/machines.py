"""Combine machine heartbeats with active runs for the Machines page."""

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from html import escape
from typing import Literal
from urllib.parse import quote

from psycopg import Connection
from psycopg.rows import dict_row

from etude.push import MachineHardware, Telemetry, run_path
from etude.server.markup import age, table
from etude.server.projection import ACTIVE_RUN, SILENT, RunLink
from etude.spec import Record, number

_STALE_HEARTBEAT = timedelta(seconds=120)
_HEARTBEAT_VISIBILITY = timedelta(days=14)


class _JoinedMachine(Record):
    hardware: MachineHardware
    labels: tuple[str, ...]
    telemetry: Telemetry | None = None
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
    heartbeat: _JoinedMachine | None
    runs: tuple[_MachineRun, ...]


def read_machines(db: Connection, now: datetime) -> list[MachineRow]:
    with db.cursor(row_factory=dict_row) as cursor:
        heartbeats = {
            row["name"]: _JoinedMachine.model_validate(row)
            for row in cursor.execute(
                "SELECT name,labels,hardware,telemetry,seen_at,ended_at FROM machines WHERE seen_at >= %s",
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
    return f'<div class="machines">{table(columns, [_render_row(row, now) for row in rows])}</div>'


def _render_row(row: MachineRow, now: datetime) -> str:
    # An active run is stronger evidence than a missed heartbeat or a stopped join process.
    state = row.heartbeat.idle_state(now) if row.heartbeat and not row.runs else "busy"
    badge = f'<span class="pill"><i class="state-dot" data-state="{state}" aria-hidden="true"></i>{state}</span>'
    active = "".join(f"<li>{_run_links(run)}</li>" for run in row.runs)
    runs = f"<ul>{active}</ul>" if active else "—"
    hardware, labels, heartbeat = "—", "—", "seen through its runs"
    if machine := row.heartbeat:
        hardware = _hardware(machine.hardware)
        if state != "offline" and machine.telemetry is not None:
            utilization = _telemetry(machine.telemetry)
            if utilization:
                hardware = f"{hardware}<small>{utilization}</small>"
        labels = escape(", ".join(machine.labels)) or "—"
        heartbeat = (
            f'<time datetime="{machine.seen_at.isoformat()}">{age(machine.seen_at, now)}</time>'
        )
    return (
        f'<tr><th scope="row">{escape(row.name)}</th><td>{badge}</td><td>{hardware}</td>'
        f"<td>{labels}</td><td>{heartbeat}</td><td>{runs}</td></tr>"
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
