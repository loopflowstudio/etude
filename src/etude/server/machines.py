"""Machine announcements replace the current inventory and renew liveness in Postgres."""

from psycopg import Connection
from psycopg.types.json import Jsonb

from etude.push import MachineAnnouncement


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
