"""Apply the server's TLS policy before opening any Postgres connection."""

import os
from ipaddress import ip_address

from psycopg import OperationalError, pq
from psycopg.conninfo import conninfo_to_dict, make_conninfo


def _local(host: str) -> bool:
    if not host or host.lower() == "localhost" or host.startswith(("/", "@")):
        return True
    try:
        return ip_address(host).is_loopback
    except ValueError:
        return False


def connection_string(url: str) -> str:
    if not url.startswith(("postgresql://", "postgres://")):
        raise ValueError("the Etude Server requires a PostgreSQL URL")
    try:
        options = conninfo_to_dict(url)
    except OperationalError:
        raise ValueError("invalid Etude Server PostgreSQL URL") from None

    # libpq can read multiple hosts, IP overrides and service files. Apply the
    # remote policy whenever a connection could use anything beyond local sockets.
    names = ("host", "hostaddr")
    hosts = [str(options.get(name) or os.getenv("PG" + name.upper(), "")) for name in names]
    service = options.get("service") or os.getenv("PGSERVICE")
    if not service and all(_local(host) for hostspec in hosts for host in hostspec.split(",")):
        return url
    if options.get("sslmode") != "verify-full":
        raise ValueError(
            "non-loopback Etude Server Postgres requires sslmode=verify-full in the database URL"
        )
    if pq.version() >= 120000:
        # GSS encryption otherwise takes priority over TLS even with verify-full.
        return make_conninfo(url, ssl_min_protocol_version="TLSv1.3", gssencmode="disable")
    return url
