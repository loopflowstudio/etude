# Unreleased

These notes help existing Etude users upgrade their experiments to the next release.

## Open-source SDK / hosted server boundary

`etude-sdk` (MIT) now ships only the client, tracking, evaluation, standalone report
renderer, worker runtime, and stateless HTTP CLI (including `etude queue` and
`etude inquiry`). The `etude-sdk[server]` extra, `etude server` subcommands,
Postgres migrations, scheduler, and cloud provider drivers have moved out of this
repository into the separate `etude-server` package.

## Direct-to-bucket launch source uploads

`etude launch` uploads compressed source archives up to 64 MiB directly to S3
or R2 via presigned links returned by Etude Server. Repeat launches reuse the
staged archive. Storage-less pools and clients launching against v0.7.0 servers
continue to send source inline.

## Larger evaluation jobs

`etude launch eval_suite.py --rent gpu-l4 --quote` now accepts up to 16 MiB
of JSON, up from 1 MiB. Larger quotes fail before upload with the request size
and limit. Joined hosts accept heartbeat replies up to 32 MiB, up from 4 MiB,
and allow 30 seconds per heartbeat exchange (an exchange already in flight at
shutdown can consume the five seconds reserved for final delivery).

Upgrade the submitting client for quotes over 1 MiB, and upgrade joined hosts
running `etude-sdk` 0.7.0 or earlier before dispatching a reply over 4 MiB:
`uv sync --upgrade-package etude-sdk`.

Each launched job's config travels to the host once in `Work.config`; hosted
attempt grants omit `context.config` so workers do not echo it on every
observation.
