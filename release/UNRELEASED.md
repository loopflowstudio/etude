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
