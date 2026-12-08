# Unreleased

These notes help existing Etude users upgrade their experiments to the next release.

## Direct-to-bucket launch source uploads

```sh
# Self-hosted two-process server with R2 or S3 storage:
# provide object-only bucket env keys to Web (never R2_API_TOKEN or provider keys)
export R2_ACCOUNT_ID=... R2_ACCESS_KEY_ID=... R2_SECRET_ACCESS_KEY=...
uv run --extra server etude server upgrade
uv run --extra server etude server run
```

`etude launch` uploads compressed source archives up to 64 MiB directly to S3
or R2. Repeat launches reuse the staged archive. Storage-less pools and
clients launching against v0.7.0 servers continue to send source inline.

Self-hosted operators should migrate the database and export object credentials
to Web before restarting it. For S3, set `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY` and, for temporary credentials, `AWS_SESSION_TOKEN`.
Missing credentials on a required bucket request return
`503 source_storage_unavailable`. Keep provider keys and `R2_API_TOKEN` on
the provisioner.
