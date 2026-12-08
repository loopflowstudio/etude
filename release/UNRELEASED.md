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

- **Direct binary `PUT` uploads.** For storage-backed targets, `etude launch` requests a short-lived presigned `PUT` plan from `POST /api/source-uploads`, uploads raw `.tar.gz` bytes directly to S3 or R2 up to the full 64 MiB archive limit (skipping upload on repeat launches of an already-staged commit), and sends a digest-only `POST /api/launch` without writing archive bytes to Postgres `source_archives`.
- **Web bucket credentials for storage-backed targets.** Run `etude server upgrade` before restarting Web, and supply object-only S3/R2 environment variables (`R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` or `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, optional `AWS_SESSION_TOKEN`) to `etude server run` when using bucket storage (Web never reads `~/.aws`, AWS CLI, EC2 IMDS, `R2_API_TOKEN`, or cloud provider keys). Missing Web bucket keys on a storage-backed target return `503 source_storage_unavailable`. Storage-less pools still require no bucket keys anywhere.
- **Rolling compatibility.** Newer clients fall back cleanly to inline `source_archive` against `v0.7.0` servers (which do not serve `POST /api/source-uploads`).
