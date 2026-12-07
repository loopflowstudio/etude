# Unreleased

These notes help existing Etude users upgrade their experiments to the next release.

## Larger evaluation jobs

`etude launch eval_suite.py --rent gpu-l4 --quote` now accepts up to 16 MiB
of JSON, up from 1 MiB. Larger quotes fail before upload with the request size
and limit. The provisioner can now dispatch session outboxes in heartbeat
replies up to 32 MiB, up from 4 MiB. It checks the size before renting.

Upgrade the submitting client for quotes over 1 MiB. Upgrade joined hosts
running `etude-sdk` 0.7.0 or earlier before dispatching a reply over 4 MiB.
For uv projects, run `uv sync --upgrade-package etude-sdk`.
Heartbeat exchanges now allow 30 seconds. An exchange already in flight at
shutdown can consume the five seconds reserved for final delivery.

Each launched job's config travels to the host once. The worker can publish
progress without sending the config back. The run page reads the config from
the stored launch spec. Rolling the server back can hide the config for
attempts observed on this version. Upgrading restores it without a migration.
