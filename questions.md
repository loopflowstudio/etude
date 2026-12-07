# Decisions

- Keep the production investigation read-only. The report records a completed mitigation, and the live status check found no queued work or active rentals on the two RunPod supplies. The PRO 6000 acquired an 80 GiB override during the investigation. Leave that separate operator change in place for rollout verification.
- Fix the RunPod catalog parser in this workspace. The live `memory` field explains why packed quotes can still fail after the offer timestamp starts advancing. Keep the existing GB-to-GiB conversion and placement headroom.
- Put the offer fence in a Postgres settings revision. Existing rows can refresh without a JSON backfill, and a database trigger covers settings edits made by the existing writer.
