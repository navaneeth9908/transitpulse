# TransitPulse roadmap

The MVP is limited to the MTA A/C/E feed group. Every milestone must preserve immutable source evidence, use deterministic synthetic fixtures in CI, and finish with verification before publication.

- [x] Day 1 — Scaffold package contracts and decode synthetic GTFS-Realtime snapshots.
- [x] Day 2 — Add pinned local Kafka KRaft and PostgreSQL infrastructure with health checks.
- [ ] Day 3 — Ingest and version the supplemented static GTFS schedule safely.
- [ ] Day 4 — Decode live A/C/E trip updates and vehicle positions with feed-time checks.
- [ ] Day 5 — Publish deterministic event keys and explicit Kafka topic contracts.
- [ ] Day 6 — Archive compressed immutable payloads and replay manifests.
- [ ] Day 7 — Persist append-only prediction history and replay-safe latest state.
- [ ] Day 8 — Normalize trip and directional stop joins while retaining unmatched facts.
- [ ] Day 9 — Calculate prediction revisions, predicted headways, and stale-feed indicators.
- [ ] Day 10 — Ingest and correlate subway service alerts.
- [ ] Day 11 — Build tested dbt reliability and data-health marts.
- [ ] Day 12 — Serve arrivals, reliability, and health through FastAPI and a report CLI.
- [ ] Day 13 — Add Prometheus metrics, alert rules, and operational runbooks.
- [ ] Day 14 — Prove deterministic replay, complete a bounded live soak, and publish acceptance evidence.

## Completion contract

A populated repository or successful unit test is not enough. Day 14 requires reproducible local startup, offline CI fixtures, idempotent replay, late-event protection, dead-letter handling, visible join coverage, data freshness disclosure, a clean 30-minute live soak, documented data terms, and green CI on the published commit.
