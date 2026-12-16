# Architecture

## Current baseline

```text
MTA supplemented GTFS -> bounded conditional loader -> content version + active manifest

synthetic GTFS-RT bytes -> validated protobuf decoder -> deterministic summary

future producers/consumers -> Kafka 4.1.2 KRaft -> future stream processing
future application state  -> PostgreSQL 17.12 -> future marts and API
```

The baseline proves package installation and source-snapshot decoding without requiring network access. A Compose-compatible local substrate provides one combined-mode KRaft broker and PostgreSQL. Both services use named volumes, digest-pinned images, loopback-only host ports, and executable health checks. The static schedule loader preserves the official archive, hash, retrieval metadata, validated members, and extracted version before atomically replacing `active.json`; no source data is tracked in Git.

## Target two-week architecture

```text
MTA supplemented GTFS -> versioned schedule loader -------------------+
                                                                       |
MTA A/C/E GTFS-RT -> poller -> immutable compressed snapshots          |
                             + retrieval manifests                     |
                             -> Kafka topics -> stream normalizer ------+
                                                                       v
MTA subway alerts -> alert poller -> Kafka -> PostgreSQL event store
                                                   |
                                               dbt marts
                                                   |
                                      FastAPI + replay/report CLI
                                                   |
                                             Prometheus
```

## Design rules

1. Preserve `feed_timestamp` and `fetched_at` separately.
2. Fingerprint events from source feed, feed timestamp, entity ID, and payload hash.
3. Retain late events in history without allowing them to regress latest state.
4. Version static schedules by content hash and join facts to the version active at event time.
5. Preserve unmatched trip and stop facts and publish join coverage.
6. Send malformed source records to a checksum-linked dead-letter path.
7. Make replay deterministic and idempotent through database uniqueness constraints.
8. Keep continuous integration offline with generated protobuf fixtures.
9. Treat prediction volatility as prediction reliability, not ground-truth service performance.
10. Normalize service days in `America/New_York`, including DST and times after 24:00.
