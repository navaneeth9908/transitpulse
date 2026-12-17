# TransitPulse

TransitPulse is a replayable real-time data platform for measuring the stability and freshness of NYC subway arrival predictions.

The two-week MVP is intentionally limited to the MTA A/C/E GTFS-Realtime feed. It preserves immutable source snapshots, normalizes events, measures prediction volatility and predicted headway gaps, and exposes data health and reliability through tested interfaces.

> MTA data is provided under the MTA data feed terms. TransitPulse is an independent portfolio project and is not endorsed or licensed by the MTA.

## Current baseline

The first vertical slice decodes a synthetic GTFS-Realtime snapshot and summarizes its feed version, source timestamp, entity count, and entity types. Synthetic fixtures keep continuous integration independent of the live MTA service.

Day 2 adds a single-node Apache Kafka KRaft broker and PostgreSQL database for local development. Both images are pinned by version and digest, persist to named volumes, expose only loopback ports, and report health through Compose. See the [Windows local infrastructure guide](docs/local-infrastructure.md).

Day 3 adds a content-addressed loader for the official MTA supplemented static GTFS archive. It uses conditional HTTP retrieval, bounded timeout/retry/download and expansion limits, validates required files and safe ZIP paths, records immutable provenance manifests, and atomically switches the active schedule. See the [static GTFS loader guide](docs/static-gtfs-loader.md).

Day 4 decodes A/C/E trip updates and vehicle positions while preserving source identifiers, stop predictions, and optional timestamps. It rejects missing or implausibly future feed timestamps and exposes the MTA one-minute freshness threshold without discarding stale observations. See the [realtime decoder guide](docs/realtime-decoder.md).

## Development

Requirements: Python 3.11+ and `uv`. Running the local infrastructure also requires a Compose-compatible Linux container runtime.

```bash
uv sync --group dev
uv run --group dev pytest
uv run --group dev ruff format --check .
uv run --group dev ruff check .
uv run --group dev mypy
```

Immutable realtime capture, Kafka topic contracts, PostgreSQL persistence, dbt, replay, API serving, and observability are delivered as later milestones documented in [`ROADMAP.md`](ROADMAP.md).

## Data terms

Code in this repository is licensed under Apache-2.0. MTA source data is governed separately by the [MTA data feed terms](https://www.mta.info/developers/terms-and-conditions). Raw captures, derived databases, and credentials are not committed.
