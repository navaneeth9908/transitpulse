# TransitPulse

TransitPulse is a replayable real-time data platform for measuring the stability and freshness of NYC subway arrival predictions.

The two-week MVP is intentionally limited to the MTA A/C/E GTFS-Realtime feed. It preserves immutable source snapshots, normalizes events, measures prediction volatility and predicted headway gaps, and exposes data health and reliability through tested interfaces.

> MTA data is provided under the MTA data feed terms. TransitPulse is an independent portfolio project and is not endorsed or licensed by the MTA.

## Day 1 baseline

The initial vertical slice decodes a synthetic GTFS-Realtime snapshot and summarizes its feed version, source timestamp, entity count, and entity types. Synthetic fixtures keep continuous integration independent of the live MTA service.

## Development

Requirements: Python 3.11+ and `uv`.

```bash
uv sync --group dev
uv run --group dev pytest
uv run --group dev ruff format --check .
uv run --group dev ruff check .
uv run --group dev mypy
```

Live feed access, immutable capture, Kafka, PostgreSQL, dbt, replay, API serving, and observability are delivered as later milestones documented in [`ROADMAP.md`](ROADMAP.md).

## Data terms

Code in this repository is licensed under Apache-2.0. MTA source data is governed separately by the [MTA data feed terms](https://www.mta.info/developers/terms-and-conditions). Raw captures, derived databases, and credentials are not committed.
