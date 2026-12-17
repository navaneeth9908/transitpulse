# A/C/E realtime decoder

TransitPulse decodes the official `nyct/gtfs-ace` Protocol Buffer feed into deterministic trip-update and vehicle-position records. It retains source entity, trip, route, stop, vehicle, schedule-relationship, and event-time fields without joining or inventing schedule facts.

```python
from datetime import UTC, datetime

from transitpulse.realtime import decode_ace_snapshot

snapshot = decode_ace_snapshot(payload, observed_at=datetime.now(UTC))
print(snapshot.feed_timestamp, snapshot.feed_age_seconds, snapshot.is_realtime)
print(len(snapshot.trip_updates), len(snapshot.vehicle_positions))
```

## Feed-time contract

- `observed_at` must be timezone-aware.
- The source feed timestamp is required.
- A timestamp more than five seconds ahead of the observation time is rejected as implausible clock skew.
- Feed age is computed with exact integer microseconds before conversion to fractional seconds for reporting.
- `is_realtime` is `False` when age exceeds 60 seconds, matching the MTA terms' required not-real-time disclosure threshold.
- Stale observations remain decodable so later capture and data-quality milestones can preserve and measure them rather than silently dropping evidence.

The decoder does not fetch, proxy, archive, join, or persist the feed. Those responsibilities remain separate roadmap milestones. Synthetic tests cover the contract offline; raw live payloads are excluded from Git.
