"""Decode immutable GTFS-Realtime source snapshots."""

from dataclasses import dataclass

from google.protobuf.message import DecodeError
from google.transit import gtfs_realtime_pb2


@dataclass(frozen=True, slots=True)
class SnapshotSummary:
    """Small, deterministic facts read directly from one GTFS-RT snapshot."""

    feed_version: str
    feed_timestamp: int | None
    entity_count: int
    trip_update_count: int
    vehicle_count: int
    alert_count: int


def summarize_snapshot(payload: bytes) -> SnapshotSummary:
    """Parse a GTFS-RT payload without inventing processing-time metadata."""

    if not payload:
        raise ValueError("GTFS-Realtime payload is empty")

    feed = gtfs_realtime_pb2.FeedMessage()
    try:
        feed.ParseFromString(payload)
    except DecodeError as exc:
        raise ValueError("GTFS-Realtime payload is malformed") from exc

    if not feed.IsInitialized():
        raise ValueError("GTFS-Realtime payload is missing required fields")

    return SnapshotSummary(
        feed_version=feed.header.gtfs_realtime_version,
        feed_timestamp=feed.header.timestamp if feed.header.HasField("timestamp") else None,
        entity_count=len(feed.entity),
        trip_update_count=sum(entity.HasField("trip_update") for entity in feed.entity),
        vehicle_count=sum(entity.HasField("vehicle") for entity in feed.entity),
        alert_count=sum(entity.HasField("alert") for entity in feed.entity),
    )
