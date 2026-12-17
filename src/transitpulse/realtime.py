"""Decode MTA A/C/E GTFS-Realtime trip updates and vehicle positions."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TypedDict

from google.protobuf.message import DecodeError, Message
from google.transit import gtfs_realtime_pb2


class StopPrediction(TypedDict):
    """One source stop-time prediction without derived schedule facts."""

    stop_id: str
    arrival_time: int | None
    departure_time: int | None


class TripUpdate(TypedDict):
    """Normalized fields retained from one GTFS-Realtime trip update."""

    entity_id: str
    trip_id: str
    route_id: str
    start_date: str
    schedule_relationship: int
    stops: tuple[StopPrediction, ...]


class VehiclePosition(TypedDict):
    """Normalized fields retained from one GTFS-Realtime vehicle position."""

    entity_id: str
    trip_id: str
    route_id: str
    vehicle_id: str
    stop_id: str
    timestamp: int | None


@dataclass(frozen=True, slots=True)
class AceSnapshot:
    """Decoded A/C/E snapshot with explicit feed-freshness evidence."""

    feed_version: str
    feed_timestamp: int
    feed_age_seconds: float
    is_realtime: bool
    trip_updates: tuple[TripUpdate, ...]
    vehicle_positions: tuple[VehiclePosition, ...]


def _optional_timestamp(message: Message, field: str) -> int | None:
    if not message.HasField(field):
        return None
    return int(getattr(message, field))


def decode_ace_snapshot(payload: bytes, *, observed_at: datetime) -> AceSnapshot:
    """Decode one A/C/E source snapshot and classify its one-minute freshness."""

    if observed_at.tzinfo is None or observed_at.utcoffset() is None:
        raise ValueError("observed_at must be timezone-aware")

    feed = gtfs_realtime_pb2.FeedMessage()
    try:
        feed.ParseFromString(payload)
    except DecodeError as exc:
        raise ValueError("GTFS-Realtime payload is malformed") from exc
    if not feed.IsInitialized():
        raise ValueError("GTFS-Realtime payload is missing required fields")
    if not feed.header.HasField("timestamp"):
        raise ValueError("GTFS-Realtime feed timestamp is required")

    feed_timestamp = int(feed.header.timestamp)
    epoch_delta = observed_at.astimezone(UTC) - datetime(1970, 1, 1, tzinfo=UTC)
    observed_microseconds = (
        epoch_delta.days * 86_400 + epoch_delta.seconds
    ) * 1_000_000 + epoch_delta.microseconds
    feed_age_microseconds = observed_microseconds - feed_timestamp * 1_000_000
    if feed_age_microseconds < -5_000_000:
        raise ValueError("GTFS-Realtime feed timestamp is more than 5 seconds in the future")
    feed_age_seconds = feed_age_microseconds / 1_000_000
    trip_updates: list[TripUpdate] = []
    vehicle_positions: list[VehiclePosition] = []

    for entity in feed.entity:
        if entity.HasField("trip_update"):
            update = entity.trip_update
            trip_updates.append(
                {
                    "entity_id": entity.id,
                    "trip_id": update.trip.trip_id,
                    "route_id": update.trip.route_id,
                    "start_date": update.trip.start_date,
                    "schedule_relationship": int(update.trip.schedule_relationship),
                    "stops": tuple(
                        {
                            "stop_id": stop.stop_id,
                            "arrival_time": _optional_timestamp(stop.arrival, "time"),
                            "departure_time": _optional_timestamp(stop.departure, "time"),
                        }
                        for stop in update.stop_time_update
                    ),
                }
            )
        if entity.HasField("vehicle"):
            vehicle = entity.vehicle
            vehicle_positions.append(
                {
                    "entity_id": entity.id,
                    "trip_id": vehicle.trip.trip_id,
                    "route_id": vehicle.trip.route_id,
                    "vehicle_id": vehicle.vehicle.id,
                    "stop_id": vehicle.stop_id,
                    "timestamp": _optional_timestamp(vehicle, "timestamp"),
                }
            )

    return AceSnapshot(
        feed_version=feed.header.gtfs_realtime_version,
        feed_timestamp=feed_timestamp,
        feed_age_seconds=feed_age_seconds,
        is_realtime=feed_age_microseconds <= 60_000_000,
        trip_updates=tuple(trip_updates),
        vehicle_positions=tuple(vehicle_positions),
    )
