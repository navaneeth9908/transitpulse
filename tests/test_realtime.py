from datetime import UTC, datetime

import pytest
from google.transit import gtfs_realtime_pb2

from transitpulse.realtime import decode_ace_snapshot


def make_ace_feed(*, timestamp: int = 1_700_000_000) -> bytes:
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "1.0"
    feed.header.timestamp = timestamp

    trip = feed.entity.add(id="trip-entity")
    trip.trip_update.trip.trip_id = "091900_A..N55R"
    trip.trip_update.trip.route_id = "A"
    trip.trip_update.trip.start_date = "20231114"
    trip.trip_update.trip.schedule_relationship = (
        gtfs_realtime_pb2.TripDescriptor.ScheduleRelationship.SCHEDULED
    )
    first_stop = trip.trip_update.stop_time_update.add(stop_id="A05N")
    first_stop.arrival.time = timestamp + 120
    second_stop = trip.trip_update.stop_time_update.add(stop_id="A02N")
    second_stop.departure.time = timestamp + 300

    vehicle = feed.entity.add(id="vehicle-entity")
    vehicle.vehicle.trip.trip_id = "091900_A..N55R"
    vehicle.vehicle.trip.route_id = "A"
    vehicle.vehicle.vehicle.id = "train-123"
    vehicle.vehicle.stop_id = "A05N"
    vehicle.vehicle.timestamp = timestamp + 5
    return feed.SerializeToString()


def test_decode_ace_snapshot_extracts_trip_updates_and_vehicle_positions() -> None:
    observed_at = datetime.fromtimestamp(1_700_000_030, UTC)

    snapshot = decode_ace_snapshot(make_ace_feed(), observed_at=observed_at)

    assert snapshot.feed_version == "1.0"
    assert snapshot.feed_timestamp == 1_700_000_000
    assert snapshot.feed_age_seconds == 30
    assert snapshot.is_realtime is True
    assert snapshot.trip_updates == (
        {
            "entity_id": "trip-entity",
            "trip_id": "091900_A..N55R",
            "route_id": "A",
            "start_date": "20231114",
            "schedule_relationship": 0,
            "stops": (
                {"stop_id": "A05N", "arrival_time": 1_700_000_120, "departure_time": None},
                {"stop_id": "A02N", "arrival_time": None, "departure_time": 1_700_000_300},
            ),
        },
    )
    assert snapshot.vehicle_positions == (
        {
            "entity_id": "vehicle-entity",
            "trip_id": "091900_A..N55R",
            "route_id": "A",
            "vehicle_id": "train-123",
            "stop_id": "A05N",
            "timestamp": 1_700_000_005,
        },
    )


def test_decode_ace_snapshot_marks_feed_older_than_one_minute_not_realtime() -> None:
    snapshot = decode_ace_snapshot(
        make_ace_feed(),
        observed_at=datetime.fromtimestamp(1_700_000_061, UTC),
    )

    assert snapshot.feed_age_seconds == 61
    assert snapshot.is_realtime is False


def test_decode_ace_snapshot_accepts_one_minute_freshness_boundary() -> None:
    snapshot = decode_ace_snapshot(
        make_ace_feed(),
        observed_at=datetime.fromtimestamp(1_700_000_060, UTC),
    )

    assert snapshot.is_realtime is True


def test_decode_ace_snapshot_marks_fraction_past_one_minute_not_realtime() -> None:
    snapshot = decode_ace_snapshot(
        make_ace_feed(),
        observed_at=datetime.fromtimestamp(1_700_000_060.001, UTC),
    )

    assert snapshot.feed_age_seconds == pytest.approx(60.001)
    assert snapshot.is_realtime is False


def test_decode_ace_snapshot_keeps_microsecond_precision_at_large_dates() -> None:
    snapshot = decode_ace_snapshot(
        make_ace_feed(timestamp=253_370_764_800),
        observed_at=datetime(9999, 1, 1, 0, 1, 0, 1, tzinfo=UTC),
    )

    assert snapshot.is_realtime is False


def test_decode_ace_snapshot_rejects_feed_timestamp_too_far_in_future() -> None:
    with pytest.raises(ValueError, match="more than 5 seconds in the future"):
        decode_ace_snapshot(
            make_ace_feed(timestamp=1_700_000_006),
            observed_at=datetime.fromtimestamp(1_700_000_000, UTC),
        )


def test_decode_ace_snapshot_keeps_microsecond_precision_for_future_skew() -> None:
    with pytest.raises(ValueError, match="more than 5 seconds in the future"):
        decode_ace_snapshot(
            make_ace_feed(timestamp=253_370_764_800),
            observed_at=datetime(9998, 12, 31, 23, 59, 54, 999999, tzinfo=UTC),
        )


def test_decode_ace_snapshot_rejects_missing_feed_timestamp() -> None:
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "1.0"

    with pytest.raises(ValueError, match="feed timestamp is required"):
        decode_ace_snapshot(
            feed.SerializeToString(),
            observed_at=datetime.fromtimestamp(1_700_000_000, UTC),
        )


def test_decode_ace_snapshot_rejects_naive_observation_time() -> None:
    with pytest.raises(ValueError, match="observed_at must be timezone-aware"):
        decode_ace_snapshot(
            make_ace_feed(),
            observed_at=datetime.fromtimestamp(1_700_000_000),
        )
