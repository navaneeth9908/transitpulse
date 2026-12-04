import pytest
from google.transit import gtfs_realtime_pb2

from transitpulse.parser import summarize_snapshot


def test_summarize_snapshot_counts_standard_entity_types() -> None:
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    feed.header.timestamp = 1_700_000_000

    trip = feed.entity.add()
    trip.id = "trip-1"
    trip.trip_update.trip.trip_id = "A-001"

    vehicle = feed.entity.add()
    vehicle.id = "vehicle-1"
    vehicle.vehicle.trip.trip_id = "A-001"

    alert = feed.entity.add()
    alert.id = "alert-1"
    alert.alert.header_text.translation.add(text="Delay")

    summary = summarize_snapshot(feed.SerializeToString())

    assert summary.feed_version == "2.0"
    assert summary.feed_timestamp == 1_700_000_000
    assert summary.entity_count == 3
    assert summary.trip_update_count == 1
    assert summary.vehicle_count == 1
    assert summary.alert_count == 1


def test_summarize_snapshot_rejects_empty_payload() -> None:
    with pytest.raises(ValueError, match="payload is empty"):
        summarize_snapshot(b"")


def test_summarize_snapshot_wraps_malformed_protobuf() -> None:
    with pytest.raises(ValueError, match="payload is malformed"):
        summarize_snapshot(b"not-protobuf")


def test_summarize_snapshot_rejects_missing_required_header() -> None:
    incomplete_feed = gtfs_realtime_pb2.FeedMessage()
    incomplete_feed.entity.add(id="entity-without-header")

    with pytest.raises(ValueError, match="missing required fields"):
        summarize_snapshot(incomplete_feed.SerializePartialToString())


def test_summarize_snapshot_preserves_absent_optional_timestamp() -> None:
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"

    summary = summarize_snapshot(feed.SerializeToString())

    assert summary.feed_timestamp is None
