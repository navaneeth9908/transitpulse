from __future__ import annotations

import errno
import hashlib
import json
import multiprocessing
import os
import stat
import tempfile
import threading
import warnings
from collections.abc import Iterator, Mapping
from datetime import UTC, datetime
from email.message import Message
from io import BytesIO
from pathlib import Path
from typing import Self
from urllib.error import HTTPError, URLError
from urllib.request import Request
from zipfile import ZIP_DEFLATED, ZIP_LZMA, ZipFile, ZipInfo

import pytest

import transitpulse.static_gtfs as static_gtfs_module
from transitpulse.static_gtfs import REQUIRED_MEMBERS, StaticGtfsLoader


def make_gtfs_zip(overrides: Mapping[str, bytes] | None = None) -> bytes:
    members = {name: f"fixture for {name}\n".encode() for name in REQUIRED_MEMBERS}
    members.update(overrides or {})
    archive = BytesIO()
    with ZipFile(archive, "w", ZIP_DEFLATED) as gtfs_zip:
        for name, content in members.items():
            gtfs_zip.writestr(name, content)
    return archive.getvalue()


def make_zip_from_members(members: Mapping[str, bytes]) -> bytes:
    archive = BytesIO()
    with ZipFile(archive, "w", ZIP_DEFLATED) as gtfs_zip:
        for name, content in members.items():
            gtfs_zip.writestr(name, content)
    return archive.getvalue()


def make_zip_with_duplicate_member() -> bytes:
    archive = BytesIO()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)
        with ZipFile(archive, "w", ZIP_DEFLATED) as gtfs_zip:
            for name in REQUIRED_MEMBERS:
                gtfs_zip.writestr(name, b"fixture\n")
            gtfs_zip.writestr("stops.txt", b"ambiguous duplicate\n")
    return archive.getvalue()


def make_zip_with_symlink_member() -> bytes:
    archive = BytesIO()
    with ZipFile(archive, "w", ZIP_DEFLATED) as gtfs_zip:
        for name in REQUIRED_MEMBERS:
            gtfs_zip.writestr(name, b"fixture\n")
        link = ZipInfo("optional.txt")
        link.create_system = 3
        link.external_attr = (stat.S_IFLNK | 0o777) << 16
        gtfs_zip.writestr(link, b"stops.txt")
    return archive.getvalue()


def rewrite_eocd(
    payload: bytes,
    *,
    disk_number: int | None = None,
    disk_member_count: int | None = None,
    total_member_count: int | None = None,
    central_directory_offset: int | None = None,
) -> bytes:
    mutated = bytearray(payload)
    eocd_offset = mutated.rfind(b"PK\x05\x06")
    assert eocd_offset >= 0
    replacements = {
        4: disk_number,
        8: disk_member_count,
        10: total_member_count,
        16: central_directory_offset,
    }
    for relative_offset, value in replacements.items():
        if value is not None:
            width = 4 if relative_offset == 16 else 2
            mutated[eocd_offset + relative_offset : eocd_offset + relative_offset + width] = (
                value.to_bytes(width, "little")
            )
    return bytes(mutated)


class FakeResponse:
    def __init__(
        self,
        payload: bytes,
        *,
        status: int = 200,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        self._payload = BytesIO(payload)
        self.status = status
        self.headers = headers or {}
        self.closed = False
        self.read_timeouts: list[float] = []

    def read(self, size: int = -1) -> bytes:
        return self._payload.read(size)

    def close(self) -> None:
        self.closed = True

    def set_read_timeout(self, seconds: float) -> None:
        self.read_timeouts.append(seconds)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()


class RecordingOpener:
    def __init__(self, responses: Iterator[FakeResponse]) -> None:
        self._responses = responses
        self.requests: list[Request] = []
        self.timeouts: list[float] = []

    def __call__(self, request: Request, timeout: float) -> FakeResponse:
        self.requests.append(request)
        self.timeouts.append(timeout)
        return next(self._responses)


class MutableMonotonic:
    def __init__(self) -> None:
        self.value = 0.0

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


class SlowDripResponse(FakeResponse):
    def __init__(self, payload: bytes, monotonic: MutableMonotonic) -> None:
        super().__init__(payload)
        self.monotonic = monotonic

    def read(self, size: int = -1) -> bytes:
        self.monotonic.advance(0.6)
        return super().read(min(size, 1))


def fixed_clock() -> datetime:
    return datetime(2026, 12, 6, 15, 0, tzinfo=UTC)


def hold_refresh_lock(data_root: str, acquired: object, release: object) -> None:
    with static_gtfs_module._exclusive_file_lock(
        Path(data_root) / ".refresh.lock",
        timeout=2.0,
        monotonic=static_gtfs_module.time.monotonic,
        sleeper=static_gtfs_module.time.sleep,
    ):
        acquired.set()  # type: ignore[attr-defined]
        if not release.wait(timeout=2):  # type: ignore[attr-defined]
            raise TimeoutError("test did not release child process lock")


def test_refresh_versions_valid_archive_and_atomically_activates_it(tmp_path: Path) -> None:
    payload = make_gtfs_zip()
    opener = RecordingOpener(
        iter(
            [
                FakeResponse(
                    payload,
                    headers={
                        "Content-Length": str(len(payload)),
                        "ETag": '"fixture-v1"',
                        "Last-Modified": "Sun, 06 Dec 2026 14:00:00 GMT",
                    },
                )
            ]
        )
    )
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)

    result = loader.refresh(opener=opener)

    digest = hashlib.sha256(payload).hexdigest()
    version_dir = tmp_path / "versions" / digest
    manifest = json.loads((tmp_path / "active.json").read_text(encoding="utf-8"))
    assert result.updated is True
    assert result.sha256 == digest
    assert result.version_dir == version_dir
    assert opener.timeouts == [10.0]
    assert (version_dir / "source.zip").read_bytes() == payload
    assert (version_dir / "schedule" / "stops.txt").read_text() == "fixture for stops.txt\n"
    assert manifest == json.loads((version_dir / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["source_url"].endswith("/gtfs_supplemented.zip")
    assert manifest["sha256"] == digest
    assert manifest["byte_count"] == len(payload)
    assert manifest["etag"] == '"fixture-v1"'
    assert manifest["last_modified"] == "Sun, 06 Dec 2026 14:00:00 GMT"
    assert manifest["fetched_at"] == "2026-12-06T15:00:00Z"
    assert manifest["members"] == sorted(REQUIRED_MEMBERS)
    assert manifest["schema_version"] == 2
    assert manifest["member_sha256"] == {
        name: hashlib.sha256(f"fixture for {name}\n".encode()).hexdigest()
        for name in sorted(REQUIRED_MEMBERS)
    }


def test_refresh_rejects_missing_required_member_without_replacing_active_version(
    tmp_path: Path,
) -> None:
    first_payload = make_gtfs_zip()
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    loader.refresh(opener=RecordingOpener(iter([FakeResponse(first_payload)])))
    active_before = (tmp_path / "active.json").read_bytes()
    incomplete_payload = make_zip_from_members({"stops.txt": b"stop_id\n"})

    with pytest.raises(ValueError, match="missing required GTFS members"):
        loader.refresh(opener=RecordingOpener(iter([FakeResponse(incomplete_payload)])))

    assert (tmp_path / "active.json").read_bytes() == active_before
    assert len(list((tmp_path / "versions").iterdir())) == 1


def test_refresh_rejects_zip_path_traversal(tmp_path: Path) -> None:
    payload = make_gtfs_zip({"../escape.txt": b"must not escape\n"})
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)

    with pytest.raises(ValueError, match="unsafe ZIP member path"):
        loader.refresh(opener=RecordingOpener(iter([FakeResponse(payload)])))

    assert not (tmp_path / "escape.txt").exists()
    assert not (tmp_path / "active.json").exists()
    assert not list((tmp_path / "versions").iterdir())


@pytest.mark.parametrize("member", ["nested/optional.txt", "nested/"])
def test_refresh_rejects_non_root_archive_members_before_staging(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, member: str
) -> None:
    payload = make_gtfs_zip({member: b"archive-controlled ancestor\n"})

    def unexpected_staging(*_args: object, **_kwargs: object) -> str:
        raise AssertionError("staging must not begin for a non-root archive member")

    monkeypatch.setattr(tempfile, "mkdtemp", unexpected_staging)

    with pytest.raises(ValueError, match="root-level regular files"):
        StaticGtfsLoader(tmp_path).refresh(opener=RecordingOpener(iter([FakeResponse(payload)])))


def test_refresh_rejects_root_zip_symlink_before_staging(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unexpected_staging(*_args: object, **_kwargs: object) -> str:
        raise AssertionError("staging must not begin for a ZIP symlink")

    monkeypatch.setattr(tempfile, "mkdtemp", unexpected_staging)

    with pytest.raises(ValueError, match="root-level regular files"):
        StaticGtfsLoader(tmp_path).refresh(
            opener=RecordingOpener(iter([FakeResponse(make_zip_with_symlink_member())]))
        )


def test_refresh_rejects_lzma_member_before_decoder_initialization(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    archive = BytesIO()
    with ZipFile(archive, "w") as gtfs_zip:
        for name in REQUIRED_MEMBERS:
            compression = ZIP_LZMA if name == "stops.txt" else ZIP_DEFLATED
            gtfs_zip.writestr(name, b"fixture\n", compress_type=compression)
    payload = archive.getvalue()

    def unexpected_open(*_args: object, **_kwargs: object) -> object:
        raise AssertionError("unsupported compression must be rejected before decoding")

    monkeypatch.setattr(ZipFile, "open", unexpected_open)

    with pytest.raises(ValueError, match="unsupported ZIP compression method"):
        StaticGtfsLoader(tmp_path).refresh(opener=RecordingOpener(iter([FakeResponse(payload)])))

    assert not (tmp_path / "active.json").exists()


def test_refresh_rejects_duplicate_zip_member(tmp_path: Path) -> None:
    payload = make_zip_with_duplicate_member()

    with pytest.raises(ValueError, match="duplicate ZIP member"):
        StaticGtfsLoader(tmp_path).refresh(opener=RecordingOpener(iter([FakeResponse(payload)])))

    assert not (tmp_path / "active.json").exists()


@pytest.mark.parametrize("member", ["extra.txt.", "extra.txt ", "unsafe./extra.txt"])
def test_refresh_rejects_zip_path_components_with_trailing_dot_or_space(
    tmp_path: Path, member: str
) -> None:
    payload = make_gtfs_zip({member: b"unsafe Windows alias\n"})

    with pytest.raises(ValueError, match="unsafe ZIP member path"):
        StaticGtfsLoader(tmp_path).refresh(opener=RecordingOpener(iter([FakeResponse(payload)])))

    assert not (tmp_path / "active.json").exists()


@pytest.mark.parametrize(
    "member",
    [
        "CON",
        "con.txt",
        "nested/PrN.csv",
        "AUX",
        "nul.log",
        "COM1",
        "com9.dat",
        "LPT1",
        "lpt9.txt",
    ],
)
def test_refresh_rejects_windows_reserved_device_path_components(
    tmp_path: Path, member: str
) -> None:
    payload = make_gtfs_zip({member: b"unsafe Windows device alias\n"})

    with pytest.raises(ValueError, match="unsafe ZIP member path"):
        StaticGtfsLoader(tmp_path).refresh(opener=RecordingOpener(iter([FakeResponse(payload)])))

    assert not (tmp_path / "active.json").exists()


@pytest.mark.parametrize(
    "member",
    ["COM¹", "com².txt", "nested/CoM³.csv", "LPT¹", "lpt².log", "nested/LpT³.dat"],
)
def test_refresh_rejects_windows_superscript_reserved_device_path_components(
    tmp_path: Path, member: str
) -> None:
    payload = make_gtfs_zip({member: b"unsafe Windows superscript device alias\n"})

    with pytest.raises(ValueError, match="unsafe ZIP member path"):
        StaticGtfsLoader(tmp_path).refresh(opener=RecordingOpener(iter([FakeResponse(payload)])))

    assert not (tmp_path / "active.json").exists()


def test_refresh_rejects_casefolded_duplicate_zip_destination(tmp_path: Path) -> None:
    payload = make_gtfs_zip({"STOPS.TXT": b"ambiguous case variant\n"})

    with pytest.raises(ValueError, match="duplicate ZIP member"):
        StaticGtfsLoader(tmp_path).refresh(opener=RecordingOpener(iter([FakeResponse(payload)])))

    assert not (tmp_path / "active.json").exists()


def test_refresh_uses_conditional_headers_and_reuses_active_version_on_not_modified(
    tmp_path: Path,
) -> None:
    payload = make_gtfs_zip()
    opener = RecordingOpener(
        iter(
            [
                FakeResponse(
                    payload,
                    headers={
                        "ETag": '"fixture-v1"',
                        "Last-Modified": "Sun, 06 Dec 2026 14:00:00 GMT",
                    },
                ),
                FakeResponse(b"", status=304),
            ]
        )
    )
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    first = loader.refresh(opener=opener)

    second = loader.refresh(opener=opener)

    assert second.updated is False
    assert second.sha256 == first.sha256
    assert second.version_dir == first.version_dir
    assert opener.requests[1].get_header("If-none-match") == '"fixture-v1"'
    assert opener.requests[1].get_header("If-modified-since") == "Sun, 06 Dec 2026 14:00:00 GMT"
    assert len(list((tmp_path / "versions").iterdir())) == 1


@pytest.mark.parametrize("declared_length", ["101", None])
def test_refresh_rejects_response_larger_than_configured_limit(
    tmp_path: Path, declared_length: str | None
) -> None:
    payload = b"x" * 101
    headers = {"Content-Length": declared_length} if declared_length is not None else {}
    response = FakeResponse(payload, headers=headers)
    loader = StaticGtfsLoader(tmp_path, max_response_bytes=100, clock=fixed_clock)

    with pytest.raises(ValueError, match="response exceeds 100 bytes"):
        loader.refresh(opener=RecordingOpener(iter([response])))

    assert response.closed is True
    assert not (tmp_path / "active.json").exists()


def test_refresh_retries_transient_network_failure_with_bounded_timeout(tmp_path: Path) -> None:
    payload = make_gtfs_zip()
    attempts = 0
    timeouts: list[float] = []
    sleeps: list[float] = []

    def flaky_opener(request: Request, timeout: float) -> FakeResponse:
        nonlocal attempts
        del request
        attempts += 1
        timeouts.append(timeout)
        if attempts == 1:
            raise URLError("temporary outage")
        return FakeResponse(payload)

    loader = StaticGtfsLoader(
        tmp_path,
        timeout=3.0,
        retries=1,
        retry_backoff=0.25,
        sleeper=sleeps.append,
        clock=fixed_clock,
    )

    result = loader.refresh(opener=flaky_opener)

    assert result.updated is True
    assert attempts == 2
    assert timeouts == [3.0, 3.0]
    assert sleeps == [0.25]


def test_refresh_closes_retryable_http_error_before_backoff(tmp_path: Path) -> None:
    payload = make_gtfs_zip()
    error_body = BytesIO(b"temporary failure")
    transient_error = HTTPError(
        "https://example.test/feed.zip",
        503,
        "Service Unavailable",
        Message(),
        error_body,
    )
    attempts = 0
    closed_before_sleep: list[bool] = []

    def opener(_request: Request, _timeout: float) -> FakeResponse:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise transient_error
        return FakeResponse(payload)

    loader = StaticGtfsLoader(
        tmp_path,
        retries=1,
        sleeper=lambda _seconds: closed_before_sleep.append(error_body.closed),
        clock=fixed_clock,
    )

    loader.refresh(opener=opener)

    assert attempts == 2
    assert error_body.closed is True
    assert closed_before_sleep == [True]


def test_loader_rejects_unbounded_network_configuration(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="timeout must be"):
        StaticGtfsLoader(tmp_path, timeout=0)
    with pytest.raises(ValueError, match="retries must be"):
        StaticGtfsLoader(tmp_path, retries=6)
    with pytest.raises(ValueError, match="retry backoff must be"):
        StaticGtfsLoader(tmp_path, retry_backoff=-0.1)
    with pytest.raises(ValueError, match="response limit must be"):
        StaticGtfsLoader(tmp_path, max_response_bytes=0)


@pytest.mark.parametrize(
    "argument",
    [
        "timeout",
        "retries",
        "retry_backoff",
        "request_deadline",
        "max_response_bytes",
        "max_uncompressed_bytes",
        "max_zip_members",
        "max_manifest_bytes",
        "max_extracted_entries",
        "lock_timeout",
    ],
)
def test_loader_rejects_boolean_numeric_configuration(tmp_path: Path, argument: str) -> None:
    with pytest.raises(ValueError):
        StaticGtfsLoader(tmp_path, **{argument: True})  # type: ignore[arg-type]


def test_refresh_rejects_archive_that_expands_past_configured_limit(tmp_path: Path) -> None:
    payload = make_gtfs_zip({"stops.txt": b"x" * 101})
    loader = StaticGtfsLoader(tmp_path, max_uncompressed_bytes=100, clock=fixed_clock)

    with pytest.raises(ValueError, match="archive expands beyond 100 bytes"):
        loader.refresh(opener=RecordingOpener(iter([FakeResponse(payload)])))

    assert not (tmp_path / "active.json").exists()
    assert not list((tmp_path / "versions").iterdir())


def test_refresh_rejects_archive_with_too_many_members(tmp_path: Path) -> None:
    payload = make_gtfs_zip({"extra.txt": b"metadata pressure\n"})
    loader = StaticGtfsLoader(tmp_path, max_zip_members=len(REQUIRED_MEMBERS))

    with pytest.raises(ValueError, match="more than 6 members"):
        loader.refresh(opener=RecordingOpener(iter([FakeResponse(payload)])))

    assert not (tmp_path / "active.json").exists()


def test_refresh_bounds_members_from_raw_central_directory_before_zipfile_construction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = make_gtfs_zip({"extra.txt": b"metadata pressure\n"})
    payload = rewrite_eocd(payload, disk_member_count=1, total_member_count=1)

    class UnexpectedZipFile:
        def __init__(self, *_args: object, **_kwargs: object) -> None:
            raise AssertionError("ZipFile must not be constructed before member preflight")

    monkeypatch.setattr(static_gtfs_module, "ZipFile", UnexpectedZipFile)

    with pytest.raises(ValueError, match="more than 6 members"):
        StaticGtfsLoader(tmp_path, max_zip_members=6).refresh(
            opener=RecordingOpener(iter([FakeResponse(payload)]))
        )


@pytest.mark.parametrize(
    ("mutation", "error"),
    [
        ({"disk_number": 1}, "multi-disk"),
        ({"total_member_count": 0xFFFF}, "ZIP64"),
        ({"central_directory_offset": 0xFFFFFFFF}, "ZIP64"),
        ({"central_directory_offset": 1}, "central directory"),
    ],
)
def test_refresh_rejects_unsupported_or_malformed_raw_zip_metadata(
    tmp_path: Path, mutation: dict[str, int], error: str
) -> None:
    payload = rewrite_eocd(make_gtfs_zip(), **mutation)

    with pytest.raises(ValueError, match=error):
        StaticGtfsLoader(tmp_path).refresh(opener=RecordingOpener(iter([FakeResponse(payload)])))


def test_refresh_does_not_create_a_new_version_for_identical_content(tmp_path: Path) -> None:
    payload = make_gtfs_zip()
    opener = RecordingOpener(
        iter(
            [
                FakeResponse(payload, headers={"ETag": '"first"'}),
                FakeResponse(payload, headers={"ETag": '"second"'}),
            ]
        )
    )
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    first = loader.refresh(opener=opener)
    active_before = (tmp_path / "active.json").read_bytes()

    second = loader.refresh(opener=opener)

    assert second.updated is False
    assert second.sha256 == first.sha256
    assert (tmp_path / "active.json").read_bytes() == active_before
    assert len(list((tmp_path / "versions").iterdir())) == 1


def test_refresh_reactivates_existing_content_with_its_immutable_manifest(tmp_path: Path) -> None:
    first_payload = make_gtfs_zip()
    second_payload = make_gtfs_zip({"stops.txt": b"changed stops\n"})
    opener = RecordingOpener(
        iter(
            [
                FakeResponse(first_payload, headers={"ETag": '"first"'}),
                FakeResponse(second_payload, headers={"ETag": '"second"'}),
                FakeResponse(first_payload, headers={"ETag": '"rollback"'}),
            ]
        )
    )
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    first = loader.refresh(opener=opener)
    first_manifest = (first.version_dir / "manifest.json").read_bytes()
    loader.refresh(opener=opener)

    reactivated = loader.refresh(opener=opener)

    assert reactivated.updated is True
    assert reactivated.sha256 == first.sha256
    assert (tmp_path / "active.json").read_bytes() == first_manifest
    assert len(list((tmp_path / "versions").iterdir())) == 2


@pytest.mark.parametrize(
    ("corruption", "error"),
    [
        ("manifest", "immutable version manifest SHA-256 does not match"),
        ("source", "source.zip SHA-256 does not match"),
        ("required", "required extracted file is missing: stops.txt"),
    ],
)
def test_refresh_rejects_corrupt_existing_version_instead_of_reactivating_it(
    tmp_path: Path, corruption: str, error: str
) -> None:
    first_payload = make_gtfs_zip()
    second_payload = make_gtfs_zip({"stops.txt": b"changed stops\n"})
    opener = RecordingOpener(
        iter(
            [
                FakeResponse(first_payload),
                FakeResponse(second_payload),
                FakeResponse(first_payload),
            ]
        )
    )
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    first = loader.refresh(opener=opener)
    loader.refresh(opener=opener)
    active_before = (tmp_path / "active.json").read_bytes()

    if corruption == "manifest":
        manifest_path = first.version_dir / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["sha256"] = "0" * 64
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    elif corruption == "source":
        tampered_source = bytearray(first_payload)
        tampered_source[0] ^= 1
        (first.version_dir / "source.zip").write_bytes(tampered_source)
    else:
        (first.version_dir / "schedule" / "stops.txt").unlink()

    with pytest.raises(ValueError, match=error):
        loader.refresh(opener=opener)

    assert (tmp_path / "active.json").read_bytes() == active_before


@pytest.mark.parametrize("content_length", ["not-a-number", "-1"])
def test_refresh_rejects_invalid_content_length(tmp_path: Path, content_length: str) -> None:
    response = FakeResponse(make_gtfs_zip(), headers={"Content-Length": content_length})

    with pytest.raises(ValueError, match="invalid HTTP Content-Length"):
        StaticGtfsLoader(tmp_path).refresh(opener=RecordingOpener(iter([response])))

    assert response.closed is True


def test_refresh_stops_after_configured_retry_limit(tmp_path: Path) -> None:
    sleeps: list[float] = []

    def unavailable(_request: Request, _timeout: float) -> FakeResponse:
        raise URLError("still unavailable")

    loader = StaticGtfsLoader(tmp_path, retries=1, sleeper=sleeps.append)

    with pytest.raises(URLError, match="still unavailable"):
        loader.refresh(opener=unavailable)

    assert sleeps == [0.5]


def test_refresh_rejects_not_modified_without_active_version(tmp_path: Path) -> None:
    response = FakeResponse(b"", status=304)

    with pytest.raises(ValueError, match="304 without an active"):
        StaticGtfsLoader(tmp_path).refresh(opener=RecordingOpener(iter([response])))

    assert response.closed is True


@pytest.mark.parametrize("sha256", ["../escape", "a" * 63, "A" * 64])
def test_refresh_rejects_malformed_active_sha256_before_request(
    tmp_path: Path, sha256: str
) -> None:
    (tmp_path / "active.json").write_text(json.dumps({"sha256": sha256}), encoding="utf-8")
    opener_called = False

    def opener(_request: Request, _timeout: float) -> FakeResponse:
        nonlocal opener_called
        opener_called = True
        return FakeResponse(b"", status=304)

    with pytest.raises(ValueError, match="valid SHA-256"):
        StaticGtfsLoader(tmp_path).refresh(opener=opener)

    assert opener_called is False


def test_refresh_rejects_active_manifest_without_version_directory(tmp_path: Path) -> None:
    digest = "a" * 64
    (tmp_path / "active.json").write_text(json.dumps({"sha256": digest}), encoding="utf-8")
    opener_called = False

    def opener(_request: Request, _timeout: float) -> FakeResponse:
        nonlocal opener_called
        opener_called = True
        return FakeResponse(b"", status=304)

    with pytest.raises(ValueError, match="version directory is missing"):
        StaticGtfsLoader(tmp_path).refresh(opener=opener)

    assert opener_called is False


def test_refresh_rejects_active_manifest_not_bound_to_immutable_version(tmp_path: Path) -> None:
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    loader.refresh(opener=RecordingOpener(iter([FakeResponse(make_gtfs_zip())])))
    active_path = tmp_path / "active.json"
    active = json.loads(active_path.read_text(encoding="utf-8"))
    active["etag"] = '"tampered"'
    active_path.write_text(json.dumps(active), encoding="utf-8")
    opener_called = False

    def opener(_request: Request, _timeout: float) -> FakeResponse:
        nonlocal opener_called
        opener_called = True
        return FakeResponse(b"", status=304)

    with pytest.raises(ValueError, match="does not match immutable version manifest"):
        loader.refresh(opener=opener)

    assert opener_called is False


def test_refresh_rejects_active_version_with_mismatched_source_hash(tmp_path: Path) -> None:
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    payload = make_gtfs_zip()
    result = loader.refresh(opener=RecordingOpener(iter([FakeResponse(payload)])))
    tampered_source = bytearray(payload)
    tampered_source[0] ^= 1
    (result.version_dir / "source.zip").write_bytes(tampered_source)
    opener_called = False

    def opener(_request: Request, _timeout: float) -> FakeResponse:
        nonlocal opener_called
        opener_called = True
        return FakeResponse(b"", status=304)

    with pytest.raises(ValueError, match=r"source\.zip SHA-256 does not match"):
        loader.refresh(opener=opener)

    assert opener_called is False


def test_refresh_rejects_source_path_swap_during_descriptor_hashing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    result = loader.refresh(opener=RecordingOpener(iter([FakeResponse(make_gtfs_zip())])))
    source_path = result.version_dir / "source.zip"
    replacement_path = result.version_dir / "replacement.zip"
    replacement_path.write_bytes(make_gtfs_zip({"stops.txt": b"replacement stops\n"}))
    original_open = static_gtfs_module._open_nofollow_fd
    original_lstat = Path.lstat
    swapped = False

    def swap_after_open(path: Path, flags: int, mode: int = 0o600) -> int:
        nonlocal swapped
        descriptor = original_open(path, flags, mode)
        if path == source_path and not swapped:
            swapped = True
        return descriptor

    def swapped_lstat(path: Path) -> object:
        if path == source_path and swapped:
            return original_lstat(replacement_path)
        return original_lstat(path)

    monkeypatch.setattr(static_gtfs_module, "_open_nofollow_fd", swap_after_open)
    monkeypatch.setattr(Path, "lstat", swapped_lstat)

    with pytest.raises(ValueError, match=r"source\.zip changed while (?:opening|reading)"):
        loader.refresh(opener=RecordingOpener(iter([FakeResponse(b"", status=304)])))

    assert swapped is True


def test_refresh_rejects_extracted_file_replaced_after_inventory_before_hashing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    result = loader.refresh(opener=RecordingOpener(iter([FakeResponse(make_gtfs_zip())])))
    stops_path = result.version_dir / "schedule" / "stops.txt"
    replacement_path = result.version_dir / "replacement.txt"
    replacement_path.write_bytes(stops_path.read_bytes())
    original_enumerate = static_gtfs_module._enumerate_extracted_files
    replaced = False

    def replace_after_inventory(
        schedule_dir: Path, *, max_entries: int, max_bytes: int
    ) -> tuple[list[Path], int]:
        nonlocal replaced
        inventory = original_enumerate(
            schedule_dir,
            max_entries=max_entries,
            max_bytes=max_bytes,
        )
        if not replaced:
            os.replace(replacement_path, stops_path)
            replaced = True
        return inventory

    monkeypatch.setattr(
        static_gtfs_module,
        "_enumerate_extracted_files",
        replace_after_inventory,
    )

    with pytest.raises(ValueError, match=r"extracted member stops\.txt changed before opening"):
        loader.refresh(opener=RecordingOpener(iter([FakeResponse(b"", status=304)])))

    assert replaced is True


def test_refresh_rejects_active_version_missing_required_extracted_file(tmp_path: Path) -> None:
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    result = loader.refresh(opener=RecordingOpener(iter([FakeResponse(make_gtfs_zip())])))
    (result.version_dir / "schedule" / "stops.txt").unlink()
    opener_called = False

    def opener(_request: Request, _timeout: float) -> FakeResponse:
        nonlocal opener_called
        opener_called = True
        return FakeResponse(b"", status=304)

    with pytest.raises(ValueError, match=r"required extracted file is missing: stops\.txt"):
        loader.refresh(opener=opener)

    assert opener_called is False


@pytest.mark.parametrize("corruption", ["tampered", "extra", "missing-nonrequired"])
def test_refresh_validates_every_extracted_file_before_request(
    tmp_path: Path, corruption: str
) -> None:
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    payload = make_gtfs_zip({"optional.txt": b"optional fixture\n"})
    result = loader.refresh(opener=RecordingOpener(iter([FakeResponse(payload)])))
    schedule_dir = result.version_dir / "schedule"
    if corruption == "tampered":
        (schedule_dir / "optional.txt").write_bytes(b"tampered\n")
    elif corruption == "extra":
        (schedule_dir / "injected.txt").write_bytes(b"not in the archive\n")
    else:
        (schedule_dir / "optional.txt").unlink()
    opener_called = False

    def opener(_request: Request, _timeout: float) -> FakeResponse:
        nonlocal opener_called
        opener_called = True
        return FakeResponse(b"", status=304)

    with pytest.raises(ValueError, match="extracted file inventory"):
        loader.refresh(opener=opener)

    assert opener_called is False


@pytest.mark.parametrize("corruption", ["hash", "inventory", "unknown-field"])
def test_refresh_rejects_tampered_immutable_manifest_inventory_before_request(
    tmp_path: Path, corruption: str
) -> None:
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    result = loader.refresh(opener=RecordingOpener(iter([FakeResponse(make_gtfs_zip())])))
    manifest_path = result.version_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if corruption == "hash":
        manifest["member_sha256"]["stops.txt"] = "0" * 64
    elif corruption == "inventory":
        manifest["members"].remove("stops.txt")
    else:
        manifest["unexpected"] = "not allowed"
    tampered = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode()
    manifest_path.write_bytes(tampered)
    (tmp_path / "active.json").write_bytes(tampered)
    opener_called = False

    def opener(_request: Request, _timeout: float) -> FakeResponse:
        nonlocal opener_called
        opener_called = True
        return FakeResponse(b"", status=304)

    with pytest.raises(ValueError, match=r"(?:manifest|inventory)"):
        loader.refresh(opener=opener)

    assert opener_called is False


def test_refresh_rejects_manifest_and_schedule_that_collude_against_source_archive(
    tmp_path: Path,
) -> None:
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    result = loader.refresh(opener=RecordingOpener(iter([FakeResponse(make_gtfs_zip())])))
    altered_payload = make_gtfs_zip({"stops.txt": b"source-derived changed stops\n"})
    altered_digest = hashlib.sha256(altered_payload).hexdigest()
    altered_version_dir = tmp_path / "versions" / altered_digest
    result.version_dir.rename(altered_version_dir)
    (altered_version_dir / "source.zip").write_bytes(altered_payload)
    manifest_path = altered_version_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["sha256"] = altered_digest
    manifest["byte_count"] = len(altered_payload)
    collusive_manifest = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode()
    manifest_path.write_bytes(collusive_manifest)
    (tmp_path / "active.json").write_bytes(collusive_manifest)
    opener_called = False

    def opener(_request: Request, _timeout: float) -> FakeResponse:
        nonlocal opener_called
        opener_called = True
        return FakeResponse(b"", status=304)

    with pytest.raises(ValueError, match=r"manifest .* does not match source\.zip"):
        loader.refresh(opener=opener)

    assert opener_called is False


def test_refresh_rejects_non_success_http_status(tmp_path: Path) -> None:
    response = FakeResponse(make_gtfs_zip(), status=206)

    with pytest.raises(ValueError, match="unexpected HTTP status 206"):
        StaticGtfsLoader(tmp_path).refresh(opener=RecordingOpener(iter([response])))

    assert response.closed is True
    assert not (tmp_path / "active.json").exists()


def test_refresh_stops_slow_drip_response_when_request_budget_is_exhausted(tmp_path: Path) -> None:
    monotonic = MutableMonotonic()
    response = SlowDripResponse(make_gtfs_zip(), monotonic)
    loader = StaticGtfsLoader(
        tmp_path,
        timeout=0.75,
        request_deadline=1.0,
        monotonic=monotonic,
    )

    with pytest.raises(TimeoutError, match="request deadline exceeded"):
        loader.refresh(opener=RecordingOpener(iter([response])))

    assert response.closed is True
    assert monotonic.value == pytest.approx(1.2)
    assert response.read_timeouts == pytest.approx([0.75, 0.4])


def test_refresh_calls_opener_on_caller_thread_without_spawning_a_worker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    caller_thread = threading.get_ident()
    opener_threads: list[int] = []

    def unexpected_thread(*_args: object, **_kwargs: object) -> threading.Thread:
        raise AssertionError("refresh must not spawn an unkillable opener worker")

    def opener(_request: Request, _timeout: float) -> FakeResponse:
        opener_threads.append(threading.get_ident())
        return FakeResponse(make_gtfs_zip())

    monkeypatch.setattr(threading, "Thread", unexpected_thread)

    result = StaticGtfsLoader(tmp_path, retries=0, clock=fixed_clock).refresh(opener=opener)

    assert result.updated is True
    assert opener_threads == [caller_thread]


def test_refresh_checks_request_budget_after_synchronous_opener_returns(tmp_path: Path) -> None:
    monotonic = MutableMonotonic()
    response = FakeResponse(make_gtfs_zip())

    def slow_opener(_request: Request, _timeout: float) -> FakeResponse:
        monotonic.advance(2.0)
        return response

    loader = StaticGtfsLoader(
        tmp_path,
        request_deadline=1.0,
        retries=0,
        monotonic=monotonic,
    )

    with pytest.raises(TimeoutError, match="request deadline exceeded"):
        loader.refresh(opener=slow_opener)

    assert response.closed is True


def test_default_opener_adapter_sets_underlying_socket_read_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    socket_timeouts: list[float] = []
    open_timeouts: list[float] = []

    class Socket:
        def settimeout(self, seconds: float) -> None:
            socket_timeouts.append(seconds)

    class Raw:
        _sock = Socket()

    class BufferedReader:
        raw = Raw()

    class RawResponse:
        status = 200
        headers: Mapping[str, str] = {}
        fp: BufferedReader | None = BufferedReader()

        def read(self, _size: int = -1) -> bytes:
            return b""

        def close(self) -> None:
            return None

    raw_response = RawResponse()

    def fake_urlopen(_request: Request, timeout: float) -> RawResponse:
        open_timeouts.append(timeout)
        return raw_response

    monkeypatch.setattr(static_gtfs_module, "urlopen", fake_urlopen)

    response = static_gtfs_module._default_opener(Request("https://example.test"), 3.0)
    response.set_read_timeout(0.25)

    assert response.read() == b""
    raw_response.fp = None
    response.set_read_timeout(0.1)
    response.close()
    assert open_timeouts == [3.0]
    assert socket_timeouts == [0.25]


@pytest.mark.parametrize(
    ("payload", "error"),
    [
        (b'{"sha256":"first","sha256":"second"}', "duplicate key"),
        (b"[]", "must be a JSON object"),
    ],
)
def test_manifest_json_loader_rejects_ambiguous_roots(payload: bytes, error: str) -> None:
    with pytest.raises(ValueError, match=error):
        static_gtfs_module._load_json_object(payload, context="test manifest")


def test_default_clock_is_timezone_aware_utc() -> None:
    assert static_gtfs_module._default_clock().tzinfo is UTC


def test_refresh_enforces_one_budget_across_retries_and_backoff(tmp_path: Path) -> None:
    monotonic = MutableMonotonic()
    attempts = 0
    timeouts: list[float] = []

    def slow_failure(_request: Request, timeout: float) -> FakeResponse:
        nonlocal attempts
        attempts += 1
        timeouts.append(timeout)
        monotonic.advance(0.75)
        raise URLError("temporary outage")

    def advancing_sleep(seconds: float) -> None:
        monotonic.advance(seconds)

    loader = StaticGtfsLoader(
        tmp_path,
        timeout=10.0,
        request_deadline=1.0,
        retries=2,
        retry_backoff=0.5,
        sleeper=advancing_sleep,
        monotonic=monotonic,
    )

    with pytest.raises(TimeoutError, match="request deadline exceeded"):
        loader.refresh(opener=slow_failure)

    assert attempts == 1
    assert timeouts == [1.0]
    assert monotonic.value == pytest.approx(1.0)


@pytest.mark.parametrize("request_deadline", [0, float("inf"), "1", True])
def test_loader_rejects_invalid_request_deadline(tmp_path: Path, request_deadline: object) -> None:
    with pytest.raises(ValueError, match="request deadline must be"):
        StaticGtfsLoader(tmp_path, request_deadline=request_deadline)  # type: ignore[arg-type]


def test_reparse_check_is_portable_when_windows_stat_flag_is_absent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    regular_file = tmp_path / "regular.txt"
    regular_file.write_text("safe", encoding="utf-8")
    monkeypatch.delattr(static_gtfs_module.stat, "FILE_ATTRIBUTE_REPARSE_POINT", raising=False)

    assert static_gtfs_module._is_reparse_point(regular_file.stat()) is False


def test_refresh_bounds_active_manifest_read_before_json_parsing(tmp_path: Path) -> None:
    (tmp_path / "active.json").write_bytes(b" " * 101)
    opener_called = False

    def opener(_request: Request, _timeout: float) -> FakeResponse:
        nonlocal opener_called
        opener_called = True
        return FakeResponse(b"", status=304)

    with pytest.raises(ValueError, match="active static GTFS manifest exceeds 100 bytes"):
        StaticGtfsLoader(tmp_path, max_manifest_bytes=100).refresh(opener=opener)

    assert opener_called is False


def test_refresh_bounds_immutable_manifest_read_before_json_parsing(tmp_path: Path) -> None:
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    result = loader.refresh(opener=RecordingOpener(iter([FakeResponse(make_gtfs_zip())])))
    active_bytes = (tmp_path / "active.json").read_bytes()
    limit = len(active_bytes) + 1
    (result.version_dir / "manifest.json").write_bytes(active_bytes + b" " * 2)
    opener_called = False

    def opener(_request: Request, _timeout: float) -> FakeResponse:
        nonlocal opener_called
        opener_called = True
        return FakeResponse(b"", status=304)

    with pytest.raises(
        ValueError,
        match=f"immutable version manifest exceeds {limit} bytes",
    ):
        StaticGtfsLoader(tmp_path, max_manifest_bytes=limit).refresh(opener=opener)

    assert opener_called is False


def test_refresh_bounds_manifest_while_serializing_before_writing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = make_gtfs_zip({"optional.txt": b"metadata pressure\n"})
    manifest_writes: list[Path] = []
    original_write_bytes = Path.write_bytes

    def recording_write_bytes(path: Path, data: bytes) -> int:
        if path.name == "manifest.json":
            manifest_writes.append(path)
        return original_write_bytes(path, data)

    monkeypatch.setattr(Path, "write_bytes", recording_write_bytes)

    with pytest.raises(ValueError, match="manifest exceeds 200 bytes"):
        StaticGtfsLoader(tmp_path, max_manifest_bytes=200).refresh(
            opener=RecordingOpener(iter([FakeResponse(payload)]))
        )

    assert manifest_writes == []
    assert not (tmp_path / "active.json").exists()


def test_manifest_serializer_rejects_an_individually_oversized_escaped_string() -> None:
    with pytest.raises(ValueError, match="manifest exceeds 100 bytes"):
        static_gtfs_module._serialize_json_bounded(
            {"members": ["🙂" * 20]},
            100,
            context="static GTFS manifest",
        )


def test_refresh_rejects_oversized_manifest_archive_declaration_before_hashing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    result = loader.refresh(opener=RecordingOpener(iter([FakeResponse(make_gtfs_zip())])))
    manifest_path = result.version_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["byte_count"] = 2_000_001
    tampered = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode()
    manifest_path.write_bytes(tampered)
    (tmp_path / "active.json").write_bytes(tampered)

    def unexpected_hash(_data: bytes) -> str:
        raise AssertionError("oversized declaration must be rejected before hashing")

    monkeypatch.setattr(static_gtfs_module, "_sha256_bytes", unexpected_hash)

    with pytest.raises(ValueError, match="archive byte count exceeds 2000000 bytes"):
        StaticGtfsLoader(tmp_path, max_response_bytes=2_000_000).refresh(
            opener=RecordingOpener(iter([]))
        )


def test_refresh_rejects_oversized_source_archive_before_hashing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = make_gtfs_zip()
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    result = loader.refresh(opener=RecordingOpener(iter([FakeResponse(payload)])))
    (result.version_dir / "source.zip").write_bytes(payload + b"x")

    def unexpected_hash(_data: bytes) -> str:
        raise AssertionError("oversized source.zip must be rejected before hashing")

    monkeypatch.setattr(static_gtfs_module, "_sha256_bytes", unexpected_hash)

    with pytest.raises(ValueError, match=rf"source\.zip exceeds {len(payload)} bytes"):
        StaticGtfsLoader(tmp_path, max_response_bytes=len(payload)).refresh(
            opener=RecordingOpener(iter([]))
        )


def test_refresh_rejects_oversized_manifest_expansion_declaration_before_hashing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    result = loader.refresh(opener=RecordingOpener(iter([FakeResponse(make_gtfs_zip())])))
    manifest_path = result.version_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["uncompressed_byte_count"] = 2_000_001
    tampered = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode()
    manifest_path.write_bytes(tampered)
    (tmp_path / "active.json").write_bytes(tampered)

    def unexpected_hash(_data: bytes) -> str:
        raise AssertionError("oversized declaration must be rejected before hashing")

    monkeypatch.setattr(static_gtfs_module, "_sha256_bytes", unexpected_hash)

    with pytest.raises(ValueError, match="expanded byte count exceeds 2000000 bytes"):
        StaticGtfsLoader(tmp_path, max_uncompressed_bytes=2_000_000).refresh(
            opener=RecordingOpener(iter([]))
        )


def test_refresh_rejects_oversized_manifest_member_declaration_before_hashing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    result = loader.refresh(opener=RecordingOpener(iter([FakeResponse(make_gtfs_zip())])))
    manifest_path = result.version_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["members"].append("unexpected.txt")
    manifest["members"].sort()
    manifest["member_sha256"]["unexpected.txt"] = "0" * 64
    tampered = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode()
    manifest_path.write_bytes(tampered)
    (tmp_path / "active.json").write_bytes(tampered)

    def unexpected_hash(_data: bytes) -> str:
        raise AssertionError("oversized declaration must be rejected before hashing")

    monkeypatch.setattr(static_gtfs_module, "_sha256_bytes", unexpected_hash)

    with pytest.raises(ValueError, match="more than 6 members"):
        StaticGtfsLoader(tmp_path, max_zip_members=6).refresh(opener=RecordingOpener(iter([])))


def test_refresh_bounds_extracted_entry_enumeration(tmp_path: Path) -> None:
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    result = loader.refresh(opener=RecordingOpener(iter([FakeResponse(make_gtfs_zip())])))
    (result.version_dir / "schedule" / "injected.txt").write_bytes(b"injected\n")
    opener_called = False

    def opener(_request: Request, _timeout: float) -> FakeResponse:
        nonlocal opener_called
        opener_called = True
        return FakeResponse(b"", status=304)

    with pytest.raises(ValueError, match="more than 6 extracted entries"):
        StaticGtfsLoader(tmp_path, max_extracted_entries=6).refresh(opener=opener)

    assert opener_called is False


def test_refresh_preflights_files_against_extracted_entry_limit_before_staging(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unexpected_staging(*_args: object, **_kwargs: object) -> str:
        raise AssertionError("staging must not begin before extracted-entry preflight")

    monkeypatch.setattr(tempfile, "mkdtemp", unexpected_staging)

    with pytest.raises(ValueError, match="more than 5 extracted entries"):
        StaticGtfsLoader(tmp_path, max_extracted_entries=5).refresh(
            opener=RecordingOpener(iter([FakeResponse(make_gtfs_zip())]))
        )


def test_refresh_rejects_active_manifest_for_different_source_url_before_request(
    tmp_path: Path,
) -> None:
    first_url = "https://example.test/first.zip"
    second_url = "https://example.test/second.zip"
    StaticGtfsLoader(tmp_path, source_url=first_url, clock=fixed_clock).refresh(
        opener=RecordingOpener(iter([FakeResponse(make_gtfs_zip(), headers={"ETag": '"first"'})]))
    )
    opener_called = False

    def opener(_request: Request, _timeout: float) -> FakeResponse:
        nonlocal opener_called
        opener_called = True
        return FakeResponse(b"", status=304)

    with pytest.raises(ValueError, match="source URL does not match configured source"):
        StaticGtfsLoader(tmp_path, source_url=second_url).refresh(opener=opener)

    assert opener_called is False


def test_refresh_retries_transient_response_body_failure_and_closes_each_response(
    tmp_path: Path,
) -> None:
    class FailingReadResponse(FakeResponse):
        def read(self, size: int = -1) -> bytes:
            del size
            raise URLError("body interrupted")

    failed_response = FailingReadResponse(b"")
    successful_response = FakeResponse(make_gtfs_zip())
    opener = RecordingOpener(iter([failed_response, successful_response]))
    sleeps: list[float] = []
    loader = StaticGtfsLoader(
        tmp_path,
        retries=1,
        retry_backoff=0.25,
        sleeper=sleeps.append,
        clock=fixed_clock,
    )

    result = loader.refresh(opener=opener)

    assert result.updated is True
    assert failed_response.closed is True
    assert successful_response.closed is True
    assert len(opener.requests) == 2
    assert sleeps == [0.25]


def test_refresh_retries_connection_reset_while_reading_response_body(tmp_path: Path) -> None:
    class ResetReadResponse(FakeResponse):
        def read(self, size: int = -1) -> bytes:
            del size
            raise ConnectionResetError("peer reset response body")

    failed_response = ResetReadResponse(b"")
    successful_response = FakeResponse(make_gtfs_zip())
    opener = RecordingOpener(iter([failed_response, successful_response]))

    result = StaticGtfsLoader(tmp_path, retries=1, retry_backoff=0, clock=fixed_clock).refresh(
        opener=opener
    )

    assert result.updated is True
    assert failed_response.closed is True
    assert successful_response.closed is True
    assert len(opener.requests) == 2


def test_refresh_counts_only_extracted_files_in_uncompressed_byte_count(tmp_path: Path) -> None:
    optional = b"optional payload"
    payload = make_gtfs_zip({"optional.txt": optional})
    opener = RecordingOpener(iter([FakeResponse(payload), FakeResponse(b"", status=304)]))
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)

    first = loader.refresh(opener=opener)
    second = loader.refresh(opener=opener)

    manifest = json.loads((tmp_path / "active.json").read_text(encoding="utf-8"))
    expected_size = sum(len(f"fixture for {member}\n".encode()) for member in REQUIRED_MEMBERS)
    expected_size += len(optional)
    assert manifest["uncompressed_byte_count"] == expected_size
    assert first.sha256 == second.sha256
    assert second.updated is False


def test_refresh_validates_staged_content_before_activation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original_write_bytes = Path.write_bytes

    def tamper_after_manifest_write(path: Path, data: bytes) -> int:
        written = original_write_bytes(path, data)
        if path.name == "manifest.json" and path.parent.name.startswith(".static-gtfs-"):
            original_write_bytes(path.parent / "schedule" / "stops.txt", b"changed for stops.txt\n")
        return written

    monkeypatch.setattr(Path, "write_bytes", tamper_after_manifest_write)

    with pytest.raises(ValueError, match=r"extracted file inventory hash mismatch: stops\.txt"):
        StaticGtfsLoader(tmp_path, clock=fixed_clock).refresh(
            opener=RecordingOpener(iter([FakeResponse(make_gtfs_zip())]))
        )

    assert not (tmp_path / "active.json").exists()
    assert not list((tmp_path / "versions").iterdir())


@pytest.mark.parametrize("same_digest", [False, True])
def test_concurrent_refreshes_are_serialized_without_stale_overwrite(
    tmp_path: Path, same_digest: bool
) -> None:
    first_payload = make_gtfs_zip({"stops.txt": b"first slow version\n"})
    second_payload = (
        first_payload if same_digest else make_gtfs_zip({"stops.txt": b"second version\n"})
    )
    first_opened = threading.Event()
    release_first = threading.Event()
    second_opened = threading.Event()
    results: list[object] = []
    errors: list[BaseException] = []

    def first_opener(_request: Request, _timeout: float) -> FakeResponse:
        first_opened.set()
        if not release_first.wait(timeout=2):
            raise TimeoutError("test did not release first response")
        return FakeResponse(first_payload)

    def second_opener(_request: Request, _timeout: float) -> FakeResponse:
        second_opened.set()
        return FakeResponse(second_payload)

    def refresh(opener: object) -> None:
        try:
            results.append(
                StaticGtfsLoader(tmp_path, clock=fixed_clock).refresh(
                    opener=opener  # type: ignore[arg-type]
                )
            )
        except BaseException as exc:
            errors.append(exc)

    first_thread = threading.Thread(target=refresh, args=(first_opener,))
    second_thread = threading.Thread(target=refresh, args=(second_opener,))
    first_thread.start()
    assert first_opened.wait(timeout=1)
    second_thread.start()
    second_entered_while_first_was_active = second_opened.wait(timeout=0.2)
    release_first.set()
    first_thread.join(timeout=3)
    second_thread.join(timeout=3)

    assert second_entered_while_first_was_active is False
    assert not first_thread.is_alive()
    assert not second_thread.is_alive()
    assert errors == []
    assert len(results) == 2
    expected_payload = first_payload if same_digest else second_payload
    active = json.loads((tmp_path / "active.json").read_text(encoding="utf-8"))
    assert active["sha256"] == hashlib.sha256(expected_payload).hexdigest()
    expected_version_count = 1 if same_digest else 2
    assert len(list((tmp_path / "versions").iterdir())) == expected_version_count


def test_refresh_lock_serializes_processes_with_bounded_wait(tmp_path: Path) -> None:
    context = multiprocessing.get_context("spawn")
    acquired = context.Event()
    release = context.Event()
    process = context.Process(
        target=hold_refresh_lock,
        args=(str(tmp_path), acquired, release),
    )
    process.start()
    try:
        assert acquired.wait(timeout=2)
        monotonic = MutableMonotonic()

        with pytest.raises(TimeoutError, match="refresh lock deadline exceeded"):
            StaticGtfsLoader(
                tmp_path,
                lock_timeout=0.1,
                monotonic=monotonic,
                sleeper=monotonic.advance,
            ).refresh(opener=RecordingOpener(iter([])))
    finally:
        release.set()
        process.join(timeout=3)
        if process.is_alive():
            process.terminate()
            process.join(timeout=3)

    assert process.exitcode == 0


def test_refresh_lock_deadline_starts_before_open_and_never_acquires_after_expiry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monotonic = MutableMonotonic()
    original_open = static_gtfs_module._open_nofollow_fd
    acquisition_attempts = 0

    def slow_open(path: Path, flags: int, mode: int = 0o600) -> int:
        monotonic.advance(0.2)
        return original_open(path, flags, mode)

    def unexpected_acquire(_lock_file: object) -> None:
        nonlocal acquisition_attempts
        acquisition_attempts += 1

    monkeypatch.setattr(static_gtfs_module, "_open_nofollow_fd", slow_open)
    monkeypatch.setattr(static_gtfs_module, "_try_platform_lock", unexpected_acquire)

    with pytest.raises(TimeoutError, match="refresh lock deadline exceeded"):
        with static_gtfs_module._exclusive_file_lock(
            tmp_path / ".refresh.lock",
            timeout=0.1,
            monotonic=monotonic,
            sleeper=monotonic.advance,
        ):
            pytest.fail("expired lock must not be entered")

    assert acquisition_attempts == 0
    assert (tmp_path / ".refresh.lock").read_bytes() == b""


def test_refresh_rejects_reparse_data_root_before_lock_use(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    opener_called = False
    monkeypatch.setattr(static_gtfs_module, "_is_reparse_point", lambda _stat: True)

    def opener(_request: Request, _timeout: float) -> FakeResponse:
        nonlocal opener_called
        opener_called = True
        return FakeResponse(make_gtfs_zip())

    with pytest.raises(ValueError, match="static GTFS data root is an unsafe entry"):
        StaticGtfsLoader(tmp_path).refresh(opener=opener)

    assert opener_called is False
    assert not (tmp_path / ".refresh.lock").exists()


def test_refresh_rejects_reparse_lock_without_modifying_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lock_path = tmp_path / ".refresh.lock"
    lock_path.write_bytes(b"sentinel")
    checks = 0

    def mark_lock_as_reparse(_stat: object) -> bool:
        nonlocal checks
        checks += 1
        return checks >= 2

    monkeypatch.setattr(static_gtfs_module, "_is_reparse_point", mark_lock_as_reparse)

    with pytest.raises(ValueError, match="refresh lock is an unsafe entry"):
        StaticGtfsLoader(tmp_path).refresh(opener=RecordingOpener(iter([])))

    assert lock_path.read_bytes() == b"sentinel"


def test_refresh_lock_rejects_path_swap_between_inventory_and_open(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lock_path = tmp_path / ".refresh.lock"
    replacement_path = tmp_path / "replacement"
    lock_path.write_bytes(b"original")
    replacement_path.write_bytes(b"replacement")
    original_lstat = Path.lstat
    lock_stats = 0

    def swapped_lstat(path: Path) -> object:
        nonlocal lock_stats
        if path == lock_path:
            lock_stats += 1
            if lock_stats >= 2:
                return original_lstat(replacement_path)
        return original_lstat(path)

    monkeypatch.setattr(Path, "lstat", swapped_lstat)

    with pytest.raises(ValueError, match="refresh lock changed while opening"):
        with static_gtfs_module._exclusive_file_lock(
            lock_path,
            timeout=1.0,
            monotonic=static_gtfs_module.time.monotonic,
            sleeper=static_gtfs_module.time.sleep,
        ):
            pytest.fail("a swapped lock path must not be acquired")

    assert lock_path.read_bytes() == b"original"


def test_refresh_closes_terminal_http_error_response(tmp_path: Path) -> None:
    error_body = BytesIO(b"permanent failure")
    error = HTTPError(
        "https://example.test/feed.zip",
        404,
        "Not Found",
        Message(),
        error_body,
    )

    def opener(_request: Request, _timeout: float) -> FakeResponse:
        raise error

    with pytest.raises(HTTPError, match="404"):
        StaticGtfsLoader(tmp_path).refresh(opener=opener)

    assert error_body.closed is True


def test_refresh_rejects_active_reparse_point_before_reading(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "active.json").write_bytes(b"{}")
    monkeypatch.setattr(
        static_gtfs_module,
        "_is_reparse_point",
        lambda file_stat: stat.S_ISREG(file_stat.st_mode) and file_stat.st_size == 2,
    )

    def unexpected_read(_path: Path, _max_bytes: int, *, context: str) -> bytes:
        raise AssertionError(f"unsafe {context} must not be read")

    monkeypatch.setattr(static_gtfs_module, "_read_file_bounded", unexpected_read)

    with pytest.raises(ValueError, match="active static GTFS manifest is an unsafe entry"):
        StaticGtfsLoader(tmp_path).refresh(opener=RecordingOpener(iter([])))


def test_refresh_bounds_actual_extracted_bytes_before_hashing(tmp_path: Path) -> None:
    loader = StaticGtfsLoader(tmp_path, clock=fixed_clock)
    result = loader.refresh(opener=RecordingOpener(iter([FakeResponse(make_gtfs_zip())])))
    manifest = json.loads((tmp_path / "active.json").read_text(encoding="utf-8"))
    byte_limit = manifest["uncompressed_byte_count"]
    stops_path = result.version_dir / "schedule" / "stops.txt"
    stops_path.write_bytes(stops_path.read_bytes() + b"x")
    opener_called = False

    def opener(_request: Request, _timeout: float) -> FakeResponse:
        nonlocal opener_called
        opener_called = True
        return FakeResponse(b"", status=304)

    with pytest.raises(ValueError, match=rf"inventory expands beyond {byte_limit} bytes"):
        StaticGtfsLoader(tmp_path, max_uncompressed_bytes=byte_limit).refresh(opener=opener)

    assert opener_called is False


def test_extracted_enumeration_rejects_windows_reparse_entries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    schedule_dir = tmp_path / "schedule"
    schedule_dir.mkdir()
    (schedule_dir / "stops.txt").write_bytes(b"fixture\n")
    monkeypatch.setattr(static_gtfs_module, "_is_reparse_point", lambda _stat: True)

    with pytest.raises(ValueError, match="unsafe entry"):
        static_gtfs_module._enumerate_extracted_files(
            schedule_dir,
            max_entries=10,
            max_bytes=100,
        )


def test_local_version_rejects_unsafe_versions_parent_before_child_access(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    checked_paths: list[Path] = []

    def reject_first_path(
        path: Path,
        *,
        context: str,
        expected_mode: object,
        missing_message: str,
    ) -> object:
        del context, expected_mode, missing_message
        checked_paths.append(path)
        raise ValueError("versions parent is an unsafe entry")

    monkeypatch.setattr(static_gtfs_module, "_require_safe_path", reject_first_path)

    with pytest.raises(ValueError, match="versions parent is an unsafe entry"):
        static_gtfs_module._validate_local_version(tmp_path, "a" * 64)

    assert checked_paths == [tmp_path / "versions"]


@pytest.mark.parametrize("operation", ["read-limit", "read-size", "hash-limit", "hash-size"])
def test_descriptor_file_operations_enforce_finite_exact_sizes(
    tmp_path: Path, operation: str
) -> None:
    path = tmp_path / "bounded.bin"
    path.write_bytes(b"abcd")

    if operation == "read-limit":
        with pytest.raises(ValueError, match="exceeds 3 bytes"):
            static_gtfs_module._read_regular_file_bounded(path, 3, context="bounded test")
    elif operation == "read-size":
        with pytest.raises(ValueError, match="byte count does not match manifest"):
            static_gtfs_module._read_regular_file_bounded(
                path,
                4,
                context="bounded test",
                expected_size=3,
            )
    elif operation == "hash-limit":
        with pytest.raises(ValueError, match="exceeds 3 bytes"):
            static_gtfs_module._sha256_regular_file(path, 3, context="bounded test")
    else:
        with pytest.raises(ValueError, match="byte count does not match manifest"):
            static_gtfs_module._sha256_regular_file(
                path,
                4,
                context="bounded test",
                expected_size=3,
            )


@pytest.mark.parametrize("failure", ["unsafe", "stale", "nofollow", "open-vanished"])
def test_verified_regular_open_fails_closed_before_yield(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    path = tmp_path / "candidate"
    path.write_bytes(b"candidate")

    if failure == "unsafe":
        path.unlink()
        path.mkdir()
        error = "unsafe entry"
    elif failure == "stale":
        other = tmp_path / "other"
        other.write_bytes(b"other")
        expected_stat = other.lstat()
        error = "changed before opening"
        with pytest.raises(ValueError, match=error):
            with static_gtfs_module._open_verified_regular_file(
                path,
                flags=os.O_RDONLY,
                context="verified test",
                expected_stat=expected_stat,
            ):
                pytest.fail("stale identity must not be yielded")
        return
    elif failure == "nofollow":

        def refuse_follow(_path: Path, _flags: int, _mode: int = 0o600) -> int:
            raise OSError(errno.ELOOP, "refuse link")

        monkeypatch.setattr(static_gtfs_module, "_open_nofollow_fd", refuse_follow)
        error = "unsafe entry"
    else:
        original_lstat = Path.lstat
        calls = 0

        def vanish_after_open(target: Path) -> os.stat_result:
            nonlocal calls
            if target == path:
                calls += 1
                if calls == 2:
                    raise FileNotFoundError(path)
            return original_lstat(target)

        monkeypatch.setattr(Path, "lstat", vanish_after_open)
        error = "changed while opening"

    with pytest.raises(ValueError, match=error):
        with static_gtfs_module._open_verified_regular_file(
            path,
            flags=os.O_RDONLY,
            context="verified test",
        ):
            pytest.fail("unsafe path must not be yielded")


@pytest.mark.parametrize("failure", ["vanished", "replaced"])
def test_verified_regular_open_rechecks_path_after_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    path = tmp_path / "candidate"
    replacement = tmp_path / "replacement"
    path.write_bytes(b"candidate")
    replacement.write_bytes(b"replacement")
    original_lstat = Path.lstat
    calls = 0

    def mutate_final_lookup(target: Path) -> os.stat_result:
        nonlocal calls
        if target == path:
            calls += 1
            if calls == 3:
                if failure == "vanished":
                    raise FileNotFoundError(path)
                return original_lstat(replacement)
        return original_lstat(target)

    monkeypatch.setattr(Path, "lstat", mutate_final_lookup)

    with pytest.raises(ValueError, match="changed while reading"):
        with static_gtfs_module._open_verified_regular_file(
            path,
            flags=os.O_RDONLY,
            context="verified test",
        ) as opened:
            assert opened.read() == b"candidate"


def test_refresh_lock_releases_acquisition_that_finishes_at_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monotonic = MutableMonotonic()
    released = 0

    def acquire_at_deadline(_lock_file: object) -> None:
        monotonic.advance(0.1)

    def release(_lock_file: object) -> None:
        nonlocal released
        released += 1

    monkeypatch.setattr(static_gtfs_module, "_try_platform_lock", acquire_at_deadline)
    monkeypatch.setattr(static_gtfs_module, "_release_platform_lock", release)

    with pytest.raises(TimeoutError, match="refresh lock deadline exceeded"):
        with static_gtfs_module._exclusive_file_lock(
            tmp_path / ".refresh.lock",
            timeout=0.1,
            monotonic=monotonic,
            sleeper=monotonic.advance,
        ):
            pytest.fail("deadline acquisition must not be yielded")

    assert released == 1


def test_refresh_lock_propagates_noncontention_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail_acquisition(_lock_file: object) -> None:
        raise OSError(errno.EIO, "lock device failed")

    monkeypatch.setattr(static_gtfs_module, "_try_platform_lock", fail_acquisition)

    with pytest.raises(OSError, match="lock device failed"):
        with static_gtfs_module._exclusive_file_lock(
            tmp_path / ".refresh.lock",
            timeout=1.0,
            monotonic=static_gtfs_module.time.monotonic,
            sleeper=static_gtfs_module.time.sleep,
        ):
            pytest.fail("failed lock must not be yielded")


def test_refresh_rejects_archive_without_zip_end_record(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="malformed ZIP end record"):
        StaticGtfsLoader(tmp_path).refresh(
            opener=RecordingOpener(iter([FakeResponse(b"not a ZIP archive")]))
        )


def test_safe_path_rejects_wrong_entry_type(tmp_path: Path) -> None:
    regular_file = tmp_path / "not-a-directory"
    regular_file.write_bytes(b"fixture")

    with pytest.raises(ValueError, match="directory is missing"):
        static_gtfs_module._require_safe_path(
            regular_file,
            context="test directory",
            expected_mode=stat.S_ISDIR,
            missing_message="test directory is missing",
        )


def test_verified_regular_open_propagates_unexpected_open_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "candidate"
    path.write_bytes(b"candidate")

    def fail_open(_path: Path, _flags: int, _mode: int = 0o600) -> int:
        raise OSError(errno.EIO, "open device failed")

    monkeypatch.setattr(static_gtfs_module, "_open_nofollow_fd", fail_open)

    with pytest.raises(OSError, match="open device failed"):
        with static_gtfs_module._open_verified_regular_file(
            path,
            flags=os.O_RDONLY,
            context="verified test",
        ):
            pytest.fail("failed open must not be yielded")
