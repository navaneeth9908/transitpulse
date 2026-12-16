"""Safely retrieve and activate versioned MTA static GTFS schedules."""

from __future__ import annotations

import errno
import hashlib
import json
import math
import os
import shutil
import stat
import struct
import sys
import tempfile
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from http.client import IncompleteRead
from io import BytesIO
from pathlib import Path, PurePosixPath
from typing import BinaryIO, Protocol, cast
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from zipfile import ZIP_DEFLATED, ZIP_STORED, ZipFile

MTA_SUPPLEMENTED_GTFS_URL = "https://rrgtfsfeeds.s3.amazonaws.com/gtfs_supplemented.zip"
REQUIRED_MEMBERS = frozenset(
    {"agency.txt", "calendar.txt", "routes.txt", "stops.txt", "trips.txt", "stop_times.txt"}
)
DEFAULT_MAX_RESPONSE_BYTES = 64 * 1024 * 1024
DEFAULT_MAX_UNCOMPRESSED_BYTES = 512 * 1024 * 1024
DEFAULT_MAX_ZIP_MEMBERS = 10_000
DEFAULT_MAX_MANIFEST_BYTES = 1024 * 1024
DEFAULT_MAX_EXTRACTED_ENTRIES = 100_000
DEFAULT_LOCK_TIMEOUT = 30.0
WINDOWS_RESERVED_PATH_NAMES = frozenset(
    {"con", "prn", "aux", "nul"}
    | {f"com{number}" for number in range(1, 10)}
    | {f"lpt{number}" for number in range(1, 10)}
    | {f"com{number}" for number in "¹²³"}
    | {f"lpt{number}" for number in "¹²³"}
)


class HttpResponse(Protocol):
    """Small response surface used by the bounded downloader."""

    status: int
    headers: Mapping[str, str]

    def read(self, size: int = -1) -> bytes: ...

    def set_read_timeout(self, seconds: float) -> None: ...

    def close(self) -> None: ...


Opener = Callable[[Request, float], HttpResponse]
Clock = Callable[[], datetime]
Monotonic = Callable[[], float]
Sleeper = Callable[[float], None]


class _SocketWithTimeout(Protocol):
    def settimeout(self, value: float | None) -> None: ...


class _SocketRaw(Protocol):
    _sock: _SocketWithTimeout


class _SocketReader(Protocol):
    raw: _SocketRaw


class _UrlopenResponse(Protocol):
    status: int
    headers: Mapping[str, str]
    fp: _SocketReader | None

    def read(self, size: int = -1) -> bytes: ...

    def close(self) -> None: ...


class _UrllibResponseAdapter:
    def __init__(self, response: _UrlopenResponse) -> None:
        self._response = response
        self.status = response.status
        self.headers = response.headers

    def read(self, size: int = -1) -> bytes:
        return self._response.read(size)

    def set_read_timeout(self, seconds: float) -> None:
        if self._response.fp is not None:
            self._response.fp.raw._sock.settimeout(seconds)

    def close(self) -> None:
        self._response.close()


@dataclass(frozen=True, slots=True)
class StaticGtfsLoadResult:
    """Outcome of one static schedule refresh."""

    updated: bool
    sha256: str
    version_dir: Path


def _default_clock() -> datetime:
    return datetime.now(UTC)


def _default_opener(request: Request, timeout: float) -> HttpResponse:
    response = cast(_UrlopenResponse, urlopen(request, timeout=timeout))
    return _UrllibResponseAdapter(response)


def _iso_utc(value: datetime) -> str:
    return value.astimezone(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def _is_finite_number(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _validate_sha256(value: object, *, context: str) -> str:
    if (
        not isinstance(value, str)
        or len(value) != 64
        or any(character not in "0123456789abcdef" for character in value)
    ):
        raise ValueError(f"{context} must contain a valid SHA-256")
    return value


def _read_regular_file_bounded(
    path: Path,
    max_bytes: int,
    *,
    context: str,
    expected_stat: os.stat_result | None = None,
    expected_size: int | None = None,
) -> bytes:
    with _open_verified_regular_file(
        path,
        flags=os.O_RDONLY,
        context=context,
        expected_stat=expected_stat,
    ) as source:
        opened_stat = os.fstat(source.fileno())
        if opened_stat.st_size > max_bytes:
            raise ValueError(f"{context} exceeds {max_bytes} bytes")
        if expected_size is not None and opened_stat.st_size != expected_size:
            raise ValueError(f"{context} byte count does not match manifest")
        data = bytearray()
        while len(data) <= max_bytes:
            chunk = source.read(min(1024 * 1024, max_bytes - len(data) + 1))
            if not chunk:
                break
            data.extend(chunk)
        if len(data) > max_bytes:
            raise ValueError(f"{context} exceeds {max_bytes} bytes")
        if expected_size is not None and len(data) != expected_size:
            raise ValueError(f"{context} byte count does not match manifest")
        if os.fstat(source.fileno()).st_size != len(data):
            raise ValueError(f"{context} changed while reading")
    return bytes(data)


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha256_regular_file(
    path: Path,
    max_bytes: int,
    *,
    context: str,
    expected_stat: os.stat_result | None = None,
    expected_size: int | None = None,
) -> str:
    digest = hashlib.sha256()
    with _open_verified_regular_file(
        path,
        flags=os.O_RDONLY,
        context=context,
        expected_stat=expected_stat,
    ) as source:
        opened_stat = os.fstat(source.fileno())
        if opened_stat.st_size > max_bytes:
            raise ValueError(f"{context} exceeds {max_bytes} bytes")
        if expected_size is not None and opened_stat.st_size != expected_size:
            raise ValueError(f"{context} byte count does not match manifest")
        read_limit = min(max_bytes, expected_size if expected_size is not None else max_bytes)
        byte_count = 0
        while byte_count <= read_limit:
            chunk = source.read(min(1024 * 1024, read_limit - byte_count + 1))
            if not chunk:
                break
            byte_count += len(chunk)
            if byte_count > read_limit:
                raise ValueError(f"{context} exceeds {read_limit} bytes")
            digest.update(chunk)
        if expected_size is not None and byte_count != expected_size:
            raise ValueError(f"{context} byte count does not match manifest")
        if os.fstat(source.fileno()).st_size != byte_count:
            raise ValueError(f"{context} changed while reading")
    return digest.hexdigest()


def _read_file_bounded(path: Path, max_bytes: int, *, context: str) -> bytes:
    return _read_regular_file_bounded(path, max_bytes, context=context)


def _is_reparse_point(file_stat: os.stat_result) -> bool:
    reparse_flag = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    return bool(getattr(file_stat, "st_file_attributes", 0) & reparse_flag)


def _stat_identity(file_stat: os.stat_result) -> tuple[int, int]:
    return file_stat.st_dev, file_stat.st_ino


def _same_file(first: os.stat_result, second: os.stat_result) -> bool:
    return _stat_identity(first) == _stat_identity(second)


def _open_nofollow_fd(path: Path, flags: int, mode: int = 0o600) -> int:
    if sys.platform != "win32":
        safe_flags = flags
        safe_flags |= getattr(os, "O_CLOEXEC", 0)
        safe_flags |= getattr(os, "O_NOFOLLOW", 0)
        safe_flags |= getattr(os, "O_NONBLOCK", 0)
        return os.open(path, safe_flags, mode)
    else:  # pragma: no cover - exercised by the Windows CI matrix job
        import ctypes
        import msvcrt
        from ctypes import wintypes

        generic_read = 0x80000000
        generic_write = 0x40000000
        file_share_all = 0x00000007
        open_existing = 3
        open_always = 4
        file_attribute_normal = 0x00000080
        file_flag_open_reparse_point = 0x00200000
        desired_access = generic_read
        if flags & (os.O_WRONLY | os.O_RDWR):
            desired_access |= generic_write
        creation = open_always if flags & os.O_CREAT else open_existing
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        create_file = kernel32.CreateFileW
        create_file.argtypes = (
            wintypes.LPCWSTR,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.LPVOID,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.HANDLE,
        )
        create_file.restype = wintypes.HANDLE
        handle = create_file(
            str(path),
            desired_access,
            file_share_all,
            None,
            creation,
            file_attribute_normal | file_flag_open_reparse_point,
            None,
        )
        invalid_handle = wintypes.HANDLE(-1).value
        if handle == invalid_handle:
            error = ctypes.get_last_error()
            raise OSError(error, os.strerror(error), str(path))
        fd_flags = flags & (os.O_RDONLY | os.O_WRONLY | os.O_RDWR | getattr(os, "O_APPEND", 0))
        fd_flags |= getattr(os, "O_BINARY", 0)
        try:
            return msvcrt.open_osfhandle(handle, fd_flags)
        except BaseException:
            kernel32.CloseHandle(handle)
            raise


@contextmanager
def _open_verified_regular_file(
    path: Path,
    *,
    flags: int,
    context: str,
    expected_stat: os.stat_result | None = None,
) -> Iterator[BinaryIO]:
    initial_stat: os.stat_result | None
    try:
        initial_stat = path.lstat()
    except FileNotFoundError:
        initial_stat = None
    if initial_stat is not None and (
        not stat.S_ISREG(initial_stat.st_mode)
        or stat.S_ISLNK(initial_stat.st_mode)
        or _is_reparse_point(initial_stat)
    ):
        raise ValueError(f"{context} is an unsafe entry")
    if expected_stat is not None and (
        initial_stat is None or not _same_file(initial_stat, expected_stat)
    ):
        raise ValueError(f"{context} changed before opening")

    try:
        descriptor = _open_nofollow_fd(path, flags)
    except OSError as exc:
        if exc.errno in {errno.ELOOP, errno.EMLINK}:
            raise ValueError(f"{context} is an unsafe entry") from exc
        raise
    try:
        descriptor_stat = os.fstat(descriptor)
        try:
            path_stat = path.lstat()
        except FileNotFoundError as exc:
            raise ValueError(f"{context} changed while opening") from exc
        if (
            not stat.S_ISREG(descriptor_stat.st_mode)
            or _is_reparse_point(descriptor_stat)
            or stat.S_ISLNK(path_stat.st_mode)
            or not stat.S_ISREG(path_stat.st_mode)
            or _is_reparse_point(path_stat)
        ):
            raise ValueError(f"{context} is an unsafe entry")
        if not _same_file(descriptor_stat, path_stat) or (
            initial_stat is not None and not _same_file(initial_stat, descriptor_stat)
        ):
            raise ValueError(f"{context} changed while opening")
        with os.fdopen(descriptor, "r+b" if flags & os.O_RDWR else "rb") as opened:
            descriptor = -1
            yield opened
            final_descriptor_stat = os.fstat(opened.fileno())
            try:
                final_path_stat = path.lstat()
            except FileNotFoundError as exc:
                raise ValueError(f"{context} changed while reading") from exc
            if (
                not _same_file(descriptor_stat, final_descriptor_stat)
                or not _same_file(final_descriptor_stat, final_path_stat)
                or _is_reparse_point(final_descriptor_stat)
                or stat.S_ISLNK(final_path_stat.st_mode)
                or _is_reparse_point(final_path_stat)
            ):
                raise ValueError(f"{context} changed while reading")
    finally:
        if descriptor >= 0:
            os.close(descriptor)


def _require_safe_path(
    path: Path,
    *,
    context: str,
    expected_mode: Callable[[int], bool],
    missing_message: str,
) -> os.stat_result:
    try:
        path_stat = path.lstat()
    except FileNotFoundError as exc:
        raise ValueError(missing_message) from exc
    if stat.S_ISLNK(path_stat.st_mode) or _is_reparse_point(path_stat):
        raise ValueError(f"{context} is an unsafe entry")
    if not expected_mode(path_stat.st_mode):
        raise ValueError(missing_message)
    return path_stat


@dataclass(frozen=True, slots=True)
class _InventoryFile:
    path: Path
    file_stat: os.stat_result


def _enumerate_extracted_files(
    schedule_dir: Path,
    *,
    max_entries: int,
    max_bytes: int,
) -> tuple[list[_InventoryFile], int]:
    extracted_files: list[_InventoryFile] = []
    entry_count = 0
    byte_count = 0
    with os.scandir(schedule_dir) as entries:
        for entry in entries:
            entry_count += 1
            if entry_count > max_entries:
                raise ValueError(
                    f"static GTFS schedule contains more than {max_entries} extracted entries"
                )
            path = Path(entry.path)
            entry_stat = path.lstat()
            if (
                stat.S_ISLNK(entry_stat.st_mode)
                or _is_reparse_point(entry_stat)
                or not stat.S_ISREG(entry_stat.st_mode)
            ):
                raise ValueError("static GTFS extracted file inventory contains an unsafe entry")
            byte_count += entry_stat.st_size
            if byte_count > max_bytes:
                raise ValueError(
                    f"static GTFS extracted file inventory expands beyond {max_bytes} bytes"
                )
            extracted_files.append(_InventoryFile(path, entry_stat))
    return extracted_files, byte_count


def _load_json_object(data: bytes, *, context: str) -> dict[str, object]:
    def reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"{context} contains a duplicate key: {key}")
            result[key] = value
        return result

    loaded: object = json.loads(data, object_pairs_hook=reject_duplicate_keys)
    if not isinstance(loaded, dict):
        raise ValueError(f"{context} must be a JSON object")
    return loaded


def _json_string_exceeds_limit(value: str, max_bytes: int) -> bool:
    encoded_size = 2
    for character in value:
        codepoint = ord(character)
        if character in {'"', "\\"} or character in {"\b", "\f", "\n", "\r", "\t"}:
            encoded_size += 2
        elif codepoint < 0x20 or codepoint > 0x7F:
            encoded_size += 6 if codepoint <= 0xFFFF else 12
        else:
            encoded_size += 1
        if encoded_size > max_bytes:
            return True
    return encoded_size > max_bytes


def _reject_oversized_json_strings(value: object, max_bytes: int, *, context: str) -> None:
    if isinstance(value, str):
        if _json_string_exceeds_limit(value, max_bytes):
            raise ValueError(f"{context} exceeds {max_bytes} bytes")
    elif isinstance(value, dict):
        for key, child in value.items():
            _reject_oversized_json_strings(key, max_bytes, context=context)
            _reject_oversized_json_strings(child, max_bytes, context=context)
    elif isinstance(value, list):
        for child in value:
            _reject_oversized_json_strings(child, max_bytes, context=context)


def _serialize_json_bounded(value: object, max_bytes: int, *, context: str) -> bytes:
    _reject_oversized_json_strings(value, max_bytes, context=context)
    serialized = bytearray()
    encoder = json.JSONEncoder(indent=2, sort_keys=True, ensure_ascii=True)
    for text_chunk in encoder.iterencode(value):
        chunk = text_chunk.encode("ascii")
        if len(serialized) + len(chunk) + 1 > max_bytes:
            raise ValueError(f"{context} exceeds {max_bytes} bytes")
        serialized.extend(chunk)
    serialized.extend(b"\n")
    return bytes(serialized)


def _validate_member_path(name: str) -> None:
    raw_parts = name.split("/")
    path = PurePosixPath(name)
    if (
        not name
        or "\\" in name
        or "\x00" in name
        or path.is_absolute()
        or any(part in {"", ".", ".."} for part in raw_parts)
        or any(part.endswith((".", " ")) for part in raw_parts)
        or any(":" in part for part in raw_parts)
        or any(
            part.split(".", 1)[0].casefold() in WINDOWS_RESERVED_PATH_NAMES for part in raw_parts
        )
    ):
        raise ValueError(f"unsafe ZIP member path: {name!r}")


def _preflight_extracted_entry_count(members: list[str], max_entries: int) -> None:
    entry_count = len(members)
    if entry_count > max_entries:
        raise ValueError(f"static GTFS schedule contains more than {max_entries} extracted entries")
    directory_tree: dict[str, object] = {}
    for member in members:
        node = directory_tree
        for part in PurePosixPath(member).parts[:-1]:
            child = node.get(part)
            if child is None:
                child = {}
                node[part] = child
                entry_count += 1
                if entry_count > max_entries:
                    raise ValueError(
                        f"static GTFS schedule contains more than {max_entries} extracted entries"
                    )
            node = cast(dict[str, object], child)


def _preflight_zip_member_count(payload: bytes, max_zip_members: int) -> None:
    eocd_signature = b"PK\x05\x06"
    minimum_eocd_size = 22
    search_start = max(0, len(payload) - (minimum_eocd_size + 0xFFFF))
    eocd_offset = payload.rfind(eocd_signature, search_start)
    while eocd_offset >= 0:
        if eocd_offset + minimum_eocd_size <= len(payload):
            comment_length = struct.unpack_from("<H", payload, eocd_offset + 20)[0]
            if eocd_offset + minimum_eocd_size + comment_length == len(payload):
                break
        eocd_offset = payload.rfind(eocd_signature, search_start, eocd_offset)
    if eocd_offset < 0:
        raise ValueError("static GTFS archive has a malformed ZIP end record")

    (
        disk_number,
        central_directory_disk,
        disk_member_count,
        total_member_count,
        central_directory_size,
        central_directory_offset,
    ) = struct.unpack_from("<HHHHII", payload, eocd_offset + 4)
    if (
        disk_member_count == 0xFFFF
        or total_member_count == 0xFFFF
        or central_directory_size == 0xFFFFFFFF
        or central_directory_offset == 0xFFFFFFFF
    ):
        raise ValueError("static GTFS archive uses unsupported ZIP64 metadata")
    if disk_number != 0 or central_directory_disk != 0 or disk_member_count != total_member_count:
        raise ValueError("static GTFS archive uses unsupported multi-disk ZIP metadata")

    central_directory_end = central_directory_offset + central_directory_size
    if central_directory_end != eocd_offset or central_directory_end > len(payload):
        raise ValueError("static GTFS archive central directory bounds are invalid")

    cursor = central_directory_offset
    counted_members = 0
    while cursor < central_directory_end:
        if cursor + 46 > central_directory_end or payload[cursor : cursor + 4] != b"PK\x01\x02":
            raise ValueError("static GTFS archive central directory is malformed")
        (
            compressed_size,
            uncompressed_size,
            filename_length,
            extra_length,
            comment_length,
            member_disk,
        ) = struct.unpack_from("<IIHHHH", payload, cursor + 20)
        local_header_offset = struct.unpack_from("<I", payload, cursor + 42)[0]
        if member_disk != 0:
            raise ValueError("static GTFS archive uses unsupported multi-disk ZIP metadata")
        if (
            compressed_size == 0xFFFFFFFF
            or uncompressed_size == 0xFFFFFFFF
            or local_header_offset == 0xFFFFFFFF
        ):
            raise ValueError("static GTFS archive uses unsupported ZIP64 metadata")
        entry_size = 46 + filename_length + extra_length + comment_length
        if cursor + entry_size > central_directory_end:
            raise ValueError("static GTFS archive central directory is malformed")
        counted_members += 1
        if counted_members > max_zip_members:
            raise ValueError(f"static GTFS archive contains more than {max_zip_members} members")
        cursor += entry_size
    if counted_members != total_member_count:
        raise ValueError("static GTFS archive central directory member count is inconsistent")


@dataclass(frozen=True, slots=True)
class _ArchiveEvidence:
    members: list[str]
    uncompressed_byte_count: int
    member_sha256: dict[str, str]


def _derive_archive_evidence(
    payload: bytes,
    *,
    max_zip_members: int,
    max_uncompressed_bytes: int,
) -> _ArchiveEvidence:
    _preflight_zip_member_count(payload, max_zip_members)
    with ZipFile(BytesIO(payload)) as archive:
        archive_infos = archive.infolist()
        if len(archive_infos) > max_zip_members:
            raise ValueError(f"static GTFS archive contains more than {max_zip_members} members")
        for info in archive_infos:
            if info.compress_type not in {ZIP_STORED, ZIP_DEFLATED}:
                raise ValueError(
                    f"unsupported ZIP compression method for static GTFS member: {info.filename}"
                )
            unix_mode = info.external_attr >> 16
            if info.is_dir() or (
                info.create_system == 3 and stat.S_IFMT(unix_mode) not in {0, stat.S_IFREG}
            ):
                raise ValueError("static GTFS archive members must be root-level regular files")
            _validate_member_path(info.filename)
            if "/" in info.filename:
                raise ValueError("static GTFS archive members must be root-level regular files")
        member_destinations = [
            "/".join(part.casefold() for part in PurePosixPath(info.filename.rstrip("/")).parts)
            for info in archive_infos
        ]
        if len(member_destinations) != len(set(member_destinations)):
            raise ValueError("static GTFS archive contains a duplicate ZIP member")
        file_infos = [info for info in archive_infos if not info.is_dir()]
        members = sorted(info.filename for info in file_infos)
        declared_total = sum(info.file_size for info in file_infos)
        if declared_total > max_uncompressed_bytes:
            raise ValueError(f"static GTFS archive expands beyond {max_uncompressed_bytes} bytes")

        aggregate_read = 0
        member_sha256: dict[str, str] = {}
        for info in sorted(file_infos, key=lambda item: item.filename):
            digest = hashlib.sha256()
            member_read = 0
            with archive.open(info) as source:
                while True:
                    aggregate_remaining = max_uncompressed_bytes - aggregate_read
                    member_remaining = info.file_size - member_read
                    read_size = min(
                        64 * 1024,
                        aggregate_remaining + 1,
                        member_remaining + 1,
                    )
                    chunk = source.read(read_size)
                    if not chunk:
                        break
                    member_read += len(chunk)
                    aggregate_read += len(chunk)
                    if aggregate_read > max_uncompressed_bytes:
                        raise ValueError(
                            f"static GTFS archive expands beyond {max_uncompressed_bytes} bytes"
                        )
                    if member_read > info.file_size:
                        raise ValueError(
                            f"static GTFS archive member size is inconsistent: {info.filename}"
                        )
                    digest.update(chunk)
            if member_read != info.file_size:
                raise ValueError(
                    f"static GTFS archive member size is inconsistent: {info.filename}"
                )
            member_sha256[info.filename] = digest.hexdigest()
    return _ArchiveEvidence(members, aggregate_read, member_sha256)


def _check_deadline(monotonic: Monotonic, deadline: float) -> None:
    if monotonic() >= deadline:
        raise TimeoutError("static GTFS request deadline exceeded")


def _remaining_time(monotonic: Monotonic, deadline: float) -> float:
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise TimeoutError("static GTFS request deadline exceeded")
    return remaining


def _try_platform_lock(lock_file: BinaryIO) -> None:
    lock_file.seek(0)
    if sys.platform == "win32":  # pragma: no cover - exercised by Windows CI
        import msvcrt

        msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
    else:
        import fcntl

        fcntl.flock(
            lock_file.fileno(),
            fcntl.LOCK_EX | fcntl.LOCK_NB,
        )


def _release_platform_lock(lock_file: BinaryIO) -> None:
    lock_file.seek(0)
    if sys.platform == "win32":  # pragma: no cover - exercised by Windows CI
        import msvcrt

        msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
    else:
        import fcntl

        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


@contextmanager
def _open_lock_file(path: Path) -> Iterator[BinaryIO]:
    with _open_verified_regular_file(
        path,
        flags=os.O_RDWR | os.O_CREAT,
        context="static GTFS refresh lock",
    ) as lock_file:
        yield lock_file


@contextmanager
def _exclusive_file_lock(
    path: Path,
    *,
    timeout: float,
    monotonic: Monotonic,
    sleeper: Sleeper,
) -> Iterator[None]:
    deadline = monotonic() + timeout
    with _open_lock_file(path) as lock_file:
        if monotonic() >= deadline:
            raise TimeoutError("static GTFS refresh lock deadline exceeded")
        lock_file.seek(0, os.SEEK_END)
        if lock_file.tell() == 0:
            lock_file.write(b"\0")
            lock_file.flush()
        while True:
            if monotonic() >= deadline:
                raise TimeoutError("static GTFS refresh lock deadline exceeded")
            try:
                _try_platform_lock(lock_file)
                if monotonic() >= deadline:
                    _release_platform_lock(lock_file)
                    raise TimeoutError("static GTFS refresh lock deadline exceeded")
                break
            except OSError as exc:
                if exc.errno not in {errno.EACCES, errno.EAGAIN, errno.EDEADLK}:
                    raise
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise TimeoutError("static GTFS refresh lock deadline exceeded") from exc
                sleeper(min(0.05, remaining))
                if monotonic() >= deadline:
                    raise TimeoutError("static GTFS refresh lock deadline exceeded") from exc
        try:
            yield
        finally:
            _release_platform_lock(lock_file)


def _read_bounded(
    response: HttpResponse,
    max_bytes: int,
    *,
    read_timeout: float,
    monotonic: Monotonic,
    deadline: float,
) -> bytes:
    declared_length = response.headers.get("Content-Length")
    if declared_length is not None:
        try:
            parsed_length = int(declared_length)
        except ValueError as exc:
            raise ValueError("invalid HTTP Content-Length") from exc
        if parsed_length < 0:
            raise ValueError("invalid HTTP Content-Length")
        if parsed_length > max_bytes:
            raise ValueError(f"static GTFS response exceeds {max_bytes} bytes")

    payload = bytearray()
    while True:
        remaining = _remaining_time(monotonic, deadline)
        response.set_read_timeout(min(read_timeout, remaining))
        chunk = response.read(min(64 * 1024, max_bytes - len(payload) + 1))
        _check_deadline(monotonic, deadline)
        if not chunk:
            break
        payload.extend(chunk)
        if len(payload) > max_bytes:
            raise ValueError(f"static GTFS response exceeds {max_bytes} bytes")
    return bytes(payload)


def _validate_version_dir(
    version_dir: Path,
    sha256: str,
    *,
    max_manifest_bytes: int = DEFAULT_MAX_MANIFEST_BYTES,
    max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
    max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_BYTES,
    max_zip_members: int = DEFAULT_MAX_ZIP_MEMBERS,
    max_extracted_entries: int = DEFAULT_MAX_EXTRACTED_ENTRIES,
    expected_source_url: str | None = None,
    active_manifest_bytes: bytes | None = None,
) -> bytes:
    _require_safe_path(
        version_dir,
        context="static GTFS version directory",
        expected_mode=stat.S_ISDIR,
        missing_message="active static GTFS version directory is missing",
    )

    immutable_manifest_path = version_dir / "manifest.json"
    _require_safe_path(
        immutable_manifest_path,
        context="static GTFS immutable version manifest",
        expected_mode=stat.S_ISREG,
        missing_message="static GTFS immutable version manifest is missing",
    )
    context = "static GTFS immutable version manifest"
    immutable_manifest_bytes = _read_file_bounded(
        immutable_manifest_path, max_manifest_bytes, context=context
    )
    immutable_manifest = _load_json_object(immutable_manifest_bytes, context=context)
    expected_fields = {
        "schema_version",
        "source_url",
        "fetched_at",
        "sha256",
        "byte_count",
        "uncompressed_byte_count",
        "etag",
        "last_modified",
        "members",
        "member_sha256",
    }
    if set(immutable_manifest) != expected_fields:
        raise ValueError(f"{context} schema is invalid")
    if immutable_manifest["schema_version"] != 2:
        raise ValueError(f"{context} schema version is invalid")
    for field in ("source_url", "fetched_at"):
        if not isinstance(immutable_manifest[field], str):
            raise ValueError(f"{context} field {field} must be a string")
    if expected_source_url is not None and immutable_manifest["source_url"] != expected_source_url:
        raise ValueError("static GTFS manifest source URL does not match configured source")
    for field in ("etag", "last_modified"):
        if immutable_manifest[field] is not None and not isinstance(immutable_manifest[field], str):
            raise ValueError(f"{context} field {field} must be a string or null")
    for field in ("byte_count", "uncompressed_byte_count"):
        value = immutable_manifest[field]
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise ValueError(f"{context} field {field} must be a non-negative integer")
    manifest_byte_count = cast(int, immutable_manifest["byte_count"])
    manifest_uncompressed_byte_count = cast(int, immutable_manifest["uncompressed_byte_count"])
    if manifest_byte_count > max_response_bytes:
        raise ValueError(
            f"static GTFS manifest archive byte count exceeds {max_response_bytes} bytes"
        )
    if manifest_uncompressed_byte_count > max_uncompressed_bytes:
        raise ValueError(
            f"static GTFS manifest expanded byte count exceeds {max_uncompressed_bytes} bytes"
        )
    manifest_sha256 = _validate_sha256(immutable_manifest["sha256"], context=context)
    if manifest_sha256 != sha256:
        raise ValueError("static GTFS immutable version manifest SHA-256 does not match version")
    if active_manifest_bytes is not None and active_manifest_bytes != immutable_manifest_bytes:
        raise ValueError("active static GTFS manifest does not match immutable version manifest")

    members_value = immutable_manifest["members"]
    if not isinstance(members_value, list) or not all(
        isinstance(member, str) for member in members_value
    ):
        raise ValueError(f"{context} members must be a list of strings")
    members = cast(list[str], members_value)
    if len(members) > max_zip_members:
        raise ValueError(f"static GTFS manifest contains more than {max_zip_members} members")
    if members != sorted(set(members)):
        raise ValueError(f"{context} members must be sorted and unique")
    for member in members:
        _validate_member_path(member)

    member_sha256_value = immutable_manifest["member_sha256"]
    if not isinstance(member_sha256_value, dict) or not all(
        isinstance(member, str) for member in member_sha256_value
    ):
        raise ValueError(f"{context} member SHA-256 map is invalid")
    member_sha256 = cast(dict[str, object], member_sha256_value)
    if set(member_sha256) != set(members):
        raise ValueError(f"{context} extracted file inventory is inconsistent")
    validated_member_sha256 = {
        member: _validate_sha256(member_sha256[member], context=context) for member in members
    }

    source_archive_path = version_dir / "source.zip"
    source_archive_stat = _require_safe_path(
        source_archive_path,
        context="static GTFS source.zip",
        expected_mode=stat.S_ISREG,
        missing_message="static GTFS source.zip is missing",
    )
    source_archive_size = source_archive_stat.st_size
    if source_archive_size > max_response_bytes:
        raise ValueError(f"static GTFS source.zip exceeds {max_response_bytes} bytes")
    if source_archive_size != manifest_byte_count:
        raise ValueError("static GTFS source.zip byte count does not match manifest")
    source_archive_bytes = _read_regular_file_bounded(
        source_archive_path,
        max_response_bytes,
        context="static GTFS source.zip",
        expected_stat=source_archive_stat,
        expected_size=manifest_byte_count,
    )
    if _sha256_bytes(source_archive_bytes) != sha256:
        raise ValueError("static GTFS source.zip SHA-256 does not match manifest")
    source_evidence = _derive_archive_evidence(
        source_archive_bytes,
        max_zip_members=max_zip_members,
        max_uncompressed_bytes=max_uncompressed_bytes,
    )
    if members != source_evidence.members:
        raise ValueError("static GTFS manifest inventory does not match source.zip")
    if manifest_uncompressed_byte_count != source_evidence.uncompressed_byte_count:
        raise ValueError("static GTFS manifest byte count does not match source.zip")
    if validated_member_sha256 != source_evidence.member_sha256:
        raise ValueError("static GTFS manifest member hashes do not match source.zip")

    schedule_dir = version_dir / "schedule"
    _require_safe_path(
        schedule_dir,
        context="static GTFS extracted schedule directory",
        expected_mode=stat.S_ISDIR,
        missing_message="static GTFS extracted schedule directory is missing",
    )
    extracted_files, extracted_byte_count = _enumerate_extracted_files(
        schedule_dir,
        max_entries=max_extracted_entries,
        max_bytes=max_uncompressed_bytes,
    )
    actual_members = sorted(
        inventory_file.path.relative_to(schedule_dir).as_posix()
        for inventory_file in extracted_files
    )
    missing_required_members = REQUIRED_MEMBERS.difference(actual_members)
    if missing_required_members:
        missing = sorted(missing_required_members)[0]
        raise ValueError(f"static GTFS required extracted file is missing: {missing}")
    if actual_members != members:
        raise ValueError("static GTFS extracted file inventory does not match manifest")
    if extracted_byte_count != manifest_uncompressed_byte_count:
        raise ValueError("static GTFS extracted file inventory byte count does not match manifest")
    inventory_by_member = {
        inventory_file.path.relative_to(schedule_dir).as_posix(): inventory_file
        for inventory_file in extracted_files
    }
    for member in members:
        inventory_file = inventory_by_member[member]
        if (
            _sha256_regular_file(
                inventory_file.path,
                max_uncompressed_bytes,
                context=f"static GTFS extracted member {member}",
                expected_stat=inventory_file.file_stat,
                expected_size=inventory_file.file_stat.st_size,
            )
            != validated_member_sha256[member]
        ):
            raise ValueError(f"static GTFS extracted file inventory hash mismatch: {member}")
    return immutable_manifest_bytes


def _validate_local_version(
    data_root: Path,
    sha256: str,
    *,
    max_manifest_bytes: int = DEFAULT_MAX_MANIFEST_BYTES,
    max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
    max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_BYTES,
    max_zip_members: int = DEFAULT_MAX_ZIP_MEMBERS,
    max_extracted_entries: int = DEFAULT_MAX_EXTRACTED_ENTRIES,
    expected_source_url: str | None = None,
    active_manifest_bytes: bytes | None = None,
) -> tuple[Path, bytes]:
    versions_dir = data_root / "versions"
    _require_safe_path(
        versions_dir,
        context="static GTFS versions directory",
        expected_mode=stat.S_ISDIR,
        missing_message="active static GTFS version directory is missing",
    )
    version_dir = versions_dir / sha256
    manifest_bytes = _validate_version_dir(
        version_dir,
        sha256,
        max_manifest_bytes=max_manifest_bytes,
        max_response_bytes=max_response_bytes,
        max_uncompressed_bytes=max_uncompressed_bytes,
        max_zip_members=max_zip_members,
        max_extracted_entries=max_extracted_entries,
        expected_source_url=expected_source_url,
        active_manifest_bytes=active_manifest_bytes,
    )
    return version_dir, manifest_bytes


class StaticGtfsLoader:
    """Download, version, and atomically activate the supplemented MTA schedule."""

    def __init__(
        self,
        data_root: Path,
        *,
        source_url: str = MTA_SUPPLEMENTED_GTFS_URL,
        timeout: float = 10.0,
        max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
        max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_BYTES,
        max_zip_members: int = DEFAULT_MAX_ZIP_MEMBERS,
        max_manifest_bytes: int = DEFAULT_MAX_MANIFEST_BYTES,
        max_extracted_entries: int = DEFAULT_MAX_EXTRACTED_ENTRIES,
        retries: int = 2,
        retry_backoff: float = 0.5,
        request_deadline: float = 60.0,
        lock_timeout: float = DEFAULT_LOCK_TIMEOUT,
        sleeper: Sleeper = time.sleep,
        clock: Clock = _default_clock,
        monotonic: Monotonic = time.monotonic,
    ) -> None:
        if not _is_finite_number(timeout) or not 0 < timeout <= 60:
            raise ValueError("timeout must be greater than 0 and at most 60 seconds")
        if not isinstance(retries, int) or isinstance(retries, bool) or not 0 <= retries <= 5:
            raise ValueError("retries must be an integer from 0 through 5")
        if not _is_finite_number(retry_backoff) or not 0 <= retry_backoff <= 10:
            raise ValueError("retry backoff must be from 0 through 10 seconds")
        if not _is_finite_number(request_deadline) or not 0 < request_deadline <= 300:
            raise ValueError("request deadline must be greater than 0 and at most 300 seconds")
        if not _is_finite_number(lock_timeout) or not 0 < lock_timeout <= 300:
            raise ValueError("lock timeout must be greater than 0 and at most 300 seconds")
        if (
            not isinstance(max_response_bytes, int)
            or isinstance(max_response_bytes, bool)
            or not 1 <= max_response_bytes <= 512 * 1024 * 1024
        ):
            raise ValueError("response limit must be from 1 byte through 512 MiB")
        if (
            not isinstance(max_uncompressed_bytes, int)
            or isinstance(max_uncompressed_bytes, bool)
            or not 1 <= max_uncompressed_bytes <= 2 * 1024 * 1024 * 1024
        ):
            raise ValueError("uncompressed limit must be from 1 byte through 2 GiB")
        if (
            not isinstance(max_zip_members, int)
            or isinstance(max_zip_members, bool)
            or not 1 <= max_zip_members <= 100_000
        ):
            raise ValueError("ZIP member limit must be from 1 through 100000")
        if (
            not isinstance(max_manifest_bytes, int)
            or isinstance(max_manifest_bytes, bool)
            or not 1 <= max_manifest_bytes <= 16 * 1024 * 1024
        ):
            raise ValueError("manifest limit must be from 1 byte through 16 MiB")
        if (
            not isinstance(max_extracted_entries, int)
            or isinstance(max_extracted_entries, bool)
            or not 1 <= max_extracted_entries <= 1_000_000
        ):
            raise ValueError("extracted entry limit must be from 1 through 1000000")
        self.data_root = Path(data_root)
        self.source_url = source_url
        self.timeout = timeout
        self.max_response_bytes = max_response_bytes
        self.max_uncompressed_bytes = max_uncompressed_bytes
        self.max_zip_members = max_zip_members
        self.max_manifest_bytes = max_manifest_bytes
        self.max_extracted_entries = max_extracted_entries
        self.retries = retries
        self.retry_backoff = retry_backoff
        self.request_deadline = request_deadline
        self.lock_timeout = lock_timeout
        self.sleeper = sleeper
        self.clock = clock
        self.monotonic = monotonic

    def _fetch_with_retries(
        self, request: Request, opener: Opener, deadline: float
    ) -> tuple[int, bytes | None, Mapping[str, str]]:
        for attempt in range(self.retries + 1):
            operation_timeout = min(self.timeout, _remaining_time(self.monotonic, deadline))
            response: HttpResponse | None = None
            transient_error: Exception | None = None
            try:
                response = opener(request, operation_timeout)
            except HTTPError as exc:
                if exc.code == 304:
                    response = cast(HttpResponse, exc)
                elif exc.code in {429, 500, 502, 503, 504} and attempt < self.retries:
                    exc.close()
                    transient_error = exc
                else:
                    exc.close()
                    raise
            except (TimeoutError, URLError, ConnectionError, IncompleteRead) as exc:
                if attempt == self.retries:
                    raise
                transient_error = exc
            if response is not None:
                try:
                    _check_deadline(self.monotonic, deadline)
                    if response.status == 304:
                        return response.status, None, dict(response.headers)
                    if response.status in {429, 500, 502, 503, 504}:
                        transient_error = URLError(f"transient HTTP status {response.status}")
                    elif response.status != 200:
                        raise ValueError(
                            f"unexpected HTTP status {response.status} for static GTFS"
                        )
                    else:
                        payload = _read_bounded(
                            response,
                            self.max_response_bytes,
                            read_timeout=self.timeout,
                            monotonic=self.monotonic,
                            deadline=deadline,
                        )
                        return response.status, payload, dict(response.headers)
                except (TimeoutError, URLError, ConnectionError, IncompleteRead) as exc:
                    transient_error = exc
                finally:
                    response.close()
                if transient_error is not None and attempt == self.retries:
                    raise transient_error
            backoff = self.retry_backoff * (2**attempt)
            self.sleeper(min(backoff, _remaining_time(self.monotonic, deadline)))
            _check_deadline(self.monotonic, deadline)
        raise RuntimeError("unreachable retry state")

    def refresh(self, *, opener: Opener = _default_opener) -> StaticGtfsLoadResult:
        """Retrieve and activate the schedule within a best-effort request budget.

        The opener receives a finite per-operation timeout but runs synchronously because
        Python cannot safely terminate a blocked resolver or connection call. Consequently,
        platform DNS or connection behavior can outlast ``request_deadline``.
        """

        self.data_root.mkdir(parents=True, exist_ok=True)
        _require_safe_path(
            self.data_root,
            context="static GTFS data root",
            expected_mode=stat.S_ISDIR,
            missing_message="static GTFS data root is missing",
        )
        with _exclusive_file_lock(
            self.data_root / ".refresh.lock",
            timeout=self.lock_timeout,
            monotonic=self.monotonic,
            sleeper=self.sleeper,
        ):
            return self._refresh_locked(opener)

    def _refresh_locked(self, opener: Opener) -> StaticGtfsLoadResult:
        deadline = self.monotonic() + self.request_deadline
        active_path = self.data_root / "active.json"
        active: dict[str, object] | None = None
        active_sha256: str | None = None
        request_headers = {"User-Agent": "TransitPulse/0.1"}
        if os.path.lexists(active_path):
            _require_safe_path(
                active_path,
                context="active static GTFS manifest",
                expected_mode=stat.S_ISREG,
                missing_message="active static GTFS manifest is missing",
            )
            active_bytes = _read_file_bounded(
                active_path,
                self.max_manifest_bytes,
                context="active static GTFS manifest",
            )
            loaded_active: object = json.loads(active_bytes)
            if not isinstance(loaded_active, dict):
                raise ValueError("active static GTFS manifest must be a JSON object")
            active = loaded_active
            active_sha256 = _validate_sha256(
                active.get("sha256"), context="active static GTFS manifest"
            )
            _validate_local_version(
                self.data_root,
                active_sha256,
                max_manifest_bytes=self.max_manifest_bytes,
                max_response_bytes=self.max_response_bytes,
                max_uncompressed_bytes=self.max_uncompressed_bytes,
                max_zip_members=self.max_zip_members,
                max_extracted_entries=self.max_extracted_entries,
                expected_source_url=self.source_url,
                active_manifest_bytes=active_bytes,
            )
            etag = active.get("etag")
            last_modified = active.get("last_modified")
            if isinstance(etag, str):
                request_headers["If-None-Match"] = etag
            if isinstance(last_modified, str):
                request_headers["If-Modified-Since"] = last_modified
        request = Request(self.source_url, headers=request_headers)
        status, payload, headers = self._fetch_with_retries(request, opener, deadline)
        if status == 304:
            if active is None or active_sha256 is None:
                raise ValueError("received 304 without an active static GTFS version")
            return StaticGtfsLoadResult(
                updated=False,
                sha256=active_sha256,
                version_dir=self.data_root / "versions" / active_sha256,
            )
        if payload is None:
            raise RuntimeError("successful static GTFS response did not contain a body")

        digest = _sha256_bytes(payload)
        versions_dir = self.data_root / "versions"
        if os.path.lexists(versions_dir):
            _require_safe_path(
                versions_dir,
                context="static GTFS versions directory",
                expected_mode=stat.S_ISDIR,
                missing_message="static GTFS versions directory is missing",
            )
        else:
            versions_dir.mkdir()
            _require_safe_path(
                versions_dir,
                context="static GTFS versions directory",
                expected_mode=stat.S_ISDIR,
                missing_message="static GTFS versions directory is missing",
            )
        version_dir = versions_dir / digest
        if active_sha256 == digest:
            return StaticGtfsLoadResult(updated=False, sha256=digest, version_dir=version_dir)
        source_evidence = _derive_archive_evidence(
            payload,
            max_zip_members=self.max_zip_members,
            max_uncompressed_bytes=self.max_uncompressed_bytes,
        )
        missing_members = REQUIRED_MEMBERS.difference(source_evidence.members)
        if missing_members:
            missing = ", ".join(sorted(missing_members))
            raise ValueError(f"missing required GTFS members: {missing}")
        _preflight_extracted_entry_count(
            source_evidence.members,
            self.max_extracted_entries,
        )
        staging_dir = Path(tempfile.mkdtemp(prefix=".static-gtfs-", dir=self.data_root))
        try:
            archive_path = staging_dir / "source.zip"
            archive_path.write_bytes(payload)
            schedule_dir = staging_dir / "schedule"
            schedule_dir.mkdir()
            with ZipFile(BytesIO(payload)) as archive:
                extracted_bytes = 0
                for member in source_evidence.members:
                    info = archive.getinfo(member)
                    destination = schedule_dir / member
                    member_bytes = 0
                    with archive.open(info) as source, destination.open("wb") as target:
                        while True:
                            aggregate_remaining = self.max_uncompressed_bytes - extracted_bytes
                            member_remaining = info.file_size - member_bytes
                            chunk = source.read(
                                min(64 * 1024, aggregate_remaining + 1, member_remaining + 1)
                            )
                            if not chunk:
                                break
                            member_bytes += len(chunk)
                            extracted_bytes += len(chunk)
                            if (
                                extracted_bytes > self.max_uncompressed_bytes
                                or member_bytes > info.file_size
                            ):
                                raise ValueError(
                                    "static GTFS archive expands beyond "
                                    f"{self.max_uncompressed_bytes} bytes"
                                )
                            target.write(chunk)
                    if member_bytes != info.file_size:
                        raise ValueError(
                            f"static GTFS archive member size is inconsistent: {member}"
                        )
            if extracted_bytes != source_evidence.uncompressed_byte_count:
                raise ValueError("static GTFS archive expanded byte count is inconsistent")

            members = source_evidence.members
            uncompressed_bytes = source_evidence.uncompressed_byte_count
            member_sha256 = source_evidence.member_sha256
            manifest = {
                "schema_version": 2,
                "source_url": self.source_url,
                "fetched_at": _iso_utc(self.clock()),
                "sha256": digest,
                "byte_count": len(payload),
                "uncompressed_byte_count": uncompressed_bytes,
                "etag": headers.get("ETag"),
                "last_modified": headers.get("Last-Modified"),
                "members": members,
                "member_sha256": member_sha256,
            }
            manifest_bytes = _serialize_json_bounded(
                manifest,
                self.max_manifest_bytes,
                context="static GTFS manifest",
            )
            (staging_dir / "manifest.json").write_bytes(manifest_bytes)
            _validate_version_dir(
                staging_dir,
                digest,
                max_manifest_bytes=self.max_manifest_bytes,
                max_response_bytes=self.max_response_bytes,
                max_uncompressed_bytes=self.max_uncompressed_bytes,
                max_zip_members=self.max_zip_members,
                max_extracted_entries=self.max_extracted_entries,
                expected_source_url=self.source_url,
            )
            if version_dir.exists():
                _, manifest_bytes = _validate_local_version(
                    self.data_root,
                    digest,
                    max_manifest_bytes=self.max_manifest_bytes,
                    max_response_bytes=self.max_response_bytes,
                    max_uncompressed_bytes=self.max_uncompressed_bytes,
                    max_zip_members=self.max_zip_members,
                    max_extracted_entries=self.max_extracted_entries,
                    expected_source_url=self.source_url,
                )
                shutil.rmtree(staging_dir)
            else:
                os.replace(staging_dir, version_dir)

            active_fd, active_name = tempfile.mkstemp(
                prefix=".active-", suffix=".json", dir=self.data_root
            )
            try:
                with os.fdopen(active_fd, "wb") as active_file:
                    active_file.write(manifest_bytes)
                    active_file.flush()
                    os.fsync(active_file.fileno())
                os.replace(active_name, self.data_root / "active.json")
            finally:
                Path(active_name).unlink(missing_ok=True)
        finally:
            shutil.rmtree(staging_dir, ignore_errors=True)

        return StaticGtfsLoadResult(updated=True, sha256=digest, version_dir=version_dir)
