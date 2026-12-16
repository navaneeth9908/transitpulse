# Supplemented static GTFS loader

TransitPulse retrieves the official MTA supplemented static schedule from:

`https://rrgtfsfeeds.s3.amazonaws.com/gtfs_supplemented.zip`

The archive is updated by MTA approximately hourly and is governed by the MTA data feed terms linked in [`DATA_SOURCES.md`](../DATA_SOURCES.md).

## Run a refresh

```python
from pathlib import Path

from transitpulse.static_gtfs import StaticGtfsLoader

result = StaticGtfsLoader(Path("data/raw/static-gtfs")).refresh()
print(result.updated, result.sha256, result.version_dir)
```

The default per-operation request timeout is 10 seconds, with a 60-second request budget checked between connection, response-read, retry, and backoff operations and two bounded retries. The opener runs synchronously and receives the smaller of the operation timeout and remaining request budget; no background opener thread is abandoned. Platform DNS resolution and some connection implementations may ignore or outlast that timeout, so `request_deadline` is not a hard upper bound on `refresh()` wall-clock time. Once a response is available, each socket read uses the smaller of the read timeout and remaining budget. Responses are limited to 64 MiB, manifests to 1 MiB, archives to 10,000 root files, extracted schedules to 100,000 root files, and expansion to 512 MiB. Refresh-lock acquisition is bounded to 30 seconds. These limits can be lowered for constrained environments but cannot be configured without finite upper bounds.

## Safety and provenance contract

Before activation, the loader:

1. validates the direct data-root entry, then opens the direct `.refresh.lock` entry without following a final symlink/reparse point, verifies the descriptor and pathname identify the same regular file, and acquires the process lock without attempting acquisition after its monotonic deadline;
2. reads direct active and immutable manifest entries through verified regular-file descriptors with hard byte caps, binds both to the exact configured source URL, and rejects over-limit archive, expansion, or member declarations before hashing or schedule enumeration;
3. opens direct `source.zip` and extracted-file entries without following final links/reparse points, hashes only finite exact byte ranges, and rejects identity or size changes detected before, during, or after descriptor reads;
4. treats the SHA-bound `source.zip` as schedule authority: under the archive member and expansion caps, it streams every member to derive the inventory, expanded byte count, and per-member SHA-256, then requires both the manifest and extracted schedule to match that evidence;
5. sends `If-None-Match` and `If-Modified-Since` only when the active version and source URL are valid;
6. applies one monotonic request budget at operation boundaries across connection attempts, response-body reads, retries, and backoff, closing every obtained response and retrying only transient failures; it does not preempt a platform resolver or opener that has not returned;
7. preflights the raw ZIP central directory before allocation, permits only stored or deflated members, and rejects non-success HTTP payloads, every directory or nested member, unsafe or duplicate Windows-normalized root names, reserved device names (including superscript `COM¹`–`COM³` and `LPT¹`–`LPT³` aliases), excessive member counts or expansion, and archives missing the required root GTFS files;
8. streams each accepted root file directly into a same-volume staging schedule with exact per-member and aggregate limits; archive input never selects or creates an ancestor directory;
9. writes a deterministic schema-v2 manifest containing the source URL, retrieval time, HTTP validators, archive and expanded sizes, source hash, source-derived member inventory, and per-file hashes;
10. fully validates staged bytes and inventory against `source.zip` before atomically moving the content version into `versions/<sha256>/` and atomically replacing `active.json`.

### Local filesystem trust boundary

The downloaded archive and all of its names and bytes are untrusted. In contrast, the configured `data_root`, every filesystem ancestor leading to it, and the loader-created tree beneath it are trusted local state: they must not be writable or renameable by an untrusted local user while a refresh or validation is running. The loader checks the direct data, lock, version, schedule, manifest, archive, and extracted-file entries it uses and the refresh lock serializes cooperating loader processes. It does not use descriptor-relative traversal for every ancestor component and therefore does not claim to resist a malicious local actor concurrently swapping trusted ancestors. Do not place `data_root` in a shared or attacker-writable directory. This boundary is separate from archive safety: because accepted archives contain only root-level files, archive-controlled input cannot create or redirect an extraction ancestor.

A `304 Not Modified` response and a `200` response with the current content hash both leave the existing version unchanged.

## Local layout

```text
data/raw/static-gtfs/
├── .refresh.lock
├── active.json
└── versions/
    └── <sha256>/
        ├── manifest.json
        ├── source.zip
        └── schedule/
            ├── agency.txt
            ├── calendar.txt
            ├── routes.txt
            ├── stops.txt
            ├── stop_times.txt
            └── trips.txt
```

The entire `data/raw/` tree is ignored by Git. Tests create synthetic GTFS ZIP archives under pytest temporary directories, so CI never downloads or publishes MTA source data.
