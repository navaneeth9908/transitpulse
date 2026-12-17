# Data sources and terms

TransitPulse code is Apache-2.0 licensed. Source data is governed by its publisher's terms and is not relicensed as project code.

## MTA A/C/E GTFS-Realtime

- Developer resources: https://www.mta.info/developers
- Feed catalog: https://api.mta.info/
- Feed identifier: `nyct/gtfs-ace`
- Feed URL: https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs-ace
- Format: GTFS-Realtime Protocol Buffers with MTA extensions
- Authentication: none observed for subway feeds; no public quota is stated
- Intended polling interval: 30 seconds, with bounded retries and exponential backoff

## MTA supplemented static GTFS

- URL: https://rrgtfsfeeds.s3.amazonaws.com/gtfs_supplemented.zip
- MTA states that it is updated hourly and covers most, but not all, service changes for the next seven days.
- Downloads use conditional requests, bounded retries and size limits, and SHA-256 content versions. Archives are restricted to root-level files and must pass safe-name, duplicate-member, expansion-size, and required-file validation before atomic activation.
- The required root members are `agency.txt`, `calendar.txt`, `routes.txt`, `stops.txt`, `trips.txt`, and `stop_times.txt`. Downloaded archives and activated schedules remain under ignored `data/` paths.

## MTA subway service alerts

- Feed identifier: `camsys/subway-alerts`
- Format: GTFS-Realtime Protocol Buffers with MTA extensions
- Planned for Day 10.

## Access agreement

Terms: https://www.mta.info/developers/terms-and-conditions

The implementation must:

- fetch and store source data on project-controlled storage rather than proxying MTA endpoints to users;
- preserve raw payload bytes and retrieval metadata;
- identify normalized tables and metrics as project-derived output;
- avoid implying MTA endorsement, licensing, accuracy, completeness, or timeliness;
- display a not-real-time warning when served real-time data is more than one minute old;
- avoid MTA logos, maps, and symbols;
- tolerate feed and terms changes;
- keep captured payloads and derived databases out of Git.

The agreement's restriction on modifying or deleting source data is handled conservatively by retaining immutable raw snapshots and treating every transformation as a lineage-linked project-derived view.
