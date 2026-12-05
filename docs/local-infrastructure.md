# Local infrastructure on Windows

TransitPulse uses a Compose-compatible Linux container runtime for a single-node development stack:

- Apache Kafka 4.1.2 in combined broker/controller KRaft mode.
- PostgreSQL 17.12 on Debian Bookworm.

The images in `compose.yaml` are pinned by version and multi-platform digest. Kafka and PostgreSQL persist to named volumes. Host ports `9092` and `5432` bind only to `127.0.0.1`; this stack is not a production deployment.

## Prerequisites

Use Docker Desktop configured for Linux containers with Docker Compose v2. Docker Desktop has separate licensing terms. Podman Desktop is an alternative when its Docker-compatible Compose provider is configured, but the commands below are verified with Docker Compose.

From PowerShell in the repository root, create the ignored local environment file and replace the placeholder password before starting services:

```powershell
Copy-Item .env.example .env
notepad .env
docker compose version
docker compose --env-file .env config --quiet
```

Do not commit `.env`; it is ignored by Git.

## Start and verify

Start both services and wait for their health checks:

```powershell
docker compose --env-file .env up -d --wait
docker compose --env-file .env ps
```

Verify each service directly:

```powershell
docker compose --env-file .env exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker compose --env-file .env exec postgres pg_isready -U transitpulse -d transitpulse
```

Host applications connect to Kafka at `localhost:9092` and PostgreSQL at `localhost:5432`. Future containers on the Compose network will use `kafka:29092` and `postgres:5432`.

## Stop or reset

Stop containers while retaining local Kafka and PostgreSQL data:

```powershell
docker compose --env-file .env down
```

Reset the local stack and permanently remove both named data volumes only when the stored development data is disposable:

```powershell
docker compose --env-file .env down --volumes
```

If `up --wait` fails, inspect health and container logs with `docker compose --env-file .env ps` and `docker compose --env-file .env logs kafka postgres`.