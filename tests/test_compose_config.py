from pathlib import Path
from typing import Any, cast

import yaml

ROOT = Path(__file__).resolve().parents[1]
KAFKA_IMAGE = (
    "apache/kafka:4.1.2@sha256:5cc2a2fd93fa2687b44015eee04fb2c3edd9e526bd64bf8bec5ff1e268772e0e"
)
POSTGRES_IMAGE = (
    "postgres:17.12-bookworm@sha256:"
    "1eff563f6c868b9b433566e9f3cf6e5c79fbd3b95bf70ec7277d376cdbfc50d7"
)


def _compose() -> dict[str, Any]:
    raw = yaml.safe_load((ROOT / "compose.yaml").read_text(encoding="utf-8"))
    return cast(dict[str, Any], raw)


def test_compose_defines_pinned_healthy_local_services() -> None:
    compose = _compose()

    assert compose["name"] == "transitpulse"
    services = compose["services"]
    assert set(services) == {"kafka", "postgres"}
    assert services["kafka"]["image"] == KAFKA_IMAGE
    assert services["postgres"]["image"] == POSTGRES_IMAGE

    for service in services.values():
        assert service["restart"] == "unless-stopped"
        assert service["healthcheck"]["interval"] == "5s"
        assert service["healthcheck"]["timeout"] == "5s"
        assert service["healthcheck"]["retries"] == 12
        assert service["healthcheck"]["start_period"] == "20s"

    assert services["kafka"]["ports"] == ["127.0.0.1:9092:9092"]
    assert services["postgres"]["ports"] == ["127.0.0.1:5432:5432"]
    assert services["kafka"]["volumes"] == ["kafka-data:/var/lib/kafka/data"]
    assert services["postgres"]["volumes"] == ["postgres-data:/var/lib/postgresql/data"]
    assert set(compose["volumes"]) == {"kafka-data", "postgres-data"}


def test_kafka_runs_single_node_kraft_with_internal_and_host_listeners() -> None:
    kafka = _compose()["services"]["kafka"]
    environment = kafka["environment"]

    assert environment["KAFKA_NODE_ID"] == "1"
    assert environment["KAFKA_PROCESS_ROLES"] == "broker,controller"
    assert environment["KAFKA_CONTROLLER_QUORUM_VOTERS"] == "1@kafka:29093"
    assert environment["KAFKA_CONTROLLER_LISTENER_NAMES"] == "CONTROLLER"
    assert environment["KAFKA_INTER_BROKER_LISTENER_NAME"] == "INTERNAL"
    assert environment["KAFKA_LISTENERS"] == (
        "CONTROLLER://:29093,INTERNAL://:29092,EXTERNAL://:9092"
    )
    assert environment["KAFKA_ADVERTISED_LISTENERS"] == (
        "INTERNAL://kafka:29092,EXTERNAL://localhost:9092"
    )
    assert environment["KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR"] == "1"
    assert environment["KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR"] == "1"
    assert kafka["healthcheck"]["test"] == [
        "CMD-SHELL",
        "/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1",
    ]


def test_postgres_requires_env_credentials_and_checks_target_database() -> None:
    postgres = _compose()["services"]["postgres"]
    environment = postgres["environment"]

    assert environment["POSTGRES_DB"] == "${POSTGRES_DB:?set POSTGRES_DB in .env}"
    assert environment["POSTGRES_USER"] == "${POSTGRES_USER:?set POSTGRES_USER in .env}"
    assert environment["POSTGRES_PASSWORD"] == (
        "${POSTGRES_PASSWORD:?set POSTGRES_PASSWORD in .env}"
    )
    assert postgres["environment"]["PGDATA"] == "/var/lib/postgresql/data/pgdata"
    assert postgres["healthcheck"]["test"] == [
        "CMD-SHELL",
        "pg_isready -U $${POSTGRES_USER} -d $${POSTGRES_DB}",
    ]


def test_windows_startup_contract_is_documented_and_has_env_template() -> None:
    env_example = (ROOT / ".env.example").read_text(encoding="utf-8")
    guide = (ROOT / "docs" / "local-infrastructure.md").read_text(encoding="utf-8")

    assert "POSTGRES_DB=transitpulse" in env_example
    assert "POSTGRES_USER=transitpulse" in env_example
    assert "POSTGRES_PASSWORD=replace-with-a-local-password" in env_example
    assert "Copy-Item .env.example .env" in guide
    assert "docker compose --env-file .env up -d --wait" in guide
    assert "docker compose --env-file .env down" in guide
    assert "docker compose --env-file .env down --volumes" in guide
