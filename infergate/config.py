"""Settings, read once from the environment."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Tier:
    rate: float  # sustained requests per second
    burst: int  # bucket size
    priority: int  # lower number is served first when the gateway is saturated


TIERS: dict[str, Tier] = {
    "free": Tier(rate=5, burst=10, priority=2),
    "pro": Tier(rate=50, burst=100, priority=1),
    "internal": Tier(rate=1000, burst=2000, priority=0),
}

DEFAULT_ROUTES = {
    "text-gen": {"stable": "localhost:50051", "canary": "localhost:50052"},
    "classify": {"stable": "localhost:50051", "canary": "localhost:50052"},
}


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Settings:
    redis_url: str = field(default_factory=lambda: _env("REDIS_URL", "redis://localhost:16379/0"))
    postgres_dsn: str = field(
        default_factory=lambda: _env(
            "POSTGRES_DSN", "postgresql://infergate:infergate@localhost:15432/infergate"
        )
    )
    kafka_bootstrap: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", ""))
    # Azure Event Hubs' Kafka endpoint: KAFKA_SECURITY_PROTOCOL=SASL_SSL, username "$ConnectionString",
    # password = the namespace connection string. Empty means plaintext (local Kafka).
    kafka_security_protocol: str = field(default_factory=lambda: _env("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"))
    kafka_sasl_username: str = field(default_factory=lambda: _env("KAFKA_SASL_USERNAME", ""))
    kafka_sasl_password: str = field(default_factory=lambda: _env("KAFKA_SASL_PASSWORD", ""))
    usage_topic: str = field(default_factory=lambda: _env("USAGE_TOPIC", "usage.events"))
    clickhouse_url: str = field(default_factory=lambda: _env("CLICKHOUSE_URL", ""))
    key_pepper: str = field(default_factory=lambda: _env("KEY_PEPPER", "dev-pepper-change-me"))
    routes: dict = field(default_factory=lambda: json.loads(_env("MODEL_ROUTES", json.dumps(DEFAULT_ROUTES))))
    redis_max_connections: int = field(default_factory=lambda: int(_env("REDIS_MAX_CONNECTIONS", "256")))
    drain_seconds: float = field(default_factory=lambda: float(_env("DRAIN_SECONDS", "8")))
    max_inflight: int = field(default_factory=lambda: int(_env("MAX_INFLIGHT", "256")))
    queue_timeout_s: float = field(default_factory=lambda: float(_env("QUEUE_TIMEOUT_S", "2.0")))
    upstream_timeout_s: float = field(default_factory=lambda: float(_env("UPSTREAM_TIMEOUT_S", "15")))
    key_cache_ttl_s: int = field(default_factory=lambda: int(_env("KEY_CACHE_TTL_S", "60")))
    flag_cache_ttl_s: float = field(default_factory=lambda: float(_env("FLAG_CACHE_TTL_S", "2")))
    max_input_chars: int = field(default_factory=lambda: int(_env("MAX_INPUT_CHARS", "8000")))
    otel_endpoint: str = field(default_factory=lambda: _env("OTEL_EXPORTER_OTLP_ENDPOINT", ""))


def kafka_client_kwargs(settings: Settings) -> dict:
    """Connection options shared by the usage producer and the sink consumer."""
    if settings.kafka_security_protocol == "PLAINTEXT":
        return {}
    from aiokafka.helpers import create_ssl_context

    return {
        "security_protocol": settings.kafka_security_protocol,
        "sasl_mechanism": "PLAIN",
        "sasl_plain_username": settings.kafka_sasl_username,
        "sasl_plain_password": settings.kafka_sasl_password,
        "ssl_context": create_ssl_context(),
    }
