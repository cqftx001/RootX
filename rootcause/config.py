"""Connection settings of the read-only identities, taken from ``ROOTCAUSE_*`` environment variables."""

from pathlib import Path

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class ServiceSettings(BaseSettings):
    """Of ``python -m rootcause serve``, which only takes in incidents: it needs no access to StreamHub."""

    model_config = SettingsConfigDict(env_prefix="ROOTCAUSE_")

    database_url: SecretStr  # of the agent's own PostgreSQL
    principals: Path  # who may call, see rootcause/api.py
    prometheus_url: str | None = None  # None: complaints only, no alerts
    alert_seconds: float = Field(default=15, ge=1, le=300)


class ReadOnlySettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="ROOTCAUSE_")

    mysql_host: str
    mysql_port: int
    mysql_user: str
    mysql_password: SecretStr
    redis_host: str
    redis_port: int
    redis_user: str
    redis_password: SecretStr
    kafka_bootstrap: str
    prometheus_url: str
    loki_url: str | None = None  # None: this installation keeps no logs
    # Written by ``python -m rootcause watch``. Without it nothing is known about SQL of an earlier time.
    statement_history: Path | None = None
    timeout_seconds: int = Field(default=5, ge=1, le=30)  # per request to a data source
