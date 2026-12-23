"""Configuration des consumers, lue exclusivement depuis les variables d'environnement."""

from __future__ import annotations

from typing import Literal

from psycopg.conninfo import make_conninfo
from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=None, extra="ignore")

    # Rôle du process : même image, deux consumer groups indépendants.
    consumer_role: Literal["storage", "alerts"] = "storage"
    consumer_group_id: str | None = Field(default=None, description="Par défaut : velib-<role>")

    # --- Kafka ---
    kafka_bootstrap_servers: str = "localhost:9092"
    topic_stations: str = "stations"
    topic_status: str = "station_status"
    topic_dead_letter: str = "dead_letter"
    consumer_batch_size: int = Field(default=500, gt=0, le=10_000)
    consumer_poll_timeout_seconds: float = Field(default=1.0, gt=0)

    # --- PostgreSQL (le mot de passe n'a pas de valeur par défaut : il vient de .env) ---
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_user: str = "velib"
    postgres_password: SecretStr
    postgres_db: str = "velib"

    # Attente max entre deux tentatives quand PostgreSQL est indisponible
    retry_backoff_max_seconds: float = Field(default=30, gt=0)

    log_level: str = "INFO"

    @property
    def group_id(self) -> str:
        return self.consumer_group_id or f"velib-{self.consumer_role}"

    def conninfo(self) -> str:
        return make_conninfo(
            host=self.postgres_host,
            port=self.postgres_port,
            user=self.postgres_user,
            password=self.postgres_password.get_secret_value(),
            dbname=self.postgres_db,
            application_name=f"velib-consumer-{self.consumer_role}",
            connect_timeout=5,
        )
