"""Configuration du producer, lue exclusivement depuis les variables d'environnement."""

from __future__ import annotations

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=None, extra="ignore")

    # --- Source GBFS : ajouter une ville = changer ces deux variables ---
    city: str = Field(default="paris", description="Identifiant court de la ville (préfixe des clés Kafka)")
    gbfs_url: str = Field(
        default="https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/gbfs.json",
        description="URL du fichier de découverte gbfs.json",
    )
    gbfs_language: str = Field(default="fr", description="Langue préférée si le flux en propose plusieurs")

    # --- Cadence ---
    poll_interval_seconds: float = Field(default=60, gt=0)
    info_refresh_seconds: float = Field(default=86_400, gt=0)

    # --- HTTP ---
    http_timeout_seconds: float = Field(default=15, gt=0)
    http_max_retries: int = Field(default=5, ge=0)
    http_backoff_base_seconds: float = Field(default=1, gt=0)
    http_backoff_max_seconds: float = Field(default=30, gt=0)

    # --- Kafka ---
    kafka_bootstrap_servers: str = "localhost:9092"
    topic_stations: str = "stations"
    topic_status: str = "station_status"
    kafka_client_id: str = "velib-producer"

    log_level: str = "INFO"

    @field_validator("city")
    @classmethod
    def _city_slug(cls, v: str) -> str:
        v = v.strip().lower()
        if not v or ":" in v:
            raise ValueError("CITY doit être non vide et sans ':' (séparateur de clé Kafka)")
        return v
