"""Contrats des messages Kafka, validés avec Pydantic.

Le producer normalise la FORME (noms de champs, types) ; le consumer vérifie les RÈGLES
(bornes, cohérence, clé). Un message qui échoue part en dead letter avec la raison.
Les entiers sont stricts : "12" (chaîne) ou true (booléen) ne passent pas pour un compteur.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Annotated

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StrictInt, field_validator, model_validator

Count = Annotated[StrictInt, Field(ge=0, le=10_000)]
City = Annotated[str, Field(pattern=r"^[a-z0-9_-]{1,32}$")]
StationId = Annotated[str, Field(min_length=1, max_length=64)]

# Bornes de plausibilité des horodatages : ni avant le GBFS, ni dans le futur.
_MIN_TS = datetime(2015, 1, 1, tzinfo=UTC)
_MAX_CLOCK_SKEW = timedelta(minutes=10)


class _Message(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)

    city: City
    station_id: StationId

    @property
    def key(self) -> str:
        return f"{self.city}:{self.station_id}"


class StationInfo(_Message):
    station_code: str | None = None
    name: Annotated[str, Field(min_length=1, max_length=200)]
    lat: Annotated[float, Field(ge=-90, le=90)]
    lon: Annotated[float, Field(ge=-180, le=180)]
    capacity: Count | None = None
    rental_methods: list[str] = Field(default_factory=list)

    @field_validator("station_code", mode="before")
    @classmethod
    def _code_as_text(cls, v):
        # Certains réseaux publient short_name en entier
        return str(v) if isinstance(v, int) and not isinstance(v, bool) else v

    @model_validator(mode="after")
    def _not_null_island(self):
        # (0, 0) = coordonnées par défaut d'un système mal renseigné, pas une vraie station
        if self.lat == 0 and self.lon == 0:
            raise ValueError("coordonnées (0, 0) invalides")
        return self


class StationStatus(_Message):
    observed_at: AwareDatetime
    num_bikes_available: Count
    num_bikes_mechanical: Count | None = None
    num_bikes_ebike: Count | None = None
    num_docks_available: Count
    is_installed: bool | None = None
    is_renting: bool | None = None
    is_returning: bool | None = None
    last_reported: AwareDatetime | None = None

    @model_validator(mode="after")
    def _coherence(self):
        now = datetime.now(UTC)
        if not (_MIN_TS <= self.observed_at <= now + _MAX_CLOCK_SKEW):
            raise ValueError(f"observed_at hors bornes: {self.observed_at.isoformat()}")
        if self.last_reported is not None and self.last_reported > now + _MAX_CLOCK_SKEW:
            raise ValueError(f"last_reported dans le futur: {self.last_reported.isoformat()}")
        if self.num_bikes_mechanical is not None and self.num_bikes_ebike is not None:
            if self.num_bikes_mechanical + self.num_bikes_ebike > self.num_bikes_available:
                raise ValueError("mécaniques + électriques > vélos disponibles")
        return self
