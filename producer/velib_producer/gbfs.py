"""Parsing GBFS générique (v1.x, v2.x, v3.x) — fonctions pures, sans I/O.

Rôle du producer : *normaliser la forme* des données (noms de champs, types) pour que tous
les systèmes GBFS produisent le même message. Les *règles métier* (bornes, cohérence) sont
appliquées par le consumer, qui envoie les messages non conformes en dead letter queue.

Écarts au standard gérés (observés sur Vélib' Métropole) :
- horodatage du flux dans `lastUpdatedOther` au lieu de `last_updated` ;
- `station_id` numérique au lieu d'une chaîne ;
- `num_bikes_available_types` en liste de dicts `[{"mechanical": 4}, {"ebike": 7}]`.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

SCHEMA_VERSION = "1"

# Alias de types de vélos rencontrés selon les opérateurs
_MECHANICAL_KEYS = {"mechanical", "classic", "bike"}
_EBIKE_KEYS = {"ebike", "electric", "e-bike", "electrical"}


class GbfsError(ValueError):
    """Réponse GBFS inexploitable (structure inattendue)."""


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _to_epoch(value: Any) -> int | None:
    """GBFS ≤ 2.x : timestamp POSIX (int). GBFS 3.x : chaîne RFC 3339."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int | float):
        return int(value)
    if isinstance(value, str):
        v = value.strip()
        if v.isdigit():
            return int(v)
        try:
            return int(datetime.fromisoformat(v.replace("Z", "+00:00")).timestamp())
        except ValueError:
            return None
    return None


def _to_bool(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    if isinstance(value, int | float) and value in (0, 1):
        return bool(value)
    if isinstance(value, str) and value.strip().lower() in {"0", "1", "true", "false"}:
        return value.strip().lower() in {"1", "true"}
    return None  # valeur inconnue → null : le consumer la rejettera (→ DLQ)


def _localized(value: Any, language: str) -> Any:
    """GBFS 3.x : les textes sont des listes [{"text": ..., "language": ...}]."""
    if isinstance(value, list) and value and all(isinstance(x, dict) and "text" in x for x in value):
        for item in value:
            if item.get("language", "").lower().startswith(language.lower()):
                return item["text"]
        return value[0]["text"]
    return value


def _stations(doc: Any) -> list[Any]:
    if not isinstance(doc, dict) or not isinstance(doc.get("data"), dict):
        raise GbfsError("champ 'data' absent ou invalide")
    stations = doc["data"].get("stations")
    if not isinstance(stations, list):
        raise GbfsError("champ 'data.stations' absent ou invalide")
    return stations


def feed_timestamp(doc: Any) -> int | None:
    """Horodatage du flux : `last_updated` (standard) ou `lastUpdatedOther` (Vélib')."""
    if not isinstance(doc, dict):
        return None
    for key in ("last_updated", "lastUpdatedOther"):
        ts = _to_epoch(doc.get(key))
        if ts is not None:
            return ts
    return None


# ---------------------------------------------------------------------------
# Découverte
# ---------------------------------------------------------------------------
def parse_discovery(doc: Any, language: str = "en") -> dict[str, str]:
    """Retourne {nom_du_flux: url} depuis gbfs.json.

    v1/v2 : data.<langue>.feeds[] ; v3 : data.feeds[].
    """
    if not isinstance(doc, dict) or not isinstance(doc.get("data"), dict):
        raise GbfsError("gbfs.json : champ 'data' absent ou invalide")
    data = doc["data"]

    if isinstance(data.get("feeds"), list):  # GBFS 3.x
        feeds = data["feeds"]
    else:  # GBFS 1.x / 2.x : un bloc par langue
        langs = [k for k, v in data.items() if isinstance(v, dict) and isinstance(v.get("feeds"), list)]
        if not langs:
            raise GbfsError("gbfs.json : aucune liste de flux trouvée")
        chosen = next((lang for lang in langs if lang.lower().startswith(language.lower())), langs[0])
        feeds = data[chosen]["feeds"]

    result = {
        f["name"]: f["url"]
        for f in feeds
        if isinstance(f, dict) and isinstance(f.get("name"), str) and isinstance(f.get("url"), str)
    }
    missing = {"station_information", "station_status"} - result.keys()
    if missing:
        raise GbfsError(f"gbfs.json : flux requis absents : {sorted(missing)}")
    return result


# ---------------------------------------------------------------------------
# Types de vélos
# ---------------------------------------------------------------------------
def _category(type_id: str, type_map: dict[str, str] | None) -> str | None:
    if type_map and type_id in type_map:
        return type_map[type_id]
    k = type_id.strip().lower()
    if k in _MECHANICAL_KEYS:
        return "mechanical"
    if k in _EBIKE_KEYS:
        return "ebike"
    return None


def parse_vehicle_types(doc: Any) -> dict[str, str]:
    """vehicle_types.json (GBFS ≥ 2.1) → {vehicle_type_id: "mechanical" | "ebike"}.

    Seuls les vélos sont retenus ; `propulsion_type` décide : human → mécanique,
    electric_assist / electric → électrique.
    """
    if not isinstance(doc, dict) or not isinstance(doc.get("data"), dict):
        raise GbfsError("vehicle_types : champ 'data' absent ou invalide")
    out: dict[str, str] = {}
    for vt in doc["data"].get("vehicle_types") or []:
        if not isinstance(vt, dict) or not vt.get("vehicle_type_id"):
            continue
        if vt.get("form_factor") not in (None, "bicycle", "cargo_bicycle"):
            continue
        propulsion = str(vt.get("propulsion_type", "")).lower()
        if propulsion == "human":
            out[str(vt["vehicle_type_id"])] = "mechanical"
        elif propulsion.startswith("electric"):
            out[str(vt["vehicle_type_id"])] = "ebike"
    return out


def split_bike_types(raw: Any, type_map: dict[str, str] | None = None) -> tuple[int | None, int | None]:
    """Retourne (mécaniques, électriques). Trois formats rencontrés :

    - standard GBFS 1.x/2.x (rare) : {"mechanical": 4, "ebike": 7}
    - Vélib' : [{"mechanical": 4}, {"ebike": 7}]
    - GBFS ≥ 2.1 `vehicle_types_available` : [{"vehicle_type_id": "electrical", "count": 5}],
      l'id étant résolu via vehicle_types.json (type_map) ou, à défaut, par son nom.
    Retourne (None, None) si l'information n'est pas disponible.
    """
    if isinstance(raw, list) and raw and all(isinstance(x, dict) and "vehicle_type_id" in x for x in raw):
        counts = {"mechanical": None, "ebike": None}
        for item in raw:
            cat, n = _category(str(item["vehicle_type_id"]), type_map), item.get("count")
            if cat and isinstance(n, int) and not isinstance(n, bool):
                counts[cat] = (counts[cat] or 0) + n
        return counts["mechanical"], counts["ebike"]

    if isinstance(raw, list):
        merged: dict[str, Any] = {}
        for item in raw:
            if isinstance(item, dict):
                merged.update(item)
        raw = merged
    if not isinstance(raw, dict) or not raw:
        return None, None

    mechanical = ebike = None
    for key, value in raw.items():
        if not isinstance(value, int) or isinstance(value, bool):
            continue
        cat = _category(key, type_map)
        if cat == "mechanical":
            mechanical = (mechanical or 0) + value
        elif cat == "ebike":
            ebike = (ebike or 0) + value
    return mechanical, ebike


# ---------------------------------------------------------------------------
# Flux station_information / station_status
# ---------------------------------------------------------------------------
def parse_station_information(doc: Any, city: str, language: str = "en") -> tuple[list[dict], int]:
    """Normalise station_information. Retourne (stations, nb_ignorées_sans_id)."""
    out, skipped = [], 0
    for s in _stations(doc):
        if not isinstance(s, dict) or s.get("station_id") in (None, ""):
            skipped += 1
            continue
        out.append(
            {
                "city": city,
                "station_id": str(s["station_id"]),
                "station_code": s.get("stationCode") or s.get("short_name"),
                "name": _localized(s.get("name"), language),
                "lat": s.get("lat"),
                "lon": s.get("lon"),
                "capacity": s.get("capacity"),
                "rental_methods": s.get("rental_methods") or [],
            }
        )
    return out, skipped


def parse_station_status(
    doc: Any, city: str, type_map: dict[str, str] | None = None, now: int | None = None
) -> tuple[list[dict], int]:
    """Normalise station_status. Retourne (statuts, nb_ignorées_sans_id).

    `observed_at` est l'heure de l'événement : l'horodatage de l'instantané (`last_updated`),
    à défaut `last_reported`, à défaut l'heure de collecte `now`. Il est figé dans le message,
    donc rejouer le message redonne la même valeur : c'est la base de l'idempotence en aval.
    On n'utilise pas `last_reported` seul, car chez Vélib' il ne change pas à chaque
    changement d'état (deux états différents pourraient partager la même valeur).
    """
    feed_ts = feed_timestamp(doc)
    out, skipped = [], 0
    for s in _stations(doc):
        if not isinstance(s, dict) or s.get("station_id") in (None, ""):
            skipped += 1
            continue
        mechanical, ebike = split_bike_types(
            s.get("num_bikes_available_types") or s.get("vehicle_types_available"), type_map
        )
        # GBFS 3.x : num_bikes_available devient num_vehicles_available et last_reported
        # une date RFC 3339 (convertie par _to_epoch).
        last_reported = _to_epoch(s.get("last_reported"))
        observed_at = feed_ts or last_reported or now
        out.append(
            {
                "city": city,
                "station_id": str(s["station_id"]),
                "observed_at": observed_at,
                "num_bikes_available": s.get("num_bikes_available", s.get("num_vehicles_available")),
                "num_bikes_mechanical": mechanical,
                "num_bikes_ebike": ebike,
                "num_docks_available": s.get("num_docks_available"),
                "is_installed": _to_bool(s.get("is_installed")),
                "is_renting": _to_bool(s.get("is_renting")),
                "is_returning": _to_bool(s.get("is_returning")),
                "last_reported": last_reported,
                "feed_last_updated": feed_ts,
            }
        )
    return out, skipped


def message_key(city: str, station_id: str) -> str:
    """Clé Kafka : garantit l'ordre par station et la compaction du référentiel."""
    return f"{city}:{station_id}"
