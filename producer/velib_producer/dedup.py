"""Détection des changements : transforme des instantanés périodiques en flux d'événements.

Constat sur les données réelles (Vélib') : `last_reported` n'est PAS l'heure du dernier
changement d'une station. Il est rafraîchi par vagues ; entre deux appels, des centaines de
stations changent de nombre de vélos sans que `last_reported` bouge. Dédupliquer sur ce seul
champ ferait perdre ces changements. On compare donc une EMPREINTE de l'état complet.

Règles :
- une station est publiée si son état (vélos, bornettes, drapeaux, last_reported) diffère du
  dernier état LIVRÉ ;
- si `last_reported` recule, le message est ignoré (donnée plus ancienne que celle connue) ;
- un instantané dont l'horodatage de flux est antérieur au précédent est ignoré en entier
  (réponse périmée servie par un cache) — voir `is_stale_snapshot` ;
- l'état n'est mis à jour qu'à la confirmation de livraison par Kafka (`mark_delivered`) :
  si une publication échoue, la station reste « changée » et sera republiée au cycle suivant.
"""

from __future__ import annotations

import hashlib
import json

# Métadonnées propres à l'instantané, exclues de l'empreinte de l'état
_SNAPSHOT_FIELDS = {"feed_last_updated", "observed_at"}


def fingerprint(record: dict) -> str:
    state = {k: v for k, v in record.items() if k not in _SNAPSHOT_FIELDS}
    return hashlib.sha1(json.dumps(state, sort_keys=True, default=str).encode()).hexdigest()


def _int_or_none(value) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


class ChangeDetector:
    def __init__(self) -> None:
        self._delivered: dict[str, tuple[int | None, str]] = {}
        self._last_feed_ts: int | None = None

    def __len__(self) -> int:
        return len(self._delivered)

    def is_stale_snapshot(self, feed_ts: int | None) -> bool:
        """Vrai si l'instantané est plus ancien que le dernier traité. Sinon, le mémorise."""
        if feed_ts is None:
            return False
        if self._last_feed_ts is not None and feed_ts < self._last_feed_ts:
            return True
        self._last_feed_ts = feed_ts
        return False

    def changed(self, records: list[dict], key_fn) -> list[tuple[str, dict]]:
        """Retourne les (clé, record) à publier : stations nouvelles ou dont l'état a changé."""
        out = []
        for record in records:
            key = key_fn(record)
            previous = self._delivered.get(key)
            if previous is None:
                out.append((key, record))
                continue
            prev_lr, prev_fp = previous
            new_lr = _int_or_none(record.get("last_reported"))
            if prev_lr is not None and new_lr is not None and new_lr < prev_lr:
                continue  # donnée plus ancienne que celle déjà livrée
            if fingerprint(record) != prev_fp:
                out.append((key, record))
        return out

    def mark_delivered(self, key: str, record: dict) -> None:
        """À appeler depuis le callback de livraison Kafka (succès uniquement)."""
        self._delivered[key] = (_int_or_none(record.get("last_reported")), fingerprint(record))
