-- =============================================================================
-- Schéma Vélib' streaming — appliqué automatiquement au PREMIER démarrage de
-- PostgreSQL (volume vide) via /docker-entrypoint-initdb.d.
-- Idempotent (IF NOT EXISTS) : peut être rejoué sur une base existante.
--
-- Toutes les dates sont en TIMESTAMPTZ (stockées en UTC, affichées dans le
-- fuseau de la session : Europe/Paris dans le conteneur).
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Référentiel des stations (topic `stations`, compacté) : une ligne par station.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS stations (
    city              TEXT             NOT NULL,
    station_id        TEXT             NOT NULL,
    station_code      TEXT,
    name              TEXT             NOT NULL,
    lat               DOUBLE PRECISION NOT NULL CHECK (lat BETWEEN -90 AND 90),
    lon               DOUBLE PRECISION NOT NULL CHECK (lon BETWEEN -180 AND 180),
    capacity          INTEGER          CHECK (capacity >= 0),
    rental_methods    TEXT[]           NOT NULL DEFAULT '{}',
    -- Horodatage du message Kafka : sert de garde contre l'écrasement par un
    -- message plus ancien (rejeu, réordonnancement entre partitions).
    source_updated_at TIMESTAMPTZ      NOT NULL,
    db_updated_at     TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (city, station_id)
);

-- -----------------------------------------------------------------------------
-- Historique des états (topic `station_status`) : une ligne par CHANGEMENT
-- d'état (le producer ne publie que les stations qui ont changé).
--
-- Clé d'idempotence = (city, station_id, observed_at) : rejouer un message
-- (at-least-once) retombe sur la même clé -> ON CONFLICT DO NOTHING.
-- Pas de clé étrangère vers `stations` : les deux topics sont indépendants,
-- un statut peut arriver avant la fiche de sa station.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS station_status_history (
    city                 TEXT        NOT NULL,
    station_id           TEXT        NOT NULL,
    observed_at          TIMESTAMPTZ NOT NULL,
    num_bikes_available  INTEGER     NOT NULL CHECK (num_bikes_available >= 0),
    num_bikes_mechanical INTEGER     CHECK (num_bikes_mechanical >= 0),
    num_bikes_ebike      INTEGER     CHECK (num_bikes_ebike >= 0),
    num_docks_available  INTEGER     NOT NULL CHECK (num_docks_available >= 0),
    is_installed         BOOLEAN,
    is_renting           BOOLEAN,
    is_returning         BOOLEAN,
    last_reported        TIMESTAMPTZ,
    ingested_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- L'index de la PK sert aussi la requête « dernier état d'une station
    -- avant l'instant T » (reconstruction des séries temporelles).
    PRIMARY KEY (city, station_id, observed_at)
);

-- Les lignes arrivent dans l'ordre chronologique : un index BRIN (quelques Ko,
-- un résumé min/max par bloc) suffit pour filtrer par période, là où un B-tree
-- ferait des centaines de Mo à terme.
CREATE INDEX IF NOT EXISTS station_status_history_observed_brin
    ON station_status_history USING brin (observed_at);

-- -----------------------------------------------------------------------------
-- État courant : une ligne par station, mise à jour par upsert. Le dashboard
-- lit cette petite table au lieu de chercher le dernier état dans l'historique.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS station_status_current (
    city                 TEXT        NOT NULL,
    station_id           TEXT        NOT NULL,
    observed_at          TIMESTAMPTZ NOT NULL,
    num_bikes_available  INTEGER     NOT NULL CHECK (num_bikes_available >= 0),
    num_bikes_mechanical INTEGER     CHECK (num_bikes_mechanical >= 0),
    num_bikes_ebike      INTEGER     CHECK (num_bikes_ebike >= 0),
    num_docks_available  INTEGER     NOT NULL CHECK (num_docks_available >= 0),
    is_installed         BOOLEAN,
    is_renting           BOOLEAN,
    is_returning         BOOLEAN,
    last_reported        TIMESTAMPTZ,
    db_updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (city, station_id)
);

-- -----------------------------------------------------------------------------
-- Alertes (consumer group `alerts`) : une ligne par TRANSITION d'état.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS station_alerts (
    alert_id            BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    city                TEXT        NOT NULL,
    station_id          TEXT        NOT NULL,
    observed_at         TIMESTAMPTZ NOT NULL,
    alert_type          TEXT        NOT NULL CHECK (alert_type IN ('empty', 'full', 'offline', 'available')),
    previous_state      TEXT        NOT NULL,
    new_state           TEXT        NOT NULL,
    num_bikes_available INTEGER     NOT NULL,
    num_docks_available INTEGER     NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Au plus une transition par station et par instantané : idempotence en cas de rejeu.
    UNIQUE (city, station_id, observed_at)
);

CREATE INDEX IF NOT EXISTS station_alerts_observed_idx ON station_alerts (observed_at DESC);

-- Dernier état connu de chaque station, vu par le consumer d'alertes. Mis à jour
-- dans la MÊME transaction que les alertes : après un crash, le consumer reprend
-- exactement où il en était, sans rater ni dupliquer de transition.
CREATE TABLE IF NOT EXISTS station_alert_state (
    city        TEXT        NOT NULL,
    station_id  TEXT        NOT NULL,
    state       TEXT        NOT NULL CHECK (state IN ('empty', 'full', 'offline', 'ok')),
    state_since TIMESTAMPTZ NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (city, station_id)
);

-- -----------------------------------------------------------------------------
-- Agrégats réseau pré-calculés : une ligne par ville et par instantané (~1/min),
-- écrite par le consumer storage dans la transaction de chaque lot.
-- Le dashboard lit cette petite table au lieu de reconstruire l'état du réseau
-- depuis l'historique à chaque rafraîchissement. Une période manquante peut être
-- reconstruite après coup avec network_history() (sql/02_views.sql).
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS network_snapshots (
    city             TEXT        NOT NULL,
    ts               TIMESTAMPTZ NOT NULL,
    stations         INTEGER     NOT NULL,
    empty_stations   INTEGER     NOT NULL,
    full_stations    INTEGER     NOT NULL,
    offline_stations INTEGER     NOT NULL,
    bikes            INTEGER     NOT NULL,
    ebikes           INTEGER,
    ebike_share      NUMERIC(4, 3),
    avg_fill_rate    NUMERIC(4, 3),
    PRIMARY KEY (city, ts)
);
