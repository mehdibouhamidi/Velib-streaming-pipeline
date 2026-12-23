-- =============================================================================
-- Fonctions et vues d'agrégation pour le dashboard Grafana.
-- CREATE OR REPLACE : rejouable sans effet de bord.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Règle métier unique de classification d'une station (même règle que
-- consumer/velib_consumer/alerts.py, testée par pytest).
--   offline : hors service (non installée, ni location ni retour, ou capacité nulle)
--   empty   : aucun vélo disponible
--   full    : aucune bornette libre
--   ok      : sinon
-- -----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION station_state(
    p_bikes INTEGER, p_docks INTEGER, p_installed BOOLEAN, p_renting BOOLEAN, p_returning BOOLEAN
) RETURNS TEXT
LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE
        WHEN p_installed IS FALSE
          OR (p_renting IS FALSE AND p_returning IS FALSE)
          OR p_bikes + p_docks = 0 THEN 'offline'
        WHEN p_bikes = 0 THEN 'empty'
        WHEN p_docks = 0 THEN 'full'
        ELSE 'ok'
    END
$$;

-- -----------------------------------------------------------------------------
-- État courant enrichi du référentiel : une ligne par station.
--
-- Taux de remplissage = vélos / (vélos + bornettes libres), et NON vélos / capacité :
-- chez Vélib', ~800 stations ont des bornettes hors service, si bien que
-- vélos + bornettes libres ≠ capacité. NULLIF évite la division par zéro.
--
-- Station fantôme : dernier signal de la station il y a plus d'un jour. Ses
-- compteurs sont figés et fausseraient les KPI : on la signale, on l'exclut des agrégats.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW v_station_live AS
SELECT
    s.city,
    s.station_id,
    s.station_code,
    s.name,
    s.lat,
    s.lon,
    s.capacity,
    c.num_bikes_available,
    c.num_bikes_mechanical,
    c.num_bikes_ebike,
    c.num_docks_available,
    c.is_installed,
    c.is_renting,
    c.is_returning,
    c.observed_at,
    c.last_reported,
    round(c.num_bikes_available::NUMERIC
          / NULLIF(c.num_bikes_available + c.num_docks_available, 0), 3) AS fill_rate,
    station_state(c.num_bikes_available, c.num_docks_available,
                  c.is_installed, c.is_renting, c.is_returning)          AS state,
    COALESCE(c.last_reported < now() - INTERVAL '1 day', FALSE)          AS is_ghost
FROM station_status_current c
JOIN stations s USING (city, station_id);

-- -----------------------------------------------------------------------------
-- KPI instantanés par ville (stations fantômes exclues).
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW v_network_now AS
SELECT
    city,
    count(*)                                        AS stations,
    count(*) FILTER (WHERE state = 'empty')         AS empty_stations,
    count(*) FILTER (WHERE state = 'full')          AS full_stations,
    count(*) FILTER (WHERE state = 'offline')       AS offline_stations,
    sum(num_bikes_available)                        AS bikes,
    sum(num_bikes_ebike)                            AS ebikes,
    round(sum(num_bikes_ebike)::NUMERIC
          / NULLIF(sum(num_bikes_available) FILTER (WHERE num_bikes_ebike IS NOT NULL), 0), 3)
                                                    AS ebike_share,
    round(avg(fill_rate) FILTER (WHERE state <> 'offline'), 3)
                                                    AS avg_fill_rate,
    max(observed_at)                                AS last_observed_at
FROM v_station_live
WHERE NOT is_ghost
GROUP BY city;

-- -----------------------------------------------------------------------------
-- Série temporelle du réseau entre p_from et p_to, un point tous les p_step.
--
-- L'historique ne contient que les CHANGEMENTS : pour connaître l'état du réseau
-- à l'instant T, on prend pour chaque station sa dernière ligne avant T
-- (« as-of join »), servie par l'index de la clé primaire (city, station_id, observed_at).
-- Appelée par Grafana avec la période affichée :
--   SELECT * FROM network_history($__timeFrom()::timestamptz, $__timeTo()::timestamptz, '15 minutes')
-- -----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION network_history(
    p_from TIMESTAMPTZ, p_to TIMESTAMPTZ, p_step INTERVAL DEFAULT INTERVAL '1 hour'
) RETURNS TABLE (
    ts               TIMESTAMPTZ,
    city             TEXT,
    stations         BIGINT,
    empty_stations   BIGINT,
    full_stations    BIGINT,
    offline_stations BIGINT,
    bikes            BIGINT,
    ebikes           BIGINT,
    avg_fill_rate    NUMERIC
)
LANGUAGE sql STABLE
-- Le planificateur surestime cette requête (milliers de petites lectures d'index) et déclenche
-- la compilation JIT, qui coûte ~1 s pour rien : on la désactive pour cette fonction.
SET jit = off
AS $$
    -- MATERIALIZED : la série est calculée une fois, au lieu d'être réévaluée pour chaque station
    WITH t AS MATERIALIZED (
        SELECT generate_series(p_from, p_to, p_step) AS ts
    )
    SELECT
        t.ts,
        s.city,
        count(*),
        count(*) FILTER (WHERE x.state = 'empty'),
        count(*) FILTER (WHERE x.state = 'full'),
        count(*) FILTER (WHERE x.state = 'offline'),
        sum(x.num_bikes_available),
        sum(x.num_bikes_ebike),
        round(avg(x.num_bikes_available::NUMERIC
                  / NULLIF(x.num_bikes_available + x.num_docks_available, 0))
              FILTER (WHERE x.state <> 'offline'), 3)
    FROM t
    CROSS JOIN stations s
    CROSS JOIN LATERAL (
        SELECT h.*,
               station_state(h.num_bikes_available, h.num_docks_available,
                             h.is_installed, h.is_renting, h.is_returning) AS state
        FROM station_status_history h
        WHERE h.city = s.city
          AND h.station_id = s.station_id
          AND h.observed_at <= t.ts
        ORDER BY h.observed_at DESC
        LIMIT 1
    ) x
    WHERE x.last_reported IS NULL OR x.last_reported > t.ts - INTERVAL '1 day'
    GROUP BY t.ts, s.city
    ORDER BY t.ts, s.city
$$;

-- -----------------------------------------------------------------------------
-- Enregistre les KPI courants dans network_snapshots (appelée par le consumer
-- storage dans la transaction de chaque lot de statuts).
-- ts = horodatage du dernier instantané reçu : rejouer des messages déjà en base
-- ne fait pas avancer l'état courant, donc retombe sur la même clé (DO NOTHING).
-- -----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION record_network_snapshot() RETURNS INTEGER
LANGUAGE sql AS $$
    WITH ins AS (
        INSERT INTO network_snapshots (city, ts, stations, empty_stations, full_stations, offline_stations,
                                       bikes, ebikes, ebike_share, avg_fill_rate)
        SELECT city, last_observed_at, stations, empty_stations, full_stations, offline_stations,
               bikes, ebikes, ebike_share, avg_fill_rate
        FROM v_network_now n
        -- Pas d'agrégat tant que l'état courant est partiel (démarrage à vide, premier
        -- lot) : il sous-estimerait tous les compteurs.
        WHERE (SELECT count(*) FROM station_status_current c WHERE c.city = n.city)
           >= 0.95 * (SELECT count(*) FROM stations s WHERE s.city = n.city)
        ON CONFLICT (city, ts) DO NOTHING
        RETURNING 1
    )
    SELECT count(*)::INTEGER FROM ins
$$;

-- -----------------------------------------------------------------------------
-- Agrégation horaire des dernières 24 h (moyennes et pics par heure).
-- -----------------------------------------------------------------------------
-- DROP : la vue a changé de colonnes (CREATE OR REPLACE ne peut pas en retirer)
DROP VIEW IF EXISTS v_network_hourly;
CREATE VIEW v_network_hourly AS
SELECT
    date_trunc('hour', ts)            AS hour,
    city,
    round(avg(empty_stations), 1)     AS avg_empty_stations,
    max(empty_stations)               AS max_empty_stations,
    round(avg(full_stations), 1)      AS avg_full_stations,
    max(full_stations)                AS max_full_stations,
    round(avg(bikes))                 AS avg_bikes,
    round(avg(ebike_share), 3)        AS avg_ebike_share,
    round(avg(avg_fill_rate), 3)      AS avg_fill_rate,
    count(*)                          AS snapshots
FROM network_snapshots
WHERE ts > now() - INTERVAL '24 hours'
GROUP BY 1, 2;

-- -----------------------------------------------------------------------------
-- Stations les plus saturées (rang par ville) : taux de remplissage décroissant,
-- puis pleines depuis le plus longtemps (état suivi par le consumer d'alertes).
-- Filtrer sur saturation_rank <= 10 pour le top 10.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW v_station_saturation AS
SELECT
    l.city,
    l.station_id,
    l.name,
    l.capacity,
    l.num_bikes_available,
    l.num_docks_available,
    l.fill_rate,
    a.state_since                            AS full_since,
    row_number() OVER (
        PARTITION BY l.city
        ORDER BY l.fill_rate DESC NULLS LAST, a.state_since ASC NULLS LAST, l.num_docks_available ASC
    )                                        AS saturation_rank
FROM v_station_live l
LEFT JOIN station_alert_state a
       ON a.city = l.city AND a.station_id = l.station_id AND a.state = 'full'
WHERE NOT l.is_ghost
  AND l.state <> 'offline';

-- -----------------------------------------------------------------------------
-- Alertes des dernières 24 h, avec le nom de la station.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW v_recent_alerts AS
SELECT
    a.observed_at,
    a.city,
    a.station_id,
    COALESCE(s.name, a.station_id) AS station_name,
    a.alert_type,
    a.previous_state,
    a.new_state,
    a.num_bikes_available,
    a.num_docks_available
FROM station_alerts a
LEFT JOIN stations s USING (city, station_id)
WHERE a.observed_at > now() - INTERVAL '24 hours';
