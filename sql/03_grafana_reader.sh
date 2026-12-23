#!/bin/sh
# =============================================================================
# Rôle PostgreSQL en LECTURE SEULE pour Grafana (principe du moindre privilège) :
# le dashboard peut lire tables et vues, mais ni écrire ni modifier le schéma.
#
# Script .sh (et non .sql) car il lit l'identifiant et le mot de passe dans les
# variables d'environnement (GRAFANA_DB_USER / GRAFANA_DB_PASSWORD) : aucun secret
# n'est écrit dans le dépôt. Idempotent : peut être relancé (make migrate).
# Exécuté par l'entrypoint de l'image postgres, ou manuellement :
#   docker compose exec postgres sh /docker-entrypoint-initdb.d/03_grafana_reader.sh
# =============================================================================
: "${GRAFANA_DB_USER:?GRAFANA_DB_USER manquant}"
: "${GRAFANA_DB_PASSWORD:?GRAFANA_DB_PASSWORD manquant}"

psql -v ON_ERROR_STOP=1 -q \
     -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
     -v ro_user="$GRAFANA_DB_USER" -v ro_password="$GRAFANA_DB_PASSWORD" <<'EOSQL'
SELECT format('CREATE ROLE %I LOGIN', :'ro_user')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'ro_user') \gexec
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', :'ro_user', :'ro_password') \gexec

-- Garde-fous : une requête de dashboard trop lourde est coupée au lieu de saturer la base
SELECT format('ALTER ROLE %I SET statement_timeout = %L', :'ro_user', '15s') \gexec
SELECT format('ALTER ROLE %I SET default_transaction_read_only = on', :'ro_user') \gexec

SELECT format('GRANT CONNECT ON DATABASE %I TO %I', current_database(), :'ro_user') \gexec
SELECT format('GRANT USAGE ON SCHEMA public TO %I', :'ro_user') \gexec
SELECT format('GRANT SELECT ON ALL TABLES IN SCHEMA public TO %I', :'ro_user') \gexec
-- Tables et vues créées plus tard par le propriétaire : lisibles automatiquement
SELECT format('ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO %I', :'ro_user') \gexec
EOSQL

echo "Rôle lecture seule « $GRAFANA_DB_USER » prêt"
