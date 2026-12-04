#!/bin/bash
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
  CREATE EXTENSION IF NOT EXISTS postgis;
  CREATE EXTENSION IF NOT EXISTS vector;
  CREATE EXTENSION IF NOT EXISTS pg_trgm;
  CREATE EXTENSION IF NOT EXISTS unaccent;
  -- Only where the server preloads its library; without that the view raises.
  DO \$stat\$
  BEGIN
    IF position('pg_stat_statements' in current_setting('shared_preload_libraries')) > 0 THEN
      CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
    END IF;
  EXCEPTION WHEN OTHERS THEN
    RAISE NOTICE 'pg_stat_statements not created: %', SQLERRM;
  END \$stat\$;
EOSQL
