-- Least-privilege login role and schema for rpe-ingest-service (ADR-33). Idempotent; a re-run rotates the password.
-- Fresh databases only: a schema already migrated as another role keeps that role's table ownership.
-- Run as superuser or database owner, never as ingest_role:
--   psql -v ON_ERROR_STOP=1 -v ingest_password="$INGEST_DB_PASSWORD" -d rpe -f deploy/postgres/ingest-role.sql

SELECT format('CREATE ROLE ingest_role LOGIN PASSWORD %L', :'ingest_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ingest_role')
\gexec

SELECT format('ALTER ROLE ingest_role PASSWORD %L', :'ingest_password')
\gexec

-- Owns its schema so Flyway can create tables, indexes and its history table; no rights elsewhere
CREATE SCHEMA IF NOT EXISTS ingest AUTHORIZATION ingest_role;
ALTER SCHEMA ingest OWNER TO ingest_role;

GRANT CONNECT ON DATABASE :"DBNAME" TO ingest_role;
ALTER ROLE ingest_role SET search_path = ingest;
