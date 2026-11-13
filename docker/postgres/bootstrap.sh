#!/bin/sh
set -eu
psql -X --no-password --set=ON_ERROR_STOP=1 \
  --set=airflow_password="$AIRFLOW_DB_PASSWORD" \
  --set=silver_password="$SILVER_DB_PASSWORD" \
  --set=gold_password="$GOLD_DB_PASSWORD" \
  --set=reader_password="$READER_DB_PASSWORD" \
  --set=checkpoint_password="$CHECKPOINT_DB_PASSWORD" <<'SQL'
SELECT format('CREATE ROLE %I LOGIN', name)
FROM (VALUES ('airflow'), ('rag_silver'), ('rag_gold'), ('rag_reader'), ('rag_checkpoint')) AS roles(name)
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = name) \gexec
ALTER ROLE airflow PASSWORD :'airflow_password';
ALTER ROLE rag_silver PASSWORD :'silver_password';
ALTER ROLE rag_gold PASSWORD :'gold_password';
ALTER ROLE rag_reader PASSWORD :'reader_password';
ALTER ROLE rag_checkpoint PASSWORD :'checkpoint_password';
SELECT format('CREATE DATABASE %I OWNER %I', name, owner)
FROM (VALUES ('airflow', 'airflow'), ('rag_office', 'postgres'), ('rag_checkpoints', 'rag_checkpoint')) AS databases(name, owner)
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = name) \gexec
REVOKE ALL ON DATABASE airflow, rag_office, rag_checkpoints FROM PUBLIC;
GRANT CONNECT ON DATABASE airflow TO airflow;
GRANT CONNECT ON DATABASE rag_office TO rag_silver, rag_gold, rag_reader;
GRANT CONNECT ON DATABASE rag_checkpoints TO rag_checkpoint;
\connect rag_office
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA IF NOT EXISTS catalog AUTHORIZATION rag_silver;
CREATE SCHEMA IF NOT EXISTS serving AUTHORIZATION rag_gold;
CREATE SCHEMA IF NOT EXISTS ops AUTHORIZATION rag_silver;
GRANT USAGE ON SCHEMA catalog TO rag_gold, rag_reader;  
GRANT SELECT ON ALL TABLES IN SCHEMA catalog TO rag_gold, rag_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE rag_silver IN SCHEMA catalog GRANT SELECT ON TABLES TO rag_gold, rag_reader;
GRANT USAGE ON SCHEMA serving TO rag_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA serving TO rag_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE rag_gold IN SCHEMA serving GRANT SELECT ON TABLES TO rag_reader;
GRANT USAGE ON SCHEMA ops TO rag_gold;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA ops TO rag_gold;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA ops TO rag_gold;
ALTER DEFAULT PRIVILEGES FOR ROLE rag_silver IN SCHEMA ops GRANT SELECT, INSERT, UPDATE ON TABLES TO rag_gold;
ALTER DEFAULT PRIVILEGES FOR ROLE rag_silver IN SCHEMA ops GRANT USAGE ON SEQUENCES TO rag_gold;
SQL
