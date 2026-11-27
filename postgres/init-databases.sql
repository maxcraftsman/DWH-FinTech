-- Runs once on a fresh PostgreSQL data directory, initially connected to oltp_core.
-- Create service databases first; psql's gexec executes each CREATE DATABASE
-- outside a transaction, as required by PostgreSQL.
SELECT 'CREATE DATABASE airflow'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow')\gexec
SELECT 'CREATE DATABASE dwh'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'dwh')\gexec
SELECT 'CREATE DATABASE openmetadata'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'openmetadata')\gexec

-- OLTP source tables captured by Debezium.
CREATE TABLE IF NOT EXISTS public.clients (
    client_id   varchar(64) PRIMARY KEY,
    full_name   varchar(255) NOT NULL,
    card_number varchar(32) NOT NULL,
    credit_limit numeric(18, 2) NOT NULL DEFAULT 0 CHECK (credit_limit >= 0),
    kyc_status  varchar(32) NOT NULL DEFAULT 'PENDING',
    updated_at  timestamp without time zone NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS public.transactions (
    transaction_id varchar(64) PRIMARY KEY,
    client_id      varchar(64) NOT NULL REFERENCES public.clients(client_id),
    amount         numeric(18, 2) NOT NULL CHECK (amount > 0),
    currency       varchar(3) NOT NULL,
    mcc_code       varchar(8),
    status         varchar(32) NOT NULL,
    created_at     timestamp without time zone NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Ensure Debezium receives complete before/after row images for UPDATE/DELETE.
ALTER TABLE public.clients REPLICA IDENTITY FULL;
ALTER TABLE public.transactions REPLICA IDENTITY FULL;

-- The dbt DWH reads OLTP tables through postgres_fdw. Foreign table definitions
-- are declared locally, so initialization does not require a second PostgreSQL
-- connection while the entrypoint's temporary init server is running.
\connect dwh
CREATE EXTENSION IF NOT EXISTS postgres_fdw;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_foreign_server WHERE srvname = 'oltp_server') THEN
        CREATE SERVER oltp_server
            FOREIGN DATA WRAPPER postgres_fdw
            OPTIONS (host 'postgres', port '5432', dbname 'oltp_core');
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_user_mappings m
        JOIN pg_foreign_server s ON s.oid = m.srvid
        WHERE s.srvname = 'oltp_server' AND m.umuser = (SELECT oid FROM pg_roles WHERE rolname = 'admin')
    ) THEN
        CREATE USER MAPPING FOR admin SERVER oltp_server
            OPTIONS (user 'admin', password 'admin');
    END IF;
END
$$;

CREATE SCHEMA IF NOT EXISTS raw_oltp AUTHORIZATION admin;
CREATE FOREIGN TABLE IF NOT EXISTS raw_oltp.clients (
    client_id varchar(64),
    full_name varchar(255),
    card_number varchar(32),
    credit_limit numeric(18, 2),
    kyc_status varchar(32),
    updated_at timestamp without time zone
) SERVER oltp_server OPTIONS (schema_name 'public', table_name 'clients');

CREATE FOREIGN TABLE IF NOT EXISTS raw_oltp.transactions (
    transaction_id varchar(64),
    client_id varchar(64),
    amount numeric(18, 2),
    currency varchar(3),
    mcc_code varchar(8),
    status varchar(32),
    created_at timestamp without time zone
) SERVER oltp_server OPTIONS (schema_name 'public', table_name 'transactions');
