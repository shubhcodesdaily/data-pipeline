-- One-off setup: a read-only analyst role that can see ONLY the gold schema.
-- Run as the admin user, passing the password on the command line (never saved in a file):
--   docker exec -i olist-db psql -U postgres -d olist -v analyst_password='CHOOSE_A_PASSWORD' < sql/analyst_role.sql
-- Safe to run again: it creates what is missing and resets the rest.

CREATE SCHEMA IF NOT EXISTS gold;

-- Create the role if it does not exist yet, then set (or reset) its password.
SELECT format('CREATE ROLE analyst LOGIN PASSWORD %L', :'analyst_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'analyst') \gexec
SELECT format('ALTER ROLE analyst PASSWORD %L', :'analyst_password') \gexec

-- Safety limits: the role can only read, queries are capped, and few connections are allowed.
ALTER ROLE analyst SET default_transaction_read_only = on;
ALTER ROLE analyst SET statement_timeout = '60s';
ALTER ROLE analyst CONNECTION LIMIT 5;

-- It may connect and use the gold schema, and nothing else.
GRANT CONNECT ON DATABASE olist TO analyst;
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM analyst;
REVOKE ALL ON SCHEMA public FROM analyst;
GRANT USAGE ON SCHEMA gold TO analyst;
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO analyst;

-- Views created in gold later (every pipeline run recreates them) are readable automatically.
ALTER DEFAULT PRIVILEGES IN SCHEMA gold GRANT SELECT ON TABLES TO analyst;