CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS ops.infrastructure_smoke (
    id integer PRIMARY KEY,
    service text NOT NULL,
    checked_at timestamptz NOT NULL DEFAULT now()
);

DO $block$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'infrasight_gold_reader') THEN
        CREATE ROLE infrasight_gold_reader LOGIN PASSWORD 'change-me-gold-reader';
    END IF;
END
$block$;

REVOKE ALL ON SCHEMA bronze FROM PUBLIC;
REVOKE ALL ON SCHEMA silver FROM PUBLIC;
REVOKE ALL ON SCHEMA gold FROM PUBLIC;
REVOKE ALL ON SCHEMA ops FROM PUBLIC;

GRANT USAGE ON SCHEMA gold TO infrasight_gold_reader;
REVOKE ALL ON ALL TABLES IN SCHEMA gold FROM infrasight_gold_reader;
