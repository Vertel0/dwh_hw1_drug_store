#!/bin/bash
set -e

echo "=== HW02 PostgreSQL init: roles, databases, migrations, publications ==="

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<-EOSQL
    DO \$\$
    BEGIN
        IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'app') THEN
            CREATE ROLE app WITH LOGIN PASSWORD 'app';
        END IF;
        IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'checker') THEN
            CREATE ROLE checker WITH LOGIN PASSWORD 'checker';
        END IF;
        IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'debezium') THEN
            CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD '${DEBEZIUM_PG_PASSWORD:-debezium}';
        END IF;
        GRANT pg_read_all_stats TO checker;
    END
    \$\$;
EOSQL

DATABASES=("crm_service_db" "catalog_service_db" "pos_service_db" "wms_service_db")

for DB in "${DATABASES[@]}"; do
    echo "Creating database if not exists: $DB"
    psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres -tc "SELECT 1 FROM pg_database WHERE datname = '$DB'" | grep -q 1 \
        || psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres -c "CREATE DATABASE $DB"

    psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$DB" <<-EOSQL
        CREATE EXTENSION IF NOT EXISTS btree_gist;
        GRANT ALL PRIVILEGES ON DATABASE $DB TO app;
        GRANT CONNECT ON DATABASE $DB TO checker, debezium;
        GRANT USAGE ON SCHEMA public TO app, checker, debezium;
        ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO checker, debezium;
        ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO app;
EOSQL

    SERVICE=$(echo "$DB" | sed 's/_service_db//')
    MIGRATION_DIR="/migrations/$SERVICE"
    echo "Applying migrations for $DB from $MIGRATION_DIR..."
    if [ -d "$MIGRATION_DIR" ]; then
        for f in "$MIGRATION_DIR"/*.sql; do
            [ -e "$f" ] || continue
            echo "  Applying $f to $DB..."
            psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$DB" -f "$f"
        done
    fi

    psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$DB" <<-EOSQL
        GRANT USAGE ON SCHEMA contract TO app, checker;
        GRANT SELECT ON ALL TABLES IN SCHEMA contract TO app, checker;
        GRANT SELECT ON ALL TABLES IN SCHEMA public TO checker, debezium;
        GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO app;
        GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO app;
        ALTER DEFAULT PRIVILEGES IN SCHEMA contract GRANT SELECT ON TABLES TO checker;
        ALTER DEFAULT PRIVILEGES IN SCHEMA contract GRANT ALL ON TABLES TO app;
        DO \$\$
        BEGIN
            IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = '${SERVICE}_pub') THEN
                CREATE PUBLICATION "${SERVICE}_pub" FOR ALL TABLES;
            END IF;
        END
        \$\$;
EOSQL
done

echo "=== HW02 PostgreSQL init completed successfully! ==="
