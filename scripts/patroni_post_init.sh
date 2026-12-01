#!/bin/bash
set -e

echo "=== Patroni post_init: initializing roles, databases, and migrations ==="

export PGPASSWORD=postgres
PSQL="psql -h 127.0.0.1 -p 5432 -U postgres"

# 1. Роли
$PSQL -d postgres <<-EOSQL
    DO \$\$
    BEGIN
        IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'app') THEN
            CREATE ROLE app WITH LOGIN PASSWORD 'app';
        END IF;
        IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'checker') THEN
            CREATE ROLE checker WITH LOGIN PASSWORD 'checker';
        END IF;
        IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'replicator') THEN
            CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'replicator';
        END IF;
        GRANT pg_read_all_stats TO checker;
    END
    \$\$;
EOSQL

# 2. Базы данных и миграции
DATABASES=("crm_service_db" "catalog_service_db" "pos_service_db" "wms_service_db")

for DB in "${DATABASES[@]}"; do
    echo "Creating database if not exists: $DB"
    $PSQL -d postgres -tc "SELECT 1 FROM pg_database WHERE datname = '$DB'" | grep -q 1 || $PSQL -d postgres -c "CREATE DATABASE $DB"

    $PSQL -d "$DB" <<-EOSQL
        CREATE EXTENSION IF NOT EXISTS btree_gist;
        GRANT ALL PRIVILEGES ON DATABASE $DB TO app;
        GRANT CONNECT ON DATABASE $DB TO checker;
        GRANT USAGE ON SCHEMA public TO app, checker;
        ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO checker;
        ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO app;
EOSQL

    SERVICE=$(echo "$DB" | sed 's/_service_db//')
    MIGRATION_DIR="/migrations/$SERVICE"
    echo "Applying migrations for $DB from $MIGRATION_DIR..."
    if [ -d "$MIGRATION_DIR" ]; then
        for f in "$MIGRATION_DIR"/*.sql; do
            [ -e "$f" ] || continue
            echo "Applying $f to $DB..."
            $PSQL -d "$DB" -f "$f"
        done
    fi

    # Схема contract и публикации CDC
    $PSQL -d "$DB" <<-EOSQL
        GRANT USAGE ON SCHEMA contract TO app, checker;
        GRANT SELECT ON ALL TABLES IN SCHEMA contract TO app, checker;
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

echo "=== Patroni post_init completed successfully! ==="
