#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

db_psql() {
    docker compose exec -T db sh -c '
        PGPASSWORD="$POSTGRES_PASSWORD" exec psql -X --no-password \
            -h 127.0.0.1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
            -v ON_ERROR_STOP=1 "$@"
    ' psql "$@"
}

case "${1:-}" in
    up)
        docker compose up -d --wait --wait-timeout 90 db
        ;;
    migrate)
        db_psql --single-transaction --file=/opt/nppes/sql/migrations/apply.sql
        ;;
    test)
        db_psql --file=- < tests/smoke.sql
        ;;
    test-constraints)
        db_psql --file=- < tests/constraints.sql
        ;;
    down)
        docker compose down
        ;;
    *)
        printf 'Usage: %s {up|migrate|test|test-constraints|down}\n' "$0" >&2
        exit 2
        ;;
esac
