#!/usr/bin/env bash
# Daftarkan konektor Debezium PostgreSQL untuk tabel outbox.
# Password dibaca dari ../.env (tidak ditulis di repo).
set -euo pipefail
cd "$(dirname "$0")"
set -a; . ../.env; set +a

curl -s -X DELETE http://localhost:8083/connectors/outbox-connector >/dev/null || true
curl -s -X POST -H "Content-Type: application/json" http://localhost:8083/connectors/ -d @- <<JSON
{
  "name": "outbox-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "tasks.max": "1",
    "database.hostname": "host.docker.internal",
    "database.port": "5432",
    "database.user": "${PGUSER}",
    "database.password": "${PGPASSWORD}",
    "database.dbname": "finance_db",
    "topic.prefix": "unsoed_finance",
    "table.include.list": "public.outbox",
    "plugin.name": "pgoutput",
    "publication.name": "dbz_publication",
    "publication.autocreate.mode": "disabled",
    "slot.name": "debezium"
  }
}
JSON
echo
