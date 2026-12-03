# Infrastruktur eksperimen

Server uji: VPS 4 vCPU / 4 GB, Ubuntu 24.04.

| Komponen | Cara jalan | Versi |
|---|---|---|
| PostgreSQL | native di host, `wal_level = logical` | 16.15 |
| Zookeeper, Kafka, Debezium Connect | container (`docker-compose.yml`) | image `quay.io/debezium/*:2.4`, Kafka 3.5.1 |
| finance_service, academic_service | container, `network_mode: host`, `init: true` | Python 3.12, lihat `requirement.txt` |

Semua port container di-bind ke `127.0.0.1` (Docker tidak mengikuti aturan ufw).
ufw hanya membuka SSH; port 5432 hanya bisa diakses dari jaringan Docker (172.16.0.0/12).

## Kredensial

Disimpan di file `.env` di root repo (sudah ada di `.gitignore`, jangan di-commit):

```
PGHOST=localhost
PGPORT=5432
PGUSER=postgres
PGPASSWORD=...
```

## Langkah setup

```bash
# 1. Skema database
psql -h localhost -U postgres -d finance_db  -f infrastructure/sql/finance_db.sql
psql -h localhost -U postgres -d academic_db -f infrastructure/sql/academic_db.sql

# 2. Kafka + Debezium
cd infrastructure
docker compose up -d zookeeper kafka connect
docker compose build finance_service
docker exec unsoed_kafka bin/kafka-topics.sh --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic unsoed_finance.public.outbox --partitions 1 --replication-factor 1

# 3. Konektor Debezium (password dibaca dari ../.env)
./register_connector.sh
curl -s localhost:8083/connectors/outbox-connector/status

# 4. Eksperimen v2 (service dinyalakan/dimatikan otomatis oleh skrip)
cd .. && python3 -m venv venv && venv/bin/pip install -r requirement.txt
nohup venv/bin/python run_experiment_v2.py > results/v2/run.log 2>&1 &
```

Debezium memakai konektor PostgreSQL (`pgoutput`, publication `dbz_publication`,
`table.include.list = public.outbox`), tanpa Outbox Event Router SMT.
