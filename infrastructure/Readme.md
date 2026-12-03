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

Disimpan di file `.env` di root repo (salin dari `.env.example`; sudah di `.gitignore`, jangan di-commit).
Buat password acak, misalnya: `openssl rand -base64 24 | tr -dc 'A-Za-z0-9' | head -c 24`.

## Langkah setup (server Ubuntu 24.04 baru)

```bash
# 0. Paket, PostgreSQL, firewall
sudo apt-get install -y postgresql postgresql-contrib docker.io docker-compose-v2 python3-venv
sudo usermod -aG docker $USER            # login ulang setelah ini

# wal_level logical untuk Debezium; listen di semua interface, tapi pg_hba hanya
# mengizinkan localhost dan jaringan Docker
sudo tee /etc/postgresql/16/main/conf.d/kafkatest.conf <<'C'
listen_addresses = '*'
wal_level = logical
max_wal_senders = 10
max_replication_slots = 10
C
sudo tee -a /etc/postgresql/16/main/pg_hba.conf <<'H'
host    all          postgres   172.16.0.0/12   scram-sha-256
host    replication  postgres   172.16.0.0/12   scram-sha-256
H
sudo systemctl restart postgresql
set -a; . ./.env; set +a
sudo -u postgres psql -c "ALTER USER postgres WITH PASSWORD '$PGPASSWORD';"
sudo -u postgres createdb finance_db && sudo -u postgres createdb academic_db

sudo ufw allow OpenSSH
sudo ufw allow from 172.16.0.0/12 to any port 5432 proto tcp
sudo ufw default deny incoming && sudo ufw --force enable

# 1. Skema database (tabel v1 dan v2, publication dbz_publication)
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

# 4. Python venv untuk skrip eksperimen
cd .. && python3 -m venv venv && venv/bin/pip install -r requirement.txt
```

Cara menjalankan eksperimen dan lokasi hasil: lihat [README utama](../README.md).

Debezium memakai konektor PostgreSQL (`pgoutput`, publication `dbz_publication`,
`table.include.list = public.outbox`), tanpa Outbox Event Router SMT.
