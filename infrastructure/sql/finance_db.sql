-- Skema finance_db (Finance Service + hasil eksperimen)
CREATE TABLE IF NOT EXISTS payments (
    id          SERIAL PRIMARY KEY,
    student_id  VARCHAR(64) NOT NULL,
    amount      NUMERIC(14,2) NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS outbox (
    id              SERIAL PRIMARY KEY,
    aggregate_type  VARCHAR(64) NOT NULL,
    aggregate_id    INTEGER NOT NULL,
    payload         TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Tabel hasil v1 (format lama, 23 Feb 2026)
CREATE TABLE IF NOT EXISTS experiment_results (
    id                     SERIAL PRIMARY KEY,
    scenario_name          VARCHAR(64),
    load_level             INTEGER,
    iteration              INTEGER,
    total_requests         INTEGER,
    finance_success_count  INTEGER,
    academic_active_count  INTEGER,
    data_loss_count        INTEGER,
    data_loss_percentage   DOUBLE PRECISION,
    avg_latency_ms         DOUBLE PRECISION,
    p95_latency_ms         DOUBLE PRECISION,
    recovery_time_sec      DOUBLE PRECISION,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Debezium (pgoutput) butuh publication untuk tabel outbox
DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'dbz_publication') THEN
    CREATE PUBLICATION dbz_publication FOR TABLE outbox;
  END IF;
END $$;

-- Tabel hasil v2 (variasi downtime). Satu baris per run.
-- Semua waktu absolut memakai jam server (TIMESTAMPTZ); durasi dalam detik / ms.
CREATE TABLE IF NOT EXISTS experiment_results_v2 (
    id                         SERIAL PRIMARY KEY,
    run_id                     VARCHAR(64) UNIQUE NOT NULL,
    scenario_name              VARCHAR(64) NOT NULL,
    load_level                 INTEGER NOT NULL,
    downtime_sec               INTEGER NOT NULL,         -- T_down yang diminta
    iteration                  INTEGER NOT NULL,
    total_requests             INTEGER NOT NULL,
    http_ok_count              INTEGER,                  -- respons 200 ke load generator
    finance_success_count      INTEGER,
    academic_active_count      INTEGER,
    data_loss_count            INTEGER,
    data_loss_percentage       DOUBLE PRECISION,
    duplicate_count            INTEGER,                  -- Outbox: COUNT(*) - COUNT(DISTINCT outbox_id)
    avg_latency_ms             DOUBLE PRECISION,
    p95_latency_ms             DOUBLE PRECISION,
    t_load_start               TIMESTAMPTZ,
    t_load_end                 TIMESTAMPTZ,
    t_stop                     TIMESTAMPTZ,              -- docker stop selesai (container berhenti)
    t_start                    TIMESTAMPTZ,              -- docker start dipanggil
    actual_downtime_sec        DOUBLE PRECISION,         -- t_start - t_stop
    effective_outage_sec       DOUBLE PRECISION,         -- docker stop dipanggil -> /health merespons lagi
    service_ready_sec          DOUBLE PRECISION,         -- t_start -> /health merespons
    consumer_ready_sec         DOUBLE PRECISION,         -- t_start -> partitions_assigned (Outbox)
    recovery_from_restart_sec  DOUBLE PRECISION,         -- t_start -> backlog habis (Outbox)
    e2e_mean_ms                DOUBLE PRECISION,         -- semua event
    e2e_sd_ms                  DOUBLE PRECISION,
    e2e_normal_mean_ms         DOUBLE PRECISION,         -- event dibuat di luar jendela outage
    e2e_normal_sd_ms           DOUBLE PRECISION,
    e2e_held_mean_ms           DOUBLE PRECISION,         -- event dibuat selama outage (tertahan)
    e2e_held_sd_ms             DOUBLE PRECISION,
    e2e_held_count             INTEGER,
    raw_dir                    TEXT,                     -- folder data mentah run ini
    notes                      TEXT,
    created_at                 TIMESTAMPTZ NOT NULL DEFAULT now()
);
