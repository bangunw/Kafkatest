-- Skema academic_db (Academic Service)
CREATE TABLE IF NOT EXISTS students (
    student_id  VARCHAR(64) PRIMARY KEY,
    krs_status  VARCHAR(32) NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- v2: log setiap pesan yang diterima consumer, TANPA UNIQUE agar duplikat terhitung.
-- duplikat = COUNT(*) - COUNT(DISTINCT outbox_id)
CREATE TABLE IF NOT EXISTS consumed_events (
    id           BIGSERIAL PRIMARY KEY,
    outbox_id    INTEGER,
    student_id   VARCHAR(64),
    received_at  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS idx_consumed_outbox ON consumed_events(outbox_id);

-- v2: event siklus hidup Academic Service (started, partitions_assigned)
-- dipakai untuk mengukur waktu consumer siap setelah restart.
CREATE TABLE IF NOT EXISTS service_events (
    id      BIGSERIAL PRIMARY KEY,
    event   VARCHAR(64) NOT NULL,
    detail  TEXT,
    at      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
