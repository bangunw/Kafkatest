# Kafkatest: Dual-Write vs Transactional Outbox saat layanan terganggu

Repo untuk eksperimen untuk naskah *"An Empirical Evaluation of Dual-Write and Transactional Outbox
Patterns under Service Disruptions: A Campus Information System Case Study"* .

Dua service, **Finance** dan **Academic**, masing-masing punya database sendiri. Saat pembayaran
masuk ke Finance, status KRS mahasiswa di Academic harus ikut aktif. Ada dua cara integrasi yang
dibandingkan:

| Pola | Cara kerja | Endpoint |
|---|---|---|
| **Dual-Write** | Finance commit ke `finance_db`, lalu memanggil HTTP `POST /academic/activate` (timeout 2 s, tanpa retry) | `POST :5001/pay/dual-write` |
| **Transactional Outbox** | Finance menulis `payments` + `outbox` dalam satu transaksi. Debezium membaca WAL tabel `outbox` dan mengirimnya ke Kafka. Academic membaca dari Kafka dan melakukan upsert idempoten. | `POST :5001/pay/outbox` |

Skrip eksperimen mengirim beban ≈20 request/detik, mematikan Academic Service di tengah beban
(*fault injection*), menyalakannya lagi, lalu membandingkan jumlah record di kedua database.

```
load generator ──HTTP──> finance_service :5001 ──> finance_db (payments, outbox)
                              │ Dual-Write: HTTP            │ Outbox: WAL (pgoutput)
                              ▼                             ▼
                      academic_service :5002 <── Kafka <── Debezium Connect
                              │
                              ▼
                         academic_db (students, consumed_events, service_events)
```

## Isi repo

```
.
├── finance_service.py          # Finance API (Flask): /pay/dual-write, /pay/outbox, /health
├── academic_service.py         # Academic API + consumer Kafka (ACADEMIC_MODE=1 HTTP saja, 2 + consumer)
├── config.py                   # koneksi DB; kredensial dari env var / .env
├── run_experiment.py           # eksperimen v1 -> Tabel 2 naskah
├── run_experiment_v2.py        # eksperimen v2 (variasi downtime + baseline) -> Tabel 3, 3.2, 3.4
├── analyze_v2.py               # ringkasan v2: Tabel 3, regresi, latensi/recovery/e2e
├── analyze_resources_v2.py     # ringkasan resource v2 (CPU/RAM) dari docker_stats & host_stats
├── Dockerfile, requirement.txt # image service (Python 3.12, versi library dikunci)
├── .env.example                # contoh file kredensial
├── infrastructure/
│   ├── docker-compose.yml      # Zookeeper, Kafka, Debezium Connect, finance_service, academic_service
│   ├── register_connector.sh   # mendaftarkan konektor Debezium (password dari .env)
│   ├── sql/                    # skema finance_db dan academic_db
│   └── Readme.md               # setup server langkah demi langkah
└── results/
    └── v2/                     # hasil eksperimen v2 (lihat "Di mana hasil disimpan")
```

## v1 vs v2

| | `run_experiment.py` (v1) | `run_experiment_v2.py` (v2) |
|---|---|---|
| Dipakai untuk | Tabel 2 naskah (dijalankan 23 Feb 2026) | Tabel 3, e2e latency (3.2), resource (3.4), Threats (3.5); dijalankan 3 Des 2026 |
| Beban | 100, 500, 1.000, 5.000, 10.000 request | 1.000 request (bisa diubah: `--load`) |
| Downtime | 5 s | 2, 5, 10, 15 s, plus 0 = baseline tanpa fault |
| Iterasi | 3 per kondisi (30 run) | 3 per kondisi (24 run + 6 run baseline) |
| Service | subprocess Python di host | container (`docker compose`) |
| Fault injection | `terminate()` (SIGTERM) pada subprocess | `docker stop` / `docker start` (dengan `init: true`) |
| Recovery | timer mulai setelah beban selesai, polling 0,5 s | dari `docker start` sampai academic = finance, polling 0,1 s; waktu consumer siap dicatat terpisah |
| Tambahan | – | duplikat (`consumed_events`), e2e latency, outage efektif, CPU/RAM, data mentah per run |
| Hasil | tabel `experiment_results` | tabel `experiment_results_v2` + folder `results/v2/<run_id>/` |

Logika eksperimen v1 tidak diubah. Yang berubah hanya cara membaca password (`config.py`).
Perlu dicatat, `academic_service.py` kini juga mencatat `consumed_events`/`service_events` dan
memakai `session_timeout_ms=10000` secara eksplisit. Lihat bagian "Catatan penting".

## Persiapan

Butuh Linux dengan Docker + Docker Compose v2, PostgreSQL 16 di host, dan Python 3.12.
Langkah lengkap untuk server baru ada di [`infrastructure/Readme.md`](infrastructure/Readme.md).
Ringkasnya:

```bash
cp .env.example .env            # isi PGPASSWORD; .env tidak pernah di-commit
# PostgreSQL: wal_level = logical, buat finance_db & academic_db, lalu:
psql -h localhost -U postgres -d finance_db  -f infrastructure/sql/finance_db.sql
psql -h localhost -U postgres -d academic_db -f infrastructure/sql/academic_db.sql

cd infrastructure
docker compose up -d zookeeper kafka connect
docker compose build finance_service
docker exec unsoed_kafka bin/kafka-topics.sh --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic unsoed_finance.public.outbox --partitions 1 --replication-factor 1
./register_connector.sh
cd ..

python3 -m venv venv && venv/bin/pip install -r requirement.txt
```

## Menjalankan eksperimen

### v2 (variasi downtime)

```bash
# seluruh desain: 4 downtime x 3 iterasi x 2 pola = 24 run (~50 menit)
nohup venv/bin/python run_experiment_v2.py > results/v2/run.log 2>&1 &

# baseline tanpa fault (e2e latency kondisi normal): 3 iterasi x 2 pola
nohup venv/bin/python run_experiment_v2.py --downtimes 0 > results/v2/run_d0.log 2>&1 &

# uji cepat, tidak disimpan ke tabel hasil
venv/bin/python run_experiment_v2.py --load 200 --downtimes 5 --iterations 1 --tag smoke --no-save
```

| Opsi | Default | Arti |
|---|---|---|
| `--load N` | 1000 | jumlah request per run (≈20 req/s, jadi 1.000 ≈ 50 s) |
| `--downtimes T ...` | 2 5 10 15 | lama Academic Service mati (detik); 0 = tanpa fault |
| `--iterations N` | 3 | jumlah run per kombinasi pola × downtime |
| `--patterns P ...` | keduanya | `"Dual-Write"` dan/atau `"Outbox Pattern"` |
| `--tag X` | – | akhiran `run_id`, mis. `smoke` |
| `--no-save` | – | jangan simpan ke `experiment_results_v2` (data mentah tetap ditulis) |

Skrip menyalakan dan mematikan container service sendiri. Run yang `run_id`-nya sudah ada di
`experiment_results_v2` dilewati, jadi kalau proses terputus cukup jalankan ulang perintah yang sama.
Pakai `nohup` (atau `tmux`) supaya eksperimen tetap jalan walau SSH terputus.

### v1 (5 tingkat beban)

```bash
docker compose -f infrastructure/docker-compose.yml stop finance_service academic_service  # bebaskan port 5001/5002
venv/bin/python run_experiment.py        # jalankan dari root repo
```

## Di mana hasil disimpan

### v2

| Lokasi | Isi |
|---|---|
| tabel `finance_db.experiment_results_v2` | satu baris per run: loss, duplikat, latensi, timestamp stop/start, outage efektif, recovery, e2e |
| `results/v2/experiment_results_v2.csv` | ekspor tabel di atas (`\copy ... TO ... CSV HEADER`) |
| `results/v2/<run_id>/` | data mentah per run (di bawah) |
| `results/v2/summary.md`, `summary_runs.csv` | keluaran `analyze_v2.py` |
| `results/v2/resources.md` | keluaran `analyze_resources_v2.py` |
| `results/v2/run.log`, `run_d0.log` | log konsol eksperimen |
| `results/v2/env/` | kondisi server: `pg_test_fsync`, `vmstat`, info host, `pip freeze`, default kafka-python |

`run_id` = `<pola>_L<beban>_D<downtime>_I<iterasi>`, misalnya `OB_L1000_D10_I2`
(`DW` = Dual-Write, `OB` = Outbox, `D0` = baseline tanpa fault).

Isi folder per run:

| File | Kolom / isi |
|---|---|
| `requests.csv` | setiap request: `idx, student_id, t_send_epoch, latency_s, status` |
| `e2e.csv` | setiap event: `created_epoch` (commit Finance) → `applied_epoch` (diterima/diterapkan Academic), `e2e_ms`, `held` (dibuat selama outage) |
| `consumed_events.csv` | setiap pesan Kafka yang diterima consumer (termasuk duplikat) |
| `service_events.csv` | event Academic Service: `started`, `partitions_assigned` |
| `docker_stats.csv` | CPU/RAM per container (±1 sampel per 2 s) |
| `host_stats.csv` | CPU/RAM host, PostgreSQL, dan load generator (1 sampel/s) |
| `timeline.json` | parameter run + semua timestamp (mulai beban, stop, start, service siap, consumer siap, recovered) |

Semua timestamp e2e berasal dari jam server PostgreSQL yang sama, jadi tidak ada selisih jam antarmesin.

### v1

Tabel `finance_db.experiment_results` di server v1 (30 run, 23 Feb 2026). Data ini **belum
diekspor ke repo**. Sebaiknya diekspor ke `results/v1/experiment_results.csv` agar angka Tabel 2
bisa ditelusuri seperti v2.

## Menganalisis

```bash
venv/bin/python analyze_v2.py             # -> results/v2/summary.md, summary_runs.csv
venv/bin/python analyze_resources_v2.py   # -> results/v2/resources.md
```

Mean ± SD dihitung per kondisi dari 3 run (SD sampel, ddof = 1). Run `D0` tidak ikut dalam
Tabel 3 dan regresi; run itu hanya dipakai untuk e2e kondisi normal.

| Naskah | Sumber |
|---|---|
| Tabel 2 | `experiment_results` (v1) |
| Tabel 3, regresi loss vs downtime | `summary.md` bagian "Tabel 3" dan "Regresi" |
| 3.1 duplikat, idempotensi | `experiment_results_v2.csv` (`duplicate_count`, `academic_active_count`), `consumed_events.csv` |
| 3.2 e2e & recovery | `summary.md` bagian latensi/recovery/e2e; `e2e.csv` dan `timeline.json` per run |
| 3.4 resource | `resources.md` |
| 3.5 lingkungan | `results/v2/env/` |

## Catatan penting saat membaca hasil

- **Outage efektif > downtime yang disetel.** `docker stop` (0,6–7 s di VPS uji) dan waktu boot
  (±1,5 s) memperpanjang outage. Karena itu model loss dicocokkan terhadap outage efektif
  (`effective_outage_sec`), bukan `downtime_sec`.
- **Throughput consumer terbatas.** Consumer membuka koneksi DB dan commit sekali per pesan
  (sama seperti v1). Di VPS uji v2 kapasitasnya hanya ±18,7 event/s, di bawah laju beban
  20 req/s, sehingga backlog baru habis setelah beban selesai. Angka recovery dan e2e v2
  mencerminkan batas ini, bukan sifat pola Outbox.
- **Session timeout Kafka.** kafka-python 3.0.13 memakai default 45 s. Kode menyetel 10 s secara
  eksplisit (default kafka-python 2.0.2). Tanpa itu, consumer baru menunggu ±45 s setelah restart.
- **Duplikat wajar.** Offset di-commit otomatis tiap 5 s, jadi pesan yang sudah diproses tapi belum
  di-commit saat consumer mati akan dikirim ulang. Upsert membuat hasil akhirnya tetap benar.
- **Latensi v1 dan v2 jangan dibandingkan langsung.** Keduanya dijalankan di VPS berbeda. VPS v2
  mengalami CPU steal tinggi dan fsync lambat (`results/v2/env/`).

## Keamanan

- Password hanya ada di `.env` (lihat `.env.example`), tidak pernah di kode.
- Semua port container di-bind ke `127.0.0.1`, karena Docker melewati aturan ufw. Port Kafka
  Connect (8083) tidak punya autentikasi dan tidak boleh terbuka ke internet.
- Password lama pernah tertulis di riwayat Git repo ini. Password itu sudah tidak dipakai di server
  v2, tapi riwayat Git tetap perlu dibersihkan dan password di server v1 perlu diganti.
