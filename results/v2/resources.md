# Resource selama jendela beban (v2, n = 12 run per pola)

CPU% docker = jumlah % per container (100% = 1 core; 4 vCPU = 400%). host_cpu = % seluruh host (100% = semua core).
pg_rss = jumlah RSS proses PostgreSQL (shared memory ikut terhitung berulang, jadi batas atas).

| Pola | Sampel docker/run | App CPU% | App MiB | Kafka+ZK+Connect CPU% | Kafka+ZK+Connect MiB | PostgreSQL CPU% | PostgreSQL RSS MiB | Host CPU% | Host RAM terpakai MiB | Load gen CPU% |
|---|---|---|---|---|---|---|---|---|---|---|
| Dual-Write | 24.7 ± 0.5 | 68.7 ± 6.7 | 58.3 ± 3.5 | 3.3 ± 0.7 | 1050.2 ± 12.0 | 5.0 ± 0.4 | 208.0 ± 25.5 | 37.3 ± 2.8 | 1774.3 ± 11.8 | 8.7 ± 0.3 |
| Outbox Pattern | 24.3 ± 1.0 | 59.5 ± 6.9 | 63.4 ± 3.0 | 6.7 ± 2.3 | 1052.0 ± 11.5 | 5.8 ± 0.8 | 200.2 ± 49.1 | 41.8 ± 5.5 | 1780.7 ± 12.6 | 21.7 ± 2.6 |
