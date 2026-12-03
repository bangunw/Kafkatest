# Ringkasan eksperimen v2 (beban 1.000, ~20 req/s)

Mean ± SD (ddof = 1) per kondisi. Sumber: tabel `experiment_results_v2`; data mentah per run di `results/v2/<run_id>/`.

## Tabel 3: data loss vs downtime

| T_down (s) | Prediksi λ·T | Outage efektif (s) | DW loss (record) | DW loss (%) | Outbox loss | Outbox duplikat |
|---|---|---|---|---|---|---|
| 2 | 40 | 5.57 ± 1.17 | 106.7 ± 23.2 | 10.67 ± 2.32 | 0.0 ± 0.0 | 37.0 ± 4.6 |
| 5 | 100 | 8.12 ± 0.55 | 158.3 ± 11.2 | 15.83 ± 1.12 | 0.0 ± 0.0 | 29.7 ± 6.5 |
| 10 | 200 | 12.61 ± 0.19 | 248.3 ± 3.2 | 24.83 ± 0.32 | 0.0 ± 0.0 | 34.7 ± 5.0 |
| 15 | 300 | 18.67 ± 0.68 | 366.3 ± 13.6 | 36.63 ± 1.36 | 0.0 ± 0.0 | 25.3 ± 24.2 |

## Regresi linear data loss Dual-Write

- rata-rata per T_down (n = 4 titik): loss = 19.857·T + 61.060, R² = 0.9943
- per run vs T_down (n = 12): loss = 19.857·T + 61.060, R² = 0.9799
- per run vs outage efektif (n = 12): loss = 19.804·T + -2.713, R² = 0.9999
- Pembanding: prediksi λ·T dengan λ = 20 req/s (slope 20, intercept 0).

## Latensi, recovery, dan e2e per kondisi

T_down = 0: baseline tanpa fault injection (e2e kondisi normal).

| Pola | T_down | Avg lat (ms) | P95 (ms) | Service siap (s) | Consumer siap (s) | Recovery dari restart (s) | e2e semua (ms) | e2e normal (ms) | e2e tertahan (ms) |
|---|---|---|---|---|---|---|---|---|---|
| Dual-Write | 0 | 192.10 ± 29.02 | 576.36 ± 279.84 | N/A | N/A | N/A | 113.9 ± 21.8 | 113.9 ± 21.8 | N/A |
| Dual-Write | 2 | 123.51 ± 13.97 | 375.50 ± 108.65 | 2.14 ± 1.51 | N/A | N/A | 61.1 ± 9.4 | 60.9 ± 9.4 | 90.6 ± 65.0 |
| Dual-Write | 5 | 173.54 ± 52.74 | 465.27 ± 342.78 | 1.58 ± 0.10 | N/A | N/A | 103.3 ± 45.2 | 103.3 ± 45.3 | 89.9 ± 53.2 (n=2) |
| Dual-Write | 10 | 147.94 ± 29.51 | 342.31 ± 175.86 | 1.73 ± 0.27 | N/A | N/A | 97.3 ± 24.2 | 97.3 ± 24.2 | 76.9 ± 15.4 |
| Dual-Write | 15 | 153.30 ± 73.35 | 560.60 ± 548.54 | 1.65 ± 0.44 | N/A | N/A | 77.4 ± 29.0 | 77.3 ± 29.0 | 119.9 ± 63.4 |
| Outbox Pattern | 0 | 106.54 ± 36.61 | 295.48 ± 215.59 | N/A | N/A | N/A | 6554.5 ± 4246.6 | 6554.5 ± 4246.6 | N/A |
| Outbox Pattern | 2 | 103.52 ± 45.96 | 353.82 ± 331.88 | 1.42 ± 0.14 | 5.60 ± 0.90 | 51.70 ± 11.81 | 8810.2 ± 6604.2 | 8535.7 ± 7105.8 | 11245.7 ± 996.7 |
| Outbox Pattern | 5 | 110.34 ± 25.22 | 394.62 ± 185.22 | 2.07 ± 0.74 | 2.67 ± 0.32 | 63.66 ± 5.45 | 19271.7 ± 4372.3 | 20083.1 ± 5035.5 | 14658.8 ± 1442.8 |
| Outbox Pattern | 10 | 116.68 ± 47.14 | 457.08 ± 532.62 | 1.84 ± 0.59 | 1.86 ± 0.58 | 60.92 ± 1.66 | 22667.5 ± 331.6 | 23064.5 ± 355.6 | 21677.5 ± 461.7 |
| Outbox Pattern | 15 | 204.28 ± 197.48 | 911.91 ± 979.45 | 2.31 ± 1.20 | 2.29 ± 1.19 | 56.43 ± 4.02 | 25034.8 ± 6950.7 | 25839.7 ± 7832.4 | 24141.8 ± 6360.3 |
