"""Analisis eksperimen v2 dari tabel experiment_results_v2.
Mean ± SD dihitung dari run per kondisi (SD sampel, ddof = 1). Tidak ada pembulatan
sebelum perhitungan; pembulatan hanya saat ditampilkan.
Output: results/v2/summary.md dan results/v2/summary_runs.csv
"""
import csv
from pathlib import Path

import numpy as np

from config import db_connect

BASE = Path(__file__).resolve().parent
OUT = BASE / 'results' / 'v2'
LAMBDA = 20.0   # req/s nominal

COLS = ['run_id', 'scenario_name', 'downtime_sec', 'iteration', 'finance_success_count',
        'academic_active_count', 'data_loss_count', 'data_loss_percentage', 'duplicate_count',
        'avg_latency_ms', 'p95_latency_ms', 'actual_downtime_sec', 'effective_outage_sec',
        'service_ready_sec', 'consumer_ready_sec', 'recovery_from_restart_sec',
        'e2e_mean_ms', 'e2e_sd_ms', 'e2e_normal_mean_ms', 'e2e_held_mean_ms', 'e2e_held_count', 'notes']


def ms(xs, nd=2):
    xs = [x for x in xs if x is not None]
    if not xs:
        return 'N/A'
    m = np.mean(xs)
    sd = np.std(xs, ddof=1) if len(xs) > 1 else 0.0
    return f"{m:.{nd}f} ± {sd:.{nd}f}" + (f" (n={len(xs)})" if len(xs) != 3 else '')


def regress(x, y):
    x, y = np.asarray(x, float), np.asarray(y, float)
    slope, intercept = np.polyfit(x, y, 1)
    pred = slope * x + intercept
    r2 = 1 - np.sum((y - pred) ** 2) / np.sum((y - y.mean()) ** 2)
    return slope, intercept, r2


def main():
    conn = db_connect('finance_db')
    cur = conn.cursor()
    cur.execute(f"SELECT {', '.join(COLS)} FROM experiment_results_v2 "
                "WHERE run_id NOT LIKE '%%\\_smoke%%' ORDER BY scenario_name, downtime_sec, iteration")
    rows = [dict(zip(COLS, r)) for r in cur.fetchall()]
    conn.close()

    with open(OUT / 'summary_runs.csv', 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=COLS)
        w.writeheader()
        w.writerows(rows)

    L = ["# Ringkasan eksperimen v2 (beban 1.000, ~20 req/s)", "",
         "Mean ± SD (ddof = 1) per kondisi. Sumber: tabel `experiment_results_v2`; data mentah per run di `results/v2/<run_id>/`.", ""]
    all_downs = sorted({r['downtime_sec'] for r in rows})          # termasuk 0 = baseline tanpa fault
    downs = [d for d in all_downs if d > 0]                      # Tabel 3 & regresi hanya run dengan fault
    by = lambda p, d: [r for r in rows if r['scenario_name'] == p and r['downtime_sec'] == d]

    L += ["## Tabel 3: data loss vs downtime", "",
          "| T_down (s) | Prediksi λ·T | Outage efektif (s) | DW loss (record) | DW loss (%) | Outbox loss | Outbox duplikat |",
          "|---|---|---|---|---|---|---|"]
    for d in downs:
        dw, ob = by('Dual-Write', d), by('Outbox Pattern', d)
        L.append(f"| {d} | {LAMBDA * d:.0f} | {ms([r['effective_outage_sec'] for r in dw])} "
                 f"| {ms([r['data_loss_count'] for r in dw], 1)} | {ms([r['data_loss_percentage'] for r in dw])} "
                 f"| {ms([r['data_loss_count'] for r in ob], 1)} | {ms([r['duplicate_count'] for r in ob], 1)} |")

    dw_all = [r for r in rows if r['scenario_name'] == 'Dual-Write' and r['downtime_sec'] > 0]
    L += ["", "## Regresi linear data loss Dual-Write", ""]
    if len(downs) >= 2:
        means_x = downs
        means_y = [np.mean([r['data_loss_count'] for r in by('Dual-Write', d)]) for d in downs]
        for label, x, y in [
            ("rata-rata per T_down (n = %d titik)" % len(downs), means_x, means_y),
            ("per run vs T_down (n = %d)" % len(dw_all), [r['downtime_sec'] for r in dw_all],
             [r['data_loss_count'] for r in dw_all]),
            ("per run vs outage efektif (n = %d)" % len(dw_all),
             [r['effective_outage_sec'] for r in dw_all if r['effective_outage_sec'] is not None],
             [r['data_loss_count'] for r in dw_all if r['effective_outage_sec'] is not None]),
        ]:
            s, i, r2 = regress(x, y)
            L.append(f"- {label}: loss = {s:.3f}·T + {i:.3f}, R² = {r2:.4f}")
        L.append(f"- Pembanding: prediksi λ·T dengan λ = {LAMBDA:.0f} req/s (slope 20, intercept 0).")

    L += ["", "## Latensi, recovery, dan e2e per kondisi", "", "T_down = 0: baseline tanpa fault injection (e2e kondisi normal).", "",
          "| Pola | T_down | Avg lat (ms) | P95 (ms) | Service siap (s) | Consumer siap (s) | Recovery dari restart (s) | e2e semua (ms) | e2e normal (ms) | e2e tertahan (ms) |",
          "|---|---|---|---|---|---|---|---|---|---|"]
    for p in ['Dual-Write', 'Outbox Pattern']:
        for d in all_downs:
            g = by(p, d)
            L.append(f"| {p} | {d} | {ms([r['avg_latency_ms'] for r in g])} | {ms([r['p95_latency_ms'] for r in g])} "
                     f"| {ms([r['service_ready_sec'] for r in g])} | {ms([r['consumer_ready_sec'] for r in g])} "
                     f"| {ms([r['recovery_from_restart_sec'] for r in g])} | {ms([r['e2e_mean_ms'] for r in g], 1)} "
                     f"| {ms([r['e2e_normal_mean_ms'] for r in g], 1)} | {ms([r['e2e_held_mean_ms'] for r in g], 1)} |")

    notes = [r for r in rows if r['notes']]
    if notes:
        L += ["", "## Catatan run", ""] + [f"- {r['run_id']}: {r['notes']}" for r in notes]

    (OUT / 'summary.md').write_text('\n'.join(L) + '\n')
    print('\n'.join(L))


if __name__ == '__main__':
    main()
