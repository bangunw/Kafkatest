"""Eksperimen v2: variasi downtime (HANDOFF bagian 5).

Desain: 1.000 request pada ~20 req/s, downtime 2/5/10/15 detik (mulai detik ke-3),
3 iterasi per kombinasi pola x downtime. Fault injection memakai
`docker stop academic_service` -> tunggu T_down -> `docker start academic_service`.

Setiap run menyimpan:
  - satu baris di finance_db.experiment_results_v2
  - data mentah di results/v2/<run_id>/ (requests.csv, e2e.csv, consumed_events.csv,
    service_events.csv, docker_stats.csv, host_stats.csv, timeline.json)

Run yang sudah ada di experiment_results_v2 dilewati (bisa dilanjutkan jika terputus).

Contoh:
  python run_experiment_v2.py                       # seluruh 24 run
  python run_experiment_v2.py --downtimes 5 --iterations 1 --load 200 --tag smoke --no-save
"""
import argparse
import concurrent.futures
import csv
import json
import os
import statistics
import subprocess
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import psutil
import requests

from config import db_connect

BASE_DIR = Path(__file__).resolve().parent
COMPOSE = ['docker', 'compose', '-f', str(BASE_DIR / 'infrastructure' / 'docker-compose.yml')]
RESULTS_DIR = BASE_DIR / 'results' / 'v2'

LOAD = 1000
DOWNTIMES = [2, 5, 10, 15]
ITERATIONS = 3
CONCURRENT_WORKERS = 20
SUBMIT_INTERVAL = 0.05      # sama dengan v1 -> ~20 req/s
CHAOS_DELAY = 3.0           # outage mulai 3 detik setelah beban mulai
HTTP_TIMEOUT = 2            # timeout load generator -> Finance (sama dengan v1)
POLL = 0.1                  # interval polling recovery (<= 100 ms)
RECOVERY_TIMEOUT = 180

PATTERNS = {
    'Dual-Write': {'url': 'http://localhost:5001/pay/dual-write', 'mode': '1', 'slug': 'DW'},
    'Outbox Pattern': {'url': 'http://localhost:5001/pay/outbox', 'mode': '2', 'slug': 'OB'},
}


def ts(t):
    return datetime.fromtimestamp(t, tz=timezone.utc)


def sh(cmd, **kw):
    return subprocess.run(cmd, check=True, capture_output=True, text=True, **kw)


def q(db, sql, args=None, fetch=True):
    conn = db_connect(db)
    try:
        cur = conn.cursor()
        cur.execute(sql, args)
        rows = cur.fetchall() if fetch else None
        conn.commit()
        cur.close()
        return rows
    finally:
        conn.close()


def mean_sd(xs):
    if not xs:
        return None, None
    m = statistics.fmean(xs)
    sd = statistics.stdev(xs) if len(xs) > 1 else 0.0
    return m, sd


def write_csv(path, header, rows):
    with open(path, 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


# ---------------------------------------------------------------- persiapan

def reset_databases():
    # outbox TIDAK di-RESTART IDENTITY agar outbox_id unik lintas run
    # (pesan lama yang mungkin terkirim ulang tidak tertukar dengan event run baru).
    q('finance_db', "TRUNCATE TABLE payments RESTART IDENTITY; TRUNCATE TABLE outbox;", fetch=False)
    q('academic_db', "TRUNCATE TABLE students; TRUNCATE TABLE consumed_events RESTART IDENTITY;"
                     " TRUNCATE TABLE service_events RESTART IDENTITY;", fetch=False)


def wait_http(url, timeout):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            if requests.get(url, timeout=0.5).status_code == 200:
                return time.time()
        except requests.RequestException:
            pass
        time.sleep(POLL)
    return None


def wait_partitions_assigned(after_t, timeout):
    """Tunggu event partitions_assigned dengan timestamp >= after_t. Return epoch detik."""
    t0 = time.time()
    while time.time() - t0 < timeout:
        rows = q('academic_db', "SELECT extract(epoch FROM at) FROM service_events "
                                "WHERE event='partitions_assigned' AND at >= %s ORDER BY at LIMIT 1",
                 (ts(after_t),))
        if rows:
            return float(rows[0][0])
        time.sleep(POLL)
    return None


def start_services(mode):
    env = dict(os.environ, ACADEMIC_MODE=mode)
    sh(COMPOSE + ['up', '-d', '--force-recreate', 'finance_service', 'academic_service'], env=env)
    t = time.time()
    if not wait_http('http://localhost:5001/health', 60) or not wait_http('http://localhost:5002/health', 60):
        raise RuntimeError("service tidak siap dalam 60 detik")
    if mode == '2' and wait_partitions_assigned(t - 1, 120) is None:
        raise RuntimeError("consumer tidak mendapat partisi dalam 120 detik")


# ---------------------------------------------------------------- monitor resource

class ResourceMonitor:
    """docker stats per container (~1 detik) + statistik host/PostgreSQL via psutil (1 detik).
    PostgreSQL berjalan di host, jadi tidak muncul di docker stats."""

    def __init__(self, outdir):
        self.outdir = outdir
        self.stop_evt = threading.Event()
        self.docker_rows, self.host_rows = [], []
        self.threads = [threading.Thread(target=self._docker, daemon=True),
                        threading.Thread(target=self._host, daemon=True)]

    def start(self):
        for t in self.threads:
            t.start()

    def stop(self):
        self.stop_evt.set()
        for t in self.threads:
            t.join(timeout=10)
        write_csv(self.outdir / 'docker_stats.csv',
                  ['t_epoch', 'name', 'cpu_perc', 'mem_usage', 'mem_perc'], self.docker_rows)
        write_csv(self.outdir / 'host_stats.csv',
                  ['t_epoch', 'host_cpu_perc', 'host_mem_used_mb', 'pg_cpu_perc', 'pg_rss_mb',
                   'pg_nproc', 'loadgen_cpu_perc', 'loadgen_rss_mb'], self.host_rows)

    def _docker(self):
        fmt = '{{.Name}},{{.CPUPerc}},{{.MemUsage}},{{.MemPerc}}'
        while not self.stop_evt.is_set():
            t0 = time.time()
            try:
                out = sh(['docker', 'stats', '--no-stream', '--format', fmt]).stdout
                for line in out.strip().splitlines():
                    self.docker_rows.append([f'{t0:.3f}'] + line.split(','))
            except Exception as e:
                self.docker_rows.append([f'{t0:.3f}', 'ERROR', str(e), '', ''])
            self.stop_evt.wait(max(0.0, 1.0 - (time.time() - t0)))

    def _host(self):
        me = psutil.Process()
        me.cpu_percent(None)
        psutil.cpu_percent(None)
        pg_procs = {}
        while not self.stop_evt.wait(1.0):
            t = time.time()
            pg_cpu, pg_rss, alive = 0.0, 0, {}
            for p in psutil.process_iter(['name']):
                if p.info['name'] and p.info['name'].startswith('postgres'):
                    proc = pg_procs.get(p.pid, p)
                    try:
                        c = proc.cpu_percent(None)
                        if p.pid in pg_procs:      # sampel pertama tiap proses selalu 0
                            pg_cpu += c
                        pg_rss += proc.memory_info().rss
                        alive[p.pid] = proc
                    except psutil.Error:
                        pass
            pg_procs = alive
            vm = psutil.virtual_memory()
            self.host_rows.append([f'{t:.3f}', psutil.cpu_percent(None), round(vm.used / 2**20, 1),
                                   round(pg_cpu, 1), round(pg_rss / 2**20, 1), len(alive),
                                   me.cpu_percent(None), round(me.memory_info().rss / 2**20, 1)])


# ---------------------------------------------------------------- satu run

def run_scenario(pattern, load, downtime, iteration, tag='', save=True):
    cfg = PATTERNS[pattern]
    run_id = f"{cfg['slug']}_L{load}_D{downtime}_I{iteration}{('_' + tag) if tag else ''}"
    outdir = RESULTS_DIR / run_id
    outdir.mkdir(parents=True, exist_ok=True)
    print(f"\n=== {run_id}: {pattern} | beban {load} | downtime {downtime}s | iterasi {iteration} ===",
          flush=True)

    reset_databases()
    start_services(cfg['mode'])
    time.sleep(2)

    mon = ResourceMonitor(outdir)
    mon.start()
    time.sleep(2)   # baseline sebelum beban

    req_rows = []          # (idx, student_id, t_send, latency_s, status)
    req_lock = threading.Lock()

    def send(i, student_id):
        t0 = time.time()
        status = None
        try:
            status = requests.post(cfg['url'], json={'student_id': student_id, 'amount': 1000},
                                   timeout=HTTP_TIMEOUT).status_code
        except requests.RequestException as e:
            status = type(e).__name__
        lat = time.time() - t0
        with req_lock:
            req_rows.append((i, student_id, f'{t0:.6f}', f'{lat:.6f}', status))

    t_marks = {}

    def load_generator():
        t_marks['load_start'] = time.time()
        with concurrent.futures.ThreadPoolExecutor(max_workers=CONCURRENT_WORKERS) as ex:
            futs = []
            for i in range(load):
                sid = f"NIM_{cfg['slug']}_{load}_D{downtime}_Iter{iteration}_{i}"
                futs.append(ex.submit(send, i, sid))
                time.sleep(SUBMIT_INTERVAL)
            t_marks['submit_end'] = time.time()
            for f in futs:
                f.result()
        t_marks['load_end'] = time.time()

    lg = threading.Thread(target=load_generator)
    lg.start()
    while 'load_start' not in t_marks:
        time.sleep(0.001)

    # ---- fault injection (downtime 0 = tanpa fault, untuk e2e kondisi normal)
    t_stop_cmd = t_stop = t_start = t_start_ret = t_ready = t_consumer = t_recovered = None
    if downtime > 0:
        time.sleep(max(0.0, t_marks['load_start'] + CHAOS_DELAY - time.time()))
        print(f"[!] docker stop academic_service (downtime {downtime}s)", flush=True)
        t_stop_cmd = time.time()
        sh(['docker', 'stop', 'academic_service'])
        t_stop = time.time()
        time.sleep(max(0.0, t_stop + downtime - time.time()))
        t_start = time.time()
        sh(['docker', 'start', 'academic_service'])
        t_start_ret = time.time()
        print(f"[+] docker start academic_service (stop butuh {t_stop - t_stop_cmd:.2f}s)", flush=True)

        t_ready = wait_http('http://localhost:5002/health', 60)
        if cfg['mode'] == '2':
            t_consumer = wait_partitions_assigned(t_start, 120)
            # Recovery: dari docker start sampai semua payment yang sudah tercatat di finance
            # juga sudah aktif di academic (backlog habis). Finance dibaca dulu, lalu academic.
            while time.time() - t_start < RECOVERY_TIMEOUT:
                f_cnt = q('finance_db', "SELECT COUNT(*) FROM payments")[0][0]
                a_cnt = q('academic_db', "SELECT COUNT(*) FROM students WHERE krs_status='AKTIF'")[0][0]
                if f_cnt > 0 and a_cnt >= f_cnt:
                    t_recovered = time.time()
                    break
                time.sleep(POLL)

    lg.join()

    # tunggu sinkronisasi akhir (Outbox) lalu jeda singkat agar pengiriman ulang terlambat tercatat
    notes = []
    if cfg['mode'] == '2':
        t0 = time.time()
        while time.time() - t0 < RECOVERY_TIMEOUT:
            f_cnt = q('finance_db', "SELECT COUNT(*) FROM payments")[0][0]
            a_cnt = q('academic_db', "SELECT COUNT(*) FROM students WHERE krs_status='AKTIF'")[0][0]
            if a_cnt >= f_cnt:
                break
            time.sleep(POLL)
        else:
            notes.append('final sync timeout')
    time.sleep(3)
    mon.stop()

    # ---- metrik
    finance_count = q('finance_db', "SELECT COUNT(*) FROM payments")[0][0]
    academic_count = q('academic_db', "SELECT COUNT(*) FROM students WHERE krs_status='AKTIF'")[0][0]
    data_loss = finance_count - academic_count
    loss_pct = data_loss / finance_count * 100 if finance_count else 0.0

    lats = [float(r[3]) for r in req_rows]
    http_ok = sum(1 for r in req_rows if r[4] == 200)
    avg_lat = float(np.mean(lats) * 1000) if lats else None
    p95_lat = float(np.percentile(lats, 95) * 1000) if lats else None

    consumed = q('academic_db', "SELECT id, outbox_id, student_id, extract(epoch FROM received_at) "
                                "FROM consumed_events ORDER BY id")
    dup = len(consumed) - len({c[1] for c in consumed}) if cfg['mode'] == '2' else None

    # e2e: waktu commit di finance -> efek tercatat di academic (keduanya jam PostgreSQL yang sama)
    e2e = []   # (key, student_id, created_epoch, applied_epoch, e2e_ms, held)
    if cfg['mode'] == '2':
        first_recv = {}
        for _, oid, sid, rcv in consumed:
            if oid not in first_recv or rcv < first_recv[oid][1]:
                first_recv[oid] = (sid, float(rcv))
        for oid, created in q('finance_db', "SELECT id, extract(epoch FROM created_at) FROM outbox"):
            if oid in first_recv:
                sid, rcv = first_recv[oid]
                e2e.append((oid, sid, float(created), rcv))
    else:
        applied = dict(q('academic_db', "SELECT student_id, extract(epoch FROM updated_at) FROM students"))
        for pid, sid, created in q('finance_db', "SELECT id, student_id, extract(epoch FROM created_at) "
                                                 "FROM payments"):
            if sid in applied:
                e2e.append((pid, sid, float(created), float(applied[sid])))
    e2e = [(k, s, c, a, (a - c) * 1000, t_stop_cmd is not None and t_stop_cmd <= c <= t_start_ret)
           for k, s, c, a in e2e]

    all_ms = [r[4] for r in e2e]
    normal_ms = [r[4] for r in e2e if not r[5]]
    held_ms = [r[4] for r in e2e if r[5]]
    e2e_m, e2e_sd = mean_sd(all_ms)
    n_m, n_sd = mean_sd(normal_ms)
    h_m, h_sd = mean_sd(held_ms)

    svc_events = q('academic_db', "SELECT id, event, detail, extract(epoch FROM at) FROM service_events ORDER BY id")

    # ---- data mentah
    write_csv(outdir / 'requests.csv', ['idx', 'student_id', 't_send_epoch', 'latency_s', 'status'],
              sorted(req_rows))
    write_csv(outdir / 'e2e.csv', ['key', 'student_id', 'created_epoch', 'applied_epoch', 'e2e_ms', 'held'],
              [(k, s, f'{c:.6f}', f'{a:.6f}', f'{m:.3f}', int(h)) for k, s, c, a, m, h in e2e])
    write_csv(outdir / 'consumed_events.csv', ['id', 'outbox_id', 'student_id', 'received_epoch'], consumed)
    write_csv(outdir / 'service_events.csv', ['id', 'event', 'detail', 'at_epoch'], svc_events)

    def rel(t):
        return None if t is None or t_start is None else round(t - t_start, 4)

    timeline = {
        'run_id': run_id, 'pattern': pattern, 'load': load, 'downtime_sec': downtime,
        'iteration': iteration, 'workers': CONCURRENT_WORKERS, 'submit_interval': SUBMIT_INTERVAL,
        'chaos_delay': CHAOS_DELAY, 'http_timeout': HTTP_TIMEOUT, 'poll': POLL,
        'epoch': {'load_start': t_marks['load_start'], 'submit_end': t_marks.get('submit_end'),
                  'load_end': t_marks['load_end'], 'stop_cmd': t_stop_cmd, 'stopped': t_stop,
                  'start_cmd': t_start, 'start_returned': t_start_ret, 'service_ready': t_ready,
                  'consumer_ready': t_consumer, 'recovered': t_recovered},
        'relative_to_start_cmd': {'service_ready': rel(t_ready), 'consumer_ready': rel(t_consumer),
                                  'recovered': rel(t_recovered)},
        'notes': notes,
    }
    (outdir / 'timeline.json').write_text(json.dumps(timeline, indent=2))

    row = dict(
        run_id=run_id, scenario_name=pattern, load_level=load, downtime_sec=downtime, iteration=iteration,
        total_requests=load, http_ok_count=http_ok, finance_success_count=finance_count,
        academic_active_count=academic_count, data_loss_count=data_loss, data_loss_percentage=loss_pct,
        duplicate_count=dup, avg_latency_ms=avg_lat, p95_latency_ms=p95_lat,
        t_load_start=ts(t_marks['load_start']), t_load_end=ts(t_marks['load_end']),
        t_stop=ts(t_stop) if t_stop else None, t_start=ts(t_start) if t_start else None,
        actual_downtime_sec=(t_start - t_stop) if t_start else None,
        effective_outage_sec=(t_ready - t_stop_cmd) if t_ready else None,
        service_ready_sec=rel(t_ready), consumer_ready_sec=rel(t_consumer),
        recovery_from_restart_sec=rel(t_recovered),
        e2e_mean_ms=e2e_m, e2e_sd_ms=e2e_sd, e2e_normal_mean_ms=n_m, e2e_normal_sd_ms=n_sd,
        e2e_held_mean_ms=h_m, e2e_held_sd_ms=h_sd, e2e_held_count=len(held_ms),
        raw_dir=str(outdir.relative_to(BASE_DIR)), notes='; '.join(notes) or None,
    )
    if save:
        cols = ', '.join(row)
        q('finance_db', f"INSERT INTO experiment_results_v2 ({cols}) VALUES ({', '.join(['%s'] * len(row))})",
          list(row.values()), fetch=False)

    print(f"--- {run_id}: loss {data_loss}/{finance_count} ({loss_pct:.2f}%), dup {dup}, "
          f"avg {avg_lat:.2f} ms, p95 {p95_lat:.2f} ms, downtime aktual {(t_start - t_stop) if t_start else 0:.2f}s, "
          f"ready {rel(t_ready)}s, consumer {rel(t_consumer)}s, recovery {rel(t_recovered)}s, "
          f"e2e {e2e_m if e2e_m is None else round(e2e_m, 1)} ms", flush=True)
    return row


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--load', type=int, default=LOAD)
    ap.add_argument('--downtimes', type=int, nargs='+', default=DOWNTIMES)
    ap.add_argument('--iterations', type=int, default=ITERATIONS)
    ap.add_argument('--patterns', nargs='+', default=list(PATTERNS), choices=list(PATTERNS))
    ap.add_argument('--tag', default='', help='akhiran run_id, mis. "smoke"')
    ap.add_argument('--no-save', action='store_true', help='jangan simpan ke experiment_results_v2')
    args = ap.parse_args()

    done = {r[0] for r in q('finance_db', "SELECT run_id FROM experiment_results_v2")}
    for downtime in args.downtimes:
        for it in range(1, args.iterations + 1):
            for pattern in args.patterns:
                run_id = f"{PATTERNS[pattern]['slug']}_L{args.load}_D{downtime}_I{it}" + \
                         (f"_{args.tag}" if args.tag else '')
                if run_id in done:
                    print(f"[=] {run_id} sudah ada, dilewati")
                    continue
                run_scenario(pattern, args.load, downtime, it, tag=args.tag, save=not args.no_save)
                time.sleep(3)
    print("\n[OK] Selesai. Data: tabel experiment_results_v2 dan folder results/v2/")


if __name__ == '__main__':
    main()
