"""Rata-rata resource selama jendela beban (load_start..load_end) per run, lalu mean ± SD per pola.
Sumber: results/v2/<run_id>/docker_stats.csv, host_stats.csv, timeline.json."""
import csv, json, glob, os, re
import numpy as np

UNIT = {'B': 1/2**20, 'KiB': 1/1024, 'MiB': 1, 'GiB': 1024}
def mib(s):
    m = re.match(r'([\d.]+)\s*([KMG]?i?B)', s.split('/')[0].strip())
    return float(m.group(1)) * UNIT[m.group(2)]

KAFKA = {'unsoed_kafka', 'unsoed_zookeeper', 'unsoed_debezium_connect'}
APP = {'finance_service', 'academic_service'}
per_run = {}
for d in sorted(glob.glob('results/v2/*_L1000_*')):
    tl = json.load(open(f'{d}/timeline.json')); e = tl['epoch']
    a, b = e['load_start'], e['load_end']
    snaps = {}
    for r in csv.DictReader(open(f'{d}/docker_stats.csv')):
        t = float(r['t_epoch'])
        if a <= t <= b and r['name'] != 'ERROR':
            snaps.setdefault(t, {})[r['name']] = (float(r['cpu_perc'].rstrip('%')), mib(r['mem_usage']))
    def agg(names):
        cpu = [sum(v[0] for n, v in s.items() if n in names) for s in snaps.values()]
        mem = [sum(v[1] for n, v in s.items() if n in names) for s in snaps.values()]
        return np.mean(cpu), np.mean(mem)
    host = [r for r in csv.DictReader(open(f'{d}/host_stats.csv')) if a <= float(r['t_epoch']) <= b]
    per_run[os.path.basename(d)] = dict(
        pattern=tl['pattern'], n_docker=len(snaps), n_host=len(host),
        app=agg(APP), kafka=agg(KAFKA),
        pg_cpu=np.mean([float(r['pg_cpu_perc']) for r in host]),
        pg_rss=np.mean([float(r['pg_rss_mb']) for r in host]),
        host_cpu=np.mean([float(r['host_cpu_perc']) for r in host]),
        host_mem=np.mean([float(r['host_mem_used_mb']) for r in host]),
        loadgen_cpu=np.mean([float(r['loadgen_cpu_perc']) for r in host]))

def ms(xs): return f"{np.mean(xs):.1f} ± {np.std(xs, ddof=1):.1f}"
out = ["# Resource selama jendela beban (v2, n = 12 run per pola)", "",
       "CPU% docker = jumlah % per container (100% = 1 core; 4 vCPU = 400%). host_cpu = % seluruh host (100% = semua core).",
       "pg_rss = jumlah RSS proses PostgreSQL (shared memory ikut terhitung berulang, jadi batas atas).", "",
       "| Pola | Sampel docker/run | App CPU% | App MiB | Kafka+ZK+Connect CPU% | Kafka+ZK+Connect MiB | PostgreSQL CPU% | PostgreSQL RSS MiB | Host CPU% | Host RAM terpakai MiB | Load gen CPU% |",
       "|---|---|---|---|---|---|---|---|---|---|---|"]
for p in ['Dual-Write', 'Outbox Pattern']:
    R = [v for v in per_run.values() if v['pattern'] == p]
    out.append(f"| {p} | {ms([r['n_docker'] for r in R])} | {ms([r['app'][0] for r in R])} | {ms([r['app'][1] for r in R])} "
               f"| {ms([r['kafka'][0] for r in R])} | {ms([r['kafka'][1] for r in R])} | {ms([r['pg_cpu'] for r in R])} "
               f"| {ms([r['pg_rss'] for r in R])} | {ms([r['host_cpu'] for r in R])} | {ms([r['host_mem'] for r in R])} "
               f"| {ms([r['loadgen_cpu'] for r in R])} |")
open('results/v2/resources.md', 'w').write('\n'.join(out) + '\n')
print('\n'.join(out))
