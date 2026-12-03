"""Eksperimen v1 (Tabel 2 naskah): 5 tingkat beban x 2 pola x 3 iterasi, outage 5 detik.

Logika eksperimen tidak diubah sejak run 23 Feb 2026; yang berubah hanya cara membaca
kredensial (config.py / .env). Service dijalankan sebagai subprocess (bukan container)
dan Academic Service dihentikan dengan terminate() (SIGTERM).

Jalankan dari root repo (path service relatif), dan matikan dulu container service v2
yang memakai port 5001/5002:
    docker compose -f infrastructure/docker-compose.yml stop finance_service academic_service
    venv/bin/python run_experiment.py
Hasil: tabel finance_db.experiment_results (satu baris per run, tanpa data mentah per request).
"""
import subprocess
import time
import requests
import psycopg2
import concurrent.futures
import sys
import numpy as np
import threading

from config import db_connect

# Konfigurasi Eksperimen
LOAD_VARIATIONS = [100, 500, 1000, 5000, 10000]
ITERATIONS = 3
CONCURRENT_WORKERS = 20

def get_finance_db():
    return db_connect('finance_db')

def get_academic_db():
    return db_connect('academic_db')

def reset_databases():
    f_conn = get_finance_db()
    f_cur = f_conn.cursor()
    f_cur.execute("TRUNCATE TABLE payments RESTART IDENTITY;")
    f_cur.execute("TRUNCATE TABLE outbox RESTART IDENTITY;")
    f_conn.commit()
    f_cur.close(); f_conn.close()

    a_conn = get_academic_db()
    a_cur = a_conn.cursor()
    a_cur.execute("TRUNCATE TABLE students RESTART IDENTITY;")
    a_conn.commit()
    a_cur.close(); a_conn.close()

def send_payment_request(url, student_id):
    start_time = time.time()
    try:
        requests.post(url, json={"student_id": student_id, "amount": 1000}, timeout=2)
        return time.time() - start_time
    except Exception:
        return time.time() - start_time

def run_scenario(scenario_name, endpoint_url, academic_mode, total_requests, iteration):
    print(f"\n=======================================================")
    print(f" EKSPERIMEN: {scenario_name} | Beban: {total_requests} | Iterasi: {iteration}")
    print(f"=======================================================")
    
    reset_databases()
    
    finance_proc = None
    academic_proc = None

    try:
        print(f"[*] Menyalakan Services...")
        finance_proc = subprocess.Popen([sys.executable, 'finance_service.py'])
        academic_proc = subprocess.Popen([sys.executable, 'academic_service.py', '--mode', academic_mode])
        time.sleep(3) 

        latencies = []
        
        print(f"[*] Mulai menembak {total_requests} request...")
        
        def load_generator():
            with concurrent.futures.ThreadPoolExecutor(max_workers=CONCURRENT_WORKERS) as executor:
                futures = []
                for i in range(total_requests):
                    student_id = f"NIM_{scenario_name.replace(' ','_')}_{total_requests}_Iter{iteration}_{i}"
                    futures.append(executor.submit(send_payment_request, endpoint_url, student_id))
                    time.sleep(0.05)
                for f in futures:
                    latencies.append(f.result())

        load_thread = threading.Thread(target=load_generator)
        load_thread.start()

        # 2. Chaos Engineering (Mematikan Layanan)
        time.sleep(3) 
        print("\n[!] [CHAOS] MEMATIKAN ACADEMIC SERVICE SECARA PAKSA!\n")
        academic_proc.terminate()
        academic_proc.wait()
        time.sleep(5) 
        
        # 3. Recovery (Menyalakan Layanan Kembali)
        print("\n[+] [RECOVERY] MENYALAKAN ACADEMIC SERVICE KEMBALI...\n")
        academic_proc = subprocess.Popen([sys.executable, 'academic_service.py', '--mode', academic_mode])
        
        load_thread.join()
        
        recovery_time_sec = 0.0
        # FILTER KUNCI: Hanya menghitung data milik iterasi saat ini
        iteration_pattern = f"%_Iter{iteration}_%" 

        if academic_mode == '2':
            print("[*] Mengukur Recovery Time (Tunggu sampai antrian Kafka habis)...")
            start_recovery = time.time()
            
            while True:
                f_conn = get_finance_db()
                f_cur = f_conn.cursor()
                # Hitung dengan filter
                f_cur.execute("SELECT COUNT(*) FROM payments WHERE student_id LIKE %s", (iteration_pattern,))
                f_count = f_cur.fetchone()[0]
                f_cur.close(); f_conn.close()

                a_conn = get_academic_db()
                a_cur = a_conn.cursor()
                # Hitung dengan filter
                a_cur.execute("SELECT COUNT(*) FROM students WHERE krs_status = 'AKTIF' AND student_id LIKE %s", (iteration_pattern,))
                a_count = a_cur.fetchone()[0]
                a_cur.close(); a_conn.close()

                if a_count >= f_count and f_count > 0:
                    recovery_time_sec = float(time.time() - start_recovery)
                    print(f"[✔] SINKRONISASI SELESAI! Waktu Pemulihan: {recovery_time_sec:.2f} detik")
                    break
                
                if time.time() - start_recovery > 90:
                    print("[-] Timeout menunggu sinkronisasi.")
                    recovery_time_sec = 90.0
                    break
                    
                time.sleep(0.5)

        # 4. Pengumpulan Hasil & Perhitungan Akhir (DENGAN FILTER)
        f_conn = get_finance_db()
        f_cur = f_conn.cursor()
        f_cur.execute("SELECT COUNT(*) FROM payments WHERE student_id LIKE %s", (iteration_pattern,))
        finance_count = f_cur.fetchone()[0]

        a_conn = get_academic_db()
        a_cur = a_conn.cursor()
        a_cur.execute("SELECT COUNT(*) FROM students WHERE krs_status = 'AKTIF' AND student_id LIKE %s", (iteration_pattern,))
        academic_count = a_cur.fetchone()[0]

        data_loss_count = finance_count - academic_count
        data_loss_percentage = float((data_loss_count / finance_count * 100) if finance_count > 0 else 0.0)
        
        avg_latency = float(np.mean(latencies) * 1000) if latencies else 0.0 
        p95_latency = float(np.percentile(latencies, 95) * 1000) if latencies else 0.0 

        # 5. Simpan ke tabel experiment_results
        f_cur.execute("""
            INSERT INTO experiment_results 
            (scenario_name, load_level, iteration, total_requests, finance_success_count, 
             academic_active_count, data_loss_count, data_loss_percentage, avg_latency_ms, p95_latency_ms, recovery_time_sec)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (scenario_name, total_requests, iteration, total_requests, finance_count, 
              academic_count, data_loss_count, data_loss_percentage, avg_latency, p95_latency, float(recovery_time_sec)))
        f_conn.commit()

        print(f"\n--- HASIL: Beban {total_requests}, Iterasi {iteration} ---")
        print(f"Data Loss      : {data_loss_count} data ({data_loss_percentage:.2f}%)")
        print(f"Avg Latency    : {avg_latency:.2f} ms")
        print(f"P95 Latency    : {p95_latency:.2f} ms")
        print(f"Recovery Time  : {recovery_time_sec:.2f} s")
        print("-----------------------------------------\n")

    except Exception as e:
        print(f"\n[!] TERJADI ERROR PADA SKENARIO: {str(e)}")
    
    finally:
        if finance_proc:
            finance_proc.terminate()
            finance_proc.wait()
        if academic_proc:
            academic_proc.terminate()
            academic_proc.wait()
        time.sleep(2) 

if __name__ == '__main__':
    print("[*] MEMULAI AUTOMATED CHAOS ENGINEERING TEST BED [*]")
    
    for load in LOAD_VARIATIONS:
        for it in range(1, ITERATIONS + 1):
            run_scenario("Dual-Write", "http://localhost:5001/pay/dual-write", "1", load, it)
            run_scenario("Outbox Pattern", "http://localhost:5001/pay/outbox", "2", load, it)
            
    print("\n[✔] SEMUA EKSPERIMEN SELESAI. Silakan ekspor tabel 'experiment_results' untuk jurnal Anda.")