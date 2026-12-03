"""Konfigurasi koneksi bersama. Kredensial dibaca dari environment variable
(PGHOST, PGPORT, PGUSER, PGPASSWORD) atau dari file .env di folder ini.
Password TIDAK boleh ditulis di kode."""
import os
from pathlib import Path


def _load_dotenv():
    env_file = Path(__file__).resolve().parent / '.env'
    if not env_file.exists():
        return
    for line in env_file.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith('#') or '=' not in line:
            continue
        key, val = line.split('=', 1)
        os.environ.setdefault(key.strip(), val.strip())


_load_dotenv()

PGHOST = os.environ.get('PGHOST', 'localhost')
PGPORT = int(os.environ.get('PGPORT', '5432'))
PGUSER = os.environ.get('PGUSER', 'postgres')
PGPASSWORD = os.environ.get('PGPASSWORD')
KAFKA_BOOTSTRAP = os.environ.get('KAFKA_BOOTSTRAP', 'localhost:9092')

if not PGPASSWORD:
    raise RuntimeError("PGPASSWORD belum di-set (environment variable atau file .env)")


def db_connect(database):
    import psycopg2
    return psycopg2.connect(host=PGHOST, port=PGPORT, user=PGUSER,
                            password=PGPASSWORD, database=database)
