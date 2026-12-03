Langkah Menjalankan Infrastruktur:
Langkah 1: Jalankan Docker Compose Buka terminal/command prompt di folder tersebut lalu ketik:

docker-compose up -d
*Tunggu sekitar 1-2 menit hingga semua container menyala dengan sempurna, terutama layanan `connect` (Debezium).*

**Langkah 2: Daftarkan Debezium Connector**
Setelah semua *container* jalan, kita harus memberitahu Debezium untuk "mengawasi" tabel `outbox` di database `finance_db`. Buka terminal baru dan jalankan perintah `curl` ini:

```bash
curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" http://localhost:8083/connectors/ -d '{
  "name": "outbox-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "tasks.max": "1",
    "database.hostname": "host.docker.internal",
    "database.port": "5432",
    "database.user": "postgres",
    "database.password": "testit123",
    "database.dbname": "finance_db",
    "topic.prefix": "unsoed_finance",
    "table.include.list": "public.outbox",
    "plugin.name": "pgoutput"
  }
}'

**Penjelasan Singkat Cara Kerjanya:**
1. Setiap kali kode Flask Anda (di *Finance Service*) melakukan `INSERT` ke tabel `outbox`, Debezium akan langsung mendeteksinya dalam hitungan milidetik.
2. Debezium akan membungkus pesan tersebut dan melemparnya ke Kafka di *topic* bernama `unsoed_finance.public.outbox`.
3. Nantinya, *Academic Service* Anda tinggal melakukan *subscribe/listen* ke *topic* Kafka tersebut.

Anda bisa menggunakan *tools* GUI untuk database seperti **DBeaver** atau **pgAdmin** (konek ke `localhost:5432` user `postgres`, pass `password`) untuk membuat tabel `payments` dan `outbox` seperti yang ada di dokumen panduan sebelumnya.

Apakah Docker di laptop/komputer Anda sudah siap untuk menjalankan skrip ini? Jika ada error saat menjalankan *compose*-nya, jangan ragu untuk menanyakannya ke saya!