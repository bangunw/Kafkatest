konfigurasi PostgreSQL lokal Anda secara manual agar Debezium bisa membaca log transaksi.

Buka file konfigurasi postgresql.conf di komputer Anda (Biasanya di C:\Program Files\PostgreSQL\15\data untuk Windows atau /etc/postgresql/15/main/ untuk Linux).

Cari baris wal_level (biasanya ada tanda # di depannya).

Ubah menjadi:
wal_level = logical

Simpan file tersebut.

Restart service PostgreSQL Anda (Penting!).

Perubahan saat mendaftarkan Debezium Connector
Nanti, saat Anda menjalankan perintah curl untuk mendaftarkan Debezium, pastikan mengubah database.hostname menjadi host.docker.internal agar Docker tahu dia harus mencari PostgreSQL di sistem host:

...
    "database.hostname": "host.docker.internal",
    ...

Silakan *restart* PostgreSQL Anda dan jalankan `docker-compose up -d` yang baru ini!