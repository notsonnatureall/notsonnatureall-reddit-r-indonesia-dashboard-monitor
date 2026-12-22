# Streaming komentar r/indonesia

Bahan, kode, dan hasil streaming ada di folder ini.

## Cara menjalankan

1. Buka Docker Desktop, tunggu sampai statusnya *Engine running*.
2. Di PowerShell, dari folder `streaming`:
   ```powershell
   docker compose up -d
   ```
3. Buka http://localhost:8890 (token: `abd`), lalu `notebooks/06_streaming.ipynb`.
4. Pilih Run > Run All Cells. Untuk 24 jam data, prosesnya sekitar 5 menit.
5. Setelah selesai, jalankan `docker compose down`. Data Postgres tetap tersimpan.

`RESET = True` mengosongkan `landing/` dan `keluaran/` setiap kali notebook dijalankan. Salin hasil yang ingin disimpan.

## Isi folder

| Folder / file | Isi |
|---|---|
| `notebooks/06_streaming.ipynb` | Menjalankan streaming dan menampilkan hasilnya, mulai dari sini |
| `src/alur_streaming.py` | Saring, topik, watermark, window, simpan |
| `src/replay.py` | Memutar ulang data Nov 2026, satu file per jam |
| `src/poller.py` | Mengambil komentar baru dari API (mode live) |
| `src/landing.py`, `src/spark_session.py` | Fungsi bantu |
| `src/topik.py`, `src/text_utils.py` | Salinan dari `src/` utama untuk topik dan pembersih teks |
| `models/topik_terpilih/` | Model LDA k=10 final (21 Des) |
| `resources/` | Stopword dan kamus |
| `bahan/` | Komentar Nov 2026 dan topik tiap post (`doc_topic`) |
| `landing/` | Tempat file masuk, terisi otomatis |
| `keluaran/` | Hasil: `stream_topik_jam.csv`, Parquet, grafik, `kecocokan_lda.csv`, checkpoint |
| `config.yaml` | Watermark, window, dan pengaturan lain |

## Alur

```
replay.py / poller.py -> landing/*.jsonl -> readStream
  -> saring bot, komentar terhapus, teks kosong
  -> topik: ikut topik post; post belum dikenal -> LDA
  -> watermark 2 jam, buang id ganda, window 1 jam
  -> Parquet + Postgres mart.stream_topik_jam
```

Kolom hasil: `window_start, window_end, topik_label, n_komentar` (WIB).

## Menghubungkan Metabase

Jika Metabase berjalan di Docker, gunakan host `host.docker.internal`, port `5433`, database `abd`, user `abd`, password `abd123`, tabel `mart.stream_topik_jam`.

## Mode live

Ubah `MODE = "live"` di sel pertama. Pada 23 Des 2026 API Arctic Shift membalas error 500, sehingga mode ini baru diuji dengan API tiruan. Periksa API terlebih dahulu:

```powershell
docker exec abd-stream-spark python src/poller.py --sekali
```

Jika berhasil, file baru akan muncul di `landing/`. Jendela 1 jam baru keluar setelah ada data yang lebih baru 2 jam, sehingga hasil live tidak langsung muncul.
