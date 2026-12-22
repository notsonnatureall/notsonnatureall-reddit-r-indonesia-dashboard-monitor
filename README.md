# Pemantauan Topik dan Tren Diskusi r/indonesia

Proyek akhir mata kuliah Analisis Big Data, Kelompok 1, S1 Sains Data, Universitas Negeri Surabaya, 2026.

Sistem ini mengolah unggahan dan komentar subreddit r/indonesia periode 1 Desember 2023 sampai 30 November 2026 untuk menjawab tiga pertanyaan:

1. Topik apa saja yang dibicarakan, dan mana yang porsinya paling besar?
2. Topik mana yang diperkirakan naik dalam tujuh hari ke depan?
3. Seberapa andal perkiraan tersebut, dan kapan biasanya meleset?

## Hasil utama

| Pertanyaan | Hasil |
|---|---|
| Topik terbesar | Politik, Ekonomi & Kebijakan: 15,5% dari seluruh periode, 33,4% pada November 2026 |
| Perkiraan naik terbesar | Agama, Sejarah & Geopolitik: sekitar 8 unggahan lebih banyak dalam 7 hari |
| Kesalahan perkiraan (sMAPE) | Total unggahan 13,4%, total komentar 15,3% |
| Kesalahan per topik (sMAPE) | Unggahan 40,9%, komentar 71,3% |

Model topik yang dipakai adalah LDA dengan 10 topik, dan model perkiraannya Holt-Winters dengan musiman mingguan. Kesalahan per topik cukup besar, sehingga perkiraan per topik lebih tepat dipakai sebagai peringatan awal.

## Alur data

```
JSONL mentah
  -> bronze   109.989 unggahan dan 3.578.643 komentar        src/ingest_bronze.py
  -> silver   dokumen bersih: unggahan + maks. 200 komentar  notebook 02
  -> gold     topik tiap dokumen (71.586 dokumen)          notebook 03
  -> mart     jumlah harian per topik                      notebook 04
  -> mart     perkiraan 7 hari dan evaluasinya             notebook 05
  -> dashboard Metabase

Streaming: komentar per jam -> topik -> hitungan per jam   notebook 06
```

Teknologi: PySpark 3.5.3, Parquet, PostgreSQL 16, Metabase, dan Docker.

## Isi repositori

```
1_notebook_kode/
  notebooks/     notebook 02 sampai 05
  src/           ingest, pembersih teks, model topik, forecast
  resources/     stopword, kamus slang, kamus Inggris-Indonesia
  models/        model LDA terpilih
  streaming/     notebook 06 beserta kode dan hasilnya
  config.yaml, docker-compose.yml, PANDUAN_SETUP.md
2_data_mart/
  csv/ dan parquet/   isi yang sama dalam dua format
3_dashboard/          tangkapan layar dashboard (menyusul)
```

## Data mart

| Tabel | Isi |
|---|---|
| `mart_topik_harian` | Jumlah unggahan, komentar, akun unik, dan skor per topik per hari |
| `mart_forecast`, `mart_forecast_komentar` | Nilai aktual, prediksi, dan batas perkiraan per topik |
| `mart_evaluasi`, `mart_evaluasi_komentar` | MAE, RMSE, dan sMAPE per topik, model, dan jenis hari |
| `gold_doc_topic` | Topik tiap unggahan menurut LDA dan K-Means |
| `gold_topik_kata` | 25 kata kunci teratas tiap topik |
| `gold_perbandingan_model` | Ukuran mutu LDA, K-Means, dan pembagian acak |
| `stream_topik_jam` | Jumlah komentar per topik per jam dari streaming |

Tabel-tabel ini dapat langsung dibaca tanpa menjalankan notebook:

```python
import pandas as pd
mart = pd.read_parquet("2_data_mart/parquet/mart_topik_harian.parquet")
```

## Cara menjalankan

Kebutuhan: Docker Desktop dengan memori minimal 6 GB, serta data bronze (lihat bagian berikutnya).

1. Letakkan data bronze di `1_notebook_kode/data/bronze/`.
2. Nyalakan Spark, PostgreSQL, dan Metabase:
   ```powershell
   cd 1_notebook_kode
   docker compose up -d
   ```
3. Buka Jupyter di http://localhost:8888 (token `abd`), lalu jalankan notebook 02, 03, 04, dan 05 secara berurutan.
4. Buka Metabase di http://localhost:3000. Untuk koneksi database, gunakan host `postgres`, port `5432`, database `abd`, user `abd`, dan password `abd123`.

Notebook 04 menulis `mart_topik_harian` ke PostgreSQL. Tabel lain disimpan sebagai file di `data/gold/`, sehingga perlu dimuat ke PostgreSQL sebelum dipakai di Metabase.

Panduan lengkap ada di [PANDUAN_SETUP.md](1_notebook_kode/PANDUAN_SETUP.md). Streaming memakai Docker Compose tersendiri, dijelaskan di [README streaming](1_notebook_kode/streaming/README.md).

Kata sandi di atas hanya untuk Docker lokal dan perlu diganti jika database dibuka ke jaringan.

## Data yang tidak disertakan

| Data | Lokasi yang diharapkan | Dibutuhkan oleh |
|---|---|---|
| Data bronze (`data.zip`) | `1_notebook_kode/data/bronze/` | Notebook 02, 03, 04 |
| Komentar November 2026 | `1_notebook_kode/streaming/bahan/komentar_nov2026/` | Notebook 06 dan `replay.py` |

Keduanya memuat teks asli pengguna Reddit, sehingga tidak dipublikasikan di sini. Akses untuk keperluan akademik dapat diminta kepada anggota kelompok. Username telah diganti dengan hash dan tidak untuk dicocokkan kembali dengan akun aslinya.

## Keterbatasan

- Holt-Winters belum menangkap lonjakan dengan baik. Pada hari lonjakan, sMAPE per topik mencapai 72,5% untuk unggahan dan 108,0% untuk komentar.
- Topik saling tumpang tindih (silhouette LDA 0,005), dan beberapa label menggabungkan dua tema.
- Tabel penyaringan di notebook 02 berakhir di 72.267 dokumen, sedangkan pemodelan memakai 71.586 dokumen. Selisih 681 dokumen ini belum diselaraskan.
- Mode live pada streaming baru diuji dengan API tiruan.
