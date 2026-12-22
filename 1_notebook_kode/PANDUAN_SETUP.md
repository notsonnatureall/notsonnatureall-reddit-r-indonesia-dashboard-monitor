# Panduan setup Kelompok 1

Proyek ini menggunakan Spark 3.5.3 di Docker (image resmi Jupyter).

## 1. Pasang Docker Desktop (sekali saja)
1. Unduh dari https://www.docker.com/products/docker-desktop/ dan pasang.
2. Buka Docker Desktop dan tunggu sampai statusnya *Engine running*.
3. Di Settings > Resources, beri memori minimal 6 GB (jika laptop 8 GB RAM, beri 4 GB dan gunakan data `sample/`).

## 2. Ambil image Spark (sekali saja, ±1,5 GB)
```powershell
docker pull quay.io/jupyter/pyspark-notebook:spark-3.5.3
```

## 3. Taruh paket data
Ekstrak `data.zip` ke folder ini sampai strukturnya seperti berikut. Jangan gunakan `paket_data_v1.zip` karena belum memuat komentar Des 2023 - Des 2024.
```
1_notebook_kode/
├── config.yaml
├── src/
└── data/
    ├── bronze/posts/tahun_bulan=2023-12/...
    ├── bronze/comments/tahun_bulan=2023-12/...
    ├── bronze/_funnel.json
    └── sample/{posts,comments}/       <- hanya data Nov 2026, untuk uji coba
```

## 4. Jalankan Jupyter
Dari PowerShell, di dalam folder proyek:
```powershell
docker run --rm -it -p 8888:8888 -v "${PWD}:/home/jovyan/work" quay.io/jupyter/pyspark-notebook:spark-3.5.3
```
Buka tautan `http://127.0.0.1:8888/lab?token=...` yang muncul di terminal. Folder proyek ada di `work/`.

## 5. Membaca data di notebook
```python
import sys; sys.path.insert(0, "/home/jovyan/work/src")
from spark_session import get_spark
from pyspark.sql import functions as F

spark = get_spark()
posts = spark.read.parquet("/home/jovyan/work/data/bronze/posts")
comments = spark.read.parquet("/home/jovyan/work/data/bronze/comments")

# hanya satu bulan (cepat, karena data terpartisi per bulan)
nov = posts.filter(F.col("tahun_bulan") == "2026-11")
```

## 6. Aturan bersama
- Jangan ubah `data/bronze/`. Hasil olahan ditulis ke `data/silver/` atau `data/gold/`.
- Waktu sudah dalam WIB (`created_wib`, `tanggal`). Kolom `created_utc` tetap ada untuk keperluan streaming.
- Username sudah diganti `author_hash`. Jangan menggabungkan kembali dengan username asli.
- Baris terhapus dan bot di bronze baru ditandai (`is_removed`, `is_deleted`, `is_bot`, `author_deleted`). Pembuangannya di notebook 02.

## Alternatif tanpa Docker (Windows)
Python 3.10/3.11 + JDK 17 + `pip install pyspark==3.5.3 pyyaml pyarrow`. Untuk menulis Parquet di Windows, Spark butuh `winutils.exe` + `hadoop.dll` (Hadoop 3.3.x) di `C:\hadoop\bin` dan `HADOOP_HOME=C:\hadoop`. Apache tidak menyediakan file ini secara resmi, sehingga penggunaan Docker lebih disarankan.
