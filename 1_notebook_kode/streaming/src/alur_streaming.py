"""Alur streaming: baca landing/, saring, beri topik, hitung per jam, simpan ke Parquet dan Postgres."""
import os

from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, LongType, StringType, StructField, StructType

from spark_session import P, load_config, tulis_postgres
from text_utils import bersihkan_teks, tokenisasi
from topik import TANPA_TOPIK, tetapkan_topik

LANDING = P("landing")
CHECKPOINT = P("keluaran", "checkpoint")
KELUARAN = P("keluaran", "stream_topik_jam")
TABEL = "mart.stream_topik_jam"
KOLOM_KONTRAK = ["window_start", "window_end", "topik_label", "n_komentar"]

# format file landing dari replay.py dan poller.py, username sudah di-hash
SKEMA = StructType([
    StructField("id", StringType()),
    StructField("post_id", StringType()),
    StructField("created_utc", LongType()),
    StructField("author_hash", StringType()),
    StructField("is_bot", BooleanType()),
    StructField("body", StringType()),
])


def saring(df, cfg):
    """Buang bot, komentar terhapus, dan teks kosong, sama seperti notebook 02.
    Spam isi identik >= 10 kali tidak dicek di sini karena tidak bisa dilihat per baris."""
    bot = F.coalesce(F.col("is_bot"), F.lit(False)) | F.coalesce(
        F.col("author_hash").isin(cfg["bot_tambahan"]), F.lit(False))
    return (df.filter(F.col("id").isNotNull() & F.col("created_utc").isNotNull() & F.col("body").isNotNull())
              .filter(~bot & ~F.col("body").isin("[removed]", "[deleted]"))
              .withColumn("teks_bersih", bersihkan_teks("body"))
              .filter(F.length("teks_bersih") > 0))


def beri_topik_komentar(df, spark):
    """Topik komentar mengikuti topik post-nya. Jika post belum dikenal, gunakan LDA dari teks komentar.
    Kolom antara dipertahankan agar dapat diperiksa di notebook."""
    post = (spark.read.parquet(P("bahan", "doc_topic.parquet")).filter("model = 'lda'")
            .select("post_id", F.col("topik_label").alias("topik_post")))
    d = (tetapkan_topik(tokenisasi(df, "teks_bersih")).withColumnRenamed("topik_label", "topik_lda")
         .join(F.broadcast(post), "post_id", "left"))
    return (d.withColumn("sumber_topik", F.when(F.col("topik_post").isNotNull(), "post")
                         .when(F.col("topik_lda") == TANPA_TOPIK, "tidak ada").otherwise("lda"))
             .withColumn("topik_label", F.coalesce("topik_post", "topik_lda")))


def rincian(df, spark, cfg):
    """Saring dan beri topik, termasuk semua kolom antara."""
    return beri_topik_komentar(saring(df, cfg).withColumn("event_time", F.timestamp_seconds("created_utc")), spark)


def olah(df, spark, cfg):
    """Sama dengan rincian(), tetapi hanya kolom yang perlu dihitung. Digunakan juga untuk pembanding batch."""
    return rincian(df, spark, cfg).select("id", "event_time", "topik_label", "sumber_topik")


def per_jendela(df, cfg):
    tz = cfg["zona_waktu"]
    return (df.groupBy(F.window("event_time", cfg["streaming"]["window"]), "topik_label")
              .agg(F.count("*").cast("int").alias("n_komentar"))
              .select(F.from_utc_timestamp("window.start", tz).alias("window_start"),
                      F.from_utc_timestamp("window.end", tz).alias("window_end"),
                      "topik_label", "n_komentar"))


def baca_hasil(spark):
    return spark.read.parquet(KELUARAN).select(*KOLOM_KONTRAK)


def mulai(spark, ke_postgres=True, trigger="2 seconds"):
    """Mulai query streaming."""
    cfg = load_config()
    s = cfg["streaming"]
    os.makedirs(LANDING, exist_ok=True)

    aliran = spark.readStream.schema(SKEMA).option("maxFilesPerTrigger", s["file_per_batch"]).json(LANDING)
    berlabel = (olah(aliran, spark, cfg)
                .withWatermark("event_time", s["watermark"])
                .dropDuplicatesWithinWatermark(["id"]))     # komentar ganda dihitung sekali
    agregat = per_jendela(berlabel, cfg)

    def simpan(batch, batch_id):
        batch.persist()
        n = batch.count()
        if n:
            # satu folder per batch, jadi batch yang diulang menimpa hasil lama
            batch.coalesce(1).write.mode("overwrite").parquet(os.path.join(KELUARAN, f"batch_id={batch_id}"))
            if ke_postgres:
                tulis_postgres(baca_hasil(batch.sparkSession), TABEL)
            r = batch.agg(F.min("window_start"), F.sum("n_komentar")).first()
            print(f"batch {batch_id:>3}: jendela mulai {r[0]:%d %b %H:%M} WIB, {n} topik, {r[1]} komentar", flush=True)
        batch.unpersist()

    return (agregat.writeStream.outputMode("append").foreachBatch(simpan)
            .option("checkpointLocation", CHECKPOINT)
            .trigger(processingTime=trigger).start())
