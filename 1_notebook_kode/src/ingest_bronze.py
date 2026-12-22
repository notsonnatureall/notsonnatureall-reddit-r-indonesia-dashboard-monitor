"""
Tahap bronze: JSONL mentah r/indonesia jadi Parquet. Isi teksnya belum dibersihkan.

  1. Baca file mentah di config.yaml, hanya kolom yang digunakan.
  2. Ubah created_utc ke WIB, buat kolom tanggal dan tahun_bulan.
  3. Filter periode proyek (WIB).
  4. Buang id duplikat, simpan versi yang terakhir diambil dari API.
  5. Hash username (SHA-256 + salt) jadi author_hash, username asli dibuang.
  6. Tandai baris terhapus dan bot. Baris ini baru dibuang di tahap silver.
  7. Simpan Parquet per tahun_bulan, sampel satu bulan, dan tabel funnel.

Jalankan dari root proyek:
    python src/ingest_bronze.py
"""
import glob
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from spark_session import ROOT, get_spark, load_config  # noqa: E402

from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    BooleanType, DoubleType, LongType, StringType, StructField, StructType,
)

BOTS = ["AutoModerator", "RemindMeBot", "sneakpeekbot", "WikiSummarizerBot",
        "B0tRank", "SaveVideo", "savevideobot", "same_post_bot", "RepostSleuthBot"]

META = StructType([StructField("retrieved_2nd_on", StringType())])

SCHEMA = {
    "posts": StructType([
        StructField("id", StringType()),
        StructField("created_utc", StringType()),
        StructField("retrieved_on", StringType()),
        StructField("_meta", META),
        StructField("author", StringType()),
        StructField("title", StringType()),
        StructField("selftext", StringType()),
        StructField("link_flair_text", StringType()),
        StructField("score", LongType()),
        StructField("num_comments", LongType()),
        StructField("upvote_ratio", DoubleType()),
        StructField("is_self", BooleanType()),
        StructField("domain", StringType()),
        StructField("over_18", BooleanType()),
        StructField("stickied", BooleanType()),
        StructField("distinguished", StringType()),
        StructField("removed_by_category", StringType()),
        StructField("_corrupt_record", StringType()),
    ]),
    "comments": StructType([
        StructField("id", StringType()),
        StructField("created_utc", StringType()),
        StructField("retrieved_on", StringType()),
        StructField("_meta", META),
        StructField("author", StringType()),
        StructField("body", StringType()),
        StructField("score", LongType()),
        StructField("link_id", StringType()),
        StructField("parent_id", StringType()),
        StructField("controversiality", LongType()),
        StructField("is_submitter", BooleanType()),
        StructField("stickied", BooleanType()),
        StructField("distinguished", StringType()),
        StructField("_corrupt_record", StringType()),
    ]),
}


def files_for(patterns):
    out = []
    for p in patterns:
        out += sorted(glob.glob(os.path.join(ROOT, p)))
    return [f for f in out if f.endswith(".jsonl")]


def main():
    cfg = load_config()
    spark = get_spark("ingest-bronze")
    spark.sparkContext.setLogLevel("ERROR")
    tz = cfg["zona_waktu"]
    mulai, akhir = cfg["periode"]["mulai"], cfg["periode"]["akhir"]
    salt = cfg["salt_author"]
    bronze = os.path.join(ROOT, cfg["output"]["bronze"])
    sample = os.path.join(ROOT, cfg["output"]["sample"])
    staging = os.path.join(ROOT, "data", "_staging")
    funnel = []

    for jenis in ["posts", "comments"]:
        t0 = time.time()
        files = files_for(cfg["raw"][jenis])
        print(f"\n=== {jenis}: {len(files)} file")
        for f in files:
            print("   ", os.path.relpath(f, ROOT))

        # 1. simpan ke staging agar JSON hanya dibaca sekali
        raw = (spark.read.schema(SCHEMA[jenis])
               .option("mode", "PERMISSIVE")
               .option("columnNameOfCorruptRecord", "_corrupt_record")
               .json(files)
               .withColumn("sumber_file", F.element_at(F.split(F.input_file_name(), "/"), -1)))
        raw.write.mode("overwrite").parquet(os.path.join(staging, jenis))
        raw = spark.read.parquet(os.path.join(staging, jenis))

        n_raw = raw.count()
        per_file = {r["sumber_file"]: r["count"] for r in raw.groupBy("sumber_file").count().collect()}
        n_corrupt = raw.filter(F.col("_corrupt_record").isNotNull()).count()

        # 2. waktu WIB
        df = (raw.filter(F.col("_corrupt_record").isNull() & F.col("id").isNotNull())
              .withColumn("created_utc", F.col("created_utc").cast("double").cast("long"))
              .filter(F.col("created_utc").isNotNull())
              .withColumn("created_wib", F.from_utc_timestamp(F.timestamp_seconds("created_utc"), tz))
              .withColumn("tanggal", F.to_date("created_wib"))
              .withColumn("tahun_bulan", F.date_format("created_wib", "yyyy-MM")))
        n_valid = df.count()

        # 3. filter periode
        df = df.filter((F.col("tanggal") >= F.lit(mulai)) & (F.col("tanggal") < F.lit(akhir)))
        n_period = df.count()

        # 4. buang id duplikat, simpan versi terbaru
        diambil = F.greatest(F.col("retrieved_on").cast("double"),
                             F.col("_meta.retrieved_2nd_on").cast("double"))
        w = Window.partitionBy("id").orderBy(diambil.desc_nulls_last(), F.col("sumber_file"))
        df = (df.withColumn("diambil_utc", diambil.cast("long"))
              .withColumn("_rn", F.row_number().over(w))
              .filter("_rn = 1").drop("_rn"))

        # 5. hash author, 6. penanda
        author_hapus = F.col("author").isNull() | F.col("author").isin("[deleted]", "[removed]")
        df = (df.withColumn("author_deleted", author_hapus)
              .withColumn("author_hash", F.when(author_hapus, None)
                          .otherwise(F.sha2(F.concat(F.lit(salt), F.col("author")), 256)))
              .withColumn("is_bot", F.col("author").isin(BOTS) | F.lower(F.col("author")).endswith("bot")))

        if jenis == "posts":
            df = (df.withColumn("is_removed",
                                F.col("removed_by_category").isNotNull()
                                | F.col("selftext").isin("[removed]", "[deleted]"))
                  .withColumn("selftext", F.when(F.col("selftext").isin("[removed]", "[deleted]"), None)
                              .otherwise(F.col("selftext")))
                  .select("id", "created_utc", "created_wib", "tanggal", "tahun_bulan", "author_hash",
                          "author_deleted", "is_bot", "title", "selftext", "link_flair_text", "score",
                          "num_comments", "upvote_ratio", "is_self", "domain", "over_18", "stickied",
                          "distinguished", "removed_by_category", "is_removed", "diambil_utc", "sumber_file"))
        else:
            df = (df.withColumn("is_removed", F.col("body") == "[removed]")
                  .withColumn("is_deleted", F.col("body") == "[deleted]")
                  .withColumn("post_id", F.regexp_replace("link_id", "^t3_", ""))
                  .select("id", "post_id", "link_id", "parent_id", "created_utc", "created_wib", "tanggal",
                          "tahun_bulan", "author_hash", "author_deleted", "is_bot", "body", "score",
                          "controversiality", "is_submitter", "stickied", "distinguished",
                          "is_removed", "is_deleted", "diambil_utc", "sumber_file"))

        out = os.path.join(bronze, jenis)
        df.repartition("tahun_bulan").write.mode("overwrite").partitionBy("tahun_bulan").parquet(out)
        df = spark.read.parquet(out)
        n_final = df.count()

        bulan = {r["tahun_bulan"]: r["count"] for r in df.groupBy("tahun_bulan").count().collect()}
        flags = df.agg(*[F.sum(F.col(c).cast("int")).alias(c) for c in
                         ["author_deleted", "is_bot", "is_removed"] + (["is_deleted"] if jenis == "comments" else [])]
                       ).first().asDict()

        funnel.append(dict(
            jenis=jenis, file=len(files), baris_mentah=n_raw, per_file=per_file,
            gagal_parse=n_corrupt, valid=n_valid, dalam_periode=n_period,
            di_luar_periode=n_valid - n_period, duplikat=n_period - n_final, bronze=n_final,
            penanda=flags, per_bulan=dict(sorted(bulan.items())),
            detik=round(time.time() - t0)))
        print(json.dumps(funnel[-1], indent=1, default=str)[:1500])

    # 7. sampel satu bulan (posts bulan itu + komentar ke post tersebut)
    bln = cfg["output"]["bulan_sample"]
    p = spark.read.parquet(os.path.join(bronze, "posts")).filter(F.col("tahun_bulan") == bln)
    c = spark.read.parquet(os.path.join(bronze, "comments")).filter(F.col("tahun_bulan") == bln)
    p.coalesce(1).write.mode("overwrite").parquet(os.path.join(sample, "posts"))
    c.coalesce(1).write.mode("overwrite").parquet(os.path.join(sample, "comments"))

    with open(os.path.join(bronze, "_funnel.json"), "w", encoding="utf-8") as f:
        json.dump(funnel, f, indent=1, default=str)
    print("\nSelesai. Funnel ->", os.path.join(cfg["output"]["bronze"], "_funnel.json"))
    spark.stop()


if __name__ == "__main__":
    main()
