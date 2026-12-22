"""SparkSession, path, dan koneksi Postgres."""
import os
import yaml
from pyspark.sql import SparkSession

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

PG_URL = "jdbc:postgresql://postgres:5432/abd"   # host "postgres" = service di docker-compose
PG_PROPS = {"user": "abd", "password": "abd123", "driver": "org.postgresql.Driver"}


def load_config():
    with open(os.path.join(ROOT, "config.yaml"), encoding="utf-8") as f:
        return yaml.safe_load(f)


def P(*bagian):
    """Path dari root proyek, contoh P("data", "bronze", "posts")."""
    return os.path.join(ROOT, *bagian)


def get_spark(app_name="abd-kelompok1", with_postgres=False):
    cfg = load_config()["spark"]
    b = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", cfg["driver_memory"])
        .config("spark.sql.shuffle.partitions", cfg["shuffle_partitions"])
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "zstd")
    )
    if with_postgres:
        # driver JDBC diunduh dari Maven saat pertama kali, butuh internet
        b = b.config("spark.jars.packages", "org.postgresql:postgresql:42.7.4")
    return b.getOrCreate()


def tulis_postgres(df, tabel, mode="overwrite"):
    """Tulis DataFrame Spark ke Postgres, contoh: tulis_postgres(df, "mart.mart_topik_harian")."""
    df.write.jdbc(PG_URL, tabel, mode=mode, properties=PG_PROPS)
