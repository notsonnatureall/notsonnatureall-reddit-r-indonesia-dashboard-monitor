"""SparkSession, path, dan tulis Postgres untuk folder streaming/."""
import os

import yaml
from pyspark.sql import SparkSession

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PG_URL = f"jdbc:postgresql://{os.environ.get('PG_HOST', 'postgres')}:5432/abd"
PG_PROPS = {"user": "abd", "password": "abd123", "driver": "org.postgresql.Driver"}


def P(*bagian):
    """Path di dalam folder streaming/, contoh P("bahan", "doc_topic.parquet")."""
    return os.path.join(ROOT, *bagian)


def load_config():
    with open(P("config.yaml"), encoding="utf-8") as f:
        return yaml.safe_load(f)


def get_spark(app_name="abd-streaming"):
    cfg = load_config()["spark"]
    spark = (SparkSession.builder.appName(app_name).master("local[*]")
             .config("spark.driver.memory", cfg["driver_memory"])
             .config("spark.sql.shuffle.partitions", cfg["shuffle_partitions"])
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.jars", P("jars", "postgresql-42.7.4.jar"))
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def tulis_postgres(df, tabel):
    """Ganti isi tabel (TRUNCATE lalu isi), struktur tabelnya dipertahankan."""
    (df.write.option("truncate", "true").jdbc(PG_URL, tabel, mode="overwrite", properties=PG_PROPS))
