"""Model topik terpilih dan labelnya, dipakai notebook 03 dan 06.

Contoh:
    df = tokenisasi(df.withColumn("teks_bersih", bersihkan_teks(F.col("body"))), "teks_bersih")
    df = tetapkan_topik(df)

Nomor topik bisa berubah jika model dilatih ulang, jadi muat_model() mencocokkan label
dengan KATA_JANGKAR dan berhenti jika tidak cocok.
"""
import numpy as np
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DoubleType

from spark_session import P

LOKASI_MODEL = P("models", "topik_terpilih")
TANPA_TOPIK = "Tidak Terklasifikasi"      # topik_id -1, tidak ada kata yang dikenal model
KOLOM_BANTU = ["tokens_topik", "tf", "tfidf", "vec", "dist", "_arr"]

# label diberi setelah membaca kata teratas dan contoh judul
LABEL_TOPIK = {
    0: "Kota, Transportasi & Infrastruktur",
    1: "Politik, Ekonomi & Kebijakan",
    2: "Agama, Sejarah & Geopolitik",
    3: "Digital, Perbankan & Media Sosial",
    4: "Makanan & Minuman",
    5: "Kesehatan & Rumah Tangga",
    6: "Belanja, Gadget & Hiburan",
    7: "Hukum, Kriminal & Lalu Lintas",
    8: "Keluarga & Relasi",
    9: "Kerja & Pendidikan",
}
KATA_JANGKAR = {                          # dicek di cek_label()
    0: ["kota", "kereta", "transportasi", "macet", "stasiun", "krl"],
    1: ["prabowo", "presiden", "pajak", "ekonomi", "korupsi", "anggaran"],
    2: ["agama", "islam", "muslim", "perang", "israel", "belanda"],
    3: ["ai", "akun", "bank", "internet", "google", "qris"],
    4: ["makanan", "nasi", "ayam", "kopi", "goreng", "indomie"],
    5: ["dokter", "sakit", "bpjs", "obat", "kesehatan", "mandi"],
    6: ["game", "barang", "toko", "laptop", "film", "iphone"],
    7: ["polisi", "korban", "pelaku", "parkir", "ormas", "penjara"],
    8: ["keluarga", "orangtua", "menikah", "istri", "anaknya", "perempuan"],
    9: ["pekerjaan", "gaji", "perusahaan", "kuliah", "kantor", "pendidikan"],
}
# label klaster K-Means untuk pembanding, beberapa klaster berisi sangat sedikit dokumen
LABEL_KMEANS = {
    0: "Campuran (klaster raksasa)",
    1: "Kapal & Militer Laut (klaster kecil)",
    2: "Kucing & Hewan (klaster kecil)",
    3: "AI & Media Sosial",
    4: "LGBT (klaster kecil)",
    5: "Kerja, Keluarga & Kehidupan",
    6: "Politik & Pemerintahan",
    7: "Belanja Online & Gadget",
    8: "Musik (klaster kecil)",
    9: "Campuran Inggris (klaster mini)",
}
JANGKAR_KMEANS = {
    0: ["jakarta", "bali", "bahasa", "video"],
    1: ["kapal", "kri", "laut", "carrier"],
    2: ["kucing", "hewan", "steril", "cat"],
    3: ["ai", "slop", "chatgpt", "buzzer"],
    4: ["gay", "lgbt", "lgbtq", "queer"],
    5: ["kerja", "pekerjaan", "gaji", "orangtua"],
    6: ["prabowo", "jokowi", "presiden", "partai"],
    7: ["hp", "laptop", "shopee", "toko"],
    8: ["lagu", "band", "musik", "album"],
    9: ["intelligence", "canadian", "bloomberg", "phd"],
}


def kata_teratas(model, n=25):
    """Kata dan bobot teratas tiap topik, urut dari bobot terbesar."""
    kosakata = next(s for s in model.stages if hasattr(s, "vocabulary")).vocabulary
    akhir = model.stages[-1]
    if hasattr(akhir, "describeTopics"):                                     # LDA
        baris = sorted(akhir.describeTopics(n).collect(), key=lambda r: r.topic)
        return [[(kosakata[i], float(b)) for i, b in zip(r.termIndices, r.termWeights)] for r in baris]
    return [[(kosakata[i], float(c[i])) for i in np.argsort(-c)[:n]]         # K-Means
            for c in akhir.clusterCenters()]


def cek_label(model, label, jangkar, minimal=3):
    """Cek minimal ada `minimal` kata jangkar di 25 kata teratas tiap topik."""
    teratas = kata_teratas(model, 25)
    salah = []
    if len(label) != len(teratas):
        salah.append(f"jumlah label {len(label)} != jumlah topik {len(teratas)}")
    for i, kata in enumerate(teratas):
        cocok = set(jangkar.get(i, [])) & {w for w, _ in kata}
        if len(cocok) < minimal:
            salah.append(f"topik {i} ({label.get(i)}): kata teratas sekarang {[w for w, _ in kata[:10]]}")
    if salah:
        raise ValueError("Label topik tidak cocok dengan model. Perbarui LABEL_TOPIK dan KATA_JANGKAR di "
                         "src/topik.py:\n- " + "\n- ".join(salah))


_model = None


def muat_model(periksa=True):
    """Muat pipeline model terpilih, satu kali per sesi."""
    global _model
    if _model is None:
        _model = PipelineModel.load(LOKASI_MODEL)
        if periksa:
            cek_label(_model, LABEL_TOPIK, KATA_JANGKAR)
    return _model


def beri_topik(model, df, label):
    """Tambahkan topik_id, topik_label, dan prob dari model LDA atau K-Means."""
    d = model.transform(df)
    if "dist" in d.columns:                                  # LDA sudah punya peluang topik
        d = d.withColumn("_arr", vector_to_array("dist"))
    else:                                                    # K-Means tidak punya peluang, jadi dihitung dari
        pusat = np.array(model.stages[-1].clusterCenters())  # kebalikan jarak kuadrat ke tiap pusat klaster
        panjang = (pusat ** 2).sum(axis=1)

        def bobot(v):
            if v is None or v.numNonzeros() == 0:
                return [0.0] * len(pusat)
            jarak2 = np.maximum((v.values ** 2).sum() + panjang - 2 * pusat[:, v.indices] @ v.values, 1e-9)
            b = 1 / jarak2
            return [float(x) for x in b / b.sum()]
        d = d.drop("topik_id").withColumn("_arr", F.udf(bobot, ArrayType(DoubleType()))("vec"))

    d = d.withColumn("prob", F.array_max("_arr"))
    d = d.withColumn("topik_id", F.when(F.col("prob") > 0, F.expr("array_position(_arr, prob) - 1"))
                     .otherwise(-1).cast("int"))
    peta = F.create_map(*[F.lit(x) for kv in {-1: TANPA_TOPIK, **label}.items() for x in kv])
    return d.withColumn("topik_label", peta[F.col("topik_id")]).drop(*KOLOM_BANTU)


def tetapkan_topik(df):
    """Beri topik dengan model terpilih. df harus punya kolom `tokens`."""
    return beri_topik(muat_model(), df, LABEL_TOPIK)
