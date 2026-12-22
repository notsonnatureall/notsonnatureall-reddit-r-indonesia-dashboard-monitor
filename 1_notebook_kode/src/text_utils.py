import csv
import os

from pyspark.ml.feature import RegexTokenizer, StopWordsRemover
from pyspark.sql import functions as F

try:                                   
    from spark_session import P
except ImportError:                   
    _ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

    def P(*bagian):
        return os.path.join(_ROOT, *bagian)

PENANDA = ["[deleted]", "[removed]", "[ Removed by moderator ]", "[ Removed by Reddit ]",
           "[image processing failed]"]
PANJANG_TOKEN_MIN = 2      
PANJANG_TOKEN_MAX = 25     
AMBANG_INGGRIS = 0.2 


def _baca_baris(nama):
    with open(P("resources", nama), encoding="utf-8") as f:
        return [b.strip() for b in f if b.strip()]


def _baca_kamus(nama):
    kamus = {}
    with open(P("resources", nama), encoding="utf-8", newline="") as f:
        for baris in csv.reader(f):
            if len(baris) >= 2 and baris[0] not in ("slang", "inggris"):
                kamus[baris[0].strip().lower()] = baris[1].strip().lower()
    return kamus


STOP_ID = _baca_baris("stopwords_id.txt")
STOP_EN = _baca_baris("stopwords_en.txt")
# untuk mendeteksi dokumen berbahasa Inggris
STOP_EN_DETEKSI = sorted({w for w in STOP_EN if len(w) >= 3})
KAMUS = {**_baca_kamus("en_id.csv"), **_baca_kamus("slang_id.csv")}   # jika bentrok, gunakan slang


AKSEN_DARI = "áàâäãåāéèêëēíìîïīóòôöõōúùûüūçñ"
AKSEN_KE = "aaaaaaaeeeeeiiiiioooooouuuuucn"


def _seragamkan(kolom):
    """Ubah ke huruf kecil, buang aksen dan karakter tak terlihat.
    Menggunakan fungsi bawaan Spark karena UDF Python lambat untuk jutaan baris."""
    e = F.lower(kolom)
    e = F.translate(e, AKSEN_DARI, AKSEN_KE)                 # é jadi e
    e = F.regexp_replace(e, "[\\u200b\\u200c\\u200d\\ufeff]", "")   # karakter tak terlihat
    return e


POLA = [
    (r"&#?[a-z0-9]+;", " "),
    (r"\[view poll\]\([^)]*\)", " "),
    (r"\[([^\]]*)\]\([^)]*\)", "$1"),
    (r"(https?://|www\.)\S+", " "),
    *[(r"(?i)\Q" + p + r"\E", " ") for p in PENANDA],
    (r"(?<![a-z0-9])/?[ur]/[a-z0-9_-]+", " "),
    (r"[@#][a-z0-9_]+", " "),
    (r"[\p{So}\x{1F3FB}-\x{1F3FF}\x{FE0F}\x{200D}\x{20E3}]", " "),
    (r"(?<![a-z0-9])[:;=]['’]?-?[)(\]\[dpo3/\\|*]+(?![a-z0-9])", " "),
    (r"(?<![a-z0-9])x+d+(?![a-z0-9])", " "),
    (r"<+/?3+(?![0-9])", " "),
    (r"\^[_.\-]?\^", " "),
    (r"(?<![a-z0-9])(t[_.]t|o[_.]o|-[_.]+-|>[_.]+<)(?![a-z0-9])", " "),
    (r"['’]", ""),
    (r"[^a-z\s]", " "),
    (r"\b(?:wk){2,}w?k?\b", " "),
    (r"\b(?:ha){2,}h?\b|\b(?:he){2,}h?\b|\b(?:hi){2,}h?\b", " "),
    (r"ng{3,}", "ngg"),
    (r"([a-z])\1{2,}", "$1"),
    (r"\s+", " "),
]


def bersihkan_teks(col):
    """Bersihkan teks: huruf kecil, tanpa URL, emoji, angka, dan simbol.
    Slang, terjemahan, dan stopword dikerjakan di tokenisasi()."""
    e = _seragamkan(F.col(col) if isinstance(col, str) else col)
    for pola, pengganti in POLA:
        e = F.regexp_replace(e, pola, pengganti)
    return F.trim(e)


def tokenisasi(df, input_col):
    """Pecah teks jadi kata, ganti slang dan kata Inggris lewat kamus, lalu buang stopword.

    Hasilnya kolom `tokens` dan `rasio_inggris`, yaitu porsi kata tugas Inggris
    (the, and, you, ...) sebelum diterjemahkan.
    """
    tok = RegexTokenizer(inputCol="_in", outputCol="_tok", pattern=r"\s+", gaps=True,
                         minTokenLength=1, toLowercase=False)

    d = tok.transform(df.withColumn("_in", F.coalesce(F.col(input_col), F.lit("")))).drop("_in")

    d = d.withColumn(
        "rasio_inggris",
        F.size(F.filter("_tok", lambda t: t.isin(*STOP_EN_DETEKSI)))
        / F.greatest(F.size("_tok"), F.lit(1)))

    peta = F.create_map(*[F.lit(x) for kv in KAMUS.items() for x in kv])
    d = d.withColumn("_tok", F.transform("_tok", lambda t: F.coalesce(peta[t], t)))
    d = d.withColumn("_tok", F.filter(
        "_tok", lambda t: (F.length(t) >= PANJANG_TOKEN_MIN) & (F.length(t) <= PANJANG_TOKEN_MAX)))

    hapus = StopWordsRemover(inputCol="_tok", outputCol="tokens", caseSensitive=True,
                             stopWords=sorted(set(STOP_ID) | set(STOP_EN)))
    return hapus.transform(d).drop("_tok")
