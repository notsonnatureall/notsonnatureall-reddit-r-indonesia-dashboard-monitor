"""Tulis file ke landing/, dipakai replay.py dan poller.py."""
import json
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LANDING = os.path.join(ROOT, "landing")
KOLOM = ["id", "post_id", "created_utc", "author_hash", "is_bot", "body"]


def jatuhkan(baris, nama):
    """File ditulis dengan nama berawalan titik (diabaikan Spark), lalu diganti namanya setelah selesai."""
    os.makedirs(LANDING, exist_ok=True)
    sementara = os.path.join(LANDING, "." + nama)
    with open(sementara, "w", encoding="utf-8") as f:
        for r in baris:
            f.write(json.dumps({k: r[k] for k in KOLOM}, ensure_ascii=False) + "\n")
    os.replace(sementara, os.path.join(LANDING, nama))
