"""Ambil komentar baru r/indonesia dari API Arctic Shift secara berkala, tulis ke landing/.

    python src/poller.py                    # tiap 10 menit, mulai dari 3 jam terakhir
    python src/poller.py --sekali           # satu kali ambil (uji coba)

Username langsung di-hash (SHA-256 + salt), yang asli tidak disimpan.
"""
import argparse
import hashlib
import json
import os
import time

import requests
import yaml

from landing import ROOT, jatuhkan

API = os.environ.get("ARCTIC_API", "https://arctic-shift.photon-reddit.com/api")
STATUS = os.path.join(ROOT, "keluaran", "poller_status.json")
BATAS = 100
BOTS = {"AutoModerator", "RemindMeBot", "sneakpeekbot", "WikiSummarizerBot", "B0tRank",
        "SaveVideo", "savevideobot", "same_post_bot", "RepostSleuthBot"}       # sama dengan ingest_bronze.py


def ubah(d, salt):
    a = d.get("author")
    hapus = a in (None, "[deleted]", "[removed]")
    return {"id": d["id"], "post_id": (d.get("link_id") or "").removeprefix("t3_"),
            "created_utc": int(float(d["created_utc"])),
            "author_hash": None if hapus else hashlib.sha256((salt + a).encode()).hexdigest(),
            "is_bot": (not hapus) and (a in BOTS or a.lower().endswith("bot")),
            "body": d.get("body")}


def ambil(sesi, sejak, terlihat):
    """Ambil komentar baru sejak waktu tertentu, 100 baris per halaman."""
    hasil = []
    while True:
        r = sesi.get(f"{API}/comments/search", timeout=60, params={
            "subreddit": "indonesia", "after": sejak - 1, "sort": "asc", "limit": BATAS})
        r.raise_for_status()
        data = r.json().get("data") or []
        baru = [d for d in data if d["id"] not in terlihat]
        terlihat.update(d["id"] for d in baru)
        hasil += baru
        if len(data) < BATAS:
            return hasil
        akhir = int(float(data[-1]["created_utc"]))
        sejak = akhir if akhir > sejak else akhir + 1
        time.sleep(1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--menit", type=float, default=10)
    ap.add_argument("--mundur-jam", type=float, default=3)
    ap.add_argument("--sekali", action="store_true")
    a = ap.parse_args()
    with open(os.path.join(ROOT, "config.yaml"), encoding="utf-8") as f:
        salt = yaml.safe_load(f)["salt_author"]
    sesi = requests.Session()

    status = {"sejak": int(time.time() - a.mundur_jam * 3600), "id": []}
    if os.path.exists(STATUS):
        with open(STATUS, encoding="utf-8") as f:
            status = json.load(f)

    while True:
        terlihat = set(status["id"])
        try:
            data = ambil(sesi, status["sejak"], terlihat)
        except (requests.RequestException, ValueError) as e:
            print(f"API gagal: {e}", flush=True)
            if a.sekali:
                raise SystemExit(1)
        else:
            if data:
                baris = [ubah(d, salt) for d in data]
                jatuhkan(baris, f"live_{time.strftime('%Y%m%d_%H%M%S', time.gmtime())}utc.jsonl")
                sejak = max(b["created_utc"] for b in baris)
                # simpan id di detik terakhir agar tidak terkirim lagi
                status = {"sejak": sejak, "id": [b["id"] for b in baris if b["created_utc"] == sejak]
                          + (status["id"] if sejak == status["sejak"] else [])}
                os.makedirs(os.path.dirname(STATUS), exist_ok=True)
                with open(STATUS, "w", encoding="utf-8") as f:
                    json.dump(status, f)
            print(f"{time.strftime('%H:%M:%S')} UTC: {len(data)} komentar baru", flush=True)
        if a.sekali:
            return
        time.sleep(a.menit * 60)


if __name__ == "__main__":
    main()
