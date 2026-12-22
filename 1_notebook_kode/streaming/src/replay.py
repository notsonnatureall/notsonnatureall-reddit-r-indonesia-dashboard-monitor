"""Putar ulang komentar Nov 2026, satu file per jam ke landing/.

    python src/replay.py                    # 24 jam pertama + 1 file data terlambat
    python src/replay.py --jam 48 --jeda 5  # 48 jam, jeda 5 detik antar file
"""
import argparse
import time

import pandas as pd

from landing import KOLOM, ROOT, jatuhkan


def ke_baris(df):
    df = df[KOLOM].astype(object)
    return df.where(df.notna(), None).to_dict("records")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--jam", type=int, default=24, help="jumlah jam yang diputar (0 = semua)")
    ap.add_argument("--jeda", type=float, default=3, help="detik antar file")
    ap.add_argument("--tanpa-telat", action="store_true", help="jangan kirim file data terlambat")
    a = ap.parse_args()

    kom = pd.read_parquet(f"{ROOT}/bahan/komentar_nov2026", columns=KOLOM)
    kom["jam"] = kom["created_utc"] // 3600 * 3600
    daftar = sorted(kom["jam"].unique())
    daftar = daftar[:a.jam] if a.jam else daftar
    print(f"replay {len(daftar)} jam, {kom['jam'].isin(daftar).sum():,} komentar", flush=True)

    for i, j in enumerate(daftar, 1):
        bagian = kom[kom["jam"] == j]
        nama = f"komentar_{pd.Timestamp(j, unit='s'):%Y%m%d_%H}utc.jsonl"
        jatuhkan(ke_baris(bagian), nama)
        print(f"[{i:>3}/{len(daftar)}] {nama}: {len(bagian)} baris", flush=True)
        time.sleep(a.jeda)

    if not a.tanpa_telat:
        # uji watermark: kirim lagi 50 komentar dari jam pertama dengan id baru
        jam1 = kom[(kom["jam"] == daftar[0]) & ~kom["is_bot"].fillna(False).astype(bool)
                   & kom["body"].str.contains("[a-zA-Z]{4}", na=False)]
        telat = jam1.head(50).copy()
        telat["id"] = "telat_" + telat["id"]
        jatuhkan(ke_baris(telat), "komentar_TERLAMBAT.jsonl")
        print(f"[telat] {len(telat)} baris dari jam pertama dikirim paling akhir", flush=True)
    print("replay selesai", flush=True)


if __name__ == "__main__":
    main()
