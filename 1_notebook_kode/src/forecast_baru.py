import warnings

import numpy as np
import pandas as pd
from statsmodels.tsa.holtwinters import ExponentialSmoothing

SEED = 42
MUSIM = 7
HARI_ID = ["Senin", "Selasa", "Rabu", "Kamis", "Jumat", "Sabtu", "Minggu"]
MODEL_NAMA = {"hw": "holt_winters", "naive": "seasonal_naive", "rata28": "rata28"}


# Metrik
def smape(a, f):
    """sMAPE (%). Penyebut minimal 1 agar aman untuk hari yang nilainya 0."""
    a, f = np.asarray(a, float), np.asarray(f, float)
    return float(100 * np.mean(2 * np.abs(a - f) / np.clip(np.abs(a) + np.abs(f), 1, None)))


def hitung_metrik(a, f):
    a, f = np.asarray(a, float), np.asarray(f, float)
    return {
        "mae": float(np.mean(np.abs(a - f))),
        "rmse": float(np.sqrt(np.mean((a - f) ** 2))),
        "smape": smape(a, f),
        "n_hari": int(len(a)),
    }


# Model
def _fit_hw(y: pd.Series):
    """Holt-Winters aditif, musiman 7 hari. None jika gagal fit."""
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            return ExponentialSmoothing(
                y.astype(float), trend="add", seasonal="add", seasonal_periods=MUSIM,
                initialization_method="estimated",
            ).fit()
    except Exception: 
        return None


def ramal_hw(y: pd.Series, h: int):
    """Ramal h hari ke depan. Hasil: prediksi (minimal 0) dan sigma residu."""
    fit = _fit_hw(y)
    if fit is None:  # gagal fit, gunakan pola 7 hari terakhir
        pola = y.iloc[-MUSIM:].to_numpy(float)
        pred = np.array([pola[i % MUSIM] for i in range(h)])
        return np.clip(pred, 0, None), float(y.std())
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        pred = fit.forecast(h).to_numpy(float)
    return np.clip(pred, 0, None), float(np.std(fit.resid))


def prediksi_rolling(series: pd.Series, tgl_uji, horizon: int = 7) -> pd.DataFrame:
    """
    Rolling-origin: tiap `horizon` hari HW dilatih ulang, lalu meramal `horizon` hari.
    Semua model hanya memakai data sebelum origin.
      - seasonal naive : nilai aktual t-7
      - rata28         : rata-rata 28 hari sebelum origin
    """
    series = series.astype(float).sort_index()
    tgl_uji = pd.Timestamp(tgl_uji)
    idx_uji = series.index[series.index >= tgl_uji]
    baris = []
    for i in range(0, len(idx_uji), horizon):
        blok = idx_uji[i:i + horizon]
        origin = blok[0]
        riwayat = series[series.index < origin]
        pred_hw, sigma = ramal_hw(riwayat, len(blok))
        rata28 = riwayat.iloc[-28:].mean()
        for h, (tgl, p) in enumerate(zip(blok, pred_hw), start=1):
            baris.append({
                "tanggal": tgl,
                "aktual": series[tgl],
                "hw": p,
                "naive": series.get(tgl - pd.Timedelta(days=7), np.nan),
                "rata28": rata28,
                "origin": origin,
                "h": h,
                "sigma": sigma,
            })
    df = pd.DataFrame(baris)
    df["batas_bawah"] = np.clip(df["hw"] - 1.96 * df["sigma"] * np.sqrt(df["h"]), 0, None)
    df["batas_atas"] = df["hw"] + 1.96 * df["sigma"] * np.sqrt(df["h"])
    return df


def prediksi_statis(series: pd.Series, tgl_uji) -> pd.DataFrame:
    """HW dilatih sekali lalu meramal seluruh periode uji."""
    series = series.astype(float).sort_index()
    tgl_uji = pd.Timestamp(tgl_uji)
    latih, uji = series[series.index < tgl_uji], series[series.index >= tgl_uji]
    pred, _ = ramal_hw(latih, len(uji))
    return pd.DataFrame({"tanggal": uji.index, "aktual": uji.to_numpy(), "hw_statis": pred})


# Segmentasi & evaluasi
def ambang_lonjakan(series: pd.Series, k: float = 2.0, jendela: int = 28) -> pd.Series:
    """
    Ambang lonjakan = rata-rata + k*sigma dari `jendela` hari sebelumnya.
    Jendelanya bergulir karena level harian bergeser antar periode. Dengan ambang tetap,
    banyak hari biasa ikut terhitung lonjakan.
    """
    g = series.astype(float).sort_index().shift(1)
    return g.rolling(jendela).mean() + k * g.rolling(jendela).std()


def beri_segmen(pred: pd.DataFrame, ambang: pd.Series) -> pd.DataFrame:
    pred = pred.copy()
    pred["hari"] = pred["tanggal"].dt.dayofweek.map(dict(enumerate(HARI_ID)))
    pred["ambang"] = pred["tanggal"].map(ambang)
    pred["lonjakan"] = pred["aktual"] > pred["ambang"]
    return pred


def tabel_evaluasi(pred: pd.DataFrame, topik_label: str) -> pd.DataFrame:
    """Susun baris mart_evaluasi untuk satu topik."""
    segmen = {
        "semua": pred,
        "normal": pred[~pred["lonjakan"]],
        "lonjakan": pred[pred["lonjakan"]],
    }
    for hari in HARI_ID:
        segmen[hari] = pred[pred["hari"] == hari]
    baris = []
    for nama_seg, d in segmen.items():
        d = d.dropna(subset=["aktual", "hw", "naive", "rata28"])
        if d.empty:
            continue
        for kol, nama_model in MODEL_NAMA.items():
            baris.append({"topik_label": topik_label, "model": nama_model, "segmen": nama_seg,
                          **hitung_metrik(d["aktual"], d[kol])})
    return pd.DataFrame(baris)


def evaluasi_deret(series: pd.Series, tgl_uji, horizon: int = 7):
    """
    Evaluasi satu deret harian (index tanggal, isi jumlah).
    Hasil: metrik per model dan DataFrame prediksi beserta segmennya.
    """
    series = series.copy()
    series.index = pd.to_datetime(series.index)
    pred = beri_segmen(prediksi_rolling(series, tgl_uji, horizon), ambang_lonjakan(series))
    ok = pred.dropna(subset=["naive"])
    metrik = {nama: hitung_metrik(ok["aktual"], ok[kol]) for kol, nama in MODEL_NAMA.items()}
    return metrik, pred


# Keluaran untuk mart_forecast
def fitted_latih(series: pd.Series, tgl_uji) -> pd.DataFrame:
    """Nilai fitted HW di periode latih."""
    series = series.astype(float).sort_index()
    latih = series[series.index < pd.Timestamp(tgl_uji)]
    fit = _fit_hw(latih)
    if fit is None:
        return pd.DataFrame(columns=["tanggal", "aktual", "prediksi", "batas_bawah", "batas_atas"])
    pred = np.clip(fit.fittedvalues.to_numpy(float), 0, None)
    sigma = float(np.std(fit.resid))
    return pd.DataFrame({
        "tanggal": latih.index, "aktual": latih.to_numpy(), "prediksi": pred,
        "batas_bawah": np.clip(pred - 1.96 * sigma, 0, None), "batas_atas": pred + 1.96 * sigma,
    })


def ramal_masa_depan(series: pd.Series, tgl_mulai, tgl_akhir) -> pd.DataFrame:
    """
    Latih HW dengan seluruh data lalu ramal sampai tgl_akhir.
    Hari kosong sebelum tgl_mulai ikut diramal, tetapi tidak masuk hasil.
    """
    series = series.astype(float).sort_index()
    tgl_mulai, tgl_akhir = pd.Timestamp(tgl_mulai), pd.Timestamp(tgl_akhir)
    langkah = (tgl_akhir - series.index.max()).days
    pred, sigma = ramal_hw(series, langkah)
    tanggal = pd.date_range(series.index.max() + pd.Timedelta(days=1), periods=langkah, freq="D")
    h = np.arange(1, langkah + 1)
    df = pd.DataFrame({
        "tanggal": tanggal, "aktual": np.nan, "prediksi": pred,
        "batas_bawah": np.clip(pred - 1.96 * sigma * np.sqrt(h), 0, None),
        "batas_atas": pred + 1.96 * sigma * np.sqrt(h),
    })
    return df[df["tanggal"] >= tgl_mulai].reset_index(drop=True)
