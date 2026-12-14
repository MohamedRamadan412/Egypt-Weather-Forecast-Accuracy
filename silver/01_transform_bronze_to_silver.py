#!/usr/bin/env python
# coding: utf-8

# ## weather_transform
# 
# 
# 

# In[5]:


"""
weather_transform.py
--------------------
Bronze -> Silver -> Gold for the weather project (cleansing + joins), on ADLS Gen2.

BRONZE (read only, never modified) - what the fetch scripts wrote:
    output/gfs_seamless/run_date=YYYY-MM-DD/gfs_seamless_<ts>_batchNNNN.json
    output/ecmwf_ifs/run_date=.../ecmwf_ifs_<ts>_batchNNNN.json
    output/ecmwf_aifs025_single/run_date=.../ecmwf_aifs025_single_<ts>_batchNNNN.json
    output/actual_era5/run_date=.../actual_era5_<ts>_batchNNNN.json
    output/_locations/run_date=.../locations_<ts>.csv  and  locations_actual_<ts>.csv   (batch/position -> governorate)
    reference/governorates/governorates.csv

SILVER (cleaned, typed, one row per value):
    silver/dim_governorate/dim_governorate.parquet
    silver/fact_forecast/fact_forecast.parquet    model, run_date, target_date, lead_days, governorate, tmax/tmin, quality flags
    silver/fact_actual/fact_actual.parquet        governorate, date, tmax/tmin, quality flags, ingestion time

GOLD (ready to query):
    gold/actual_latest/actual_latest.parquet            the LATEST valid actual per (governorate, date)
    gold/forecast_vs_actual/forecast_vs_actual.parquet  every forecast joined to the actual of its target day (+ errors)
    gold/model_accuracy/model_accuracy.parquet          MAE / RMSE / bias per model, lead day and governorate

Rules
-----
* Silver and Gold are rebuilt from ALL of Bronze on every run (Bronze is immutable, so this is always correct and
  safe to repeat). The data is small, so no incremental logic is needed yet.
* Which governorate is each value? The `_locations` file written with every run says (batch, position) -> governorate.
  If a run has no such file, the order of the reference file is used instead (and counted in the report).
* A value is VALID if it is not null, between -30 and 60 C, and tmax >= tmin. Invalid rows stay in Silver (with the
  reason) but never reach Gold.
* The same forecast can exist in several files (script run twice in a day): Gold keeps the LATEST VALID ingestion per
  (model, run_date, governorate, target_date). The same actual day also appears in many runs (rolling window): Gold
  keeps the latest VALID one, so a day that was empty earlier is filled by a later run.
* lead_days = target_date - run_date (run_date = Cairo date of the run, taken from the folder name).

Usage
-----
    pip install pandas pyarrow requests tzdata
    python weather_transform.py                       # rebuild Silver + Gold on ADLS
    python weather_transform.py --local-root ./lake   # same, on a local folder with the same layout (testing)
    python weather_transform.py --query Cairo 2026-12-02                # a day: the actual + forecasts issued 1..10 days before
    python weather_transform.py --query Cairo 2026-12-09 --mode run     # a run: the forecast issued that day for the next 10 days
"""

import argparse
import io
import json
import math
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
from pathlib import Path

import numpy as np
import pandas as pd

from azure.core.credentials import AccessToken
from azure.core.exceptions import ResourceNotFoundError
from azure.identity import DefaultAzureCredential
from azure.storage.filedatalake import DataLakeServiceClient

# --------------------------------------------------------------------------
# Settings
# --------------------------------------------------------------------------
FORECAST_MODELS = ["gfs_seamless", "ecmwf_ifs", "ecmwf_aifs025_single"]
ACTUAL_DIR = "actual_era5"
MODEL_LABEL = {"gfs_seamless": "gfs", "ecmwf_ifs": "ifs", "ecmwf_aifs025_single": "aifs"}

BATCH_SIZE = 9                 # same batching as the fetch scripts (used only by the reference-order fallback)
TEMP_MIN, TEMP_MAX = -30.0, 60.0
MAX_LEAD = 10
MAX_OFFSET_KM = 40             # flag grid cells farther than this from the capital
READ_THREADS = 8

REFERENCE_PATH = "reference/governorates/governorates.csv"
SILVER = {"dim": "silver/dim_governorate/dim_governorate.parquet",
          "forecast": "silver/fact_forecast/fact_forecast.parquet",
          "actual": "silver/fact_actual/fact_actual.parquet"}
GOLD = {"actual_latest": "gold/actual_latest/actual_latest.parquet",
        "fva": "gold/forecast_vs_actual/forecast_vs_actual.parquet",
        "accuracy": "gold/model_accuracy/model_accuracy.parquet"}

BRONZE_RE = re.compile(
    r"^output/(?P<src>[^/]+)/run_date=(?P<run>\d{4}-\d{2}-\d{2})/"
    r"(?P=src)_(?P<ts>\d{8}T\d{6}Z)_batch(?P<batch>\d{4})\.json$")
LOCATIONS_RE = re.compile(
    r"^output/_locations/run_date=[^/]+/locations_(?P<actual>actual_)?(?P<ts>\d{8}T\d{6}Z)\.csv$")


# --------------------------------------------------------------------------
# Authentication (same tested code as the fetch scripts)
# --------------------------------------------------------------------------
def _notebook_storage_token():
    """Ask the Synapse / Fabric notebook runtime for a token for Azure Storage.

    DefaultAzureCredential cannot find an identity inside a Spark notebook (that was the
    ClientAuthenticationError), but the notebook runtime can hand out a Storage token for
    the identity the notebook is running as.
    """
    getters, errors = [], []
    try:
        import notebookutils
        getters.append(("notebookutils", notebookutils.credentials.getToken))
    except Exception as exc:
        errors.append(f"notebookutils unavailable: {exc!r}")
    try:
        from notebookutils import mssparkutils
        getters.append(("mssparkutils", mssparkutils.credentials.getToken))
    except Exception as exc:
        errors.append(f"mssparkutils unavailable: {exc!r}")

    for label, getter in getters:
        for audience in ("storage", "Storage"):   # Fabric uses 'storage', Synapse 'Storage'
            try:
                token = getter(audience)
                if token:
                    return token
            except Exception as exc:
                errors.append(f"{label}.credentials.getToken('{audience}') failed: {exc!r}")
    raise RuntimeError("No Storage token from the notebook runtime:\n  " + "\n  ".join(errors))


class NotebookTokenCredential:
    """Minimal Azure SDK credential backed by the notebook runtime's Storage token."""

    def get_token(self, *scopes, **kwargs):
        # Short validity so the SDK asks again often; fetching a token is cheap.
        return AccessToken(_notebook_storage_token(), int(time.time()) + 900)


def get_credential():
    """Notebook identity when running inside Synapse/Fabric, DefaultAzureCredential elsewhere
    (your laptop with `az login`, a service principal in environment variables, ...)."""
    try:
        _notebook_storage_token()
        print("Auth: using the notebook's identity (notebookutils)")
        return NotebookTokenCredential()
    except Exception as exc:
        print("Auth: no notebook token, falling back to DefaultAzureCredential")
        print(f"      reason: {exc}")
        return DefaultAzureCredential()


def create_adls_clients(storage_account, container):
    """Create ADLS Gen2 clients."""
    if not storage_account:
        raise RuntimeError(
            "Missing storage account. Set AZURE_STORAGE_ACCOUNT or use --storage-account."
        )
    if not container:
        raise RuntimeError(
            "Missing container. Set ADLS_CONTAINER or use --container."
        )

    account_url = f"https://{storage_account}.dfs.core.windows.net"
    service_client = DataLakeServiceClient(
        account_url=account_url,
        credential=get_credential()
    )
    file_system_client = service_client.get_file_system_client(container)

    # Create the container only if it is really missing (so an existing container
    # does not require permission to create containers).
    try:
        file_system_client.get_file_system_properties()
    except ResourceNotFoundError:
        file_system_client.create_file_system()
        print(f"Created ADLS container: {container}")

    return service_client, file_system_client


# --------------------------------------------------------------------------
# Storage: the same code works on ADLS Gen2 or on a local folder
# --------------------------------------------------------------------------
class LocalStorage:
    def __init__(self, root):
        self.root = Path(root)

    def list_files(self, prefix):
        base = self.root / prefix
        if not base.exists():
            return []
        return sorted(p.relative_to(self.root).as_posix() for p in base.rglob("*") if p.is_file())

    def read(self, path):
        return (self.root / path).read_bytes()

    def write(self, path, data):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)


class AdlsStorage:
    def __init__(self, file_system_client, base=""):
        self.fs = file_system_client
        self.base = base.strip("/")

    def _full(self, path):
        return f"{self.base}/{path}" if self.base else path

    def list_files(self, prefix):
        try:
            names = [p.name for p in self.fs.get_paths(path=self._full(prefix), recursive=True)
                     if not p.is_directory]
        except ResourceNotFoundError:
            return []
        cut = len(self.base) + 1 if self.base else 0
        return sorted(n[cut:] for n in names)

    def read(self, path):
        return self.fs.get_file_client(self._full(path)).download_file().readall()

    def write(self, path, data):
        self.fs.get_file_client(self._full(path)).upload_data(data, overwrite=True)   # Silver/Gold are rebuilt


def read_parquet(storage, path):
    return pd.read_parquet(io.BytesIO(storage.read(path)))


def write_parquet(storage, df, path):
    buf = io.BytesIO()
    df.to_parquet(buf, index=False, engine="pyarrow", compression="snappy",
                  coerce_timestamps="ms", allow_truncated_timestamps=True)
    storage.write(path, buf.getvalue())
    return len(df)


# --------------------------------------------------------------------------
# Reading Bronze
# --------------------------------------------------------------------------
def haversine_km(lat1, lon1, lat2, lon2):
    p1, p2 = np.radians(lat1), np.radians(lat2)
    a = np.sin((p2 - p1) / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(np.radians(lon2 - lon1) / 2) ** 2
    return 2 * 6371.0 * np.arcsin(np.sqrt(a))


def load_reference(storage):
    ref = pd.read_csv(io.BytesIO(storage.read(REFERENCE_PATH)), encoding="utf-8")
    ref = ref.rename(columns={"lat": "capital_lat", "lon": "capital_lon"})
    return ref.reset_index(drop=True)


def load_location_maps(storage):
    """{(kind, ts): {(batch_no, position): governorate}} from the per-run _locations files."""
    maps = {}
    for path in storage.list_files("output/_locations"):
        m = LOCATIONS_RE.match(path)
        if not m:
            continue
        df = pd.read_csv(io.BytesIO(storage.read(path)), dtype={"batch_no": str}, encoding="utf-8")
        kind = "actual" if m["actual"] else "forecast"
        maps[(kind, m["ts"])] = {(int(r.batch_no), int(r.position_in_batch)): r.governorate
                                 for r in df.itertuples()}
    return maps


def parse_bronze_file(storage, path, meta, maps, ref_names):
    """One JSON file -> list of dict rows (one per governorate x day). Returns (rows, error)."""
    try:
        data = json.loads(storage.read(path))
    except Exception as exc:                      # unreadable / invalid JSON: report it, do not stop
        return [], f"{path}: {type(exc).__name__}"
    items = data if isinstance(data, list) else [data]   # a single location comes back as an object
    kind = "actual" if meta["src"] == ACTUAL_DIR else "forecast"
    batch_no = int(meta["batch"])
    loc_map = maps.get((kind, meta["ts"]))
    rows = []
    for pos, item in enumerate(items):
        if loc_map is not None:
            gov, how = loc_map.get((batch_no, pos)), "locations_file"
        else:
            idx = (batch_no - 1) * BATCH_SIZE + pos
            gov, how = (ref_names[idx] if idx < len(ref_names) else None), "reference_order"
        daily = item.get("daily") or {}
        times = daily.get("time") or []
        tmax = daily.get("temperature_2m_max") or [None] * len(times)
        tmin = daily.get("temperature_2m_min") or [None] * len(times)
        for i, day in enumerate(times):
            rows.append({
                "source": meta["src"], "run_date": meta["run"],
                "ingested_at": datetime.strptime(meta["ts"], "%Y%m%dT%H%M%SZ"),
                "batch_no": batch_no, "position_in_batch": pos, "governorate": gov, "mapping": how,
                "target_date": day,
                "tmax_c": tmax[i] if i < len(tmax) else None,
                "tmin_c": tmin[i] if i < len(tmin) else None,
                "grid_lat": item.get("latitude"), "grid_lon": item.get("longitude"),
                "elevation_m": item.get("elevation"), "source_file": path,
            })
    return rows, None


def read_bronze(storage, ref_names):
    files = []
    for src in FORECAST_MODELS + [ACTUAL_DIR]:
        for path in storage.list_files(f"output/{src}"):
            m = BRONZE_RE.match(path)
            if m:
                files.append((path, m.groupdict()))
    maps = load_location_maps(storage)

    def work(args):
        return parse_bronze_file(storage, args[0], args[1], maps, ref_names)

    rows, errors = [], []
    with ThreadPoolExecutor(READ_THREADS) as pool:
        for part, err in pool.map(work, files):
            rows += part
            if err:
                errors.append(err)
    return pd.DataFrame(rows), len(files), errors


# --------------------------------------------------------------------------
# Silver: cleansing
# --------------------------------------------------------------------------
def clean_temperatures(df):
    """Typed temperatures + quality flags. Invalid rows are kept (with the reason), not dropped."""
    df = df.copy()
    for col in ("tmax_c", "tmin_c", "grid_lat", "grid_lon", "elevation_m"):
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
    is_null = df["tmax_c"].isna() | df["tmin_c"].isna()
    out_of_range = ~(df["tmax_c"].between(TEMP_MIN, TEMP_MAX) & df["tmin_c"].between(TEMP_MIN, TEMP_MAX)) & ~is_null
    reversed_ = (df["tmax_c"] < df["tmin_c"]) & ~is_null
    df["quality_issue"] = np.select([is_null, out_of_range, reversed_],
                                    ["null_value", "out_of_range", "tmax_lt_tmin"], default="")
    df["is_valid"] = df["quality_issue"] == ""
    return df


def add_governorate_info(df, ref):
    """Attach capital coordinates / Arabic name and the distance of the API grid cell from the capital."""
    info = ref[["governorate", "governorate_ar", "capital", "capital_lat", "capital_lon"]]
    df = df.merge(info, on="governorate", how="left")
    df["cell_offset_km"] = haversine_km(df["capital_lat"], df["capital_lon"], df["grid_lat"], df["grid_lon"]).round(1)
    df["far_cell"] = df["cell_offset_km"] > MAX_OFFSET_KM
    return df.drop(columns=["capital_lat", "capital_lon"])


def to_dates(series):
    return pd.to_datetime(series).dt.date


def build_silver(bronze, ref):
    bronze = bronze[bronze["governorate"].notna()].copy()           # values that cannot be assigned to a governorate
    bronze["run_date"] = to_dates(bronze["run_date"])
    bronze["target_date"] = to_dates(bronze["target_date"])
    bronze = clean_temperatures(bronze)
    bronze = add_governorate_info(bronze, ref)

    fc = bronze[bronze["source"].isin(FORECAST_MODELS)].rename(columns={"source": "model"}).copy()
    fc["lead_days"] = (pd.to_datetime(fc["target_date"]) - pd.to_datetime(fc["run_date"])).dt.days.astype("int16")
    fc = fc.drop_duplicates(["model", "run_date", "ingested_at", "governorate", "target_date"])
    fc_cols = ["model", "run_date", "target_date", "lead_days", "governorate", "governorate_ar", "capital",
               "tmax_c", "tmin_c", "is_valid", "quality_issue", "grid_lat", "grid_lon", "elevation_m",
               "cell_offset_km", "far_cell", "ingested_at", "batch_no", "position_in_batch", "mapping", "source_file"]
    fc = fc[fc_cols].sort_values(["model", "run_date", "governorate", "target_date", "ingested_at"]).reset_index(drop=True)

    ac = bronze[bronze["source"] == ACTUAL_DIR].rename(columns={"target_date": "date"}).copy()
    ac = ac.drop_duplicates(["run_date", "ingested_at", "governorate", "date"])
    ac_cols = ["date", "governorate", "governorate_ar", "capital", "tmax_c", "tmin_c", "is_valid", "quality_issue",
               "grid_lat", "grid_lon", "elevation_m", "cell_offset_km", "far_cell", "run_date", "ingested_at",
               "batch_no", "position_in_batch", "mapping", "source_file"]
    ac = ac[ac_cols].sort_values(["governorate", "date", "ingested_at"]).reset_index(drop=True)
    return fc, ac


# --------------------------------------------------------------------------
# Gold: the joins
# --------------------------------------------------------------------------
def build_gold(fc, ac):
    # latest VALID actual per (governorate, day)
    actual_latest = (ac[ac["is_valid"]].sort_values("ingested_at")
                     .drop_duplicates(["governorate", "date"], keep="last")
                     [["governorate", "governorate_ar", "capital", "date", "tmax_c", "tmin_c",
                       "grid_lat", "grid_lon", "cell_offset_km", "run_date", "ingested_at"]]
                     .rename(columns={"tmax_c": "actual_tmax_c", "tmin_c": "actual_tmin_c",
                                      "grid_lat": "actual_grid_lat", "grid_lon": "actual_grid_lon",
                                      "cell_offset_km": "actual_cell_offset_km",
                                      "run_date": "actual_run_date", "ingested_at": "actual_ingested_at"})
                     .reset_index(drop=True))

    # latest valid forecast per (model, run_date, governorate, target_date)
    forecast_latest = (fc[fc["is_valid"] & fc["lead_days"].between(1, MAX_LEAD)].sort_values("ingested_at")
                       .drop_duplicates(["model", "run_date", "governorate", "target_date"], keep="last")
                       .rename(columns={"tmax_c": "fc_tmax_c", "tmin_c": "fc_tmin_c",
                                        "cell_offset_km": "fc_cell_offset_km", "ingested_at": "fc_ingested_at"}))
    fva = forecast_latest[["governorate", "governorate_ar", "capital", "target_date", "model", "run_date", "lead_days",
                           "fc_tmax_c", "fc_tmin_c", "fc_cell_offset_km", "fc_ingested_at"]].merge(
        actual_latest[["governorate", "date", "actual_tmax_c", "actual_tmin_c", "actual_cell_offset_km",
                       "actual_ingested_at"]],
        left_on=["governorate", "target_date"], right_on=["governorate", "date"], how="left").drop(columns=["date"])
    fva["actual_status"] = np.where(fva["actual_tmax_c"].notna(), "available", "pending")
    fva["err_tmax_c"] = (fva["fc_tmax_c"] - fva["actual_tmax_c"]).round(2)       # forecast - actual
    fva["err_tmin_c"] = (fva["fc_tmin_c"] - fva["actual_tmin_c"]).round(2)
    fva = fva.sort_values(["governorate", "target_date", "model", "lead_days"]).reset_index(drop=True)

    accuracy = model_accuracy(fva)
    return actual_latest, fva, accuracy


def model_accuracy(fva):
    done = fva[fva["actual_status"] == "available"]
    if done.empty:
        return pd.DataFrame(columns=["model", "lead_days", "governorate", "samples", "mae_tmax_c", "rmse_tmax_c",
                                     "bias_tmax_c", "mae_tmin_c", "rmse_tmin_c", "bias_tmin_c"])

    def agg(group_cols, label_all=False):
        g = done.groupby(group_cols)
        out = g.agg(samples=("err_tmax_c", "size"),
                    mae_tmax_c=("err_tmax_c", lambda s: float(np.mean(np.abs(s)))),
                    rmse_tmax_c=("err_tmax_c", lambda s: float(np.sqrt(np.mean(np.square(s))))),
                    bias_tmax_c=("err_tmax_c", "mean"),
                    mae_tmin_c=("err_tmin_c", lambda s: float(np.mean(np.abs(s)))),
                    rmse_tmin_c=("err_tmin_c", lambda s: float(np.sqrt(np.mean(np.square(s))))),
                    bias_tmin_c=("err_tmin_c", "mean")).reset_index()
        if label_all:
            out["governorate"] = "ALL"
        return out

    result = pd.concat([agg(["model", "lead_days", "governorate"]), agg(["model", "lead_days"], True)],
                       ignore_index=True)
    num = result.select_dtypes("float").columns
    result[num] = result[num].round(3)
    return result[["model", "lead_days", "governorate", "samples", "mae_tmax_c", "rmse_tmax_c", "bias_tmax_c",
                   "mae_tmin_c", "rmse_tmin_c", "bias_tmin_c"]]


# --------------------------------------------------------------------------
# Build everything
# --------------------------------------------------------------------------
def build(storage):
    t0 = time.time()
    ref = load_reference(storage)
    print(f"Reference: {len(ref)} governorates")
    bronze, n_files, errors = read_bronze(storage, list(ref["governorate"]))
    print(f"Bronze   : {n_files} JSON files read, {len(bronze)} raw values, {len(errors)} unreadable file(s)")
    for e in errors[:5]:
        print(f"   ! {e}")
    if bronze.empty:
        raise RuntimeError("No Bronze files found under output/<model>/run_date=*/. Check the paths and --azure-dir.")

    unmapped = int(bronze["governorate"].isna().sum())
    by_mapping = bronze["mapping"].value_counts().to_dict()
    fc, ac = build_silver(bronze, ref)
    actual_latest, fva, accuracy = build_gold(fc, ac)

    dim = ref[["governorate", "governorate_ar", "capital", "capital_lat", "capital_lon"]].rename(
        columns={"capital_lat": "lat", "capital_lon": "lon"})
    written = {
        SILVER["dim"]: write_parquet(storage, dim, SILVER["dim"]),
        SILVER["forecast"]: write_parquet(storage, fc, SILVER["forecast"]),
        SILVER["actual"]: write_parquet(storage, ac, SILVER["actual"]),
        GOLD["actual_latest"]: write_parquet(storage, actual_latest, GOLD["actual_latest"]),
        GOLD["fva"]: write_parquet(storage, fva, GOLD["fva"]),
        GOLD["accuracy"]: write_parquet(storage, accuracy, GOLD["accuracy"]),
    }

    print("\n=== Report ===")
    print(f"governorate mapping       : {by_mapping}   (unmapped values dropped: {unmapped})")
    print(f"Silver fact_forecast      : {len(fc)} rows | invalid: {int((~fc['is_valid']).sum())} "
          f"| far grid cell (> {MAX_OFFSET_KM} km): {int(fc['far_cell'].sum())}")
    print(f"           fact_actual    : {len(ac)} rows | pending/invalid: {int((~ac['is_valid']).sum())} "
          f"| far grid cell: {int(ac['far_cell'].sum())}")
    if len(actual_latest):
        print(f"Gold   actual_latest      : {len(actual_latest)} rows | {actual_latest['date'].min()} -> {actual_latest['date'].max()}")
    n_av = int((fva["actual_status"] == "available").sum()) if len(fva) else 0
    print(f"Gold   forecast_vs_actual : {len(fva)} rows | with actual: {n_av} | waiting for actual: {len(fva) - n_av}")
    print(f"Gold   model_accuracy     : {len(accuracy)} rows")
    print(f"Done in {time.time() - t0:.1f}s - {len(written)} files written")
    return {"fc": fc, "ac": ac, "actual_latest": actual_latest, "fva": fva, "accuracy": accuracy}


# --------------------------------------------------------------------------
# Query: "a day + a governorate" -> actual + forecasts of the 3 models
# --------------------------------------------------------------------------
def _find_governorate(df, name):
    key = name.strip().lower()
    hit = df[(df["governorate"].str.lower() == key) | (df["governorate_ar"].str.lower() == key)]
    if hit.empty:
        known = ", ".join(sorted(df["governorate"].unique()))
        raise ValueError(f"Unknown governorate '{name}'. Available: {known}")
    return hit["governorate"].iloc[0]


def lookup(storage, governorate, day, mode="target"):
    """mode='target': the chosen DAY -> its latest actual + the forecasts issued 1..10 days before it.
       mode='run'   : the chosen RUN date -> the forecast issued that day for the next 10 days (+ actuals so far).
    Returns (actual_row_or_None, table)."""
    day = pd.to_datetime(day).date()
    al = read_parquet(storage, GOLD["actual_latest"])
    fva = read_parquet(storage, GOLD["fva"])
    gov = _find_governorate(al if len(al) else fva, governorate)

    hit = al[(al["governorate"] == gov) & (al["date"] == day)]
    actual = hit.iloc[0].to_dict() if len(hit) else None

    if mode == "target":
        sub = fva[(fva["governorate"] == gov) & (fva["target_date"] == day)]
        index = ["lead_days", "run_date"]
    else:
        sub = fva[(fva["governorate"] == gov) & (fva["run_date"] == day)]
        index = ["target_date", "lead_days"]
    if sub.empty:
        return actual, pd.DataFrame()

    wide = sub.pivot_table(index=index, columns="model", values=["fc_tmax_c", "fc_tmin_c"], aggfunc="first")
    wide.columns = [f"{MODEL_LABEL.get(m, m)}_{'tmax' if v == 'fc_tmax_c' else 'tmin'}" for v, m in wide.columns]
    ordered = [f"{MODEL_LABEL[m]}_{t}" for m in FORECAST_MODELS for t in ("tmax", "tmin") if f"{MODEL_LABEL[m]}_{t}" in wide.columns]
    table = wide[ordered].reset_index().sort_values(index[0]).reset_index(drop=True)
    if mode == "run":
        a = al[al["governorate"] == gov][["date", "actual_tmax_c", "actual_tmin_c"]].rename(columns={"date": "target_date"})
        table = table.merge(a, on="target_date", how="left")
    else:
        table["actual_tmax"] = actual["actual_tmax_c"] if actual else np.nan
        table["actual_tmin"] = actual["actual_tmin_c"] if actual else np.nan
    return actual, table


def print_lookup(storage, governorate, day, mode="target"):
    actual, table = lookup(storage, governorate, day, mode)
    print(f"\nGovernorate: {governorate}   Date: {day}   mode={mode}")
    if mode == "target":
        if actual:
            print(f"Actual (ERA5, latest): TMAX {actual['actual_tmax_c']}  TMIN {actual['actual_tmin_c']}   "
                  f"[fetched {actual['actual_ingested_at']} UTC]")
        else:
            print("Actual: not available yet (pending), or the day is outside the fetched windows")
        print("Forecasts issued N days earlier (lead_days = N):")
    else:
        print(f"Forecast issued on {day} for the next 10 days (actual shown when available):")
    print("(no forecast rows for this selection)" if table.empty else table.to_string(index=False, na_rep="-"))
    return actual, table


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Bronze -> Silver -> Gold for the weather data, plus a day lookup.")
    parser.add_argument("--local-root", help="read/write a local folder with the same layout instead of ADLS")
    parser.add_argument("--storage-account", default=None, help="ADLS Gen2 account (or set AZURE_STORAGE_ACCOUNT)")
    parser.add_argument("--container", default=None, help="container / file system (or set ADLS_CONTAINER)")
    parser.add_argument("--azure-dir", default="", help="optional root directory inside the container")
    parser.add_argument("--query", nargs=2, metavar=("GOVERNORATE", "YYYY-MM-DD"),
                        help="do not build; read Gold and show this governorate/day")
    parser.add_argument("--mode", choices=["target", "run"], default="target",
                        help="target: day + forecasts issued before it (default); run: forecast issued on that day")
    # parse_known_args: inside a Synapse/Fabric notebook sys.argv holds the kernel's own arguments.
    args, _unknown = parser.parse_known_args()

    service_client = None
    if args.local_root:
        storage = LocalStorage(args.local_root)
    else:
        account = args.storage_account or os.getenv("AZURE_STORAGE_ACCOUNT") or "adlsprojectdepiwether"
        container = args.container or os.getenv("ADLS_CONTAINER") or "weather-data"
        service_client, fs = create_adls_clients(account, container)
        storage = AdlsStorage(fs, args.azure_dir)

    try:
        if args.query:
            print_lookup(storage, args.query[0], args.query[1], args.mode)
        else:
            build(storage)
    finally:
        if service_client is not None:
            service_client.close()


if __name__ == "__main__":
    main()

