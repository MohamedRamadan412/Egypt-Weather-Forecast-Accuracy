#!/usr/bin/env python
# coding: utf-8

# ## fetch_forecasts_daily
# 
# 
# 

# In[1]:


"""
fetch_forecasts_daily.py   (file 1 of 2 - run every day)
------------------------------------------------------
Pulls a 10-day daily temperature FORECAST for the 27 Egyptian governorates from three
global models through Open-Meteo:

    NOAA GFS               -> gfs_seamless
    ECMWF IFS HRES         -> ecmwf_ifs
    ECMWF AIFS 0.25 Single -> ecmwf_aifs025_single

The 10-day window STARTS TOMORROW (Africa/Cairo): tomorrow .. tomorrow + 9.

The governorates are defined ONCE
---------------------------------
The 27 governorate points (capital city + lat/lon) live in a reference file:
    <container>/[<azure-dir>/]reference/governorates/governorates.csv
* First run ever : the file does not exist yet, so this script creates it from the list
                   written below (SEED_GOVERNORATES) and uploads it.
* Every later run: the script only READS that file. The list in this script is not used
                   anymore, and it is never rewritten or overwritten.
The second script (fetch_actuals_daily.py) reads the very same file, so both always use
exactly the same governorates in exactly the same order.
To change the points one day, edit the reference file itself (not the list in this script).

Every API response is saved EXACTLY as returned (raw JSON). Files are never overwritten.

Usage
-----
    pip install requests tzdata
    python fetch_forecasts_daily.py --dry-run          # local only: creates/reads the reference, shows the plan
    python fetch_forecasts_daily.py --local-only       # fetch, save only on this machine
    python fetch_forecasts_daily.py                    # fetch + upload to ADLS (the normal daily run)
    python fetch_forecasts_daily.py --only Cairo Aswan # just some governorates

Output
------
    output/<model>/run_date=YYYY-MM-DD/<model>_<UTC timestamp>_batch0001.json
    output/_locations/run_date=YYYY-MM-DD/locations_<UTC timestamp>.csv
"""

import argparse
import csv
import io
import json
import math
import os
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo  # on Windows: pip install tzdata

import requests

from azure.core.credentials import AccessToken
from azure.core.exceptions import ResourceNotFoundError
from azure.identity import DefaultAzureCredential
from azure.storage.filedatalake import DataLakeServiceClient

# --------------------------------------------------------------------------
# SEED list: used ONLY on the very first run, to create the reference file.
# (English name, Arabic name, capital city, lat, lon). Each point was checked to lie
# inside its governorate's boundary (geoBoundaries Egypt ADM1).
# --------------------------------------------------------------------------
SEED_GOVERNORATES = [
    ("Cairo",          "القاهرة",        "Cairo",            30.04, 31.24),
    ("Giza",           "الجيزة",         "Giza",             30.01, 31.21),
    ("Alexandria",     "الإسكندرية",     "Alexandria",       31.20, 29.92),
    ("Qalyubia",       "القليوبية",      "Banha",            30.46, 31.18),
    ("Al Sharqia",     "الشرقية",        "Zagazig",          30.59, 31.50),
    ("Dakahlia",       "الدقهلية",       "Mansoura",         31.04, 31.38),
    ("Gharbiyya",      "الغربية",        "Tanta",            30.79, 31.00),
    ("Monufia",        "المنوفية",       "Shibin El Kom",    30.56, 31.01),
    ("Beheira",        "البحيرة",        "Damanhur",         31.03, 30.47),
    ("Kafr el-Sheikh", "كفر الشيخ",      "Kafr el-Sheikh",   31.11, 30.94),
    ("Damietta",       "دمياط",          "Damietta",         31.42, 31.81),
    ("Port Said",      "بورسعيد",        "Port Said",        31.27, 32.30),
    ("Ismailia",       "الإسماعيلية",    "Ismailia",         30.60, 32.27),
    ("Suez",           "السويس",         "Suez",             29.97, 32.55),
    ("North Sinai",    "شمال سيناء",     "Arish",            31.13, 33.80),
    ("South Sinai",    "جنوب سيناء",     "El Tor",           28.24, 33.62),
    ("Faiyum",         "الفيوم",         "Faiyum",           29.31, 30.84),
    ("Beni Suef",      "بني سويف",       "Beni Suef",        29.07, 31.10),
    ("Minya",          "المنيا",         "Minya",            28.11, 30.75),
    ("Asyut",          "أسيوط",          "Asyut",            27.18, 31.18),
    ("Sohag",          "سوهاج",          "Sohag",            26.56, 31.70),
    ("Qena",           "قنا",            "Qena",             26.16, 32.72),
    ("Luxor",          "الأقصر",         "Luxor",            25.70, 32.64),
    ("Aswan",          "أسوان",          "Aswan",            24.09, 32.90),
    ("Red Sea",        "البحر الأحمر",   "Hurghada",         27.26, 33.81),
    ("New Valley",     "الوادي الجديد",  "Kharga",           25.45, 30.55),
    ("Matrouh",        "مطروح",          "Marsa Matruh",     31.35, 27.24),
]

# --------------------------------------------------------------------------
# Settings
# --------------------------------------------------------------------------
API_URL = "https://api.open-meteo.com/v1/forecast"
TIMEZONE = "Africa/Cairo"
FORECAST_DAYS = 10

# folder name -> value of the `models` parameter
MODELS = {
    "gfs_seamless": "gfs_seamless",                   # NOAA GFS Global
    "ecmwf_ifs": "ecmwf_ifs",                         # ECMWF IFS HRES
    "ecmwf_aifs025_single": "ecmwf_aifs025_single",   # ECMWF AIFS 0.25 Single
}

DAILY_VARIABLES = "temperature_2m_max,temperature_2m_min"

BATCH_SIZE = 9           # 27 governorates = exactly 3 requests per model
MAX_RETRIES = 3
BACKOFF_SECONDS = 30     # doubles on every retry
PAUSE_BETWEEN_CALLS = 2  # polite delay between requests
MAX_OFFSET_KM = 40       # warn if the grid cell the API used is farther than this from the capital


def chunks(items, size):
    for i in range(0, len(items), size):
        yield items[i:i + size]


def distance_km(lat1, lon1, lat2, lon2):
    """Great-circle distance between two points, in km (haversine)."""
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi, dlmb = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlmb / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def request_with_retry(params):
    """GET with bounded retries; honours 429 / Retry-After and retries 5xx."""
    last_error = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(API_URL, params=params, timeout=60)
            if resp.status_code == 200:
                return resp
            if resp.status_code == 429 or resp.status_code >= 500:
                wait = int(resp.headers.get("Retry-After", BACKOFF_SECONDS * 2 ** (attempt - 1)))
                print(f"    HTTP {resp.status_code} - retry {attempt}/{MAX_RETRIES} in {wait}s")
                last_error = f"HTTP {resp.status_code}"
                time.sleep(wait)
                continue
            raise RuntimeError(f"HTTP {resp.status_code}: {resp.text[:300]}")  # real error, no retry
        except requests.RequestException as exc:
            wait = BACKOFF_SECONDS * 2 ** (attempt - 1)
            print(f"    network error ({exc}) - retry {attempt}/{MAX_RETRIES} in {wait}s")
            last_error = str(exc)
            time.sleep(wait)
    raise RuntimeError(f"Failed after {MAX_RETRIES} attempts: {last_error}")


def save_locations(points, out_root, run_date, run_ts, prefix="locations"):
    """Save the exact points requested so every response can be mapped back to its
    governorate (the API returns results in the same order as the request)."""
    folder = Path(out_root) / "_locations" / f"run_date={run_date}"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{prefix}_{run_ts}.csv"
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["batch_no", "position_in_batch", "governorate", "governorate_ar",
                    "capital", "lat", "lon"])
        for b, batch in enumerate(chunks(points, BATCH_SIZE), start=1):
            for pos, (gov, gov_ar, capital, lat, lon) in enumerate(batch):
                w.writerow([f"{b:04d}", pos, gov, gov_ar, capital, lat, lon])
    return path


# --------------------------------------------------------------------------
# The governorate REFERENCE file (defined once, then only read)
#   ADLS : <azure-dir>/reference/governorates/governorates.csv
#   local: <out>/reference/governorates/governorates.csv   (when --local-only / --dry-run)
# --------------------------------------------------------------------------
REFERENCE_PATH = "reference/governorates/governorates.csv"
REFERENCE_COLUMNS = ["governorate", "governorate_ar", "capital", "lat", "lon"]


def reference_csv_bytes(points):
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(REFERENCE_COLUMNS)
    for gov, gov_ar, capital, lat, lon in points:
        w.writerow([gov, gov_ar, capital, lat, lon])
    return buf.getvalue().encode("utf-8")


def parse_reference(data):
    rows = csv.DictReader(io.StringIO(data.decode("utf-8-sig")))
    points = [(r["governorate"], r["governorate_ar"], r["capital"], float(r["lat"]), float(r["lon"]))
              for r in rows]
    names = [p[0] for p in points]
    if not points:
        raise RuntimeError("The governorate reference file is empty.")
    if len(set(names)) != len(names):
        raise RuntimeError("The governorate reference file has duplicate governorate names.")
    return points


def reference_remote_path(azure_dir):
    root = azure_dir.strip("/")
    return f"{root}/{REFERENCE_PATH}" if root else REFERENCE_PATH


def read_reference(file_system_client, azure_dir, out_root, explicit_csv=None):
    """Return the governorate points from the reference file, or None if it does not exist."""
    if explicit_csv:
        return parse_reference(Path(explicit_csv).read_bytes())
    if file_system_client is not None:
        file_client = file_system_client.get_file_client(reference_remote_path(azure_dir))
        if not file_client.exists():
            return None
        return parse_reference(file_client.download_file().readall())
    local = Path(out_root) / REFERENCE_PATH
    return parse_reference(local.read_bytes()) if local.exists() else None


def forecast_window():
    """Return (start_date, end_date): tomorrow and tomorrow + 9 days (Cairo time)."""
    today_cairo = datetime.now(ZoneInfo(TIMEZONE)).date()
    start = today_cairo + timedelta(days=1)
    return start, start + timedelta(days=FORECAST_DAYS - 1)


def validate(raw_bytes, expected_start, expected_len, batch):
    """Check a response WITHOUT modifying it. Returns (problems, max grid-cell offset in km)."""
    problems, max_offset = [], 0.0
    data = json.loads(raw_bytes)
    items = data if isinstance(data, list) else [data]
    if len(items) != len(batch):
        problems.append(f"expected {len(batch)} locations, got {len(items)}")

    for i, item in enumerate(items):
        name = batch[i][0] if i < len(batch) else f"#{i}"
        daily = item.get("daily")
        if not daily:
            problems.append(f"{name}: no 'daily' block")
            continue
        times = daily.get("time", [])
        if len(times) != expected_len:
            problems.append(f"{name}: {len(times)} days instead of {expected_len}")
        elif times[0] != expected_start.isoformat():
            problems.append(f"{name}: starts {times[0]}, expected {expected_start}")
        for var in DAILY_VARIABLES.split(","):
            values = daily.get(var, [])
            if len(values) != len(times):
                problems.append(f"{name}: {var} length mismatch")
            elif any(v is None for v in values):
                problems.append(f"{name}: {var} contains null values")
        # how far is the grid cell the API picked (nearest land cell) from the capital?
        if i < len(batch) and "latitude" in item and "longitude" in item:
            off = distance_km(batch[i][3], batch[i][4], item["latitude"], item["longitude"])
            max_offset = max(max_offset, off)
            if off > MAX_OFFSET_KM:
                problems.append(f"{name}: grid cell is {off:.0f} km from the capital")
    return problems, max_offset


# --------------------------------------------------------------------------
# ADLS helpers (same tested code as before)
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


def write_to_adls(file_client, data):
    """Write bytes as a new file: create -> append -> flush, reporting which step failed.
    (ADLS Gen2 creates any missing parent directories when the file is created.)"""
    step = "create_file"
    try:
        file_client.create_file()
        step = "append_data"
        file_client.append_data(data, offset=0, length=len(data))
        step = "flush_data"
        file_client.flush_data(len(data))
    except Exception as exc:
        raise RuntimeError(
            f"ADLS write failed at step '{step}' ({type(exc).__name__}) "
            f"for {file_client.url} : {exc}"
        ) from exc


def upload_to_adls(file_system_client, local_path, azure_dir=""):
    """Upload a local file to ADLS Gen2, preserving its relative folder path.

    Existing files are never overwritten (they are skipped).
    """
    local_path = Path(local_path)
    relative_path = local_path.as_posix()

    root = azure_dir.strip("/")
    remote_path = f"{root}/{relative_path}" if root else relative_path
    remote_path = remote_path.lstrip("/")

    file_client = file_system_client.get_file_client(remote_path)
    if file_client.exists():
        print(f"  ADLS file already exists; skipped: {remote_path}")
        return remote_path

    write_to_adls(file_client, local_path.read_bytes())
    print(f"  Uploaded to ADLS: {remote_path}")
    return remote_path


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(
        description="Fetch 10-day forecasts for the 27 governorates (GFS, IFS, AIFS).")
    parser.add_argument("--only", nargs="+", metavar="NAME",
                        help="only these governorates (English names, e.g. Cairo Aswan 'New Valley')")
    parser.add_argument("--out", default="output", help="local output folder (default: ./output)")
    parser.add_argument("--local-only", action="store_true", help="do not use ADLS (reference file is local too)")
    parser.add_argument("--storage-account", default=None,
                        help="ADLS Gen2 storage account name (or set AZURE_STORAGE_ACCOUNT)")
    parser.add_argument("--container", default=None,
                        help="ADLS Gen2 file system/container (or set ADLS_CONTAINER)")
    parser.add_argument("--azure-dir", default="", help="optional root directory inside the container")
    parser.add_argument("--dry-run", action="store_true",
                        help="show the plan and stop (no API calls, no ADLS; uses the local reference)")
    # parse_known_args (not parse_args): inside a Synapse/Fabric notebook sys.argv holds the
    # kernel's own arguments, and parse_args() would exit with an error.
    args, _unknown = parser.parse_known_args()

    start, end = forecast_window()
    run_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    run_date = datetime.now(ZoneInfo(TIMEZONE)).date().isoformat()

    # ---- ADLS connection (skipped for --local-only / --dry-run) ----
    service_client = file_system_client = None
    if not (args.local_only or args.dry_run):
        storage_account = (args.storage_account or os.getenv("AZURE_STORAGE_ACCOUNT")
                           or "adlsprojectdepiwether")
        container = args.container or os.getenv("ADLS_CONTAINER") or "weather-data"
        service_client, file_system_client = create_adls_clients(storage_account, container)

    # ---- governorates: read the reference file; create it only if it does not exist yet ----
    all_points = read_reference(file_system_client, args.azure_dir, args.out)
    if all_points is None:
        all_points = SEED_GOVERNORATES
        data = reference_csv_bytes(all_points)
        if file_system_client is not None:
            target = reference_remote_path(args.azure_dir)
            write_to_adls(file_system_client.get_file_client(target), data)
        else:
            target = Path(args.out) / REFERENCE_PATH
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
        print(f"Reference file CREATED (first run only): {target}  ({len(all_points)} governorates)")
    else:
        print(f"Reference file loaded: {len(all_points)} governorates")

    points = all_points
    if args.only:
        wanted = {n.lower() for n in args.only}
        points = [p for p in all_points if p[0].lower() in wanted]
        unknown = wanted - {p[0].lower() for p in points}
        if unknown:
            raise ValueError(f"Unknown governorate name(s): {', '.join(sorted(unknown))}")

    n_requests = -(-len(points) // BATCH_SIZE) * len(MODELS)
    print(f"Run date (Cairo): {run_date}")
    print(f"Forecast window : {start} -> {end}  ({FORECAST_DAYS} days, starting tomorrow)")
    print(f"Governorates    : {len(points)}   Models: {', '.join(MODELS)}")
    print(f"Requests needed : {n_requests}\n")

    loc_path = save_locations(points, args.out, run_date, run_ts)
    print(f"Locations file  : {loc_path}\n")

    if args.dry_run:
        for gov, gov_ar, capital, lat, lon in points:
            print(f"  {gov:15s} {gov_ar:14s} {capital:15s} {lat:6.2f}, {lon:6.2f}")
        print("\nDry run: no API calls made.")
        return

    if file_system_client is not None:
        upload_to_adls(file_system_client, loc_path, args.azure_dir)

    summary = []
    for folder, model_param in MODELS.items():
        print(f"== {folder} ==")
        out_dir = Path(args.out) / folder / f"run_date={run_date}"
        out_dir.mkdir(parents=True, exist_ok=True)

        for batch_no, batch in enumerate(chunks(points, BATCH_SIZE), start=1):
            params = {
                "latitude": ",".join(str(p[3]) for p in batch),
                "longitude": ",".join(str(p[4]) for p in batch),
                "daily": DAILY_VARIABLES,
                "models": model_param,
                "start_date": start.isoformat(),
                "end_date": end.isoformat(),
                "timezone": TIMEZONE,
            }
            try:
                resp = request_with_retry(params)
            except RuntimeError as exc:
                print(f"  batch {batch_no}: FAILED - {exc}")
                summary.append((folder, batch_no, "FAILED", str(exc)))
                continue

            # Save the response exactly as received (no parsing, no editing).
            path = out_dir / f"{folder}_{run_ts}_batch{batch_no:04d}.json"
            path.write_bytes(resp.content)
            if file_system_client is not None:
                upload_to_adls(file_system_client, path, args.azure_dir)

            problems, max_off = validate(resp.content, start, FORECAST_DAYS, batch)
            status = "OK" if not problems else "WARNING"
            print(f"  batch {batch_no}: {status} -> {path}  (max grid-cell offset {max_off:.0f} km)")
            for p in problems[:8]:
                print(f"      ! {p}")
            if len(problems) > 8:
                print(f"      ! ... and {len(problems) - 8} more")
            summary.append((folder, batch_no, status, "; ".join(problems)))
            time.sleep(PAUSE_BETWEEN_CALLS)
        print()

    failed = [s for s in summary if s[2] == "FAILED"]
    warned = [s for s in summary if s[2] == "WARNING"]
    print(f"Done. {len(summary)} request(s): "
          f"{len(summary) - len(failed) - len(warned)} OK, {len(warned)} warning(s), {len(failed)} failed.")
    if service_client is not None:
        service_client.close()
    if failed:
        # Raise instead of sys.exit(1): in a notebook sys.exit shows up as an unclear TrapExitException.
        raise RuntimeError(f"{len(failed)} request(s) failed - see log above")


if __name__ == "__main__":
    main()

