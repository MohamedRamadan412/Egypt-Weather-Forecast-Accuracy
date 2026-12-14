#!/usr/bin/env python
# coding: utf-8

# ## fetch_actuals_daily
# 
# 
# 

# In[1]:


"""
fetch_actuals_daily.py   (file 2 of 2 - run every day)
---------------------------------------------------
Pulls the ACTUAL daily temperatures (not forecasts) for the same 27 governorates.

The governorates come from the reference file created by fetch_forecasts_daily.py:
    <container>/[<azure-dir>/]reference/governorates/governorates.csv
This script only READS it (it has no list of its own), so it always uses the very same
capitals, in the very same order, as the forecasts.

For each capital the API returns the value of the NEAREST grid cell (on land by default,
the same rule the forecast API uses). The script prints how far that cell is from the
capital and warns if it is more than MAX_OFFSET_KM away.

Source : Open-Meteo Historical Weather API (https://archive-api.open-meteo.com/v1/archive)
Dataset: ERA5 reanalysis (models=era5, ~25 km), blending station, aircraft, buoy, radar and
         satellite observations. Documented as available "daily with 5 days delay".
Same variables and timezone (Africa/Cairo) as the forecasts, so the numbers are comparable.

Day by day
----------
Each run fetches a small rolling window that ENDS at (today - lag_days): by default the last
10 days ending 5 days ago. Run it every day = one new actual day per run, and the overlap
re-fetches recent days: a day that was still empty yesterday gets filled by a later run
(the number of requests stays 3 whatever the window length). In the files, a day can therefore
appear several times: when comparing, keep the LATEST non-null value per (governorate, date).
Raw JSON is saved exactly as returned; files are never overwritten.

Matching a forecast made 10 days earlier
----------------------------------------
A forecast run on day R covers R+1 .. R+10. For an actual day D, the forecast issued 10 days
before is the run with run_date = D - 10 (the LAST day of its window). Join on
(governorate, date) using the `daily.time` array in the JSON, not on array position.

Usage
-----
    pip install requests tzdata
    python fetch_actuals_daily.py --dry-run          # local reference only, no API calls
    python fetch_actuals_daily.py --local-only       # fetch, save only on this machine
    python fetch_actuals_daily.py                    # fetch + upload to ADLS (the normal daily run)
    python fetch_actuals_daily.py --start-date 2026-12-01 --end-date 2026-12-10   # backfill

Output
------
    output/actual_era5/run_date=YYYY-MM-DD/actual_era5_<UTC timestamp>_batch0001.json
    output/_locations/run_date=YYYY-MM-DD/locations_actual_<UTC timestamp>.csv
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
# Settings
# --------------------------------------------------------------------------
API_URL = "https://archive-api.open-meteo.com/v1/archive"
TIMEZONE = "Africa/Cairo"                  # same as the forecast script

# Reanalysis used as "what really happened". Do NOT use Open-Meteo's default "best match" or
# "ecmwf_ifs" here: for recent days they are the IFS forecast model's own output, so you
# would be comparing a forecast model with itself.
ACTUAL_MODEL = "era5"

DAILY_VARIABLES = "temperature_2m_max,temperature_2m_min"   # same as the forecasts

DEFAULT_LAG_DAYS = 5      # ERA5 is published with about 5 days delay
DEFAULT_DAYS_BACK = 10    # rolling window length (days): each day gets several chances to be filled
BATCH_SIZE = 9            # 27 governorates = exactly 3 requests (same batching as the forecasts)
MAX_RETRIES = 3
BACKOFF_SECONDS = 30      # doubles on every retry
PAUSE_BETWEEN_CALLS = 2   # polite delay between requests
MAX_OFFSET_KM = 40        # warn if the grid cell the API used is farther than this from the capital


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


def validate(raw_bytes, start, end, batch):
    """Check a response WITHOUT modifying it.
    Returns (problems, pending, max grid-cell offset in km).
      problems = real issues (wrong dates, nulls in the middle of the window, nothing at all)
      pending  = governorates whose LATEST day(s) are not published yet (normal for ERA5)"""
    problems, pending, max_offset = [], [], 0.0
    data = json.loads(raw_bytes)
    items = data if isinstance(data, list) else [data]
    expected_days = [(start + timedelta(days=i)).isoformat() for i in range((end - start).days + 1)]
    variables = DAILY_VARIABLES.split(",")
    if len(items) != len(batch):
        problems.append(f"expected {len(batch)} locations, got {len(items)}")

    for i, item in enumerate(items):
        name = batch[i][0] if i < len(batch) else f"#{i}"
        daily = item.get("daily")
        if not daily:
            problems.append(f"{name}: no 'daily' block")
            continue
        times = daily.get("time", [])
        if times != expected_days:
            problems.append(f"{name}: dates differ from the requested window")
        if any(len(daily.get(v, [])) != len(times) for v in variables):
            problems.append(f"{name}: value arrays do not match the dates")
        else:
            missing = [t for k, t in enumerate(times)
                       if any(daily[v][k] is None for v in variables)]
            if missing:
                have = [t for t in times if t not in missing]
                if have and all(m > max(have) for m in missing):
                    pending.append((name, missing))          # only the newest days are missing
                elif not have:
                    problems.append(f"{name}: NO values at all for {times[0]} .. {times[-1]}")
                else:
                    problems.append(f"{name}: gaps in the middle of the window: {', '.join(missing)}")
        # how far is the nearest grid cell the API used from the capital?
        if i < len(batch) and "latitude" in item and "longitude" in item:
            off = distance_km(batch[i][3], batch[i][4], item["latitude"], item["longitude"])
            max_offset = max(max_offset, off)
            if off > MAX_OFFSET_KM:
                problems.append(f"{name}: grid cell is {off:.0f} km from the capital")
    return problems, pending, max_offset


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
        description="Fetch actual (ERA5) daily temperatures for the 27 governorates.")
    parser.add_argument("--only", nargs="+", metavar="NAME",
                        help="only these governorates (English names, e.g. Cairo Aswan 'New Valley')")
    parser.add_argument("--lag-days", type=int, default=DEFAULT_LAG_DAYS,
                        help=f"the window ends this many days before today (default {DEFAULT_LAG_DAYS})")
    parser.add_argument("--days-back", type=int, default=DEFAULT_DAYS_BACK,
                        help=f"window length in days (default {DEFAULT_DAYS_BACK})")
    parser.add_argument("--start-date", help="YYYY-MM-DD (use with --end-date for a backfill)")
    parser.add_argument("--end-date", help="YYYY-MM-DD")
    parser.add_argument("--model", default=ACTUAL_MODEL,
                        help=f"Open-Meteo reanalysis model (default {ACTUAL_MODEL}); "
                             "test any other value in your browser first")
    parser.add_argument("--reference-csv", help="read the governorates from this local CSV instead of the reference file")
    parser.add_argument("--out", default="output", help="local output folder (default: ./output)")
    parser.add_argument("--local-only", action="store_true", help="do not use ADLS (reference file is read locally)")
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

    # ---- ADLS connection (skipped for --local-only / --dry-run) ----
    service_client = file_system_client = None
    if not (args.local_only or args.dry_run):
        storage_account = (args.storage_account or os.getenv("AZURE_STORAGE_ACCOUNT")
                           or "adlsprojectdepiwether")
        container = args.container or os.getenv("ADLS_CONTAINER") or "weather-data"
        service_client, file_system_client = create_adls_clients(storage_account, container)

    # ---- governorates: READ the reference file (this script never creates it) ----
    all_points = read_reference(file_system_client, args.azure_dir, args.out, args.reference_csv)
    if all_points is None:
        where = (reference_remote_path(args.azure_dir) if file_system_client is not None
                 else str(Path(args.out) / REFERENCE_PATH))
        raise RuntimeError(
            f"Governorate reference file not found: {where}\n"
            "Run fetch_forecasts_daily.py once first (it creates the file), "
            "or point to a local copy with --reference-csv.")
    print(f"Reference file loaded: {len(all_points)} governorates")

    points = all_points
    if args.only:
        wanted = {n.lower() for n in args.only}
        points = [p for p in all_points if p[0].lower() in wanted]
        unknown = wanted - {p[0].lower() for p in points}
        if unknown:
            raise ValueError(f"Unknown governorate name(s): {', '.join(sorted(unknown))}")

    cairo_today = datetime.now(ZoneInfo(TIMEZONE)).date()
    if args.start_date or args.end_date:
        if not (args.start_date and args.end_date):
            raise ValueError("--start-date and --end-date must be used together")
        start, end = date.fromisoformat(args.start_date), date.fromisoformat(args.end_date)
    else:
        end = cairo_today - timedelta(days=args.lag_days)
        start = end - timedelta(days=args.days_back - 1)
    if start > end:
        raise ValueError(f"start date {start} is after end date {end}")

    run_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    run_date = cairo_today.isoformat()
    n_requests = -(-len(points) // BATCH_SIZE)

    print(f"Run date (Cairo): {run_date}")
    print(f"Actuals window  : {start} -> {end}  ({(end - start).days + 1} day(s), model={args.model})")
    print(f"Governorates    : {len(points)}   Requests needed: {n_requests}")
    print(f"Matching forecast runs for lead = 10 days: run_date {start - timedelta(days=10)} "
          f"-> {end - timedelta(days=10)}\n")

    loc_path = save_locations(points, args.out, run_date, run_ts, prefix="locations_actual")
    print(f"Locations file  : {loc_path}\n")

    if args.dry_run:
        for gov, gov_ar, capital, lat, lon in points:
            print(f"  {gov:15s} {gov_ar:14s} {capital:15s} {lat:6.2f}, {lon:6.2f}")
        print("\nDry run: no API calls made.")
        return

    if file_system_client is not None:
        upload_to_adls(file_system_client, loc_path, args.azure_dir)

    folder = f"actual_{args.model}"
    out_dir = Path(args.out) / folder / f"run_date={run_date}"
    out_dir.mkdir(parents=True, exist_ok=True)

    summary = []
    print(f"== {folder} ==")
    for batch_no, batch in enumerate(chunks(points, BATCH_SIZE), start=1):
        params = {
            "latitude": ",".join(str(p[3]) for p in batch),
            "longitude": ",".join(str(p[4]) for p in batch),
            "daily": DAILY_VARIABLES,
            "models": args.model,
            "start_date": start.isoformat(),
            "end_date": end.isoformat(),
            "timezone": TIMEZONE,
        }
        try:
            resp = request_with_retry(params)
        except RuntimeError as exc:
            print(f"  batch {batch_no}: FAILED - {exc}")
            summary.append((batch_no, "FAILED", str(exc)))
            continue

        # Save the response exactly as received (no parsing, no editing).
        path = out_dir / f"{folder}_{run_ts}_batch{batch_no:04d}.json"
        path.write_bytes(resp.content)
        if file_system_client is not None:
            upload_to_adls(file_system_client, path, args.azure_dir)

        problems, pending, max_off = validate(resp.content, start, end, batch)
        status = "WARNING" if problems else ("PENDING" if pending else "OK")
        print(f"  batch {batch_no}: {status} -> {path}  (max grid-cell offset {max_off:.0f} km)")
        for p in problems[:8]:
            print(f"      ! {p}")
        if len(problems) > 8:
            print(f"      ! ... and {len(problems) - 8} more")
        if pending:
            days = sorted({d for _, ds in pending for d in ds})
            print(f"      ~ {len(pending)}/{len(batch)} governorates: newest day(s) not published yet "
                  f"({', '.join(days)}) - they will be filled by later runs")
        summary.append((batch_no, status, "; ".join(problems)))
        time.sleep(PAUSE_BETWEEN_CALLS)

    failed = [x for x in summary if x[1] == "FAILED"]
    warned = [x for x in summary if x[1] == "WARNING"]
    pend = [x for x in summary if x[1] == "PENDING"]
    ok = len(summary) - len(failed) - len(warned) - len(pend)
    print(f"\nDone. {len(summary)} request(s): {ok} OK, {len(pend)} pending (newest days not published yet), "
          f"{len(warned)} warning(s), {len(failed)} failed.")
    if service_client is not None:
        service_client.close()
    if failed:
        # Raise instead of sys.exit(1): in a notebook sys.exit shows up as an unclear TrapExitException.
        raise RuntimeError(f"{len(failed)} request(s) failed - see log above")


if __name__ == "__main__":
    main()

