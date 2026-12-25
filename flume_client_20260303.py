#!/usr/bin/env python3
"""
Flume Water API client.

Usage:
    python flume_client_20260303.py [--dry-run] [--days N] [--units UNIT] [--no-save]
    python flume_client_20260303.py --monthly [--dry-run] [--no-save]
    python flume_client_20260303.py --appliances [--appliance-days N] [--dry-run]
    python flume_client_20260303.py --build-html

Options:
    --dry-run       Print requests without calling the API.
    --days N        Number of past days to query (default: 7).
    --units UNIT    LITERS, GALLONS, CUBIC_FEET, or CUBIC_METERS (default: LITERS).
    --no-save       Skip writing results to CSV.
    --monthly       Fetch full monthly totals (all available years) into water_usage_monthly.csv.
"""

import argparse
import csv
import json
import os
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import jwt
import requests
from dotenv import load_dotenv

BASE_URL = "https://api.flumewater.com"
TOKEN_CACHE_FILE = Path(__file__).parent / ".flume_token_cache.json"
ENV_FILE = Path(__file__).parent / ".env"
CSV_FILE = Path(__file__).parent / "water_usage.csv"
CSV_COLUMNS = ["date", "value_liters", "value_gallons", "device_id", "fetched_at"]
MONTHLY_CSV_FILE = Path(__file__).parent / "water_usage_monthly.csv"
MONTHLY_CSV_COLUMNS = ["year", "month", "month_name", "value_liters", "value_gallons", "device_id", "fetched_at"]
APPLIANCE_CSV_FILE = Path(__file__).parent / "water_usage_appliances.csv"
LITERS_TO_GALLONS = 0.264172
MONTH_NAMES = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

# Leaf appliance types (no INDOOR/OUTDOOR aggregates). See Flume "Querying By Appliance".
APPLIANCE_API_TYPES = [
    "ALL",
    "TOILET",
    "SHOWER",
    "CLOTHES_WASHER",
    "DISH_WASHER",
    "FAUCET",
    "TUB",
    "IRRIGATION",
    "SPRINKLER",
    "HOSE",
    "DRIP",
    "SOAKER_HOSE",
    "POOL",
    "LEAK",
    "FLAPPER_LEAK",
    "HUMIDIFIER",
    "SOFTENER",
    "REVERSE_OSMOSIS",
]
APPLIANCE_CHART_TYPES = [t for t in APPLIANCE_API_TYPES if t != "ALL"]
APPLIANCE_LABELS = {
    "TOILET": "Toilet",
    "SHOWER": "Shower",
    "CLOTHES_WASHER": "Clothes washer",
    "DISH_WASHER": "Dishwasher",
    "FAUCET": "Faucet",
    "TUB": "Tub",
    "IRRIGATION": "Irrigation",
    "SPRINKLER": "Sprinkler",
    "HOSE": "Hose",
    "DRIP": "Drip",
    "SOAKER_HOSE": "Soaker hose",
    "POOL": "Pool",
    "LEAK": "Leak",
    "FLAPPER_LEAK": "Flapper leak",
    "HUMIDIFIER": "Humidifier",
    "SOFTENER": "Softener",
    "REVERSE_OSMOSIS": "Reverse osmosis",
}
# Dataset-long palette; fixed per appliance so stack colors stay recognizable.
APPLIANCE_COLORS = {
    "TOILET": "#0695D6",
    "SHOWER": "#0570A0",
    "CLOTHES_WASHER": "#5F60FF",
    "DISH_WASHER": "#FFC21A",
    "FAUCET": "#8DDAFC",
    "TUB": "#D74E26",
    "IRRIGATION": "#87BC40",
    "SPRINKLER": "#658D30",
    "HOSE": "#2BC275",
    "DRIP": "#CFE5B2",
    "SOAKER_HOSE": "#0570A0",
    "POOL": "#0695D6",
    "LEAK": "#D74E26",
    "FLAPPER_LEAK": "#658D30",
    "HUMIDIFIER": "#8DDAFC",
    "SOFTENER": "#2BC275",
    "REVERSE_OSMOSIS": "#666666",
}
APPLIANCE_UNCLASSIFIED_COLOR = "#CCCCCC"
APPLIANCE_CSV_COLUMNS = (
    ["date", "device_id", "fetched_at", "total_liters", "total_gallons"]
    + [f"{t.lower()}_liters" for t in APPLIANCE_CHART_TYPES]
)


# ---------------------------------------------------------------------------
# Credential loading
# ---------------------------------------------------------------------------

def load_credentials() -> dict:
    load_dotenv(ENV_FILE)
    required = ["FLUME_CLIENT_ID", "FLUME_CLIENT_SECRET", "FLUME_USERNAME", "FLUME_PASSWORD"]
    creds = {}
    missing = []
    for key in required:
        value = os.environ.get(key)
        if not value:
            missing.append(key)
        creds[key] = value
    if missing:
        print(f"[ERROR] Missing environment variables: {', '.join(missing)}")
        print(f"        Copy .env.example to .env and fill in your credentials.")
        sys.exit(1)
    return creds


# ---------------------------------------------------------------------------
# Token management
# ---------------------------------------------------------------------------

def _save_token_cache(data: dict) -> None:
    TOKEN_CACHE_FILE.write_text(json.dumps(data, indent=2))


def _load_token_cache() -> dict | None:
    if not TOKEN_CACHE_FILE.exists():
        return None
    try:
        return json.loads(TOKEN_CACHE_FILE.read_text())
    except (json.JSONDecodeError, OSError):
        return None


def _token_is_valid(access_token: str) -> bool:
    """Return True if the JWT has more than 60 seconds before expiry."""
    try:
        payload = jwt.decode(access_token, options={"verify_signature": False})
        exp = payload.get("exp", 0)
        return (exp - time.time()) > 60
    except Exception:
        return False


def decode_user_id(access_token: str) -> int:
    """Extract user_id from JWT payload without verifying the signature."""
    try:
        payload = jwt.decode(access_token, options={"verify_signature": False})
        return int(payload["user_id"])
    except (KeyError, ValueError, jwt.DecodeError) as exc:
        print(f"[ERROR] Could not decode user_id from token: {exc}")
        sys.exit(1)


def _parse_token_response(data: dict) -> tuple[str, str]:
    token_data = data["data"][0]
    access_token = token_data["access_token"]
    refresh_token = token_data["refresh_token"]
    return access_token, refresh_token


def _password_grant(creds: dict, dry_run: bool = False) -> tuple[str, str]:
    """Obtain access and refresh tokens via resource-owner password grant."""
    url = f"{BASE_URL}/oauth/token"
    body = {
        "grant_type": "password",
        "client_id": creds["FLUME_CLIENT_ID"],
        "client_secret": creds["FLUME_CLIENT_SECRET"],
        "username": creds["FLUME_USERNAME"],
        "password": creds["FLUME_PASSWORD"],
    }

    if dry_run:
        print("[DRY-RUN] Would POST to:", url)
        print("[DRY-RUN] Body (secrets redacted):", json.dumps({
            **body,
            "client_secret": "***",
            "password": "***",
        }, indent=2))
        return ("dry_run_access_token", "dry_run_refresh_token")

    print("[AUTH] Requesting new access token (password grant)...")
    resp = requests.post(url, json=body, timeout=15)
    resp.raise_for_status()
    access_token, refresh_token = _parse_token_response(resp.json())
    _save_token_cache({"access_token": access_token, "refresh_token": refresh_token})
    print("[AUTH] Token obtained and cached.")
    return access_token, refresh_token


def refresh_access_token(creds: dict, refresh_token: str, dry_run: bool = False) -> tuple[str, str]:
    """Exchange a refresh token for a new access token and refresh token pair."""
    url = f"{BASE_URL}/oauth/token"
    body = {
        "grant_type": "refresh_token",
        "refresh_token": refresh_token,
        "client_id": creds["FLUME_CLIENT_ID"],
        "client_secret": creds["FLUME_CLIENT_SECRET"],
    }

    if dry_run:
        print("[DRY-RUN] Would POST token refresh to:", url)
        return ("dry_run_access_token", "dry_run_refresh_token")

    resp = requests.post(url, json=body, timeout=15)
    resp.raise_for_status()
    access_token, new_refresh = _parse_token_response(resp.json())
    _save_token_cache({"access_token": access_token, "refresh_token": new_refresh})
    print("[AUTH] Token refreshed.")
    return access_token, new_refresh


def get_token(creds: dict, dry_run: bool = False) -> tuple[str, str]:
    """
    Return (access_token, refresh_token).
    Uses cache if valid; else refresh_token grant; else password grant.
    """
    cache = _load_token_cache()
    if cache and _token_is_valid(cache.get("access_token", "")):
        print("[AUTH] Using cached access token.")
        return cache["access_token"], cache.get("refresh_token", "")

    cached_refresh = (cache or {}).get("refresh_token", "")
    if cached_refresh:
        if dry_run:
            print("[DRY-RUN] Cached access token expired; would refresh.")
            return refresh_access_token(creds, cached_refresh, dry_run=True)
        print("[AUTH] Cached access token expired; refreshing...")
        try:
            return refresh_access_token(creds, cached_refresh, dry_run=False)
        except requests.HTTPError:
            print("[AUTH] Refresh failed; falling back to password grant.")

    return _password_grant(creds, dry_run=dry_run)


@dataclass
class AuthContext:
    """Holds tokens for API calls; can refresh on 401 without re-reading the cache file."""

    creds: dict
    access_token: str
    refresh_token: str
    dry_run: bool = False

    def refresh_tokens(self) -> None:
        if self.dry_run:
            return
        if self.refresh_token:
            try:
                self.access_token, self.refresh_token = refresh_access_token(
                    self.creds, self.refresh_token, dry_run=False,
                )
                return
            except requests.HTTPError:
                print("[AUTH] Refresh failed; falling back to password grant.")
        self.access_token, self.refresh_token = _password_grant(self.creds, dry_run=False)


def authorized_request(ctx: AuthContext, method: str, url: str, **kwargs) -> requests.Response:
    """Issue an API request; on 401, refresh tokens once and retry."""
    timeout = kwargs.pop("timeout", 15)
    headers = dict(kwargs.pop("headers", {}))
    headers["Authorization"] = f"Bearer {ctx.access_token}"
    resp = requests.request(method, url, headers=headers, timeout=timeout, **kwargs)
    if resp.status_code == 401 and not ctx.dry_run:
        print("[AUTH] Access token rejected (401); refreshing...")
        ctx.refresh_tokens()
        headers["Authorization"] = f"Bearer {ctx.access_token}"
        resp = requests.request(method, url, headers=headers, timeout=timeout, **kwargs)
    resp.raise_for_status()
    return resp


def query_usage_by_appliance(
    user_id: int,
    device_id: str,
    auth: AuthContext,
    since: datetime,
    until: datetime,
    bucket: str = "DAY",
    units: str = "LITERS",
) -> list[dict]:
    """POST a water query with appliance disaggregation (types per day)."""
    url = f"{BASE_URL}/users/{user_id}/devices/{device_id}/query"
    request_id = "daily_appliances"

    body = {
        "queries": [
            {
                "request_id": request_id,
                "since_datetime": since.strftime("%Y-%m-%d %H:%M:%S"),
                "until_datetime": until.strftime("%Y-%m-%d %H:%M:%S"),
                "bucket": bucket,
                "units": units,
                "sort_direction": "ASC",
                "types": APPLIANCE_API_TYPES,
            }
        ]
    }

    if auth.dry_run:
        print("[DRY-RUN] Would POST appliance query to:", url)
        print("[DRY-RUN] Query body:", json.dumps(body, indent=2))
        return [
            {
                "datetime": since.strftime("%Y-%m-%d %H:%M:%S"),
                "value": 100.0,
                "types": {"TOILET": 20.0, "SHOWER": 30.0, "CLOTHES_WASHER": 10.0},
            },
        ]

    resp = authorized_request(auth, "POST", url, json=body)
    data = resp.json()
    rows = data["data"][0].get(request_id, [])
    return rows


# ---------------------------------------------------------------------------
# Device discovery
# ---------------------------------------------------------------------------

def get_devices(user_id: int, auth: AuthContext) -> list[dict]:
    """Return all devices registered to the user."""
    url = f"{BASE_URL}/users/{user_id}/devices"

    if auth.dry_run:
        print("[DRY-RUN] Would GET:", url)
        return [{"id": "dry_run_device_id", "type": 2, "location_name": "Dry Run Home"}]

    resp = authorized_request(auth, "GET", url)
    data = resp.json()
    devices = data.get("data", [])
    print(f"[DEVICES] Found {len(devices)} device(s).")
    return devices


def get_primary_location(user_id: int, auth: AuthContext) -> str:
    """Return the name of the primary location, or 'Unknown' if unavailable."""
    if auth.dry_run:
        return "Dry Run Home"
    url = f"{BASE_URL}/users/{user_id}/locations"
    try:
        resp = authorized_request(auth, "GET", url)
        locations = resp.json().get("data", [])
        primary = next((loc for loc in locations if loc.get("primary_location")), None)
        if primary:
            city = primary.get("city", "")
            state = primary.get("state", "")
            name = primary.get("name", "Home")
            return f"{name} — {city}, {state}" if city else name
    except Exception:
        pass
    return "Unknown"


def pick_meter(devices: list[dict]) -> dict:
    """Return the first device of type 2 (physical meter). Exit if none found."""
    meters = [d for d in devices if d.get("type") == 2]
    if not meters:
        print("[ERROR] No Flume meter (type=2) found on this account.")
        sys.exit(1)
    if len(meters) > 1:
        print(f"[DEVICES] Multiple meters found; using the first: {meters[0]['id']}")
    return meters[0]


# ---------------------------------------------------------------------------
# Water usage query
# ---------------------------------------------------------------------------

def query_usage(
    user_id: int,
    device_id: str,
    auth: AuthContext,
    since: datetime,
    until: datetime,
    bucket: str = "DAY",
    units: str = "LITERS",
) -> list[dict]:
    """POST a water usage query and return the result rows."""
    url = f"{BASE_URL}/users/{user_id}/devices/{device_id}/query"
    request_id = "daily_usage"

    body = {
        "queries": [
            {
                "request_id": request_id,
                "since_datetime": since.strftime("%Y-%m-%d %H:%M:%S"),
                "until_datetime": until.strftime("%Y-%m-%d %H:%M:%S"),
                "bucket": bucket,
                "units": units,
                "sort_direction": "ASC",
            }
        ]
    }

    if auth.dry_run:
        print("[DRY-RUN] Would POST to:", url)
        print("[DRY-RUN] Query body:", json.dumps(body, indent=2))
        return [
            {"datetime": since.strftime("%Y-%m-%d %H:%M:%S"), "value": 42.0},
        ]

    resp = authorized_request(auth, "POST", url, json=body)
    data = resp.json()
    rows = data["data"][0].get(request_id, [])
    return rows


# ---------------------------------------------------------------------------
# CSV persistence
# ---------------------------------------------------------------------------

def _load_existing_dates(device_id: str) -> set[str]:
    """Return the set of dates already stored in the CSV for this device."""
    if not CSV_FILE.exists():
        return set()
    existing = set()
    with CSV_FILE.open(newline="") as f:
        for row in csv.DictReader(f):
            if row.get("device_id") == str(device_id):
                existing.add(row["date"])
    return existing


def save_to_csv(rows: list[dict], device_id: str, dry_run: bool = False) -> int:
    """
    Append new rows to the CSV, skipping dates already present for this device.
    Returns the number of rows written.
    """
    existing_dates = _load_existing_dates(device_id)
    write_header = not CSV_FILE.exists()
    fetched_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    new_rows = []
    for row in rows:
        raw_dt = row.get("datetime", "")
        date = raw_dt[:10] if raw_dt else ""
        if not date or date in existing_dates:
            continue
        liters = round(row.get("value", 0.0), 4)
        new_rows.append({
            "date": date,
            "value_liters": liters,
            "value_gallons": round(liters * LITERS_TO_GALLONS, 4),
            "device_id": device_id,
            "fetched_at": fetched_at,
        })

    if dry_run:
        print(f"[DRY-RUN] Would write {len(new_rows)} new row(s) to {CSV_FILE.name} "
              f"(skipping {len(rows) - len(new_rows)} duplicate(s)).")
        return len(new_rows)

    if not new_rows:
        print(f"[CSV] No new rows to write — all dates already present.")
        return 0

    with CSV_FILE.open("a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS)
        if write_header:
            writer.writeheader()
        writer.writerows(new_rows)

    print(f"[CSV] Wrote {len(new_rows)} new row(s) to {CSV_FILE.name} "
          f"(skipped {len(rows) - len(new_rows)} duplicate(s)).")
    return len(new_rows)


def _appliance_row_to_csv_dict(row: dict, device_id: str, fetched_at: str) -> dict:
    raw_dt = row.get("datetime", "")
    date = raw_dt[:10] if raw_dt else ""
    types = row.get("types") or {}
    total_liters = round(float(row.get("value", 0.0) or 0.0), 4)
    out: dict = {
        "date": date,
        "device_id": str(device_id),
        "fetched_at": fetched_at,
        "total_liters": total_liters,
        "total_gallons": round(total_liters * LITERS_TO_GALLONS, 4),
    }
    for api_type in APPLIANCE_CHART_TYPES:
        liters = round(float(types.get(api_type, 0.0) or 0.0), 4)
        out[f"{api_type.lower()}_liters"] = liters
    return out


def save_appliances_csv(rows: list[dict], device_id: str, dry_run: bool = False) -> int:
    """
    Upsert daily appliance rows by date for this device.
    Re-fetched dates overwrite prior values (Flume can revise disaggregation).
    """
    fetched_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    incoming: dict[str, dict] = {}
    for row in rows:
        csv_row = _appliance_row_to_csv_dict(row, device_id, fetched_at)
        if csv_row["date"]:
            incoming[csv_row["date"]] = csv_row

    if not incoming:
        print("[APPLIANCE CSV] No rows to write.")
        return 0

    existing_by_date: dict[str, dict] = {}
    if APPLIANCE_CSV_FILE.exists():
        with APPLIANCE_CSV_FILE.open(newline="") as f:
            for stored in csv.DictReader(f):
                if stored.get("device_id") == str(device_id) and stored.get("date"):
                    existing_by_date[stored["date"]] = stored

    updated = sum(1 for d in incoming if d in existing_by_date)
    existing_by_date.update(incoming)
    all_rows = [existing_by_date[d] for d in sorted(existing_by_date)]

    if dry_run:
        print(f"[DRY-RUN] Would upsert {len(incoming)} day(s) to {APPLIANCE_CSV_FILE.name} "
              f"({updated} updated).")
        return len(incoming)

    with APPLIANCE_CSV_FILE.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=APPLIANCE_CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(all_rows)

    added = len(incoming) - updated
    print(f"[APPLIANCE CSV] Wrote {len(incoming)} day(s) to {APPLIANCE_CSV_FILE.name} "
          f"({added} new, {updated} updated).")
    return len(incoming)


# ---------------------------------------------------------------------------
# Output formatting
# ---------------------------------------------------------------------------

def print_usage_table(rows: list[dict], units: str) -> None:
    unit_label = units.lower().replace("_", " ")
    print(f"\n{'Date':<22} {'Usage':>12}")
    print("-" * 36)
    total = 0.0
    for row in rows:
        dt = row.get("datetime", "N/A")
        val = row.get("value", 0.0)
        total += val
        print(f"{dt:<22} {val:>10.2f}  {unit_label}")
    print("-" * 36)
    print(f"{'Total':<22} {total:>10.2f}  {unit_label}\n")


# ---------------------------------------------------------------------------
# Monthly fetch + persistence
# ---------------------------------------------------------------------------

def fetch_monthly_year(
    user_id: int,
    device_id: str,
    auth: AuthContext,
    year: int,
) -> list[dict]:
    """Fetch monthly totals (LITERS) for a full calendar year."""
    since = datetime(year, 1, 1, 0, 0, 0)
    until = datetime(year + 1, 1, 1, 0, 0, 0)
    url = f"{BASE_URL}/users/{user_id}/devices/{device_id}/query"
    request_id = f"monthly_{year}"

    body = {
        "queries": [
            {
                "request_id": request_id,
                "since_datetime": since.strftime("%Y-%m-%d %H:%M:%S"),
                "until_datetime": until.strftime("%Y-%m-%d %H:%M:%S"),
                "bucket": "MON",
                "units": "LITERS",
                "sort_direction": "ASC",
            }
        ]
    }

    if auth.dry_run:
        print(f"[DRY-RUN] Would POST monthly query for {year}")
        return [{"datetime": f"{year}-01-01 00:00:00", "value": 100.0}]

    resp = authorized_request(auth, "POST", url, json=body)
    data = resp.json()
    return data["data"][0].get(request_id, [])


def save_monthly_csv(rows_by_year: dict[int, list[dict]], device_id: str, dry_run: bool = False) -> int:
    """
    Write monthly rows to water_usage_monthly.csv.
    Past months are append-only (skipped if already present).
    The current calendar month is always overwritten with the latest API value,
    since the month is still in-progress and the stored value may be stale.
    rows_by_year: {year: [{"datetime": ..., "value": ...}, ...]}
    """
    now = datetime.now(timezone.utc)
    current_year = str(now.year)
    current_month = str(now.month)

    # Load existing rows. Identify which rows for this device were fetched mid-month
    # (fetched_at year/month == the row's own year/month) — those are potentially stale
    # partial values and must be refreshed.
    existing_rows: list[dict] = []
    existing_keys: set[tuple[str, str]] = set()
    stale_keys: set[tuple[str, str]] = set()

    if MONTHLY_CSV_FILE.exists():
        with MONTHLY_CSV_FILE.open(newline="") as f:
            for row in csv.DictReader(f):
                existing_rows.append(row)
                if row.get("device_id") == str(device_id):
                    key = (row["year"], row["month"])
                    existing_keys.add(key)
                    # Fetched before the month ended → value was partial
                    try:
                        fa = datetime.fromisoformat(row["fetched_at"].replace("Z", "+00:00"))
                        if str(fa.year) == row["year"] and str(fa.month) == row["month"]:
                            stale_keys.add(key)
                    except (ValueError, KeyError):
                        pass

    fetched_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    new_rows: list[dict] = []
    updated_keys: set[tuple[str, str]] = set()

    for year, rows in sorted(rows_by_year.items()):
        for row in rows:
            raw_dt = row.get("datetime", "")
            if not raw_dt:
                continue
            month = str(datetime.strptime(raw_dt[:10], "%Y-%m-%d").month)
            key = (str(year), month)
            is_current_month = (str(year) == current_year and month == current_month)

            # Skip months already stored that were NOT fetched mid-month,
            # unless it's the current in-progress month.
            if key in existing_keys and key not in stale_keys and not is_current_month:
                continue

            liters = round(row.get("value", 0.0), 4)
            new_rows.append({
                "year": year,
                "month": month,
                "month_name": MONTH_NAMES[int(month) - 1],
                "value_liters": liters,
                "value_gallons": round(liters * LITERS_TO_GALLONS, 4),
                "device_id": device_id,
                "fetched_at": fetched_at,
            })
            if key in existing_keys:
                updated_keys.add(key)

    if dry_run:
        print(f"[DRY-RUN] Would write {len(new_rows)} monthly row(s) to {MONTHLY_CSV_FILE.name} "
              f"({len(updated_keys)} update(s) including {len(stale_keys)} stale mid-month row(s)).")
        return len(new_rows)

    if not new_rows:
        print("[MONTHLY CSV] No new rows to write — all months already present and complete.")
        return 0

    # Rebuild the CSV: drop rows being replaced, then append fresh values.
    retained = [
        r for r in existing_rows
        if not (r.get("device_id") == str(device_id)
                and (r["year"], r["month"]) in updated_keys)
    ]
    all_rows = retained + new_rows

    with MONTHLY_CSV_FILE.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=MONTHLY_CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(all_rows)

    added = len(new_rows) - len(updated_keys)
    print(f"[MONTHLY CSV] Wrote {len(new_rows)} row(s) to {MONTHLY_CSV_FILE.name} "
          f"({added} new, {len(updated_keys)} updated).")
    return len(new_rows)


def run_monthly(user_id: int, device_id: str, auth: AuthContext) -> None:
    """Fetch all available monthly data from install year through current year."""
    current_year = datetime.now().year
    # Flume launched ~2018; cap backfill at 3 years to avoid hammering the API
    start_year = current_year - 2
    rows_by_year: dict[int, list[dict]] = {}

    for year in range(start_year, current_year + 1):
        print(f"[MONTHLY] Fetching {year}...")
        rows = fetch_monthly_year(user_id, device_id, auth, year)
        non_zero = [r for r in rows if r.get("value", 0) > 0]
        print(f"[MONTHLY] {year}: {len(non_zero)} month(s) with data")
        if non_zero:
            rows_by_year[year] = non_zero

    if rows_by_year:
        save_monthly_csv(rows_by_year, device_id, dry_run=auth.dry_run)
    else:
        print("[MONTHLY] No data returned for any year.")


def run_appliances(
    user_id: int,
    device_id: str,
    auth: AuthContext,
    days: int,
    units: str = "LITERS",
) -> None:
    """Fetch daily appliance breakdown for the past N days (through start of today)."""
    until = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
    since = until - timedelta(days=days)
    print(f"[APPLIANCE] Fetching daily breakdown {since.date()} to {until.date()}...")
    rows = query_usage_by_appliance(
        user_id=user_id,
        device_id=device_id,
        auth=auth,
        since=since,
        until=until,
        units=units,
    )
    if not rows:
        print("[APPLIANCE] No data returned for this period.")
        return
    has_types = any(row.get("types") for row in rows)
    if not has_types:
        print("[APPLIANCE] API returned totals only (no 'types' field). "
              "Appliance breakdown may not be enabled for this installation.")
    save_appliances_csv(rows, device_id, dry_run=auth.dry_run)


# ---------------------------------------------------------------------------
# HTML chart generation
# ---------------------------------------------------------------------------

HTML_FILE = Path(__file__).parent / "index.html"
APPLIANCES_HTML_FILE = Path(__file__).parent / "appliances.html"

_NAV_CSS = """
    nav.site-nav { display: flex; gap: 0.75rem; justify-content: center; margin-bottom: 1.25rem; }
    nav.site-nav a {
      font-size: 0.8rem; color: #888; text-decoration: none; padding: 0.35rem 0.75rem;
      border-radius: 999px; border: 1px solid #333;
    }
    nav.site-nav a:hover { color: #ccc; border-color: #555; }
    nav.site-nav a.active { background: #252836; color: #fff; border-color: #444; }
"""


def _read_monthly_csv_as_json() -> str:
    """Read water_usage_monthly.csv and return it as a JSON string for embedding."""
    if not MONTHLY_CSV_FILE.exists():
        return "[]"
    rows = []
    with MONTHLY_CSV_FILE.open(newline="") as f:
        for row in csv.DictReader(f):
            rows.append({
                "year": row["year"],
                "month": row["month"],
                "month_name": row["month_name"],
                "value_liters": float(row["value_liters"]),
                "value_gallons": float(row["value_gallons"]),
            })
    return json.dumps(rows)


def generate_html(location: str = "Home", dry_run: bool = False) -> None:
    """Write index.html with monthly data embedded as inline JSON."""
    data_json = _read_monthly_csv_as_json()
    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Home Water Usage — {location}</title>
  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.4/dist/chart.umd.min.js"></script>
  <style>
    *, *::before, *::after {{ box-sizing: border-box; margin: 0; padding: 0; }}
    body {{
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: #0f1117;
      color: #e0e0e0;
      min-height: 100vh;
      display: flex;
      flex-direction: column;
      align-items: center;
      padding: 2rem 1rem;
    }}
    header {{ text-align: center; margin-bottom: 2rem; }}
    header h1 {{ font-size: 1.5rem; font-weight: 600; color: #ffffff; letter-spacing: -0.02em; }}
    header p {{ font-size: 0.85rem; color: #888; margin-top: 0.35rem; }}
    .controls {{ display: flex; gap: 0.5rem; margin-bottom: 1.5rem; }}
    .toggle-btn {{
      padding: 0.4rem 1rem; border-radius: 999px; border: 1px solid #333;
      background: #1a1d27; color: #aaa; font-size: 0.8rem; cursor: pointer; transition: all 0.15s;
    }}
    .toggle-btn.active {{ background: #1A6BFF; border-color: #1A6BFF; color: #fff; }}
    .chart-wrap {{
      width: 100%; max-width: 900px; background: #1a1d27;
      border-radius: 12px; padding: 1.5rem; border: 1px solid #252836;
    }}
    canvas {{ width: 100% !important; }}
    .legend {{ display: flex; gap: 1.5rem; justify-content: center; margin-top: 1.25rem; flex-wrap: wrap; }}
    .legend-item {{ display: flex; align-items: center; gap: 0.4rem; font-size: 0.8rem; color: #bbb; }}
    .legend-dot {{ width: 10px; height: 10px; border-radius: 50%; }}
    footer {{ margin-top: 2rem; font-size: 0.75rem; color: #555; text-align: center; }}
    #status {{ font-size: 0.8rem; color: #666; margin-bottom: 1rem; }}
{_NAV_CSS}
  </style>
</head>
<body>
  <header>
    <h1>Home Water Usage</h1>
    <p>{location} &mdash; Monthly totals by year</p>
  </header>
  <nav class="site-nav" aria-label="Site">
    <a href="index.html" class="active">Monthly</a>
    <a href="appliances.html">By appliance</a>
  </nav>
  <div class="controls">
    <button class="toggle-btn active" id="btn-gallons" onclick="setUnit('gallons')">Gallons</button>
    <button class="toggle-btn" id="btn-liters" onclick="setUnit('liters')">Liters</button>
  </div>
  <p id="status"></p>
  <div class="chart-wrap">
    <canvas id="chart" height="380"></canvas>
    <div class="legend" id="legend"></div>
  </div>
  <footer>Data source: Flume Water API &mdash; generated {generated_at}</footer>

  <script>
    const RAW_DATA = {data_json};
    const MONTHS = ["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"];
    const COLORS = ["#1A6BFF","#88A943","#A80C7C","#DBAE06","#008C4A","#36A5CC"];

    let chartInstance = null;
    let currentUnit = "gallons";

    // Group by year -> month
    const allData = {{}};
    RAW_DATA.forEach(row => {{
      if (!allData[row.year]) allData[row.year] = {{}};
      allData[row.year][parseInt(row.month)] = row;
    }});

    const years = Object.keys(allData).sort();
    document.getElementById("status").textContent =
      RAW_DATA.length + " months of data across " + years.join(", ");

    function setUnit(unit) {{
      currentUnit = unit;
      document.getElementById("btn-gallons").classList.toggle("active", unit === "gallons");
      document.getElementById("btn-liters").classList.toggle("active", unit === "liters");
      renderChart();
    }}

    function buildDatasets(unit) {{
      return years.map((year, i) => {{
        const byMonth = allData[year];
        const data = MONTHS.map((_, mi) => {{
          const row = byMonth[mi + 1];
          if (!row) return null;
          return unit === "gallons" ? row.value_gallons : row.value_liters;
        }});
        const color = COLORS[i % COLORS.length];
        return {{
          label: year, data,
          borderColor: color, backgroundColor: color + "22",
          pointBackgroundColor: color, pointRadius: 4, pointHoverRadius: 6,
          borderWidth: 2, tension: 0.3, spanGaps: false,
        }};
      }});
    }}

    function renderChart() {{
      const unit = currentUnit;
      const label = unit === "gallons" ? "Gallons" : "Liters";
      const datasets = buildDatasets(unit);

      if (chartInstance) {{
        chartInstance.data.datasets = datasets;
        chartInstance.options.plugins.tooltip.callbacks.label = ctx =>
          ` ${{ctx.dataset.label}}: ${{ctx.parsed.y !== null
            ? ctx.parsed.y.toLocaleString(undefined, {{maximumFractionDigits: 0}})
            : "—"}} ${{label.toLowerCase()}}`;
        chartInstance.options.scales.y.title.text = label;
        chartInstance.update();
        return;
      }}

      const ctx = document.getElementById("chart").getContext("2d");
      chartInstance = new Chart(ctx, {{
        type: "line",
        data: {{ labels: MONTHS, datasets }},
        options: {{
          responsive: true,
          interaction: {{ mode: "index", intersect: false }},
          plugins: {{
            legend: {{ display: false }},
            tooltip: {{
              backgroundColor: "#1e2130", borderColor: "#333", borderWidth: 1,
              titleColor: "#eee", bodyColor: "#ccc",
              callbacks: {{
                label: ctx =>
                  ` ${{ctx.dataset.label}}: ${{ctx.parsed.y !== null
                    ? ctx.parsed.y.toLocaleString(undefined, {{maximumFractionDigits: 0}})
                    : "—"}} ${{label.toLowerCase()}}`
              }}
            }}
          }},
          scales: {{
            x: {{ grid: {{ color: "#252836" }}, ticks: {{ color: "#888" }} }},
            y: {{
              beginAtZero: true,
              grid: {{ color: "#252836" }},
              ticks: {{ color: "#888", callback: v => v.toLocaleString() }},
              title: {{ display: true, text: label, color: "#666", font: {{ size: 11 }} }}
            }}
          }}
        }}
      }});

      // Custom legend
      const legendEl = document.getElementById("legend");
      legendEl.innerHTML = "";
      years.forEach((year, i) => {{
        const color = COLORS[i % COLORS.length];
        legendEl.innerHTML +=
          `<div class="legend-item"><div class="legend-dot" style="background:${{color}}"></div><span>${{year}}</span></div>`;
      }});
    }}

    renderChart();
  </script>
</body>
</html>"""

    if dry_run:
        print(f"[DRY-RUN] Would write index.html with {len(json.loads(data_json))} embedded rows.")
        return

    HTML_FILE.write_text(html, encoding="utf-8")
    print(f"[HTML] index.html generated with {len(json.loads(data_json))} embedded rows.")


def _read_appliance_csv_as_json() -> str:
    if not APPLIANCE_CSV_FILE.exists():
        return "[]"
    rows: list[dict] = []
    with APPLIANCE_CSV_FILE.open(newline="") as f:
        for row in csv.DictReader(f):
            item = {
                "date": row["date"],
                "total_liters": float(row["total_liters"]),
                "total_gallons": float(row["total_gallons"]),
            }
            for api_type in APPLIANCE_CHART_TYPES:
                key = api_type.lower()
                item[key] = float(row.get(f"{key}_liters", 0) or 0)
            rows.append(item)
    return json.dumps(rows)


def generate_appliances_html(location: str = "Home", dry_run: bool = False) -> None:
    """Write appliances.html with daily stacked appliance chart."""
    data_json = _read_appliance_csv_as_json()
    labels_json = json.dumps({k.lower(): v for k, v in APPLIANCE_LABELS.items()})
    order_json = json.dumps([t.lower() for t in APPLIANCE_CHART_TYPES])
    type_colors_json = json.dumps(
        {api_type.lower(): hex_color for api_type, hex_color in APPLIANCE_COLORS.items()}
    )
    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Water by appliance — {location}</title>
  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.4/dist/chart.umd.min.js"></script>
  <style>
    *, *::before, *::after {{ box-sizing: border-box; margin: 0; padding: 0; }}
    body {{
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: #0f1117;
      color: #e0e0e0;
      min-height: 100vh;
      display: flex;
      flex-direction: column;
      align-items: center;
      padding: 2rem 1rem;
    }}
    header {{ text-align: center; margin-bottom: 2rem; }}
    header h1 {{ font-size: 1.5rem; font-weight: 600; color: #ffffff; letter-spacing: -0.02em; }}
    header p {{ font-size: 0.85rem; color: #888; margin-top: 0.35rem; }}
    .controls {{ display: flex; gap: 0.5rem; margin-bottom: 1rem; flex-wrap: wrap; justify-content: center; }}
    .toggle-btn {{
      padding: 0.4rem 1rem; border-radius: 999px; border: 1px solid #333;
      background: #1a1d27; color: #aaa; font-size: 0.8rem; cursor: pointer; transition: all 0.15s;
    }}
    .toggle-btn.active {{ background: #1A6BFF; border-color: #1A6BFF; color: #fff; }}
    .chart-wrap {{
      width: 100%; max-width: 960px; background: #1a1d27;
      border-radius: 12px; padding: 1.5rem; border: 1px solid #252836;
    }}
    canvas {{ width: 100% !important; }}
    .legend {{ display: flex; gap: 1rem; justify-content: center; margin-top: 1.25rem; flex-wrap: wrap; }}
    .legend-hint {{ font-size: 0.7rem; color: #555; text-align: center; margin-top: 0.65rem; }}
    .legend-item {{
      display: flex; align-items: center; gap: 0.4rem; font-size: 0.75rem; color: #bbb;
      cursor: pointer; user-select: none; border-radius: 6px; padding: 0.2rem 0.35rem;
      transition: color 0.15s, opacity 0.15s;
      border: none; background: transparent; font: inherit;
    }}
    .legend-item:hover {{ color: #e0e0e0; background: #252836; }}
    .legend-item.hidden {{ opacity: 0.5; }}
    .legend-item.hidden .legend-label {{ text-decoration: line-through; color: #666; }}
    .legend-item.hidden .legend-dot {{ opacity: 0.35; }}
    .legend-dot {{ width: 10px; height: 10px; border-radius: 2px; flex-shrink: 0; }}
    footer {{ margin-top: 2rem; font-size: 0.75rem; color: #555; text-align: center; max-width: 36rem; line-height: 1.45; }}
    #status {{ font-size: 0.8rem; color: #666; margin-bottom: 1rem; text-align: center; }}
{_NAV_CSS}
  </style>
</head>
<body>
  <header>
    <h1>Water by appliance</h1>
    <p>{location} &mdash; daily stacked use (Flume disaggregation)</p>
  </header>
  <nav class="site-nav" aria-label="Site">
    <a href="index.html">Monthly</a>
    <a href="appliances.html" class="active">By appliance</a>
  </nav>
  <div class="controls">
    <button class="toggle-btn active" id="btn-gallons" onclick="setUnit('gallons')">Gallons</button>
    <button class="toggle-btn" id="btn-liters" onclick="setUnit('liters')">Liters</button>
    <button class="toggle-btn active" id="btn-90" onclick="setWindow(90)">90 days</button>
    <button class="toggle-btn" id="btn-30" onclick="setWindow(30)">30 days</button>
  </div>
  <p id="status"></p>
  <div class="chart-wrap">
    <canvas id="chart" height="400"></canvas>
    <div class="legend" id="legend"></div>
    <p class="legend-hint" id="legend-hint">Click a category to show or hide it on the chart.</p>
  </div>
  <footer>Data source: Flume Water API &mdash; generated {generated_at}.
    Appliance splits may lag by a day and do not always sum to the daily total.</footer>

  <script>
    const RAW_DATA = {data_json};
    const TYPE_ORDER = {order_json};
    const TYPE_LABELS = {labels_json};
    const TYPE_COLORS = {type_colors_json};
    const UNCLASSIFIED_COLOR = "{APPLIANCE_UNCLASSIFIED_COLOR}";
    const LITERS_TO_GALLONS = 0.264172;

    function colorForType(t) {{
      return TYPE_COLORS[t] || "#666666";
    }}

    let chartInstance = null;
    let currentUnit = "gallons";
    let windowDays = 90;
    const hiddenDatasetLabels = new Set();

    const sorted = [...RAW_DATA].sort((a, b) => a.date.localeCompare(b.date));

    function sliceWindow() {{
      if (sorted.length <= windowDays) return sorted;
      return sorted.slice(sorted.length - windowDays);
    }}

    function setUnit(unit) {{
      currentUnit = unit;
      document.getElementById("btn-gallons").classList.toggle("active", unit === "gallons");
      document.getElementById("btn-liters").classList.toggle("active", unit === "liters");
      renderChart();
    }}

    function setWindow(days) {{
      windowDays = days;
      document.getElementById("btn-90").classList.toggle("active", days === 90);
      document.getElementById("btn-30").classList.toggle("active", days === 30);
      renderChart();
    }}

    function activeTypes(rows) {{
      const totals = {{}};
      TYPE_ORDER.forEach(t => {{ totals[t] = 0; }});
      rows.forEach(row => {{
        TYPE_ORDER.forEach(t => {{
          totals[t] += row[t] || 0;
        }});
      }});
      const used = TYPE_ORDER.filter(t => totals[t] > 0.01);
      return used.length ? used : TYPE_ORDER.slice(0, 4);
    }}

    function renderChart() {{
      const rows = sliceWindow();
      const unit = currentUnit;
      const unitLabel = unit === "gallons" ? "gal" : "L";
      const types = activeTypes(rows);
      const labels = rows.map(r => r.date.slice(5));

      document.getElementById("status").textContent =
        rows.length
          ? `${{rows.length}} day(s) — ${{rows[0].date}} through ${{rows[rows.length - 1].date}}`
          : "No appliance data yet. Run flume_client with --appliances.";

      const datasets = types.map(t => {{
        const color = colorForType(t);
        return {{
          label: TYPE_LABELS[t] || t,
          data: rows.map(r => {{
            const liters = r[t] || 0;
            return unit === "gallons" ? liters * LITERS_TO_GALLONS : liters;
          }}),
          backgroundColor: color,
          stack: "usage",
        }};
      }});

      // Unclassified remainder (total minus sum of reported appliances)
      datasets.push({{
        label: "Unclassified",
        data: rows.map(r => {{
          const sumAppliances = types.reduce((s, t) => s + (r[t] || 0), 0);
          const totalLiters = Math.max(0, (r.total_liters || 0) - sumAppliances);
          return unit === "gallons" ? totalLiters * LITERS_TO_GALLONS : totalLiters;
        }}),
        backgroundColor: UNCLASSIFIED_COLOR,
        stack: "usage",
      }});

      datasets.forEach(ds => {{
        if (hiddenDatasetLabels.has(ds.label)) ds.hidden = true;
      }});

      if (chartInstance) {{
        chartInstance.data.labels = labels;
        chartInstance.data.datasets = datasets;
        chartInstance.options.scales.y.title.text = unit === "gallons" ? "Gallons" : "Liters";
        chartInstance.update();
        buildLegend();
        return;
      }}

      const ctx = document.getElementById("chart").getContext("2d");
      chartInstance = new Chart(ctx, {{
        type: "bar",
        data: {{ labels, datasets }},
        options: {{
          responsive: true,
          interaction: {{ mode: "index", intersect: false }},
          plugins: {{
            legend: {{ display: false }},
            tooltip: {{
              backgroundColor: "#1e2130", borderColor: "#333", borderWidth: 1,
              titleColor: "#eee", bodyColor: "#ccc",
              filter: item => item.parsed.y > 0.05,
              callbacks: {{
                label: ctx =>
                  ` ${{ctx.dataset.label}}: ${{ctx.parsed.y.toLocaleString(undefined, {{maximumFractionDigits: 1}})}} ${{unitLabel}}`,
              }},
            }},
          }},
          scales: {{
            x: {{
              stacked: true,
              grid: {{ color: "#252836" }},
              ticks: {{ color: "#888", maxRotation: 0, autoSkip: true, maxTicksLimit: 20 }},
            }},
            y: {{
              stacked: true,
              beginAtZero: true,
              grid: {{ color: "#252836" }},
              ticks: {{ color: "#888", callback: v => v.toLocaleString() }},
              title: {{
                display: true,
                text: unit === "gallons" ? "Gallons" : "Liters",
                color: "#666",
                font: {{ size: 11 }},
              }},
            }},
          }},
        }},
      }});
      buildLegend();
    }}

    function toggleDataset(index) {{
      if (!chartInstance) return;
      const visible = chartInstance.isDatasetVisible(index);
      chartInstance.setDatasetVisibility(index, !visible);
      const label = chartInstance.data.datasets[index].label;
      if (visible) hiddenDatasetLabels.add(label);
      else hiddenDatasetLabels.delete(label);
      chartInstance.update();
      buildLegend();
    }}

    function buildLegend() {{
      const legendEl = document.getElementById("legend");
      legendEl.innerHTML = "";
      if (!chartInstance) return;
      chartInstance.data.datasets.forEach((ds, index) => {{
        if (!ds.data.some(v => v > 0.05)) return;
        const hidden = !chartInstance.isDatasetVisible(index);
        const item = document.createElement("button");
        item.type = "button";
        item.className = "legend-item" + (hidden ? " hidden" : "");
        item.setAttribute("aria-pressed", hidden ? "false" : "true");
        item.setAttribute("aria-label", (hidden ? "Show " : "Hide ") + ds.label);

        const dot = document.createElement("span");
        dot.className = "legend-dot";
        dot.style.background = ds.backgroundColor;

        const text = document.createElement("span");
        text.className = "legend-label";
        text.textContent = ds.label;

        item.appendChild(dot);
        item.appendChild(text);
        item.addEventListener("click", () => toggleDataset(index));
        legendEl.appendChild(item);
      }});
    }}

    renderChart();
  </script>
</body>
</html>"""

    if dry_run:
        print(f"[DRY-RUN] Would write appliances.html with {len(json.loads(data_json))} embedded rows.")
        return

    APPLIANCES_HTML_FILE.write_text(html, encoding="utf-8")
    print(f"[HTML] appliances.html generated with {len(json.loads(data_json))} embedded rows.")


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Query Flume water meter usage.")
    parser.add_argument("--dry-run", action="store_true", help="Print requests without calling the API.")
    parser.add_argument("--days", type=int, default=7, help="Number of past days to query (default: 7).")
    parser.add_argument(
        "--units",
        choices=["LITERS", "GALLONS", "CUBIC_FEET", "CUBIC_METERS"],
        default="LITERS",
        help="Unit for water volume (default: LITERS).",
    )
    parser.add_argument("--no-save", action="store_true", help="Skip writing results to CSV.")
    parser.add_argument("--monthly", action="store_true", help="Fetch monthly totals for all available years.")
    parser.add_argument(
        "--appliances",
        action="store_true",
        help="Fetch daily appliance breakdown and regenerate appliances.html.",
    )
    parser.add_argument(
        "--appliance-days",
        type=int,
        default=90,
        help="Days of appliance history to fetch with --appliances (default: 90).",
    )
    parser.add_argument(
        "--build-html",
        action="store_true",
        help="Regenerate index.html and appliances.html from CSVs without hitting the API.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    if args.dry_run:
        print("[MODE] Dry-run enabled — no API calls will be made.\n")

    if args.build_html:
        generate_html(dry_run=args.dry_run)
        generate_appliances_html(dry_run=args.dry_run)
        return

    creds = load_credentials()

    access_token, refresh_token = get_token(creds, dry_run=args.dry_run)
    auth = AuthContext(
        creds=creds,
        access_token=access_token,
        refresh_token=refresh_token,
        dry_run=args.dry_run,
    )

    if not args.dry_run:
        user_id = decode_user_id(auth.access_token)
    else:
        user_id = 0

    print(f"[INFO] User ID: {user_id}")

    devices = get_devices(user_id, auth)
    meter = pick_meter(devices)
    device_id = meter["id"]
    location = get_primary_location(user_id, auth)
    print(f"[INFO] Using meter: {device_id}  ({location})")

    if args.monthly:
        run_monthly(user_id, device_id, auth)
        generate_html(location=location, dry_run=args.dry_run)
        return

    if args.appliances:
        run_appliances(
            user_id, device_id, auth, days=args.appliance_days, units=args.units,
        )
        generate_appliances_html(location=location, dry_run=args.dry_run)
        return

    until = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
    since = until - timedelta(days=args.days)

    print(f"[QUERY] Fetching daily usage from {since.date()} to {until.date()} in {args.units}...")
    rows = query_usage(
        user_id=user_id,
        device_id=device_id,
        auth=auth,
        since=since,
        until=until,
        units=args.units,
    )

    if not rows:
        print("[RESULT] No data returned for this period.")
    else:
        print_usage_table(rows, args.units)
        if not args.no_save:
            save_to_csv(rows, device_id, dry_run=args.dry_run)


if __name__ == "__main__":
    main()
