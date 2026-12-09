"""Fetch hourly air quality data from the Open-Meteo Air Quality API.

Includes:
- Retries with exponential backoff for 429 / 5xx responses
- Run metadata (extracted_at_utc, source_endpoint, batch_date)
- Optional --fixture mode for deterministic offline/CI testing
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import time
from typing import Any

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

OPEN_METEO_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"

LOCATIONS = [
    {"location_id": "DEL-NCR", "city": "Delhi NCR", "state": "Delhi", "latitude": 28.6139, "longitude": 77.2090},
    {"location_id": "BLR-KA", "city": "Bengaluru", "state": "Karnataka", "latitude": 12.9716, "longitude": 77.5946},
    {"location_id": "BOM-MH", "city": "Mumbai", "state": "Maharashtra", "latitude": 19.0760, "longitude": 72.8777},
    {"location_id": "MAA-TN", "city": "Chennai", "state": "Tamil Nadu", "latitude": 13.0827, "longitude": 80.2707},
]

HOURLY_VARS = "pm10,pm2_5,carbon_monoxide,nitrogen_dioxide,ozone,european_aqi"
EXPECTED_HOURLY_KEYS = {
    "time",
    "pm10",
    "pm2_5",
    "carbon_monoxide",
    "nitrogen_dioxide",
    "ozone",
    "european_aqi",
}


def validate_payload_schema(payload: dict[str, Any]) -> None:
    """Fail fast on API contract / schema drift."""
    hourly = payload.get("hourly")
    if not isinstance(hourly, dict):
        raise ValueError("Missing 'hourly' object in API payload")
    missing = EXPECTED_HOURLY_KEYS - set(hourly.keys())
    if missing:
        raise ValueError(f"Schema drift detected: missing keys {sorted(missing)}")


def _write_quarantine(
    output_dir: Path, batch_date: str, location_id: str, error: str, payload: Any
) -> None:
    q_dir = output_dir.parent / "quarantine" / batch_date
    q_dir.mkdir(parents=True, exist_ok=True)
    q_file = q_dir / f"{location_id}.json"
    q_file.write_text(
        json.dumps(
            {
                "location_id": location_id,
                "batch_date": batch_date,
                "error": error,
                "payload": payload,
            },
            indent=2,
        )
    )
    print(f"[fetch_api_data] Quarantined {location_id} -> {q_file} ({error})")


def _build_session() -> requests.Session:
    session = requests.Session()
    retries = Retry(
        total=3,
        backoff_factor=1.0,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(max_retries=retries)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def flatten_open_meteo_payload(
    payload: dict[str, Any],
    location: dict[str, Any],
    extracted_at_utc: str,
    batch_date: str,
    source_endpoint: str = OPEN_METEO_URL,
) -> pd.DataFrame:
    """Flatten Open-Meteo hourly JSON arrays into a tabular DataFrame."""
    hourly = payload.get("hourly", {})
    times = hourly.get("time", [])
    if not times:
        return pd.DataFrame()

    df = pd.DataFrame(
        {
            "location_id": location["location_id"],
            "city": location["city"],
            "state": location["state"],
            "latitude": float(payload.get("latitude", location["latitude"])),
            "longitude": float(payload.get("longitude", location["longitude"])),
            "observed_at_utc": times,
            "pm10": hourly.get("pm10"),
            "pm2_5": hourly.get("pm2_5"),
            "carbon_monoxide": hourly.get("carbon_monoxide"),
            "nitrogen_dioxide": hourly.get("nitrogen_dioxide"),
            "ozone": hourly.get("ozone"),
            "european_aqi": hourly.get("european_aqi"),
            "extracted_at_utc": extracted_at_utc,
            "source_endpoint": source_endpoint,
            "batch_date": batch_date,
        }
    )
    return df


def _generate_fixture_payload(location: dict[str, Any], batch_date: str) -> dict[str, Any]:
    """Create a deterministic offline payload for CI/unit testing."""
    base_dt = datetime.strptime(batch_date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    times = [(base_dt + timedelta(hours=h)).strftime("%Y-%m-%dT%H:00") for h in range(24)]
    return {
        "latitude": location["latitude"],
        "longitude": location["longitude"],
        "hourly": {
            "time": times,
            "pm10": [45.0 + (h % 10) for h in range(24)],
            "pm2_5": [22.0 + (h % 8) for h in range(24)],
            "carbon_monoxide": [320.0 + h * 5 for h in range(24)],
            "nitrogen_dioxide": [18.0 + (h % 6) for h in range(24)],
            "ozone": [40.0 + (h % 12) for h in range(24)],
            "european_aqi": [55 + (h % 25) for h in range(24)],
        },
    }


def fetch_and_save(output_dir: Path, batch_date: str, past_days: int = 2, use_fixture: bool = False) -> Path:
    """Fetch air quality data for all configured cities and write Parquet."""
    extracted_at_utc = datetime.now(timezone.utc).isoformat()
    session = _build_session()
    frames = []

    for loc in LOCATIONS:
        payload: Any = None
        t0 = time.perf_counter()
        status_code = 200
        try:
            if use_fixture:
                payload = _generate_fixture_payload(loc, batch_date)
            else:
                params = {
                    "latitude": loc["latitude"],
                    "longitude": loc["longitude"],
                    "hourly": HOURLY_VARS,
                    "past_days": past_days,
                    "forecast_days": 1,
                    "timezone": "UTC",
                }
                resp = session.get(OPEN_METEO_URL, params=params, timeout=20)
                status_code = resp.status_code
                resp.raise_for_status()
                payload = resp.json()

            latency_ms = round((time.perf_counter() - t0) * 1000, 2)
            validate_payload_schema(payload)
            df = flatten_open_meteo_payload(
                payload=payload,
                location=loc,
                extracted_at_utc=extracted_at_utc,
                batch_date=batch_date,
            )
            df["http_status_code"] = status_code
            df["response_latency_ms"] = latency_ms
            if not df.empty:
                frames.append(df)
        except Exception as exc:
            _write_quarantine(output_dir, batch_date, loc["location_id"], str(exc), payload)

    if not frames:
        raise RuntimeError("No air quality records were fetched.")

    combined = pd.concat(frames, ignore_index=True)
    batch_dir = output_dir / batch_date
    batch_dir.mkdir(parents=True, exist_ok=True)
    out_file = batch_dir / "air_quality_hourly.parquet"
    combined.to_parquet(out_file, index=False)
    print(f"[fetch_api_data] Saved {len(combined)} rows -> {out_file}")
    return out_file


def main() -> None:
    parser = argparse.ArgumentParser(description="Fetch Open-Meteo Air Quality data.")
    parser.add_argument(
        "--batch-date",
        default=datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        help="Batch date (YYYY-MM-DD).",
    )
    parser.add_argument("--start-date", default=None, help="Backfill start date (YYYY-MM-DD).")
    parser.add_argument("--end-date", default=None, help="Backfill end date (YYYY-MM-DD).")
    parser.add_argument("--past-days", type=int, default=2, help="Number of past days to fetch.")
    parser.add_argument("--output-dir", default="data/raw", help="Output root directory.")
    parser.add_argument("--fixture", action="store_true", help="Use deterministic offline fixture data.")
    args = parser.parse_args()

    if args.start_date and args.end_date:
        cur = datetime.strptime(args.start_date, "%Y-%m-%d")
        end = datetime.strptime(args.end_date, "%Y-%m-%d")
        while cur <= end:
            fetch_and_save(
                output_dir=Path(args.output_dir),
                batch_date=cur.strftime("%Y-%m-%d"),
                past_days=args.past_days,
                use_fixture=args.fixture,
            )
            cur += timedelta(days=1)
    else:
        fetch_and_save(
            output_dir=Path(args.output_dir),
            batch_date=args.batch_date,
            past_days=args.past_days,
            use_fixture=args.fixture,
        )


if __name__ == "__main__":
    main()
