"""Unit tests for API payload flattening and idempotent DuckDB loading."""

from pathlib import Path

import duckdb
import pytest

from ingestion.fetch_api_data import (
    LOCATIONS,
    _generate_fixture_payload,
    flatten_open_meteo_payload,
    validate_payload_schema,
)
from ingestion.load_raw_to_warehouse import load_batch


def test_validate_payload_schema_detects_drift() -> None:
    bad_payload = {"hourly": {"time": ["2026-01-01T00:00"]}}
    with pytest.raises(ValueError, match="Schema drift detected"):
        validate_payload_schema(bad_payload)


def test_flatten_open_meteo_payload() -> None:
    loc = LOCATIONS[0]
    payload = _generate_fixture_payload(loc, "2026-01-01")
    df = flatten_open_meteo_payload(
        payload=payload,
        location=loc,
        extracted_at_utc="2026-01-01T00:00:00+00:00",
        batch_date="2026-01-01",
    )
    assert len(df) == 24
    assert set(["location_id", "observed_at_utc", "pm2_5", "european_aqi", "batch_date"]).issubset(df.columns)
    assert (df["location_id"] == "DEL-NCR").all()


def test_idempotent_load_batch(tmp_path: Path) -> None:
    loc = LOCATIONS[0]
    payload = _generate_fixture_payload(loc, "2026-01-01")
    df = flatten_open_meteo_payload(
        payload=payload,
        location=loc,
        extracted_at_utc="2026-01-01T00:00:00+00:00",
        batch_date="2026-01-01",
    )
    parquet_path = tmp_path / "air_quality_hourly.parquet"
    df.to_parquet(parquet_path, index=False)

    db_path = tmp_path / "test.duckdb"
    with duckdb.connect(str(db_path)) as con:
        first_count = load_batch(con, parquet_path, "2026-01-01")
        second_count = load_batch(con, parquet_path, "2026-01-01")
        total = con.execute("SELECT COUNT(*) FROM raw.air_quality_hourly").fetchone()[0]

    assert first_count == 24
    assert second_count == 24
    assert total == 24
