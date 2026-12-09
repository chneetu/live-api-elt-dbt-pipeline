"""Idempotent loader that upserts raw air quality Parquet into DuckDB
and maintains ops.ingestion_state (watermarks) and ops.pipeline_runs (run logs).
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path
import uuid

import duckdb


def _ensure_ops_tables(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS ops;")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS ops.ingestion_state (
            location_id VARCHAR PRIMARY KEY,
            last_observed_at_utc VARCHAR,
            updated_at_utc TIMESTAMPTZ
        );
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
            run_id VARCHAR PRIMARY KEY,
            batch_date VARCHAR,
            rows_loaded INTEGER,
            status VARCHAR,
            loaded_at_utc TIMESTAMPTZ
        );
        """
    )


def load_batch(con: duckdb.DuckDBPyConnection, parquet_path: Path, batch_date: str) -> int:
    """Idempotently load a single batch_date into raw.air_quality_hourly."""
    if not parquet_path.exists():
        raise FileNotFoundError(f"Missing raw Parquet file: {parquet_path}")

    _ensure_ops_tables(con)
    con.execute("CREATE SCHEMA IF NOT EXISTS raw;")
    con.execute(
        f"CREATE TABLE IF NOT EXISTS raw.air_quality_hourly AS "
        f"SELECT * FROM read_parquet('{parquet_path.as_posix()}') WHERE 1=0;"
    )
    existing_cols = {
        row[0] for row in con.execute("DESCRIBE raw.air_quality_hourly;").fetchall()
    }
    for col_name, col_type, *_ in con.execute(
        f"DESCRIBE SELECT * FROM read_parquet('{parquet_path.as_posix()}');"
    ).fetchall():
        if col_name not in existing_cols:
            con.execute(
                f"ALTER TABLE raw.air_quality_hourly ADD COLUMN {col_name} {col_type};"
            )
    con.execute("DELETE FROM raw.air_quality_hourly WHERE batch_date = ?;", [batch_date])
    con.execute(
        f"INSERT INTO raw.air_quality_hourly BY NAME SELECT * FROM read_parquet('{parquet_path.as_posix()}');"
    )
    count = con.execute(
        "SELECT COUNT(*) FROM raw.air_quality_hourly WHERE batch_date = ?;", [batch_date]
    ).fetchone()[0]

    # Update per-location watermarks
    con.execute(
        """
        INSERT OR REPLACE INTO ops.ingestion_state (location_id, last_observed_at_utc, updated_at_utc)
        SELECT
            location_id,
            MAX(observed_at_utc) AS last_observed_at_utc,
            CURRENT_TIMESTAMP AS updated_at_utc
        FROM raw.air_quality_hourly
        WHERE batch_date = ?
        GROUP BY location_id;
        """,
        [batch_date],
    )

    # Log pipeline run metadata
    con.execute(
        """
        INSERT INTO ops.pipeline_runs (run_id, batch_date, rows_loaded, status, loaded_at_utc)
        VALUES (?, ?, ?, 'success', ?);
        """,
        [uuid.uuid4().hex[:12], batch_date, count, datetime.now(timezone.utc).isoformat()],
    )

    print(f"[load_raw_to_warehouse] raw.air_quality_hourly ({batch_date}): {count} rows")
    return count


def main() -> None:
    parser = argparse.ArgumentParser(description="Idempotently load raw API Parquet into DuckDB.")
    parser.add_argument("--raw-dir", default="data/raw", help="Root directory of raw batches.")
    parser.add_argument("--db-path", default="data/air_quality.duckdb", help="DuckDB database path.")
    parser.add_argument("--batch-date", default=None, help="Specific batch_date (YYYY-MM-DD).")
    args = parser.parse_args()

    raw_root = Path(args.raw_dir)
    db_path = Path(args.db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)

    batch_dirs = (
        [raw_root / args.batch_date]
        if args.batch_date
        else sorted(p for p in raw_root.iterdir() if p.is_dir())
    )
    if not batch_dirs:
        raise RuntimeError(f"No batch directories found in {raw_root}")

    with duckdb.connect(str(db_path)) as con:
        for b_dir in batch_dirs:
            load_batch(con, b_dir / "air_quality_hourly.parquet", b_dir.name)


if __name__ == "__main__":
    main()
