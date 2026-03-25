"""
Data Pipeline: Incremental Ingestion to Snowflake
===================================================
Strategy (watermark-based):
  1. On first run → full load, create table automatically.
  2. On subsequent runs → query MAX(watermark_column) from Snowflake,
     then only append rows newer than that value.

Usage:
    python3 ingest_to_snowflake.py

Tables in Snowflake (ONLINEPAJAK_DB.RAW_DATA):
    - RAW_STUDENTS
    - RAW_ATTENDANCE
    - RAW_ASSESSMENTS
"""

import os
import sys
import logging
import pandas as pd
from snowflake.connector import connect
from snowflake.connector.pandas_tools import write_pandas

from config import SNOWFLAKE_CONN_PARAMS, DATA_SOURCES

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)


def extract(path, file_type):
    """Read a CSV or JSON file into a DataFrame."""
    if not os.path.exists(path):
        raise FileNotFoundError(f"Source file not found: {path}")

    log.info(f"Extracting: {path}")
    if file_type == "csv":
        return pd.read_csv(path)
    elif file_type == "json":
        return pd.read_json(path)
    else:
        raise ValueError(f"Unsupported file type: {file_type}")


def transform(df, date_columns, source_name):
    """Clean and standardise a DataFrame for Snowflake."""
    log.info(f"Transforming: {source_name}")

    df.columns = [col.upper() for col in df.columns]

    for col in date_columns:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce")

    for col in df.select_dtypes(include="object").columns:
        df[col] = df[col].str.strip()

    df.dropna(how="all", inplace=True)
    return df


def get_watermark(conn, table_name, watermark_col):
    """
    Return the MAX value of watermark_col from an existing Snowflake table.
    Returns None if the table does not exist yet (first run).
    """
    try:
        cur = conn.cursor()
        cur.execute(f"SELECT MAX({watermark_col}) FROM {table_name}")
        result = cur.fetchone()[0]
        cur.close()
        return pd.to_datetime(result) if result else None
    except Exception:
        # Table doesn't exist → first run
        return None


def filter_new_rows(df, watermark_col, last_watermark):
    """Keep only rows where watermark_col > last_watermark."""
    if last_watermark is None:
        log.info("  → First run: loading all rows")
        return df

    mask = df[watermark_col] > last_watermark
    new_df = df[mask].copy()
    log.info(f"  → Watermark: {last_watermark} | New rows: {len(new_df):,}")
    return new_df


def load(conn, df, table_name, is_first_run):
    """
    Append new rows to an existing table, or create it on the first run.
    """
    log.info(f"Loading → {table_name} ({len(df):,} rows)")

    success, _chunks, n_rows, _ = write_pandas(
        conn=conn,
        df=df,
        table_name=table_name,
        auto_create_table=is_first_run,   # only create on first run
        overwrite=is_first_run,            # overwrite only on first run
    )

    if not success:
        raise RuntimeError(f"write_pandas failed for {table_name}")

    return n_rows


def validate(conn, table_name, expected_new_rows):
    """Log total row count in Snowflake after load."""
    cur = conn.cursor()
    cur.execute(f"SELECT COUNT(*) FROM {table_name}")
    total = cur.fetchone()[0]
    cur.close()
    log.info(f"  ✓ Appended {expected_new_rows:,} new rows | Total in table: {total:,}")


def run_pipeline():
    log.info("=" * 60)
    log.info("Starting Incremental Snowflake Ingestion Pipeline")
    log.info("=" * 60)

    conn = None
    results = []

    try:
        log.info("Connecting to Snowflake...")
        conn = connect(**SNOWFLAKE_CONN_PARAMS)
        log.info("Connection established.")

        for table_name, cfg in DATA_SOURCES.items():
            try:
                watermark_col = cfg["watermark_column"]

                # 1. Extract full source file
                df = extract(cfg["path"], cfg["type"])

                # 2. Transform
                df = transform(df, cfg["date_columns"], table_name)

                # 3. Get last watermark from Snowflake
                last_watermark = get_watermark(conn, table_name, watermark_col)
                is_first_run = last_watermark is None

                # 4. Filter to only new rows
                df_new = filter_new_rows(df, watermark_col, last_watermark)

                if df_new.empty:
                    log.info(f"  → No new rows for {table_name}. Skipping.")
                    results.append({"table": table_name, "rows": 0, "status": "SKIPPED (up-to-date)"})
                    continue

                # 5. Load
                n_rows = load(conn, df_new, table_name, is_first_run)

                # 6. Validate
                validate(conn, table_name, n_rows)

                results.append({"table": table_name, "rows": n_rows, "status": "SUCCESS"})

            except Exception as e:
                log.error(f"Failed to process {table_name}: {e}")
                results.append({"table": table_name, "rows": 0, "status": f"FAILED: {e}"})

    except Exception as e:
        log.exception(f"Pipeline error: {e}")
        sys.exit(1)

    finally:
        if conn:
            conn.close()
            log.info("Snowflake connection closed.")

    # Summary
    log.info("=" * 60)
    log.info("Pipeline Summary")
    log.info("=" * 60)
    for r in results:
        log.info(f"  {r['table']:<25} | {r['rows']:>7,} rows | {r['status']}")
    log.info("=" * 60)

    if any("FAILED" in r["status"] for r in results):
        sys.exit(1)


if __name__ == "__main__":
    run_pipeline()
