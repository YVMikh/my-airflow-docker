
import argparse
import io
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests
from psycopg2 import sql

DAGS_DIR = Path(__file__).resolve().parents[1] / "airflow" / "dags"
sys.path.insert(0, str(DAGS_DIR))

from almaty_air_raw_sync import (  # noqa: E402
    _connect,
    DATA_COLUMNS,
    KEY_COLUMNS,
    NUMERIC_COLUMNS,
    CHUNK_ROWS,
)

SOURCE_SHA = "4a25905722436afe6fc9f880bea9b5fde6642e31"

BASE_URL = (
    "https://raw.githubusercontent.com/"
    f"qazybekb/AirDatakz-OpenData/{SOURCE_SHA}/almaty"
)

TARGET_SCHEMA = "recovery_dq05"
EXPECTED_DATABASE = "postgres_almaty_eco"
CUTOFF = pd.Timestamp("2026-11-07 00:00:00")
RUN_ID = f"recovery_dq05_{SOURCE_SHA[:12]}"

METRICS = [
    "pm25", "pm10", "co", "no",
    "no2", "so2", "o3", "tsp",
]


def prepare_source(metric):
    print(f"\n--- {metric.upper()} ---", flush=True)

    response = requests.get(
        f"{BASE_URL}/{metric}.csv.gz",
        timeout=(10, 120),
    )
    response.raise_for_status()

    print(
        f"Downloaded: {len(response.content) / 1024**2:.2f} MB",
        flush=True,
    )

    parts = []
    rows_read = 0
    rejected = 0

    for part in pd.read_csv(
        io.BytesIO(response.content),
        compression="gzip",
        dtype=str,
        chunksize=CHUNK_ROWS,
    ):
        rows_read += len(part)

        missing = [c for c in DATA_COLUMNS if c not in part.columns]
        if missing:
            raise ValueError(f"{metric}: missing columns: {missing}")

        part = part.reindex(columns=DATA_COLUMNS)

        part["datetime_utc"] = (
            pd.to_datetime(
                part["datetime_utc"],
                errors="coerce",
                utc=True,
                format="ISO8601",
            ).dt.tz_localize(None)
        )

        valid = (
            part["datetime_utc"].notna()
            & part["station_id"].notna()
        )

        rejected += int((~valid).sum())

        # TSP: full archive for source-to-RAW reconciliation.
        # Other pollutants: recovery window only.
        if metric == "tsp":
            part = part.loc[valid].copy()
        else:
            part = part.loc[
                valid & (part["datetime_utc"] >= CUTOFF)
                ].copy()

        if part.empty:
            continue

        for column in NUMERIC_COLUMNS:
            part[column] = pd.to_numeric(
                part[column], errors="coerce"
            )

        parts.append(part)

    if rejected:
        raise ValueError(f"{metric}: rejected keys: {rejected}")

    if not parts:
        raise ValueError(f"{metric}: empty recovery window")

    data = pd.concat(parts, ignore_index=True)

    if metric == "tsp":
        if len(data) != 43234:
            raise ValueError("TSP: unexpected archive row count")

        if data["datetime_utc"].max() != pd.Timestamp(
                "2025-12-20 12:00:00"
        ):
            raise ValueError("TSP: unexpected maximum timestamp")

    duplicates = int(data.duplicated(subset=KEY_COLUMNS).sum())

    if duplicates:
        raise ValueError(f"{metric}: duplicate keys: {duplicates}")

    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)

    future = int((data["datetime_utc"] > now_utc).sum())

    if future:
        raise ValueError(f"{metric}: future timestamps: {future}")

    print(f"Archive rows: {rows_read}", flush=True)
    print(f"Recovery rows: {len(data)}", flush=True)
    print(f"Rejected keys: {rejected}", flush=True)
    print(f"Duplicate keys: {duplicates}", flush=True)
    print(f"Min UTC: {data['datetime_utc'].min()}", flush=True)
    print(f"Max UTC: {data['datetime_utc'].max()}", flush=True)

    return data


def load_recovery(prepared):
    conn = _connect()

    try:
        with conn, conn.cursor() as cur:
            cur.execute("SELECT current_database()")

            database = cur.fetchone()[0]

            if database != EXPECTED_DATABASE:
                raise RuntimeError(f"Unexpected database: {database}")

            cur.execute("SHOW TimeZone")

            if cur.fetchone()[0] != "UTC":
                raise RuntimeError("Session timezone is not UTC")

            cur.execute("SET LOCAL lock_timeout = '10s'")

            # Lock and validate every target before writing.
            for metric in METRICS:
                table = sql.Identifier(
                    TARGET_SCHEMA, f"almaty_{metric}_history"
                )

                cur.execute(
                    sql.SQL("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE")
                    .format(table)
                )

                cur.execute(
                    sql.SQL("SELECT COUNT(*) FROM {}").format(table)
                )

                if cur.fetchone()[0]:
                    raise RuntimeError(
                        f"{metric}: recovery table is not empty"
                    )

            for metric, data in prepared.items():
                table = sql.Identifier(
                    TARGET_SCHEMA, f"almaty_{metric}_history"
                )

                data = data.assign(load_run_id=RUN_ID)

                columns = DATA_COLUMNS + ["load_run_id"]

                copy_sql = sql.SQL(
                    "COPY {} ({}) FROM STDIN WITH (FORMAT CSV)"
                ).format(
                    table,
                    sql.SQL(", ").join(map(sql.Identifier, columns)),
                )

                buffer = io.StringIO()

                data[columns].to_csv(
                    buffer, index=False, header=False
                )

                buffer.seek(0)

                cur.copy_expert(copy_sql.as_string(conn), buffer)

                cur.execute(
                    sql.SQL("SELECT COUNT(*) FROM {}").format(table)
                )

                actual = cur.fetchone()[0]

                if actual != len(data):
                    raise RuntimeError(
                        f"{metric}: row count mismatch"
                    )

                print(
                    f"{metric}: {actual} rows staged",
                    flush=True,
                )

        print("\nCOMMIT: recovery tables loaded", flush=True)

    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser(
        description="Prepare DQ-05 recovery dataset"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate source archives without database writes",
    )
    args = parser.parse_args()

    print(f"Source SHA: {SOURCE_SHA}", flush=True)
    print(f"Cutoff UTC: {CUTOFF}", flush=True)
    print(f"Target schema: {TARGET_SCHEMA}", flush=True)
    print(f"Dry run: {args.dry_run}", flush=True)

    prepared = {
        metric: prepare_source(metric)
        for metric in METRICS
    }

    total = sum(len(data) for data in prepared.values())

    print(f"\nTotal recovery rows: {total}", flush=True)

    if args.dry_run:
        print(
            "DRY RUN: validation completed, no database writes",
            flush=True,
        )
        return

    load_recovery(prepared)


if __name__ == "__main__":
    main()
