import io
import sys

import pandas as pd
import requests

sys.path.insert(0, "/opt/airflow/dags")

from almaty_air_raw_sync import _connect  # noqa: E402

OLD_SHA = "f79621ff60bff50305790bcaace9a15ea3afc3da"
NEW_SHA = "4a25905722436afe6fc9f880bea9b5fde6642e31"

CUTOFF = pd.Timestamp("2026-11-07")


def source_keys(sha):
    url = (
        "https://raw.githubusercontent.com/"
        f"qazybekb/AirDatakz-OpenData/{sha}/almaty/pm10.csv.gz"
    )

    response = requests.get(url, timeout=(10, 120))
    response.raise_for_status()

    df = pd.read_csv(
        io.BytesIO(response.content),
        compression="gzip",
        dtype=str,
        usecols=["datetime_utc", "station_id"],
    )

    df["datetime_utc"] = pd.to_datetime(
        df["datetime_utc"],
        errors="raise",
        utc=True,
        format="ISO8601",
    ).dt.tz_localize(None)

    df = df[df["datetime_utc"] < CUTOFF]

    if df["station_id"].isna().any():
        raise ValueError("Missing station_id")

    if df.duplicated().any():
        raise ValueError("Duplicate source keys")

    return set(df.itertuples(index=False, name=None))


def database_keys():
    conn = _connect()
    conn.set_session(readonly=True)

    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT
                    datetime_utc AT TIME ZONE 'UTC',
                    station_id
                FROM public.almaty_pm10_history
                WHERE datetime_utc <
                    TIMESTAMPTZ '2026-11-07 00:00:00+00'
            """)

            return set(cur.fetchall())

    finally:
        conn.rollback()
        conn.close()


def main():
    print("Downloading historical archive...", flush=True)
    old = source_keys(OLD_SHA)

    print("Downloading current archive...", flush=True)
    new = source_keys(NEW_SHA)

    print("Reading PostgreSQL keys...", flush=True)
    raw = database_keys()

    missing_old = old - raw
    missing_new = new - raw

    print("\n--- Historical PM10 audit ---")
    print("Historical archive:", len(old))
    print("Current archive:", len(new))
    print("RAW:", len(raw))

    print("\n--- Source revisions ---")
    print("Removed from source:", len(old - new))
    print("Added to source:", len(new - old))

    print("\n--- Missing historical observations ---")
    print("Missing from historical archive:", len(missing_old))
    print("Still present in current source:", len(missing_old & new))
    print("Removed by source:", len(missing_old - new))

    print("\n--- Current source vs RAW ---")
    print("Missing in RAW:", len(missing_new))
    print("Extra in RAW:", len(raw - new))

    print("\nFirst 20 missing current keys:")
    for key in sorted(missing_new)[:20]:
        print(key)


if __name__ == "__main__":
    main()
