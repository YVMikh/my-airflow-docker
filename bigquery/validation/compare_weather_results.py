import csv
from collections import Counter
from datetime import datetime
from decimal import Decimal
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[2]
EXPORT_DIR = ROOT_DIR / "exports"

POSTGRES_FILE = EXPORT_DIR / "int_weather_hourly_postgres.csv"
BIGQUERY_FILE = EXPORT_DIR / "int_weather_hourly_bigquery.csv"

KEY_COLUMN = "measured_at"
EXPECTED_ROWS = 744
EXPECTED_COLUMNS = 32

TIMESTAMP_COLUMNS = {
    "measured_at",
    "obs_observed_at",
}

BOOLEAN_COLUMNS = {
    "is_calm_wind",
    "obs_is_calm",
    "obs_is_variable_direction",
    "obs_has_invalid_value",
}

TEXT_COLUMNS = {
    "obs_sky_cover_1",
    "obs_present_weather",
}


def normalize_value(column, value, null_marker):
    """Convert CSV values to comparable Python types."""
    if value == null_marker:
        return None

    if column in TIMESTAMP_COLUMNS:
        return datetime.fromisoformat(value)

    if column in BOOLEAN_COLUMNS:
        if value.lower() == "true":
            return True
        if value.lower() == "false":
            return False

        raise ValueError(
            f"Invalid boolean in {column}: {value!r}"
        )

    if column in TEXT_COLUMNS:
        return value

    return Decimal(value)


def load_csv(path, null_marker):
    """Load and normalize CSV rows using measured_at as the key."""
    rows = {}

    with path.open(encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)
        columns = reader.fieldnames

        if not columns:
            raise ValueError(f"No CSV header: {path.name}")

        if (
            len(columns) != EXPECTED_COLUMNS
            or len(set(columns)) != EXPECTED_COLUMNS
        ):
            raise ValueError(
                f"{path.name}: invalid column count or duplicate headers"
            )

        if KEY_COLUMN not in columns:
            raise ValueError(
                f"{path.name}: missing key column {KEY_COLUMN}"
            )

        for line_number, row in enumerate(reader, start=2):
            if None in row or any(v is None for v in row.values()):
                raise ValueError(
                    f"{path.name}: malformed row {line_number}"
                )

            normalized = {
                column: normalize_value(
                    column, value, null_marker
                )
                for column, value in row.items()
            }

            key = normalized[KEY_COLUMN]

            if key is None:
                raise ValueError(
                    f"{path.name}: NULL key at row {line_number}"
                )

            if key in rows:
                raise ValueError(
                    f"{path.name}: duplicate key {key}"
                )

            rows[key] = normalized

    return columns, rows


def main():
    pg_columns, pg_rows = load_csv(POSTGRES_FILE, r"\N")
    bq_columns, bq_rows = load_csv(BIGQUERY_FILE, "")

    print(f"PostgreSQL rows: {len(pg_rows)}")
    print(f"BigQuery rows:   {len(bq_rows)}")

    if len(pg_rows) != EXPECTED_ROWS or len(bq_rows) != EXPECTED_ROWS:
        raise ValueError("Unexpected row count")

    if set(pg_columns) != set(bq_columns):
        raise ValueError("Column sets do not match")

    print(f"Matching columns: {len(pg_columns)}")

    pg_keys = set(pg_rows)
    bq_keys = set(bq_rows)

    if pg_keys != bq_keys:
        print("Missing in BigQuery:", sorted(pg_keys - bq_keys))
        print("Missing in PostgreSQL:", sorted(bq_keys - pg_keys))
        return 1

    print(f"Matching keys: {len(pg_keys)}")

    differences = []
    column_differences = Counter()
    different_rows = set()

    for key in sorted(pg_keys):
        for column in pg_columns:
            pg_value = pg_rows[key][column]
            bq_value = bq_rows[key][column]

            if pg_value != bq_value:
                differences.append(
                    (key, column, pg_value, bq_value)
                )
                column_differences[column] += 1
                different_rows.add(key)

    total_values = len(pg_keys) * len(pg_columns)

    print(f"\nCompared values: {total_values}")
    print(f"Matching values: {total_values - len(differences)}")
    print(f"Different values: {len(differences)}")
    print(f"Different rows: {len(different_rows)}")

    if differences:
        print("\nDifferences by column:")

        for column, count in column_differences.most_common():
            print(f"  {column}: {count}")

        print("\nFirst 20 differences:")

        for key, column, pg_value, bq_value in differences[:20]:
            print(
                f"{key} | {column} | "
                f"PostgreSQL={pg_value!r} | "
                f"BigQuery={bq_value!r}"
            )

        print("\nFAIL: datasets differ")
        return 1

    print("\nPASS: all normalized values match")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
