
import sys

from psycopg2 import sql

sys.path.insert(0, "/opt/airflow/dags")

from almaty_air_raw_sync import (  # noqa: E402
    _connect,
    NON_KEY_COLUMNS,
)

METRICS = ["pm25", "pm10", "co", "no", "no2", "so2", "o3"]


def main():
    conn = _connect()
    conn.set_session(readonly=True)

    try:
        for metric in METRICS:
            table = f"almaty_{metric}_history"

            comparisons = [
                sql.SQL("r.{0} IS DISTINCT FROM s.{0}").format(
                    sql.Identifier(column)
                )
                for column in NON_KEY_COLUMNS
            ]

            counters = [
                sql.SQL("COUNT(*) FILTER (WHERE {})").format(expr)
                for expr in comparisons
            ]

            query = sql.SQL("""
                SELECT
                    COUNT(*),
                    COUNT(*) FILTER (WHERE {any_diff}),
                    {counters}
                FROM {raw} AS r
                INNER JOIN {recovery} AS s
                    USING (datetime_utc, station_id)
            """).format(
                any_diff=sql.SQL(" OR ").join(comparisons),
                counters=sql.SQL(", ").join(counters),
                raw=sql.Identifier("public", table),
                recovery=sql.Identifier("recovery_dq05", table),
            )

            with conn.cursor() as cur:
                cur.execute("SET LOCAL statement_timeout = '120s'")
                cur.execute(query)
                result = cur.fetchone()

            print(f"\n--- {metric.upper()} ---", flush=True)
            print("Matched keys:", result[0])
            print("Identical rows:", result[0] - result[1])
            print("Different rows:", result[1])

            for column, count in zip(
                NON_KEY_COLUMNS, result[2:]
            ):
                print(f"  {column}: {count}")

            conn.rollback()

    finally:
        conn.rollback()
        conn.close()


if __name__ == "__main__":
    main()
