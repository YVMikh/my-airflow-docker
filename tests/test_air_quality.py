
import sys
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

DAGS_DIR = Path(__file__).resolve().parents[1] / "airflow" / "dags"
sys.path.insert(0, str(DAGS_DIR))

from almaty_air_raw_sync import (  # noqa: E402
    _connect,
    _epoch,
    COLUMN_TYPES,
    PG_TYPE_NAMES,
    POSTGRES_CONN_ID,
)


def test_connect_sets_utc():
    with patch("almaty_air_raw_sync.PostgresHook") as hook:
        conn = hook.return_value.get_conn.return_value
        cur = conn.cursor.return_value.__enter__.return_value

        result = _connect()

        hook.assert_called_once_with(
            postgres_conn_id=POSTGRES_CONN_ID
        )
        cur.execute.assert_called_once_with("SET TIME ZONE 'UTC'")
        assert result is conn


def test_connect_commits_timezone():
    with patch("almaty_air_raw_sync.PostgresHook") as hook:
        conn = hook.return_value.get_conn.return_value
        cur = conn.cursor.return_value.__enter__.return_value

        operations = MagicMock()
        operations.attach_mock(cur.execute, "execute")
        operations.attach_mock(conn.commit, "commit")

        _connect()

        assert [call[0] for call in operations.mock_calls] == [
            "execute",
            "commit",
        ]


@pytest.mark.parametrize("failure_point", ["execute", "commit"])
def test_connect_closes_on_error(failure_point):
    with patch("almaty_air_raw_sync.PostgresHook") as hook:
        conn = hook.return_value.get_conn.return_value
        cur = conn.cursor.return_value.__enter__.return_value

        if failure_point == "execute":
            cur.execute.side_effect = RuntimeError("Database error")
        else:
            conn.commit.side_effect = RuntimeError("Database error")

        with pytest.raises(RuntimeError, match="Database error"):
            _connect()

        conn.close.assert_called_once()


def test_datetime_column_type():
    assert COLUMN_TYPES["datetime_utc"] == "TIMESTAMP WITH TIME ZONE"
    assert PG_TYPE_NAMES[COLUMN_TYPES["datetime_utc"]] == (
        "timestamp with time zone"
    )


@pytest.mark.parametrize(
    "timestamp",
    [
        datetime(2026, 11, 29, 21, 0),
        datetime(2026, 11, 29, 21, 0, tzinfo=timezone.utc),
    ],
    ids=["naive-utc", "aware-utc"],
)
def test_epoch_uses_utc(timestamp):
    expected = datetime(
        2026, 11, 29, 21, 0, tzinfo=timezone.utc
    ).timestamp()

    assert _epoch(timestamp) == expected
