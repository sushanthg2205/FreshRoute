from pathlib import Path

import duckdb
import pandas as pd
import pyarrow as pa


def test_project_directories_exist():
    root = Path(__file__).resolve().parents[2]

    required = [
        "config",
        "data/raw",
        "data/bronze",
        "data/silver",
        "data/gold",
        "src/freshroute",
        "dags",
        "sql",
        "tests",
        "infrastructure",
    ]

    for directory in required:
        assert (root / directory).is_dir()


def test_duckdb_connection():
    connection = duckdb.connect(":memory:")
    result = connection.execute("SELECT 1").fetchone()

    assert result == (1,)
    connection.close()


def test_pandas_dataframe():
    dataframe = pd.DataFrame({"order_id": [1, 2, 3]})

    assert len(dataframe) == 3
    assert dataframe["order_id"].is_unique


def test_pyarrow_available():
    table = pa.table({"order_id": [1, 2, 3]})

    assert table.num_rows == 3
