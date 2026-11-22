"""
Efficient reads from a year/month-partitioned Parquet dataset.

DuckDB: SQL over the partitioned files directly,
    with automatic partition pruning, column projection, and row-group
    pruning. Handles larger-than-RAM results by spilling to disk, and lets
    you filter/aggregate/join without pulling everything into Python first.

Requirements:
    pip install duckdb pyarrow polars
"""

from __future__ import annotations

from pathlib import Path
import polars as pl
import duckdb

from ..config import table_exists, get_table_config
from .partition import partition_ts_filters


def read_data(
    table: str,
    start_date: str,
    end_date: str = None,
    data_dir: str = None,
    columns: list[str] = None,
    filters: str = None,
) -> pl.DataFrame | None:
    """
    Return table data from partitioned parquet store.
    """
    # xxx
    x = ''
    if table[-1] in ('x', 's'):
        x = table[-1]
        table = table[:-1]
    # xxx
    if not table_exists(table):
        raise ValueError(f'Table `{table}` not cached')

    table_dir = Path(data_dir) / table.lower()
    # xxx
    if x != '':
        table_dir = Path(data_dir) / (table.lower() + x)
    print(f'Looking for table `{table}` in {table_dir}')  # xxx
    # xxx
    if not table_dir.exists():
        return None

    partition_col = get_table_config(table).partition_column

    df = read_duckdb(
        base_path=table_dir,
        start_date=start_date,
        end_date=end_date,
        partition_col=partition_col,
        data_cols=columns,
        where_filters=filters,
    ).pl()

    # cast string partition cols to int
    int_cols = []
    if 'month' in df.columns:
        int_cols.append(pl.col('month').cast(pl.Int64()))
    if 'day' in df.columns:
        int_cols.append(pl.col('day').cast(pl.Int64()))
    if int_cols:
        df = df.with_columns(int_cols)

    return df


def read_duckdb(
    base_path: str,
    start_date: str,
    end_date: str,
    partition_col: str,
    data_cols: list[str] | None = None,
    where_filters: str | None = None,
) -> duckdb.DuckDBPyRelation:
    """
    Query a hive-partitioned Parquet dataset with DuckDB.

    Returns a DuckDBPyRelation (lazy). Call .df() / .arrow() / .pl() to
    materialize, or keep chaining SQL-like operations, or .fetchmany(n) /
    iterate for streaming instead of loading the full result at once.
    """
    qry_cols = ', '.join(f'{c}' for c in data_cols) if data_cols else '*'
    where = partition_ts_filters(
        start_date=start_date,
        end_date=end_date,
        partition_col=partition_col,
    )
    if where_filters:
        where += f' AND (\n    {where_filters}\n    )'

    query = f"""
    SELECT {qry_cols}
    FROM read_parquet('{base_path}/**/*.parquet', hive_partitioning = true)
    WHERE {where}
    """
    return duckdb.sql(query)


# --------------------------------------------------------------------------
# Example usage
# --------------------------------------------------------------------------

if __name__ == '__main__':
    path = 'demo_data'

    # lazy read
    result = read_duckdb(
        path,
        start_date='2025-01-01',
        end_date='2026-01-01',
        partition_col='ts',
        data_cols=['id', 'value'],
    )

    # materialize as a Polars DataFrame
    print(result.pl().head())

    # Streaming a large result
    for batch in result.fetch_arrow_reader(batch_size=100_000):
        pass  # process batch (a pyarrow.RecordBatch) incrementally
