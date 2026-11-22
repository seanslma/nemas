import requests
import polars as pl
from pathlib import Path

from ..config import get_table_config
from ..utils import merge_dicts, merge_dict_dfs, get_year_month_list, mem
from .source import get_data_by_month
from .partition import partition_schema_from_granularity
from .write import upsert_partitioned


def get_data(
    table: str,
    start_date: str,
    end_date: str,
    ts_to_start: bool = True,
    data_dir: str = None,
    save_zip: bool = False,
) -> dict[str, pl.DataFrame]:
    """
    Get data for the specified table and date range.
    """
    data = {}
    table_config = get_table_config(table)
    if table_config is None:
        raise ValueError(f'Table `{table}` not found in TABLE_CONFIG.')
    with requests.Session() as session:
        session.headers.update({'User-Agent': 'nemas/1.0'})
        for year, month in get_year_month_list(start_date, end_date):
            dat = get_data_by_month(
                table_config=table_config,
                year=year,
                month=month,
                ts_to_start=ts_to_start,
                data_dir=data_dir,
                save_zip=save_zip,
                session=session,
            )
            data = merge_dicts(data, dat)
    data = merge_dict_dfs(data)
    return data[table]


def cache_data(
    tables: str | list[str],
    start_date: str,
    end_date: str,
    data_dir: str,
    save_zip: bool = True,
):
    """
    Cache tables to the partitioned Parquet store.
    """
    if isinstance(tables, str):
        tables = [tables]
    data_dir = Path(data_dir)

    # get data and write to partitioned parquets
    with requests.Session() as session:
        session.headers.update({'User-Agent': 'nemas/1.0'})
        for table in tables:
            table_config = get_table_config(table)
            for year, month in get_year_month_list(start_date, end_date):
                data = get_data_by_month(
                    table_config=table_config,
                    year=year,
                    month=month,
                    ts_to_start=True,
                    data_dir=data_dir,
                    save_zip=save_zip,
                    session=session,
                )
                for table, df in data.items():
                    # write_parquet(df, table, data_dir)
                    upsert_partitioned(
                        df=df,
                        base_path=data_dir / table,
                        key_cols=table_config.primary_key,
                        version_col=table_config.version_column,
                        partition_col=table_config.partition_column,
                        partition_schema=partition_schema_from_granularity(
                            table_config.partition_granularity
                        ),
                        sort_by=table_config.orderby_columns,
                        # compression_factor=3,  # xxx
                    )
    # compact partitions
    # compact_partitions()


if __name__ == '__main__':
    # Example usage:
    #
    # write_nem_zip(
    #     zip_path=Path("raw/DISPATCHPRICE/2026/07/20/PUBLIC_DISPATCHPRICE_202607201205.zip"),
    #     table_name="DISPATCHPRICE",
    #     raw_archive_dir=Path("raw"),
    #     scratch_dir=Path("scratch"),
    #     ase_dir=Path("parquet"),
    # )
    pass
