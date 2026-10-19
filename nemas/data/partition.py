from __future__ import annotations

from pathlib import Path
from datetime import datetime, timedelta
from typing import NamedTuple

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc


class PartCol(NamedTuple):
    name: str
    value: int | str


class PartInfo(NamedTuple):
    cols: tuple[PartCol, ...]

    def value_for(self, name: str) -> int | str:
        for col in self.cols:
            if col.name == name:
                return col.value
        raise KeyError(name)


def partition_filter(
    part_info: PartInfo,
) -> pc.Expression:
    filter = None
    for col in part_info.cols:
        cur_filter = pc.field(col.name) == col.value
        filter = cur_filter if filter is None else filter & cur_filter
    return filter


def partition_mask(
    table: pa.Table,
    part_info: PartInfo,
) -> pc.Expression:
    mask = None
    for col in part_info.cols:
        cur_mask = pc.equal(table[col.name], col.value)
        mask = cur_mask if mask is None else pc.and_(mask, cur_mask)
    return mask


def partition_path(
    base_dir: Path,
    table_name: str,
    granularity: str,
    ts: datetime = None,
) -> Path:
    """
    Build the Hive-style partition directory for a given row timestamp.
    """
    path = base_dir / table_name.lower()
    if granularity is None:
        return path

    parts = [
        f'year={ts.year}',
        f'month={ts.month:02d}',
    ]
    if granularity == 'day':
        parts.append(f'day={ts.day:02d}')

    return path / Path(*parts)


def partition_info_from_path(
    file_path: str,
    partition_schema: tuple[tuple[str, pa.DataType], ...] = None,
) -> PartInfo:
    """
    Extract hive-partitioned values from a file path using the provided schema.
    """
    schema = dict(partition_schema)
    part_cols: list[PartCol] = []
    for part in file_path.split('/'):
        items = part.split('=')
        if len(items) != 2 or items[0] not in schema:
            continue
        col = items[0]
        typ = schema[col]
        raw_val = items[1]
        if pa.types.is_integer(typ):
            val = int(raw_val)
        elif pa.types.is_string(typ):
            val = raw_val
        else:
            raise TypeError(f'Unsupported partition type for parsing: {typ}')
        part_cols.append(
            PartCol(
                name=col,
                value=val,
            )
        )
    return PartInfo(cols=tuple(part_cols))


def partition_info_from_row(
    row: tuple[object, ...],
    partition_schema: tuple[tuple[str, pa.DataType], ...],
) -> PartInfo:
    return PartInfo(
        cols=tuple(
            PartCol(name=name, value=value)
            for (name, _), value in zip(partition_schema, row)
        )
    )


def partition_cols_expr(
    partition_col: str,
    granularity: str,
) -> list[pl.Expr]:
    cols = [
        pl.col(partition_col).dt.year().alias('year'),
    ]
    if granularity in ('month', 'day'):
        cols.append(
            pl.col(partition_col).dt.day().alias('month'),
        )
    if granularity == 'day':
        cols.append(
            pl.col(partition_col).dt.day().alias('day'),
        )
    return cols


def partition_cols_adding(
    df: pl.DataFrame,
    partition_col: str | None = None,
    granularity: str | None = None,
) -> pl.DataFrame:
    """
    Add partition columns to dataframe
    """
    if partition_col is None or granularity is None:
        return df
    else:
        return df.with_columns(partition_cols_expr(partition_col, granularity))


def partition_ts_filters(
    start_date: str,
    end_date: str,
    partition_col: str,
) -> str:
    """
    Generate a SQL WHERE clause for filtering year/month partitions
    and the timestamp column.
    """
    if partition_col is None:
        return 'True'

    # convert to datetime
    start_ts = datetime.strptime(start_date, '%Y-%m-%d')
    if end_date is None:
        end_ts = datetime.now() + timedelta(days=1)
    else:
        end_ts = datetime.strptime(end_date, '%Y-%m-%d')

    # get year/month start/end
    start_year = start_ts.year
    start_month = start_ts.month
    end_year = (end_ts - timedelta(milliseconds=1)).year
    end_month = (end_ts - timedelta(milliseconds=1)).month

    # create filter for year/month partitions
    if start_year == end_year:
        part_filter = f"""
            year = {start_year}
            AND month >= {start_month}
            AND month <= {end_month}
        """
    elif start_year == end_year - 1:
        part_filter = f"""
            (year = {start_year} AND month >= {start_month})
            OR (year = {end_year} AND month <= {end_month})
        """
    else:
        part_filter = f"""
            (year = {start_year} AND month >= {start_month})
            OR (year > {start_year} AND year < {end_year})
            OR (year = {end_year} AND month <= {end_month})
        """

    # timestamp filter for the ts_col
    ts_filter = f"{partition_col} >= '{start_date}' AND {partition_col} < '{end_date}'"

    return f'({part_filter}) AND ({ts_filter})'
