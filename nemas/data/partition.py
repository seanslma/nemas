from __future__ import annotations

from pathlib import Path
from datetime import datetime, timedelta
from typing import NamedTuple

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc

from ..utils import (
    get_nem_today,
)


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


def partition_schema_from_granularity(
    granularity: str,
) -> tuple[tuple[str, pa.DataType], ...] | None:
    """
    Return a partition schema based on the granularity.
    """
    if granularity is None:
        return None
    elif granularity == 'year':
        return (('year', pa.int32()),)
    elif granularity == 'month':
        return (('year', pa.int32()), ('month', pa.string()))
    elif granularity == 'day':
        return (('year', pa.int32()), ('month', pa.string()), ('day', pa.string()))
    else:
        raise ValueError(f'Unsupported partition granularity: {granularity}')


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
    partition_schema: tuple[tuple[str, pa.DataType], ...] | None,
) -> list[pl.Expr] | None:
    if partition_col is None or partition_schema is None:
        return None

    cols = {
        'year': pl.col(partition_col).dt.year().alias('year'),
        'month': pl.col(partition_col).dt.strftime('%m').alias('month'),
        'day': pl.col(partition_col).dt.strftime('%d').alias('day'),
    }
    part_cols = [cols[c] for c, _ in partition_schema]
    return part_cols


def add_partition_cols(
    df: pl.DataFrame,
    partition_col: str | None = None,
    partition_schema: tuple[tuple[str, pa.DataType], ...] | None = None,
) -> pl.DataFrame:
    """
    Add partition columns to dataframe
    """
    if partition_col is None or partition_schema is None:
        return df
    else:
        return df.with_columns(partition_cols_expr(partition_col, partition_schema))


def partition_ts_filters(
    start_date: str,
    end_date: str | None,
    partition_col: str | None,
    partition_granularity: str,
) -> str:
    """
    Generate a SQL WHERE clause for filtering year/month/day partitions
    and the timestamp column. start_date is inclusive, end_date is exclusive.
    """
    if partition_col is None:
        return 'True'

    # convert to datetime
    start_ts = datetime.strptime(start_date, '%Y-%m-%d')
    if end_date is None:
        end_ts = get_nem_today() + timedelta(days=1)
    else:
        end_ts = datetime.strptime(end_date, '%Y-%m-%d')

    # end is exclusive, so the last included moment is just before end_ts
    last_ts = end_ts - timedelta(milliseconds=1)
    sy, sm, sd = start_ts.year, start_ts.strftime('%m'), start_ts.strftime('%d')
    ey, em, ed = last_ts.year, last_ts.strftime('%m'), last_ts.strftime('%d')

    if partition_granularity == 'year':
        lower = f'year >= {sy}'
        upper = f'year < {ey}'
    elif partition_granularity == 'month':
        lower = f"(year > {sy} OR (year = {sy} AND month >= '{sm}'))"
        upper = f"(year < {ey} OR (year = {ey} AND month <= '{em}'))"
    elif partition_granularity == 'day':
        lower = (
            f'(year > {sy}'
            f" OR (year = {sy} AND month > '{sm}')"
            f" OR (year = {sy} AND month = '{sm}' AND day >= '{sd}'))"
        )
        upper = (
            f'(year < {ey}'
            f" OR (year = {ey} AND month < '{em}')"
            f" OR (year = {ey} AND month = '{em}' AND day <= '{ed}'))"
        )
    else:
        raise ValueError(
            f'Unsupported partition_granularity: {partition_granularity!r} '
            "(expected 'year', 'month' or 'day')"
        )
    part_filter = f'{lower} AND {upper}'

    ts_filter = (
        f"{partition_col} >= '{start_ts:%Y-%m-%d}' "
        f"AND {partition_col} < '{end_ts:%Y-%m-%d}'"
    )

    return f'({part_filter}) AND (\n    {ts_filter}\n    )'
