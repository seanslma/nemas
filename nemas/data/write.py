"""
Partitioned Parquet writer with append/upsert support and file-size control.

Layout produced on disk (Hive-style partitioning):
    base_path/year=2026/month=8/<group>-<table>-<uuid>.parquet

Works with local filesystem paths, S3 (s3://...), GCS (gs://...), or Azure,
as long as you pass the matching pyarrow filesystem via `filesystem=`.
"""

from __future__ import annotations

import uuid
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from ..config import get_table_config
from .partition import (
    PartInfo,
    partition_filter,
    partition_mask,
    partition_path,
    partition_info_from_path,
    partition_info_from_row,
    partition_cols_expr,
    add_partition_cols,
)

__all__ = [
    'append_partitioned',
    'compact_partitions',
    'upsert_partitioned',
]


def write_parquet(
    df: pl.DataFrame,
    table_name: str,
    data_dir: Path,
) -> None:
    """
    Cast a table's DataFrame (as produced by read_nem_zip) to its canonical
    schema and write partitioned Parquet. Each partition directory is
    overwritten wholesale (delete-and-rewrite) so re-running a day/month is
    idempotent and safely handles NEMWEB revisions/republished files.
    """
    if df.is_empty():
        return

    config = get_table_config(table_name)
    partition_col = config.partition_column

    # Static/reference table: single file, overwrite in place
    if partition_col is None:
        out_dir = data_dir / table_name.lower()
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = out_dir / f'{table_name.lower()}.parquet'  # FIXME: use real name
        df.write_parquet(out_path, compression='zstd')
        return

    # Partitioned table: group rows by their partition key, write per-partition
    granularity = config.partition_granularity
    group_cols = partition_cols_expr(partition_col, granularity)
    for key, group in df.group_by(group_cols):
        sample_ts = group.item(0, partition_col)
        out_dir = partition_path(data_dir, table_name, granularity, sample_ts)
        out_dir.mkdir(parents=True, exist_ok=True)

        # Delete-and-rewrite this partition to absorb NEMWEB revisions cleanly.
        # TODO: Consider writing multiple parquet files
        tmp = out_dir / 'part-0.tmp.parquet'
        group.write_parquet(tmp, compression='zstd')
        tmp.replace(out_dir / 'part-0.parquet')


def calibrate_compression_factor(
    sample_table: pa.Table,
    rows_per_group: int,
    compression: str,
    write_statistics: bool,
    default_factor: float = 3.0,
) -> float:
    """
    Write a representative sample of real data to a throwaway Parquet file
    and measure actual in-memory-size / on-disk-size. Use the result as
    `compression_factor` in estimate_max_rows_per_file.
    """
    sink = pa.MockOutputStream()
    pq.write_table(
        table=sample_table,
        where=sink,
        row_group_size=rows_per_group,
        compression=compression,
        write_statistics=write_statistics,
    )
    on_disk_bytes = sink.size()

    if on_disk_bytes == 0:
        return default_factor  # fall back to default
    else:
        return sample_table.nbytes / on_disk_bytes


def estimate_max_rows_per_file(
    table: pa.Table,
    target_file_size_mb: int,
    target_rows_per_group: int = 131072,
    compression_factor: float = None,
    compression: str = 'zstd',
) -> int:
    """
    PyArrow's write_dataset controls file size via row counts, not bytes.
    Estimate an appropriate row count from the in-memory table's average
    row size, then convert the target MB into a row limit.

    `compression_factor` is a guess at how much smaller Parquet's on-disk
    (compressed + encoded) size is vs. the in-memory Arrow size. The default
    (3x) is a reasonable starting point for mixed numeric/text data, but it's
    very data-dependent. Highly repetitive/text-heavy data compresses much
    more (10x+), and high-entropy numeric/random data much less (1.5-2x). Run
    `calibrate_compression_factor` once against a real sample of your data
    and pass the result in here for accurate file sizing.
    """
    table_size_mb = table.nbytes / (1024**2)
    if table_size_mb <= target_file_size_mb * 3:
        max_rows_per_file = 0  # no limit, one file per partition
    else:
        if compression_factor is None:
            n_rows = int(table.num_rows * (target_file_size_mb / table_size_mb))
            sample = table.slice(0, min(n_rows, target_rows_per_group))  # zero-copy
            compression_factor = calibrate_compression_factor(
                sample_table=sample,
                rows_per_group=target_rows_per_group,
                compression=compression,
                write_statistics=True,
            )
        average_row_mb = table_size_mb / table.num_rows
        target_file_mb = target_file_size_mb * compression_factor
        max_rows_per_file = max(1, int(target_file_mb / average_row_mb))

    return max_rows_per_file


# ---------------------------------------------------------------------------
# Append (no updates, just add new rows to partitions), together with compact
# ---------------------------------------------------------------------------


def append_partitioned(
    df: pl.DataFrame,
    base_path: str,
    partition_col: str,
    partition_schema: tuple[tuple[str, pa.DataType]] | None = None,
    sort_by: list[str] | None = None,
    target_file_size_mb: int = 128,
    target_rows_per_group: int = 131072,
    compression_factor: float | None = None,
    compression: str = 'zstd',
    filesystem=None,
) -> None:
    """
    Append rows to a partitioned Parquet dataset.

    Safe to call repeatedly. Each call writes new, uniquely-named files,
    so nothing existing gets overwritten. A single call with a large
    DataFrame is automatically split into multiple target_file_size_mb
    files, not written as one large file.

    `sort_by`: sort rows within each written file by these columns before
    writing. Polars/DuckDB use Parquet row-group min/max statistics to skip
    row groups that can't satisfy a filter. Sorting by the columns you
    filter on most (e.g. a timestamp) makes those stats tight and allows
    most row groups to be skipped on selective queries.
    """
    # Add partition columns
    df = add_partition_cols(df, partition_col, partition_schema)

    # Sort rows by orderby cols
    table = df.to_arrow()
    if sort_by:
        table = table.sort_by([(col, 'ascending') for col in sort_by])

    # Estimate how many rows to write per file and per row group
    max_rows_per_file = estimate_max_rows_per_file(
        table,
        target_file_size_mb,
        target_rows_per_group,
        compression_factor,
        compression,
    )
    max_rows_per_group = min(max_rows_per_file, target_rows_per_group)
    file_options = ds.ParquetFileFormat().make_write_options(
        compression=compression, write_statistics=True
    )

    # Write the dataset, partitioned by the specified schema
    ds.write_dataset(
        data=table,
        base_dir=base_path,
        format='parquet',
        partitioning=ds.partitioning(pa.schema(partition_schema), flavor='hive'),
        # Unique filenames per write -> existing files are left untouched
        basename_template=f'part-{uuid.uuid4().hex}-{{i}}.parquet',
        max_rows_per_file=max_rows_per_file,
        max_rows_per_group=max_rows_per_group,
        existing_data_behavior='overwrite_or_ignore',
        file_options=file_options,
        filesystem=filesystem,
    )


# --------------------------------------------------------------------------
# Upsert (update existing rows by key, insert new ones)
# --------------------------------------------------------------------------


def read_partition(
    dataset: ds.Dataset,
    part_info: PartInfo,
    columns: str = None,
) -> pa.Table | None:
    if dataset is None or len(dataset.files) == 0:
        return None
    table = dataset.to_table(
        filter=partition_filter(part_info),
        columns=columns,
    )
    return table if table.num_rows > 0 else None


def select_winning_rows(
    old_narrow: pa.Table | None,
    new_slice: pa.Table,
    key_cols: tuple[str],
    version_col: str = None,
) -> pa.Table:
    """
    Return only the incoming rows that should replace or extend existing data.

    A new row wins if its key is not in existing, or its version is strictly
    greater than the existing version. Equal versions keep the old row.
    """
    if old_narrow is None or old_narrow.num_rows == 0:
        return new_slice

    use_ver = bool(version_col) and version_col in new_slice.column_names
    new_cols = list(key_cols) + ([version_col] if use_ver else [])
    new_rowid = pl.from_arrow(new_slice.select(new_cols)).with_row_index('_rid')

    old = pl.from_arrow(old_narrow.select(new_cols)).with_columns(
        pl.lit(True).alias('_found')
    )
    if use_ver:
        old = old.rename({version_col: '_old_ver'})
        # existing duplicates: compare against the best old version per key
        old = old.group_by(key_cols).agg(
            pl.col('_old_ver').max(), pl.col('_found').first()
        )
    else:
        old = old.unique(subset=key_cols)

    joined = new_rowid.join(old, on=key_cols, how='left', maintain_order='left')

    win = pl.col('_found').is_null()  # key not in existing
    if use_ver:
        win = win | (
            pl.col(version_col).is_not_null()
            & (
                pl.col('_old_ver').is_null()
                | (pl.col(version_col) > pl.col('_old_ver'))
            )
        )
    rids = joined.filter(win).get_column('_rid').to_arrow()
    return new_slice.take(rids)


def merge_upsert(
    existing: pa.Table,
    new_slice: pa.Table,
    key_cols: list[str],
    version_col: str = None,
    sort_by: list[str] = None,
) -> pa.Table:
    """
    Merge, remove duplicates and sort, using a narrow row-id frame.

    Only key/version/sort columns go through polars sort+unique. The wide
    table is touched once, by a final take() of the surviving rows.
    """
    if existing is None or existing.num_rows == 0:
        combined = new_slice
    else:
        # Zero-copy concat of chunks (old rows first, new rows last).
        # 'permissive' fills missing columns with nulls if the schema changed.
        combined = pa.concat_tables([existing, new_slice], promote_options='permissive')

    # Narrow frame: only the columns needed to decide winners and final order
    narrow_cols = list(
        dict.fromkeys(
            [
                *key_cols,
                *(
                    [version_col]
                    if version_col is not None and version_col in combined.column_names
                    else []
                ),
                *(sort_by or []),
            ]
        )
    )
    narrow = pl.from_arrow(combined.select(narrow_cols)).with_row_index('_rid')
    # _rid = position in `combined`; old rows < new rows, so it also encodes concat order

    # Version sort. Nulls first so they lose; _rid as tiebreaker keeps
    # concat order, so on equal versions the new row wins.
    if version_col and version_col in narrow.columns:
        narrow = narrow.sort([version_col, '_rid'], nulls_last=False)

    # Keep the last row per key = highest version, newest on ties
    narrow = narrow.unique(subset=key_cols, keep='last', maintain_order=True)

    # Final physical order, also on the narrow frame
    if sort_by:
        narrow = narrow.sort(sort_by, maintain_order=True)
    else:
        narrow = narrow.sort('_rid')

    # Single gather of the wide data, only surviving rows
    idx = narrow.get_column('_rid').to_arrow()
    del narrow
    result = combined.take(idx)  # TODO: optimize memory, use polars??
    return result


def upsert_partitioned(
    df: pl.DataFrame,
    base_path: str,
    key_cols: tuple[str],
    version_col: str = None,
    partition_col: str = None,
    partition_schema: tuple[tuple[str, pa.DataType], ...] = None,
    sort_by: list[str] = None,
    target_file_size_mb: int = 128,
    target_rows_per_group: int = 131072,
    compression_factor: float = None,
    compression: str = 'zstd',
    filesystem=None,
) -> None:
    """
    Upsert rows into a partitioned Parquet dataset.

    Strategy: since Parquet files are immutable, we
      1. figure out which partitions the incoming data touches
      2. read only those partitions back into memory
      3. concat old + new, drop duplicates on `key_cols` keeping the newest
      4. rewrite just those partitions from scratch

    This is correct for a single writer. If you have concurrent writers,
    use Delta Lake (deltalake package, .merge()) or Apache Iceberg instead:
    they handle concurrent upserts safely via transaction logs; this
    read-merge-rewrite approach does not.
    """
    df = add_partition_cols(df, partition_col, partition_schema)

    part_cols = (
        [] if partition_schema is None else [name for name, _ in partition_schema]
    )
    touched_partitions = [
        partition_info_from_row(row, partition_schema)
        for row in df.select(part_cols).unique().iter_rows()
    ]

    # Open the dataset once so read_partition doesn't re-scan metadata N times
    schema = pa.schema(partition_schema)
    partitioning = ds.partitioning(schema, flavor='hive')
    try:
        existing_dataset = ds.dataset(
            source=base_path,
            format='parquet',
            partitioning=partitioning,
            filesystem=filesystem,
        )
        if len(existing_dataset.files) == 0:
            existing_dataset = None
    except FileNotFoundError:
        existing_dataset = None

    file_options = ds.ParquetFileFormat().make_write_options(
        compression=compression,
        write_statistics=True,
    )

    # Merge incomming into each partition, then rewrite that partition from scratch
    narrow_cols = list(
        dict.fromkeys([*key_cols, *([version_col] if version_col is not None else [])])
    )
    incoming = df.to_arrow()
    del df
    for partition in touched_partitions:
        if len(touched_partitions) == 1:
            new_slice = incoming
        else:
            new_slice = incoming.filter(partition_mask(incoming, partition))

        # cheap check: only keys + version are read from existing
        old_narrow = read_partition(existing_dataset, partition, columns=narrow_cols)
        if old_narrow is None or old_narrow.num_rows == 0:
            # no existing rows for this partition, just write the new slice
            existing = old_narrow
            changed = new_slice
        else:
            if version_col:
                changed = select_winning_rows(
                    old_narrow, new_slice, key_cols, version_col
                )
                del old_narrow, new_slice
                if changed.num_rows == 0:
                    continue
            else:
                # no version: incoming always overrides existing for the same key
                changed = new_slice
                del new_slice

            # wide read only when needed
            existing = read_partition(existing_dataset, partition)
        merged = merge_upsert(existing, changed, key_cols, version_col, sort_by)
        del existing, changed

        max_rows_per_file = estimate_max_rows_per_file(
            merged,
            target_file_size_mb,
            target_rows_per_group,
            compression_factor,
            compression,
        )
        max_rows_per_group = (
            target_rows_per_group
            if max_rows_per_file == 0
            else min(max_rows_per_file, target_rows_per_group)
        )

        # Rewrite this partition from scratch: delete_matching clears out
        # existing files for this partition dir before writing the merged set.
        ds.write_dataset(
            data=merged,
            base_dir=base_path,
            format='parquet',
            partitioning=partitioning,
            basename_template=f'part-{uuid.uuid4().hex}-{{i}}.parquet',
            max_rows_per_file=max_rows_per_file,
            max_rows_per_group=max_rows_per_group,
            min_rows_per_group=max_rows_per_group,  # avoid default batch size 32768
            existing_data_behavior='delete_matching',
            file_options=file_options,
            filesystem=filesystem,
        )
        del merged


# --------------------------------------------------------------------------
# Compaction (periodic maintenance -- run separately from append/upsert)
# --------------------------------------------------------------------------
#
# Sorting during compaction (via `sort_by`) matters for read performance:
# Parquet stores min/max stats per row group, and query engines use those to
# skip row groups that can't match a filter. If your data is sorted by the
# column(s) you filter on most (e.g. an id or a secondary timestamp), each
# row group covers a narrow value range, so selective queries skip most of
# the file instead of scanning it all.


def compact_partitions(
    base_path: str,
    partition_schema: tuple[tuple[str, pa.DataType], ...] | None = None,
    target_file_size_mb: int = 128,
    target_rows_per_group: int = 100_000,
    sort_by: list[str] | None = None,
    compression: str = 'zstd',
    filesystem=None,
) -> None:
    """
    Scan every partition and rewrite it as a small number of
    target_file_size_mb files, optionally sorted for better row-group pruning.

    Safe-ish rewrite ordering: new compacted files are written first (with
    unique names), then old files are deleted -- so a reader mid-scan sees
    a superset of correct data rather than a gap. It is not a full atomic
    swap, so avoid running this against a partition with an active
    concurrent writer; schedule it for a quiet period.

    Add another partition key such as region/duid_bucket?
    """
    try:
        dataset = ds.dataset(base_path, format='parquet', filesystem=filesystem)
    except FileNotFoundError:
        return  # nothing written yet

    # Group files by their partition values
    files_by_partition: dict[PartInfo, list[str]] = {}
    for file_path in dataset.files:
        part_info = partition_info_from_path(file_path, partition_schema)
        files_by_partition.setdefault(part_info, []).append(file_path)

    # full parameter list is here:
    # https://arrow.apache.org/docs/python/generated/pyarrow.parquet.write_table.html
    file_options = ds.ParquetFileFormat().make_write_options(
        compression=compression,
        write_statistics=True,
    )

    # Write new compacted files
    schema = pa.schema(partition_schema)
    fs = filesystem or dataset.filesystem
    for part_info, file_paths in files_by_partition.items():
        table = dataset.to_table(filter=partition_filter(part_info))
        if sort_by:
            table = table.sort_by([(col, 'ascending') for col in sort_by])

        max_rows_per_file = estimate_max_rows_per_file(table, target_file_size_mb)
        max_rows_per_group = min(max_rows_per_file, target_rows_per_group)

        ds.write_dataset(
            data=table,
            base_dir=base_path,
            format='parquet',
            partitioning=ds.partitioning(schema, flavor='hive'),
            basename_template=f'compact-{uuid.uuid4().hex}-{{i}}.parquet',
            max_rows_per_file=max_rows_per_file,
            max_rows_per_group=max_rows_per_group,
            existing_data_behavior='overwrite_or_ignore',  # keep old files for now
            file_options=file_options,
            filesystem=filesystem,
        )

        # Remove old fragmented files
        for old_path in file_paths:
            fs.delete_file(old_path)


# --------------------------------------------------------------------------
# Example usage
# --------------------------------------------------------------------------

if __name__ == '__main__':
    base_path = 'c:/test/data/nem'  # or "s3://my-bucket/events", etc.

    # First load: plain append
    df1 = pl.DataFrame(
        {
            'id': [1, 2, 3],
            'event_date': ['2026-08-01', '2026-08-15', '2026-07-20'],
            'value': [10, 20, 30],
        }
    )
    append_partitioned(
        df=df1,
        base_path=base_path,
        partition_col='event_date',
        target_file_size_mb=128,
    )

    # Later: update id=2's value and insert a new row -> upsert
    df2 = pl.DataFrame(
        {
            'id': [2, 4],
            'event_date': ['2026-08-15', '2026-08-16'],
            'value': [999, 40],
        }
    )
    upsert_partitioned(
        df=df2,
        base_path=base_path,
        key_cols=['id'],
        partition_col='event_date',
    )

    # Periodically (e.g. a nightly cron job / Airflow task), compact each
    # partition's accumulated small files into a handful of right-sized
    # ones. Sort by whatever column your downstream queries filter on most
    # so row-group stats let readers skip irrelevant data.
    compact_partitions(
        base_path=base_path,
        target_file_size_mb=128,
        min_files_to_trigger=4,
        sort_by=['id'],
    )
