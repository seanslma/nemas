"""
Partitioned Parquet writer with append/upsert support and file-size control.

Layout produced on disk (Hive-style partitioning):
    base_path/year=2026/month=8/<group>-<table>-<uuid>.parquet

Works with local filesystem paths, S3 (s3://...), GCS (gs://...), or Azure,
as long as you pass the matching pyarrow filesystem via `filesystem=`.
"""

from __future__ import annotations

import io
import uuid
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from ..config.table import get_table_config
from .partition import (
    PartInfo,
    partition_filter,
    partition_mask,
    partition_path,
    partition_info_from_path,
    partition_info_from_row,
    partition_cols_expr,
    partition_cols_adding,
)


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
    partition_col = config['partition_column']
    granularity = config['partition_granularity']

    # Static/reference table: single file, overwrite in place
    if partition_col is None:
        out_dir = data_dir / table_name.lower()
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = out_dir / f'{table_name.lower()}.parquet'  # FIXME: use real name
        df.write_parquet(out_path)
        return

    # Partitioned table: group rows by their partition key, write per-partition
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


def read_partition(
    dataset: ds.Dataset,
    part_info: PartInfo,
) -> pa.Table | None:
    if dataset is None or len(dataset.files) == 0:
        return None
    filter = partition_filter(part_info)
    table = dataset.to_table(filter=filter)
    if table.num_rows == 0:
        return None
    else:
        return table


def calibrate_compression_factor(sample_table: pa.Table) -> float:
    """
    Write a representative sample of your real data to a throwaway Parquet
    file and measure actual in-memory-size / on-disk-size. Use the result as
    `compression_factor` in estimate_max_rows_per_file (and pass it through
    append_partitioned/upsert_partitioned/compact_partitions) for accurate
    file-size targeting on your specific data.
    """
    buf = io.BytesIO()
    pq.write_table(sample_table, buf)
    on_disk_bytes = buf.tell()
    if on_disk_bytes == 0:
        return 3.0  # fall back to default
    else:
        return sample_table.nbytes / on_disk_bytes


def estimate_max_rows_per_file(
    table: pa.Table,
    target_filesize_mb: int,
    compression_factor: float = 3.0,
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
    if table.num_rows == 0:
        return 1  # nothing to write, value doesn't matter

    average_row_bytes = table.nbytes / table.num_rows
    target_file_bytes = target_filesize_mb * 1024 * 1024 * compression_factor
    max_rows = max(1, int(target_file_bytes / average_row_bytes))

    return max_rows


# ---------------------------------------------------------------------------
# Append (no updates, just add new rows to partitions), together with compact
# ---------------------------------------------------------------------------


def append_partitioned(
    df: pl.DataFrame,
    base_path: str,
    partition_col: str,
    partition_schema: tuple[tuple[str, pa.DataType]] | None = None,
    target_file_size_mb: int = 128,
    target_rows_per_group: int = 100_000,
    compression_factor: float = 3.0,
    sort_by: list[str] | None = None,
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
    df = partition_cols_adding(df, partition_col, partition_schema)
    table = df.to_arrow()

    # Sort rows by orderby cols
    if sort_by:
        table = table.sort_by([(col, 'ascending') for col in sort_by])

    # Estimate how many rows to write per file and per row group
    max_rows_per_file = estimate_max_rows_per_file(
        table, target_file_size_mb, compression_factor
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
        partitioning=ds.partitioning(partition_schema, flavor='hive'),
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


def merge_upsert(
    existing: pa.Table,
    new_slice: pa.Table,
    key_cols: list[str],
    sort_by: list[str] = None,
) -> pa.Table:
    if existing is None or existing.num_rows == 0:
        result = new_slice
    else:
        # Concat with new rows last, then drop duplicate keys keeping the last.
        # maintain_order=True is required so that 'last' reliably means the
        # incoming row rather than an arbitrary survivor.
        result = (
            pl.concat(
                [
                    pl.from_arrow(existing),
                    pl.from_arrow(new_slice),
                ]
            )
            .unique(subset=key_cols, keep='last', maintain_order=True)
            .to_arrow()
        )
    if sort_by:
        result = result.sort_by([(col, 'ascending') for col in sort_by])
    return result


def upsert_partitioned(
    df: pl.DataFrame,
    base_path: str,
    key_cols: list[str],
    partition_col: str = None,
    partition_schema: tuple[tuple[str, pa.DataType], ...] = None,
    target_file_size_mb: int = 128,
    target_rows_per_group: int = 100_000,
    compression_factor: float = 3.0,
    sort_by: list[str] = None,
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
    df = partition_cols_adding(df, partition_col, partition_schema)
    incoming = df.to_arrow()

    part_cols = (
        [] if partition_schema is None else [name for name, _ in partition_schema]
    )
    touched_partitions = [
        partition_info_from_row(row, partition_schema)
        for row in df.select(part_cols).unique().iter_rows()
    ]

    # Open the dataset once so read_partition doesn't re-scan metadata N times
    try:
        existing_dataset = ds.dataset(
            base_path, format='parquet', filesystem=filesystem
        )
        if len(existing_dataset.files) == 0:
            existing_dataset = None
    except FileNotFoundError:
        existing_dataset = None

    file_options = ds.ParquetFileFormat().make_write_options(
        compression=compression, write_statistics=True
    )

    for partition in touched_partitions:
        existing = read_partition(existing_dataset, partition)
        new_slice = incoming.filter(partition_mask(incoming, partition))
        merged = merge_upsert(existing, new_slice, key_cols, sort_by)

        max_rows_per_file = estimate_max_rows_per_file(
            merged, target_file_size_mb, compression_factor
        )
        max_rows_per_group = min(max_rows_per_file, target_rows_per_group)

        # Rewrite this partition from scratch: delete_matching clears out
        # existing files for this partition dir before writing the merged set.
        ds.write_dataset(
            data=merged,
            base_dir=base_path,
            format='parquet',
            partitioning=ds.partitioning(partition_schema, flavor='hive'),
            basename_template=f'part-{uuid.uuid4().hex}-{{i}}.parquet',
            max_rows_per_file=max_rows_per_file,
            max_rows_per_group=max_rows_per_group,
            existing_data_behavior='delete_matching',
            file_options=file_options,
            filesystem=filesystem,
        )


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

    # Write new compacted files
    fs = filesystem or dataset.filesystem
    for part_info, file_paths in files_by_partition.items():
        table = dataset.to_table(filter=partition_filter(part_info))
        if sort_by:
            table = table.sort_by([(col, 'ascending') for col in sort_by])

        max_rows_per_file = estimate_max_rows_per_file(table, target_file_size_mb)
        max_rows_per_group = min(max_rows_per_file, target_rows_per_group)
        # full parameter list is here:
        # https://arrow.apache.org/docs/python/generated/pyarrow.parquet.write_table.html
        file_options = ds.ParquetFileFormat().make_write_options(
            compression=compression,
            write_statistics=True,
        )

        ds.write_dataset(
            data=table,
            base_dir=base_path,
            format='parquet',
            partitioning=ds.partitioning(partition_schema, flavor='hive'),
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
