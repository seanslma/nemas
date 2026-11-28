import logging
import polars as pl
import polars.selectors as cs
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile
from typing import IO
from collections.abc import Generator

import shutil
import requests
from contextlib import contextmanager
from tempfile import SpooledTemporaryFile
from urllib.parse import unquote, urlparse


from ..config import (
    M5,
    M30,
    SPOOLEDTEMPORARYFILE_MAX_MB,
    get_table_config,
)
from ..utils import (
    merge_dict_dfs,
    merge_dicts,
    to_lowercase,
    to_uppercase,
)
from .web import get_html
from .filter import apply_filters


__all__ = [
    'parse_zip',
]

logger = logging.getLogger(__name__)


def standardize_params(
    tables: str | list | None = None,
    columns: list[str] | dict[str, list[str]] | None = None,
    schemas: dict[str, dict] | None = None,
    conditions: dict[str, pl.Expr | list[tuple]] | None = None,
    conditions_lowercase: bool = False,
) -> tuple[
    list | None,
    dict[str, list[str]] | None,
    dict[str, dict] | None,
    dict[str, pl.Expr | list[tuple]] | None,
]:
    """
    Standardize the parameters for reading NEM zip files.

    Parameters
    ----------
    tables : str | list[str] | None
        List of table names to read. If None, read all tables.
    columns : list[str] | dict[str, list[str]] | None
        List of columns to read, or dict of table_name -> list of columns.
        If None, read all columns.
    schemas : dict[str, dict] | None
        Dict of table_name -> schema dict (column_name -> polars dtype).
        If None, infer schema from the CSV.
    conditions : dict[str, pl.Expr | list[tuple]] | None
        Dict of table_name -> filter conditions. Each condition can be a polars
        expression or a list of tuples (column, operator, value).
    conditions_lowercase : bool
        If True, convert all column names in conditions to lowercase.

    Returns
    -------
    tuple[
        list | None,
        dict[str, list[str]] | None,
        dict[str, dict] | None,
        dict[str, pl.Expr | list[tuple]] | None,
    ]
        Standardized tables, columns, schemas, and conditions.
    """
    if tables is not None:
        if isinstance(tables, str):
            tables = [tables]
        elif not isinstance(tables, list):
            raise TypeError(
                f'Invalid type for `tables`: {type(tables)}.'
                ' Must be str, list, or None.'
            )
        tables = to_uppercase(tables)
    if columns is not None:
        if isinstance(columns, (str, list)):
            if tables is not None and len(tables) == 1:
                columns = {
                    tables[0]: [columns] if isinstance(columns, str) else columns
                }
            else:
                columns = None
                logger.warning(
                    'The `columns` parameter ignored. It is not a dict of lists.'
                )
        elif not isinstance(columns, dict):
            columns = None
            logger.warning(
                'The `columns` parameter ignored. It is not a dict of lists.'
            )
        columns = to_uppercase(columns, dict_values=True)
    if schemas is not None:
        if not isinstance(schemas, dict):
            schemas = None
            logger.warning(
                'The `schemas` parameter ignored. It is not a dict of dicts.'
            )
        else:
            val = next(iter(schemas.values()), None)
            if not isinstance(val, dict):
                if tables is not None and len(tables) == 1:
                    schemas = {tables[0]: schemas}
                else:
                    schemas = None
                    logger.warning(
                        'The `schemas` parameter ignored. It is not a dict of dicts.'
                    )
        schemas = to_uppercase(schemas, dict_values=True)
    if conditions is not None:
        if not isinstance(conditions, dict):
            if tables is not None and len(tables) == 1:
                conditions = {
                    tables[0]: conditions
                    if isinstance(conditions, (list, pl.Expr))
                    else [conditions]
                }
            else:
                conditions = None
                logger.warning(
                    'The `conditions` parameter ignored.'
                    ' It is not a dict of tuples or polars expressions.'
                )
        if conditions_lowercase:
            conditions = to_lowercase(conditions, dict_values=True)
        else:
            conditions = to_uppercase(conditions, dict_values=True)
    return tables, columns, schemas, conditions


def source_buffer(
    source: str | Path | IO[str] | IO[bytes] | bytes,
    *,
    session=None,
) -> tuple[BytesIO, str | None]:
    """
    Normalize a local path, URL, file-like object, or raw bytes into raw bytes.

    Returns a tuple of (raw_bytes, filename),
    where filename is None if it is not from website.
    """
    filename = None
    # Normalize source into raw bytes
    if isinstance(source, bytes):
        raw_bytes = source
    elif isinstance(source, (str, Path)):
        source_str = str(source)
        if source_str.lower().startswith(('http://', 'https://')):
            raw_bytes = get_html(source_str, session=session, ret_type='content')
            filename = Path(source_str).name.replace('%23', '#')
        else:
            path = Path(source_str)
            if not path.exists():
                raise FileNotFoundError(f'File not exist: {path}')
            raw_bytes = path.read_bytes()
    elif hasattr(source, 'read'):
        # File-like object (IO[str] or IO[bytes])
        content = source.read()
        raw_bytes = content.encode() if isinstance(content, str) else content
    else:
        raise TypeError(f'Unsupported source type: {type(source)!r}')

    return BytesIO(raw_bytes), filename


@contextmanager
def open_source(
    source: str | Path | bytes | bytearray | IO[bytes],
    *,
    session=None,
) -> Generator[str | IO[str] | IO[bytes], None, None]:
    """
    Normalize a local path, URL, or raw bytes into a path or seekable file handle.

    Support streaming from a URL into a spooled temporary file,
    or using a local file path directly.
    """
    # Local file path (str or Path)
    if isinstance(source, Path) or (
        isinstance(source, str)
        and not source.lower().startswith(('http://', 'https://'))
    ):
        path = Path(source)
        if not path.exists():
            raise FileNotFoundError(f'Local file not found: {path}')
        yield str(path)
        return

    # URL: Stream into binary spooled buffer
    if isinstance(source, str):
        MB_TO_BYTES = 1024 * 1024
        requester = session if session is not None else requests
        with SpooledTemporaryFile(
            max_size=SPOOLEDTEMPORARYFILE_MAX_MB * MB_TO_BYTES,  # MB to bytes
            mode='w+b',
        ) as f:
            with requester.get(source, stream=True) as resp:
                resp.raise_for_status()
                for chunk in resp.iter_content(chunk_size=MB_TO_BYTES):
                    f.write(chunk)
            f.seek(0)
            yield f
        return

    # Raw bytes
    if isinstance(source, (bytes, bytearray)):
        yield BytesIO(source)
        return

    # File-like object
    if hasattr(source, 'read'):
        if not source.seekable():
            raise ValueError('Source file-like object must be seekable.')
        yield source
        return

    raise TypeError(f'Unsupported source type: {type(source)}')


def save_zip_from_buffer(
    zip_path: str | Path | None,
    filename: str | None,
    buffer: BytesIO,
):
    # Save to disk if requested
    if zip_path is not None and filename is not None:
        zip_path = Path(zip_path)
        zip_path.mkdir(parents=True, exist_ok=True)
        out_path = zip_path / filename
        out_path.write_bytes(buffer.getvalue())


def save_zip_from_source(
    zip_path: str | Path,
    source: str | Path | IO[str] | IO[bytes] | bytes,
    file_src: IO[bytes],
    overwrite: bool = False,
):
    """
    Save zip file from web to disk.
    """
    if zip_path is None or not isinstance(source, str):
        return

    parsed = urlparse(source)
    if parsed.scheme.lower() in ('http', 'https'):
        filename = Path(unquote(parsed.path)).name
        out_path = Path(zip_path) / filename
        if not overwrite and out_path.exists():
            logger.info(f'Skip saving zip file. File already exists: {out_path}')
            return
        out_path.parent.mkdir(parents=True, exist_ok=True)
        file_src.seek(0)
        with open(out_path, 'wb') as out:
            shutil.copyfileobj(file_src, out)
        file_src.seek(0)


def df_ts_to_start(
    df: pl.DataFrame,
    table: str = None,
    ts_col: str = None,
    sample: int = 50,
) -> pl.DataFrame:
    """
    Shift timestamp column to the start of its interval.

    The interval is inferred from the data: if every sampled timestamp
    (head and tail) lands on :00 or :30 it is M30, otherwise M5.
    Does nothing if the table config has no timestamp column.
    """
    if df.is_empty():
        return df

    if ts_col is None:
        ts_col = get_table_config(table).partition_column
    if ts_col is None or ts_col not in df.columns:
        return df

    ts = pl.concat([df[ts_col].head(sample), df[ts_col].tail(sample)])
    interval = M30 if (ts.dt.minute() % 30 == 0).all() else M5
    df = df.with_columns((pl.col(ts_col) - interval).alias(ts_col))
    return df


def read_zip_csv(
    zipfile: ZipFile,
    filename: str,
    tables: list = None,
    columns: list[str] | dict[str, list[str]] = None,
    schemas: dict[str, list[str] | dict[str, pl.DataType]] = None,
    conditions: dict[str, pl.Expr | list[tuple]] = None,
    drop_metadata_columns: bool = True,
    header_to_lowercase: bool = True,
    ts_to_start: bool = False,
    lazy: bool = False,
) -> dict:
    raw = zipfile.read(filename)

    # get table start and end rows
    if lazy:
        table_metadata = (
            pl.scan_csv(
                raw,
                skip_rows=0,
                has_header=False,
                schema=None,
                ignore_errors=True,
                row_index_name='rid',
                # truncate_ragged_lines=True,
                # low_memory=True,
            )
            .select(
                'rid',
                pl.col('column_1').alias('flag'),
                pl.col('column_2').alias('pkg'),
                pl.col('column_3').alias('tbl'),
            )
            .filter(pl.col('flag').is_in(['I', 'D']))
            .group_by(['pkg', 'tbl'])
            .agg(
                pl.col('rid').first().alias('start'),
                pl.col('rid').last().alias('end'),
            )
            .with_columns(pl.concat_str(['pkg', 'tbl'], separator='_').alias('pkg_tbl'))
            .select(['pkg_tbl', 'start', 'end'])
            .filter(pl.lit(True) if tables is None else pl.col('pkg_tbl').is_in(tables))
            .collect(engine='streaming')
        )
    else:
        table_metadata = (
            pl.read_csv(
                raw,
                skip_rows=0,
                has_header=False,
                schema=None,
                columns=[0, 1, 2],
                new_columns=['rid', 'flag', 'pkg', 'tbl'],
                ignore_errors=True,
                batch_size=8192 // 4,
                # truncate_ragged_lines=True,
                # low_memory=True,
                row_index_name='rid',
            )
            .filter(pl.col('flag').is_in(['I', 'D']))
            .group_by(['pkg', 'tbl'])
            .agg(
                (pl.col('rid').first()).alias('start'),
                (pl.col('rid').last()).alias('end'),
            )
            .with_columns(pl.concat_str(['pkg', 'tbl'], separator='_').alias('pkg_tbl'))
            .select(['pkg_tbl', 'start', 'end'])
            .filter(pl.lit(True) if tables is None else pl.col('pkg_tbl').is_in(tables))
        )

    # read tables
    dfs = {}
    for table_name, skip_rows, row_end in table_metadata.iter_rows():
        n_rows = row_end - skip_rows
        cols = None if columns is None else columns.get(table_name, None)
        schema_overrides = None if schemas is None else schemas.get(table_name, None)
        if lazy:
            lf = pl.scan_csv(
                raw,
                schema_overrides=schema_overrides,
                skip_lines=skip_rows,
                has_header=True,
                n_rows=n_rows,
                try_parse_dates=True,
                ignore_errors=True,
                truncate_ragged_lines=True,
                # low_memory=True,
            )
            if cols is None and drop_metadata_columns:
                lf = lf.select(~cs.by_index(range(4)))  # drop metadata columns
            else:
                lf = lf.select(cols)
            if header_to_lowercase:
                lf = lf.rename(str.lower)
                table_name = table_name.lower()
            if conditions is not None:
                lf = apply_filters(lf, conditions.get(table_name, None))
            df = lf.collect(engine='streaming')
        else:
            df = pl.read_csv(
                raw,
                columns=cols,
                schema_overrides=schema_overrides,
                skip_lines=skip_rows,
                has_header=True,
                n_rows=n_rows,
                try_parse_dates=True,
                ignore_errors=True,
                truncate_ragged_lines=True,
                batch_size=8192 // 4,
                # low_memory=True,
            )
            if cols is None and drop_metadata_columns:
                df = df.select(~cs.by_index(range(4)))  # drop metadata columns
            if header_to_lowercase:
                df = df.rename(str.lower)
                table_name = table_name.lower()
            if conditions is not None:
                df = apply_filters(df, conditions.get(table_name, None))
        # shift timestamp to start of interval
        if ts_to_start:
            df = df_ts_to_start(df=df, table=table_name)
        dfs[table_name] = df

    return dfs


def parse_zip(
    source: str | Path | IO[str] | IO[bytes] | bytes,
    tables: list = None,
    columns: list[str] | dict[str, list[str]] = None,
    schemas: dict[str, dict] = None,
    conditions: dict[str, pl.Expr | list[tuple]] = None,
    drop_metadata_columns: bool = True,
    header_to_lowercase: bool = True,
    ts_to_start: bool = False,
    lazy: bool = False,
) -> dict[str, pl.DataFrame]:
    """
    Parse the zip file from a source (URL, local path, file-like object, or bytes)

    Parameters
    ----------
    source : str | Path | IO[str] | IO[bytes] | bytes
        - str/Path that looks like a URL (http:// or https://)
        - str/Path pointing to an existing file
        - file-like object (has `.read()`)
        - bytes
    tables : list[str], optional
        List of table names to read. If None, read all tables.
    columns : list[str] | dict[str, list[str]], optional
        List of columns to read, or dict of table_name -> list of columns.
        If None, read all columns.
    schemas : dict[str, dict], optional
        Dict of table_name -> schema dict (column_name -> polars dtype).
        If None, infer schema from the CSV.
    conditions : dict[str, pl.Expr | list[tuple]], optional
        Dict of table_name -> filter conditions. Each condition can be a polars
        expression or a list of tuples (column, operator, value).
    drop_metadata_columns : bool
        If True, drop the first 4 metadata columns from each table.
    header_to_lowercase : bool
        If True, convert all column names to lowercase.
    ts_to_start : bool
        If True, convert timestamp columns to the start of their interval.
    lazy : bool
        If True, use lazy mode.
    """
    # Parse the zip file from buffer or source
    data = {}
    with ZipFile(source) as zf:
        for file in zf.filelist:
            filename = file.filename
            filename_lower = filename.lower()
            if filename_lower.endswith('.csv'):
                dfs = read_zip_csv(
                    zf,
                    filename=filename,
                    tables=tables,
                    columns=columns,
                    schemas=schemas,
                    conditions=conditions,
                    drop_metadata_columns=drop_metadata_columns,
                    header_to_lowercase=header_to_lowercase,
                    ts_to_start=ts_to_start,
                    lazy=lazy,
                )
                data |= dfs
            elif filename_lower.endswith('.zip'):
                dat = read_zip(
                    zf.read(filename),
                    tables=tables,
                    columns=columns,
                    schemas=schemas,
                    conditions=conditions,
                    zip_path=None,
                    validate_params=False,
                    drop_metadata_columns=drop_metadata_columns,
                    header_to_lowercase=header_to_lowercase,
                    ts_to_start=ts_to_start,
                    lazy=lazy,
                )
                data = merge_dicts(data, dat)
    data = merge_dict_dfs(data)
    return data


def read_zip(
    source: str | Path | IO[str] | IO[bytes] | bytes,
    *,
    requests_session: requests.Session = None,
    spooling: bool = True,
    tables: str | list[str] = None,
    columns: list[str] | dict[str, list[str]] = None,
    schemas: dict[str, dict] = None,
    conditions: dict[str, pl.Expr | list[tuple]] = None,
    zip_path: str | Path | None = None,
    validate_params: bool = True,
    drop_metadata_columns: bool = True,
    header_to_lowercase: bool = True,
    ts_to_start: bool = False,
    lazy: bool = False,
) -> dict[str, pl.DataFrame]:
    """
    Read a NEM zip file from a URL, local filepath, file-like object, or raw bytes.

    Parameters
    ----------
    source : str | Path | IO[str] | IO[bytes] | bytes
        - str/Path that looks like a URL (http:// or https://)
        - str/Path pointing to an existing file
        - file-like object (has `.read()`)
        - bytes
    requests_session : requests.Session, optional
        If provided, use this session for HTTP requests (e.g. for authentication).
    spooling : bool
        If True, use a spooled temporary file for streaming from a URL.
        If False, read the entire content into memory.
    tables : str | list[str], optional
        List of table names to read. If None, read all tables.
    columns : list[str] | dict[str, list[str]], optional
        List of columns to read, or dict of table_name -> list of columns.
        If None, read all columns.
    schemas : dict[str, dict], optional
        Dict of table_name -> schema dict (column_name -> polars dtype).
        If None, infer schema from the CSV.
    conditions : dict[str, pl.Expr | list[tuple]], optional
        Dict of table_name -> filter conditions. Each condition can be a polars
        expression or a list of tuples (column, operator, value).
    zip_path : str | Path, optional
        Where to save the zip file. If None, the zip file will not be saved.
    validate_params : bool
        If True, validate and standardize the `tables`, `columns`, `schemas`, and
        `conditions` parameters.
    drop_metadata_columns : bool
        If True, drop the first 4 metadata columns from each table.
    header_to_lowercase : bool
        If True, convert all column names to lowercase.
    ts_to_start : bool
        If True, convert timestamp columns to the start of their interval.
    lazy : bool
        If True, use lazy mode.
    """
    # Standardize parameters
    if validate_params:
        tables, columns, schemas, conditions = standardize_params(
            tables=tables,
            columns=columns,
            schemas=schemas,
            conditions=conditions,
            conditions_lowercase=header_to_lowercase,
        )

    if spooling:
        with open_source(source, session=requests_session) as src:
            # Save to disk if requested, only for http files
            save_zip_from_source(zip_path, source, src)

            # Process from the source
            data = parse_zip(
                source=src,
                tables=tables,
                columns=columns,
                schemas=schemas,
                conditions=conditions,
                drop_metadata_columns=drop_metadata_columns,
                header_to_lowercase=header_to_lowercase,
                ts_to_start=ts_to_start,
                lazy=lazy,
            )
    else:
        buffer, filename = source_buffer(source, session=requests_session)

        # Save to disk if requested, only for http files
        save_zip_from_buffer(zip_path, filename, buffer)

        # Process from the buffer
        buffer.seek(0)
        data = parse_zip(
            source=buffer,
            tables=tables,
            columns=columns,
            schemas=schemas,
            conditions=conditions,
            drop_metadata_columns=drop_metadata_columns,
            header_to_lowercase=header_to_lowercase,
            ts_to_start=ts_to_start,
            lazy=lazy,
        )
    return data
