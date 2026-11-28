import logging
import requests
import polars as pl
from pathlib import Path

from ..config import TableConfig
from ..utils import merge_dicts
from .web import get_url
from .parse import read_zip


FILEPATH_TEMPLATE = {
    'mmsdm': (
        'https://nemweb.com.au/Data_Archive/Wholesale_Electricity/MMSDM/{year}/'
        'MMSDM_{year}_{month:02d}/MMSDM_Historical_Data_SQLLoader/DATA/'
    ),
    'archive': '',
    'current': '',
}

FILENAME_TEMPLATE = {
    'mmsdm': (
        r'(?i)^(PUBLIC_DVD_{file_mask}[0-9]?_{year}{month:02d}010000\.zip'
        r'|PUBLIC_ARCHIVE#{file_mask}#FILE[0-9]{{2}}#{year}{month:02d}010000\.zip)$'
    ),
    'archive': '',
    'current': '',
}

logger = logging.getLogger(__name__)


def get_filepath(
    source_type: str,
    year: int,
    month: int,
) -> str:
    """
    Get filepath for a given source type, year, and month.
    """
    return FILEPATH_TEMPLATE[source_type].format(year=year, month=month)


def get_filename_pattern(
    source_type: str,
    file_mask: str,
    year: int,
    month: int,
) -> str:
    """
    Get filename regex pattern.
    """
    return FILENAME_TEMPLATE[source_type].format(
        file_mask=file_mask, year=year, month=month
    )


def get_table_files(
    df_url: pl.DataFrame,
    source_type: str,
    file_mask: str,
    year: int,
    month: int,
) -> pl.DataFrame:
    """
    Extract table file urls from input webpage urls.
    """
    filename_pattern = get_filename_pattern(source_type, file_mask, year, month)
    df = df_url.filter(pl.col('filename').str.contains(filename_pattern))
    return df


def get_sources(
    table_config: TableConfig,
    year: int,
    month: int,
    data_dir: str = None,
    session: requests.Session = None,
) -> list[str]:
    """
    Get list of source files from local or website urls.
    """
    file_mask = table_config.file_mask
    source_type = 'mmsdm'  # TODO: hardcoded for now, but could be made configurable
    filepath = get_filepath(
        source_type=source_type,
        year=year,
        month=month,
    )
    df_url = get_url(filepath, session=session, url_only=False, cache=True)
    df_files = get_table_files(
        df_url=df_url,
        source_type=source_type,
        file_mask=file_mask,
        year=year,
        month=month,
    )
    sources = []
    for file, url in zip(df_files['filename'], df_files['url']):
        in_zip_dir = False
        if data_dir is not None:
            source = Path(data_dir, f'_{source_type}/{year}/{month:02}/{file}')
            # exists in zip dir
            if source.exists():
                in_zip_dir = True
        if in_zip_dir:
            # get from zip dir
            sources.append(source)
        else:
            # get from nemweb
            sources.append(url)
    return sources


def get_data_by_month(
    table_config: TableConfig,
    year: int,
    month: int,
    ts_to_start: bool = False,
    data_dir: str | Path = None,
    save_zip: bool = False,
    session: requests.Session = None,
) -> dict[str, pl.DataFrame]:
    """
    Get data for the specified table and year/month.
    """
    data = {}
    for source in get_sources(table_config, year, month, data_dir, session):
        logger.info(f'Processing: {source}')
        zip_path = None
        if save_zip and data_dir is not None:
            zip_path = Path(data_dir) / f'_mmsdm/{year}/{month:02}'  # FIXME: hardcoded
        dat = read_zip(
            source,
            requests_session=session,
            tables=table_config.name,
            zip_path=zip_path,
            ts_to_start=ts_to_start,
        )
        data = merge_dicts(data, dat)
    return data
