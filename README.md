# nemas

National Electricity Market Analytics System (NEMAS).

An open-source Python API for analyzing NEM market data, pricing structures, curtailment events, and financial revenue profiles, using polars.

*Note: This package is currently in active pre-alpha development.*

## Installation

```bash
pip install nemas    # using pip
uv pip install nemas # using uv
```

## Features

- **Current reports**: read the latest files from NEMWEB (e.g. `PD7Day`), selecting only the tables, columns and rows you need.
- **Historical data**: download MMSDM data for any supported table and date range, optionally keeping the raw zip files.
- **Local cache**: convert downloaded data into a partitioned (year, month or day), ordered local store for fast repeat queries.
- **Fast reads**: query the cache with column selection and SQL-style filters.
- **Time-start timestamps**: convert AEMO's interval-ending timestamps to interval-starting, keeping the same column name.
- **Extensible**: add tables of your own through a JSON config file.

## Quick start

All examples below assume a local data directory:

```python
from pathlib import Path

data_dir = Path.home() / 'data/nem'
```

### 1. Read the latest NEMWEB report

Find the newest file in a NEMWEB `CURRENT` folder and read only the table, columns and rows you care about. Here, NSW1 prices above $60/MWh for today from the PD7Day report:

```python
import polars as pl
import mspu.polars
from nemas.data import get_url, read_zip
from nemas.utils import get_nem_today, tim

tim()

url = 'https://nemweb.com.au/Reports/CURRENT/PD7Day'
latest = get_url(url, latest_n=1, url_only=True)
zip_file_url = latest.item(0, 'url')

data = read_zip(
    zip_file_url,
    spooling=False,
    tables=['pd7day_pricesolution'],
    columns=['interval_datetime', 'regionid', 'rrp'],
    schemas={
        'pd7day_pricesolution': {
            'interval_datetime': pl.Datetime,
            'regionid': pl.Utf8,
            'rrp': pl.Float64,
        }
    },
    conditions={
        'pd7day_pricesolution': (
            (pl.col('regionid') == 'NSW1')
            & (pl.col('interval_datetime').dt.date() == get_nem_today())
            & (pl.col('rrp') > 60)
        )
    },
)
df = data['pd7day_pricesolution']

tim('get latest pd7day rrp')
df.ht()
```

Outputs:
```
[TIME] 2.096 seconds | get latest pd7day rrp
shape: (12, 3)
┌─────────────────────┬──────────┬───────────┐
│ interval_datetime   ┆ regionid ┆ rrp       │
│ ---                 ┆ ---      ┆ ---       │
│ datetime[μs]        ┆ str      ┆ f64       │
╞═════════════════════╪══════════╪═══════════╡
│ 2026-11-26 18:00:00 ┆ NSW1     ┆ 129.65    │
│ 2026-11-26 18:30:00 ┆ NSW1     ┆ 129.65    │
│ 2026-11-26 23:00:00 ┆ NSW1     ┆ 107.07199 │
│ 2026-11-26 23:30:00 ┆ NSW1     ┆ 118.00002 │
└─────────────────────┴──────────┴───────────┘
```

`read_zip` returns a dictionary of Polars DataFrames, keyed by table name.

**Table names** follow the pattern `<package>_<table>`, where the package is the AEMO report package. For example, `pd7day_pricesolution` is the `PRICESOLUTION` table in the `PD7DAY` package.

**Column names** are lowercase by default. Set `header_to_lowercase=False` to keep AEMO's original case.

#### `read_zip` parameters

| Parameter               | Description                                                                 |
|-------------------------|-----------------------------------------------------------------------------|
| `source`                | URL, file path, file-like object or bytes of the zip file                   |
| `requests_session`      | Optional `requests.Session` to use for downloads                            |
| `spooling`              | Spool the zip to disk instead of holding it all in memory (default `True`)  |
| `tables`                | Table(s) to extract from the zip                                            |
| `columns`               | Columns to keep: a list, or a dict of lists per table                       |
| `schemas`               | Column types per table                                                      |
| `conditions`            | Row filters per table, as Polars expressions or lists of tuples             |
| `zip_path`              | Optional path for the zip file                                              |
| `validate_params`       | Validate the arguments before reading (default `True`)                      |
| `drop_metadata_columns` | Drop AEMO metadata columns from the output (default `True`)                 |
| `header_to_lowercase`   | Lowercase column names (default `True`)                                     |
| `ts_to_start`           | Convert interval-ending timestamps to interval-starting (default `False`)   |
| `lazy`                  | Use polars `lazy` mode to read data (default `False`)           |

Note this method also supports nested zip files. This means you can also use it to read the zip files under `https://nemweb.com.au/Reports/ARCHIVE`

### 2. Get historical data

Download data for a table and date range. Set `save_zip=True` to keep the raw zip files in `data_dir`.

```python
from nemas.data import get_data

df = get_data(
    table='dispatch_unit_solution',
    start_date='2026-02-01',
    end_date='2026-03-01',
    data_dir=data_dir,
    save_zip=True,
)
df.ht(c=5)
```

Outputs:
```
shape: (4438944, 69)
┌─────────────────────┬───────┬────────┬───┬──────────────────┬─────────────┐
│ settlementdate      ┆ runno ┆ duid   ┆ … ┆ min_availability ┆ element_cap │
│ ---                 ┆ ---   ┆ ---    ┆   ┆ ---              ┆ ---         │
│ datetime[μs]        ┆ i64   ┆ str    ┆   ┆ i64              ┆ str         │
╞═════════════════════╪═══════╪════════╪═══╪══════════════════╪═════════════╡
│ 2026-02-01 00:00:00 ┆ 1     ┆ ADPBA1 ┆ … ┆ 6                ┆ null        │
│ 2026-02-01 00:00:00 ┆ 1     ┆ ADPPV1 ┆ … ┆ 0                ┆ null        │
│ 2026-02-28 23:55:00 ┆ 1     ┆ YWPS3  ┆ … ┆ 0                ┆ null        │
│ 2026-02-28 23:55:00 ┆ 1     ┆ YWPS4  ┆ … ┆ 0                ┆ null        │
└─────────────────────┴───────┴────────┴───┴──────────────────┴─────────────┘
```

| Parameter     | Description                                                      |
|---------------|------------------------------------------------------------------|
| `table`       | Table to download                                                |
| `start_date`  | Start of the date range (`YYYY-MM-DD`)                           |
| `end_date`    | End of the date range (`YYYY-MM-DD`). This value is exclusive    |
| `ts_to_start` | Convert interval-ending timestamps to interval-starting (default `True`) |
| `data_dir`    | Directory used to store the raw zip files                        |
| `save_zip`    | Keep the raw zip files (default `False`)                         |

### 3. Build a local cache

For larger date ranges, cache the data into a partitioned, ordered local store. Re-run it to extend the date range.

```python
from nemas.data import cache_data

cache_data(
    tables=['dispatch_unit_scada'],
    start_date='2026-01-01',
    end_date='2026-11-01',
    data_dir=data_dir,
    save_zip=True,
)
```

| Parameter    | Description                                           |
|--------------|-------------------------------------------------------|
| `tables`     | Table name or list of table names                     |
| `start_date` | Start of the date range                               |
| `end_date`   | End of the date range                                 |
| `data_dir`   | Directory for the cache (and raw zips if saved)       |
| `save_zip`   | Keep the raw zip files (default `True`)               |

Cached data is always converted to interval-starting timestamps. Partitioning (by year, month or day), ordering and de-duplication are controlled by each table's config (see [Adding your own tables](#adding-your-own-tables)).

### 4. Read from the cache

Read back only what you need. Select columns and filter with a SQL-style expression. Partition columns such as `year` and `month` can be selected like any other column.

```python
from nemas.data import read_data
from nemas.utils import tim

tim()

df = read_data(
    table='dispatch_unit_solution',
    start_date='2026-01-01',
    end_date='2026-11-01',
    data_dir=data_dir,
    columns=['duid', 'settlementdate', 'totalcleared', 'year', 'month'],
    filters="(duid = 'GSTONE1') and (runno = 1) and (intervention = 0)",
)

tim('read dispatch_unit_solution data')
df.ht()
```

Outputs:
```
[TIME] 0.153 seconds | read dispatch_unit_solution data
shape: (87552, 5)
┌─────────┬─────────────────────┬──────────────┬──────┬───────┐
│ duid    ┆ settlementdate      ┆ totalcleared ┆ year ┆ month │
│ ---     ┆ ---                 ┆ ---          ┆ ---  ┆ ---   │
│ str     ┆ datetime[μs]        ┆ f64          ┆ i64  ┆ i64   │
╞═════════╪═════════════════════╪══════════════╪══════╪═══════╡
│ GSTONE1 ┆ 2026-01-01 00:00:00 ┆ 125.0        ┆ 2026 ┆ 1     │
│ GSTONE1 ┆ 2026-01-01 00:05:00 ┆ 125.0        ┆ 2026 ┆ 1     │
│ GSTONE1 ┆ 2026-10-31 23:50:00 ┆ 250.0        ┆ 2026 ┆ 10    │
│ GSTONE1 ┆ 2026-10-31 23:55:00 ┆ 250.0        ┆ 2026 ┆ 10    │
└─────────┴─────────────────────┴──────────────┴──────┴───────┘
```

| Parameter    | Description                                                    |
|--------------|----------------------------------------------------------------|
| `table`      | Table to read                                                  |
| `start_date` | Start of the date range                                        |
| `end_date`   | End of the date range (optional)                               |
| `data_dir`   | Directory containing the cache                                 |
| `columns`    | Columns to return (optional, defaults to all)                  |
| `filters`    | SQL-style filter string (optional)                             |

Returns a Polars DataFrame, or `None` if no data is found.

## Time convention

AEMO publishes most interval timestamps (e.g. `settlementdate`) as the **end** of the interval. With `ts_to_start`, nemas shifts them to the **start** of the interval and keeps the same column name.

| Function      | `ts_to_start`                      |
|---------------|------------------------------------|
| `read_zip`    | Optional, default `False`          |
| `get_data`    | Optional, default `True`           |
| `cache_data`  | Always applied                     |
| `read_data`   | Reads cached data (already shifted)|

## Supported tables

`get_data`, `cache_data` and `read_data` currently support:

| Table                    | Description                      |
|--------------------------|----------------------------------|
| `dispatch_price`         | Dispatch prices by region        |
| `dispatch_regionsum`     | Dispatch regional summary        |
| `dispatch_unit_solution` | Unit dispatch solution           |
| `dispatch_unit_scada`    | Unit SCADA readings              |

### Adding your own tables

Create a JSON config file with one record per table, and point the `NEMWEB_TABLE_CONFIG` environment variable at it. It is merged with the built-in config, so your tables are available to `get_data`, `cache_data` and `read_data` alongside the defaults.

```bash
export NEMWEB_TABLE_CONFIG=/path/to/my_tables.json
```

Example config:

```json
{
  "dispatch_price": {
    "file_mask": "DISPATCHPRICE",
    "primary_key": [
      "dispatchinterval",
      "intervention",
      "regionid",
      "runno",
      "settlementdate"
    ],
    "version_column": "lastchanged",
    "partition_column": "settlementdate",
    "partition_granularity": "year",
    "orderby_columns": ["settlementdate", "regionid"]
  }
}
```

| Field                   | Description                                           |
|-------------------------|-------------------------------------------------------|
| `file_mask`             | Pattern used to match the table's files on NEMWEB     |
| `primary_key`           | Columns that uniquely identify a record               |
| `version_column`        | Column used to pick the latest version of a record    |
| `partition_column`      | Date/time column the cache is partitioned on          |
| `partition_granularity` | Partition size: `year`, `month` or `day`              |
| `orderby_columns`       | Columns the cached data is sorted by                  |

Table keys follow the `<package>_<table>` naming convention.
