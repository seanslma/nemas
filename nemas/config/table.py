# Reference tables (DUDETAIL, STATIONS, PARTICIPANT, etc.)
# change occasionally (new units register, ratings update)
# — even with no partition column, consider keeping an effective_date or
# ingestion-date column so you can track changes over time rather than just overwriting,
# since these aren't truly static.

from __future__ import annotations

import copy
import json
import logging
import os
from dataclasses import dataclass, fields
from functools import lru_cache
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)


NEMWEB_TABLE_CONFIG = 'NEMWEB_TABLE_CONFIG'
GRANULARITIES = {'day', 'month', 'year'}


__all__ = [
    'get_table_config',
    'get_tables',
    'table_exists',
]


# https://nemweb.com.au/Reports/CURRENT/MMSDataModelReport/Electricity/ElectricityDataModelReport_files/ElectricityDataModelReport_toc.htm
TABLE_CONFIGS = {
    # --- dispatch (5-min) ---
    'dispatch_price': {
        'file_mask': 'DISPATCHPRICE',
        'primary_key': [
            'dispatchinterval',
            'intervention',
            'regionid',
            'runno',
            'settlementdate',
        ],
        'version_column': 'lastchanged',
        'partition_column': 'settlementdate',
        'partition_granularity': 'year',
        'orderby_columns': ['settlementdate', 'regionid'],
    },
    'dispatch_regionsum': {
        'file_mask': 'DISPATCHREGIONSUM',
        'primary_key': [
            'dispatchinterval',
            'intervention',
            'regionid',
            'runno',
            'settlementdate',
        ],
        'version_column': 'lastchanged',
        'partition_column': 'settlementdate',
        'partition_granularity': 'year',
        'orderby_columns': ['settlementdate', 'regionid'],
    },
    'dispatch_unit_solution': {
        'file_mask': 'DISPATCHLOAD',
        'primary_key': [
            'duid',
            'intervention',
            'runno',
            'settlementdate',
        ],
        'version_column': 'lastchanged',
        'partition_column': 'settlementdate',
        'partition_granularity': 'month',
        'orderby_columns': ['duid', 'settlementdate'],
    },
    'dispatch_unit_scada': {
        'file_mask': 'DISPATCH_UNIT_SCADA',
        'primary_key': [
            'duid',
            'settlementdate',
        ],
        'version_column': 'lastchanged',
        'partition_column': 'settlementdate',
        'partition_granularity': 'month',
        'orderby_columns': ['duid', 'settlementdate'],
    },
    # 'dispatch_interconnection': {
    #     'file_mask': 'public_archive#dispatchinterconnectorres#file01#*.zip',
    #     'partition_column': 'settlementdate',
    #     'partition_granularity': 'month',
    # },
    # 'dispatch_interconnectorres': {
    #     'file_mask': 'public_archive#dispatchinterconnectorres#file01#*.zip',
    #     'partition_column': 'settlementdate',
    #     'partition_granularity': 'month',
    # },
    # 'dispatch_constraint': {
    #     'file_mask': 'public_archive#dispatchconstraint#file01#*.zip',
    #     'partition_column': 'settlementdate',
    #     'partition_granularity': 'month',
    # },
    # 'dispatch_local_price': {
    #     'file_mask': 'public_archive#dispatch_local_price#file01#*.zip',
    #     'partition_column': 'settlementdate',
    #     'partition_granularity': 'month',
    # },
    # 'dispatch_casesolution': {
    #     'file_mask': 'public_archive#dispatchcasesolution#file01#*.zip',
    #     'partition_column': 'settlementdate',
    #     'partition_granularity': 'month',
    # },
    # 'dispatch_mnspbidtrk': {
    #     'file_mask': 'public_archive#dispatch_mnspbidtrk#file01#*.zip',
    #     'partition_column': 'settlementdate',
    #     'partition_granularity': 'month',
    # },
    # 'dispatch_fcas_req': {
    #     'file_mask': 'public_archive#dispatch_fcas_req#file01#*.zip',
    #     'partition_column': 'settlementdate',
    #     'partition_granularity': 'month',
    # },
    # # --- trading (30-min settlement) ---
    # 'tradingprice': {
    #     'file_mask': 'public_archive#tradingprice#file01#*.zip',
    #     'partition_column': 'settlementdate',
    #     'partition_granularity': 'month',
    # },
    # 'tradingload': {
    #     'file_mask': 'public_archive#tradingload#file01#*.zip',
    #     'partition_column': 'settlementdate',
    #     'partition_granularity': 'month',
    # },
    # 'tradingregionsum': {
    #     'file_mask': 'public_archive#tradingregionsum#file01#*.zip',
    #     'partition_column': 'settlementdate',
    #     'partition_granularity': 'month',
    # },
    # 'tradinginterconnect': {
    #     'file_mask': 'public_archive#tradinginterconnect#file01#*.zip',
    #     'partition_column': 'settlementdate',
    #     'partition_granularity': 'month',
    # },
    # # --- p5min (5-min forecast) ---
    # 'p5min_regionsolution': {
    #     'file_mask': 'public_archive#p5min_regionsolution#file01#*.zip',
    #     'partition_column': 'run_datetime',
    #     'partition_granularity': 'day',
    # },
    # 'p5min_unitsolution': {
    #     'file_mask': 'public_archive#p5min_unitsolution#file01#*.zip',
    #     'partition_column': 'run_datetime',
    #     'partition_granularity': 'day',
    # },
    # 'p5min_interconnectorsoln': {
    #     'file_mask': 'public_archive#p5min_interconnectorsoln#file01#*.zip',
    #     'partition_column': 'run_datetime',
    #     'partition_granularity': 'day',
    # },
    # 'p5min_constraintsolution': {
    #     'file_mask': 'public_archive#p5min_constraintsolution#file01#*.zip',
    #     'partition_column': 'run_datetime',
    #     'partition_granularity': 'day',
    # },
    # 'p5min_casesolution': {
    #     'file_mask': 'public_archive#p5min_casesolution#file01#*.zip',
    #     'partition_column': 'run_datetime',
    #     'partition_granularity': 'month',
    # },
    # # --- predispatch (30-min forecast, ~1-2 days ahead) ---
    # 'predispatchprice': {
    #     'file_mask': 'public_archive#predispatchprice#file01#*.zip',
    #     'partition_column': 'predispatch_run_datetime',
    #     'partition_granularity': 'month',
    # },
    # 'predispatchload': {
    #     'file_mask': 'public_archive#predispatchload#file01#*.zip',
    #     'partition_column': 'predispatch_run_datetime',
    #     'partition_granularity': 'month',
    # },
    # 'predispatchregionsum': {
    #     'file_mask': 'public_archive#predispatchregionsum#file01#*.zip',
    #     'partition_column': 'predispatch_run_datetime',
    #     'partition_granularity': 'month',
    # },
    # 'predispatchinterconnectorres': {
    #     'file_mask': 'public_archive#predispatchinterconnectorres#file01#*.zip',
    #     'partition_column': 'predispatch_run_datetime',
    #     'partition_granularity': 'month',
    # },
    # 'predispatchcasesolution': {
    #     'file_mask': 'public_archive#predispatchcasesolution#file01#*.zip',
    #     'partition_column': 'predispatch_run_datetime',
    #     'partition_granularity': 'month',
    # },
    # # --- pasa (st pasa / mt pasa) ---
    # 'stpasa_regionsolution': {
    #     'file_mask': 'public_archive#stpasa_regionsolution#file01#*.zip',
    #     'partition_column': 'run_datetime',
    #     'partition_granularity': 'month',
    # },
    # 'stpasa_interconnectorsoln': {
    #     'file_mask': 'public_archive#stpasa_interconnectorsoln#file01#*.zip',
    #     'partition_column': 'run_datetime',
    #     'partition_granularity': 'month',
    # },
    # 'mtpasa_regionsolution': {
    #     'file_mask': 'public_archive#mtpasa_regionsolution#file01#*.zip',
    #     'partition_column': 'run_datetime',
    #     'partition_granularity': 'month',
    # },
    # 'mtpasa_duidavailability': {
    #     'file_mask': 'public_archive#mtpasa_duidavailability#file01#*.zip',
    #     'partition_column': 'run_datetime',
    #     'partition_granularity': 'month',
    # },
    # # --- bidding ---
    # 'bidperoffer': {
    #     'file_mask': 'public_archive#bidperoffer#file01#*.zip',
    #     'partition_column': 'settlementdate',
    #     'partition_granularity': 'day',
    # },
    # 'biddayoffer': {
    #     'file_mask': 'public_archive#biddayoffer#file01#*.zip',
    #     'partition_column': 'settlementdate',
    #     'partition_granularity': 'month',
    # },
    # 'bidperoffer_d': {
    #     'file_mask': 'public_archive#bidperoffer_d#file01#*.zip',
    #     'partition_column': 'settlementdate',
    #     'partition_granularity': 'day',
    # },
    # 'biddayoffer_d': {
    #     'file_mask': 'public_archive#biddayoffer_d#file01#*.zip',
    #     'partition_column': 'settlementdate',
    #     'partition_granularity': 'month',
    # },
    # # --- fcas / ancillary services ---
    # 'fcas_4s': {
    #     'file_mask': 'public_archive#fcas_4s#file01#*.zip',
    #     'partition_column': 'settlementdate',
    #     'partition_granularity': 'day',
    # },
    # # --- settlements ---
    # 'daily_region_summary': {
    #     'file_mask': 'public_archive#daily_region_summary#file01#*.zip',
    #     'partition_column': 'settlementdate',
    #     'partition_granularity': 'month',
    # },
    # 'billing_nmas_tml_recovery': {
    #     'file_mask': 'public_archive#billing_nmas_tml_recovery#file01#*.zip',
    #     'partition_column': 'settlementdate',
    #     'partition_granularity': 'month',
    # },
    # # --- reference / registration data (near-static, no time partition) ---
    # 'dudetail': {
    #     'file_mask': 'public_archive#dudetail#file01#*.zip',
    #     'partition_column': None,
    #     'partition_granularity': None,
    # },
    # 'dudetailsummary': {
    #     'file_mask': 'public_archive#dudetailsummary#file01#*.zip',
    #     'partition_column': None,
    #     'partition_granularity': None,
    # },
    # 'stations': {
    #     'file_mask': 'public_archive#stations#file01#*.zip',
    #     'partition_column': None,
    #     'partition_granularity': None,
    # },
    # 'genunits': {
    #     'file_mask': 'public_archive#genunits#file01#*.zip',
    #     'partition_column': None,
    #     'partition_granularity': None,
    # },
    # 'participant': {
    #     'file_mask': 'public_archive#participant#file01#*.zip',
    #     'partition_column': None,
    #     'partition_granularity': None,
    # },
    # 'participantclassification': {
    #     'file_mask': 'public_archive#participantclassification#file01#*.zip',
    #     'partition_column': None,
    #     'partition_granularity': None,
    # },
    # 'marketfee': {
    #     'file_mask': 'public_archive#marketfee#file01#*.zip',
    #     'partition_column': None,
    #     'partition_granularity': None,
    # },
    # 'interconnector': {
    #     'file_mask': 'public_archive#interconnector#file01#*.zip',
    #     'partition_column': None,
    #     'partition_granularity': None,
    # },
    # 'interconnectorconstraint': {
    #     'file_mask': 'public_archive#interconnectorconstraint#file01#*.zip',
    #     'partition_column': None,
    #     'partition_granularity': None,
    # },
    # 'lossfactormodel': {
    #     'file_mask': 'public_archive#lossfactormodel#file01#*.zip',
    #     'partition_column': None,
    #     'partition_granularity': None,
    # },
    # 'lossmodel': {
    #     'file_mask': 'public_archive#lossmodel#file01#*.zip',
    #     'partition_column': None,
    #     'partition_granularity': None,
    # },
}


@dataclass(frozen=True)
class TableConfig:
    name: str
    file_mask: str
    primary_key: tuple[str, ...]
    partition_column: str
    partition_granularity: str = 'month'
    version_column: str | None = None
    orderby_columns: tuple[str, ...] = ()

    def __post_init__(self):
        def bad(msg):
            raise ValueError(f'[{self.name}] {msg}')

        if not self.file_mask:
            bad('file_mask is required')
        if not self.primary_key:
            bad('primary_key must be non-empty')
        if self.partition_granularity not in GRANULARITIES:
            bad(
                f'partition_granularity must be one of {sorted(GRANULARITIES)}, '
                f'got {self.partition_granularity!r}'
            )
        if len(set(self.primary_key)) != len(self.primary_key):
            bad('primary_key has duplicate columns')

    @classmethod
    def from_dict(cls, name: str, raw: dict[str, Any]) -> TableConfig:
        allowed = {f.name for f in fields(cls)} - {'name'}
        unknown = set(raw) - allowed
        if unknown:
            raise ValueError(
                f'[{name}] unknown keys {sorted(unknown)}; allowed: {sorted(allowed)}'
            )
        missing = {'file_mask', 'primary_key', 'partition_column'} - set(raw)
        if missing:
            raise ValueError(f'[{name}] missing required keys {sorted(missing)}')

        lower = lambda xs: tuple(x.lower() for x in xs)
        return cls(
            name=name.lower(),
            file_mask=raw['file_mask'].upper(),
            primary_key=lower(raw['primary_key']),
            partition_column=raw['partition_column'].lower(),
            partition_granularity=raw.get('partition_granularity', 'month'),
            version_column=(raw.get('version_column') or None)
            and raw['version_column'].lower(),
            orderby_columns=lower(raw.get('orderby_columns', ())),
        )


def load_json(path: Path) -> dict[str, dict]:
    try:
        data = json.loads(path.read_text())
    except json.JSONDecodeError as e:
        raise ValueError(f'Invalid JSON in {path}: {e}') from e
    if not isinstance(data, dict):
        raise TypeError(f'{path} must contain a JSON object keyed by table name')
    return data


@lru_cache(maxsize=1)
def load_table_configs() -> dict[str, TableConfig]:
    # defaults (deepcopy so we never mutate the module-level dict)
    raw: dict[str, dict] = copy.deepcopy(TABLE_CONFIGS)
    raw = {k.lower(): v for k, v in raw.items()}

    # user overrides, table-level replace/add
    table_configs_path = os.environ.get(NEMWEB_TABLE_CONFIG)
    if table_configs_path:
        path = Path(table_configs_path).expanduser()
        if not path.is_file():
            raise FileNotFoundError(
                f'{NEMWEB_TABLE_CONFIG} `{table_configs_path}` does not exist'
            )
        for name, cfg in load_json(path).items():
            action = 'override' if name.lower() in raw else 'add'
            log.info('User config: %s table %s', action, name)
            raw[name.lower()] = cfg  # table-level replace

    # validate everything once, up front
    return {name: TableConfig.from_dict(name, cfg) for name, cfg in raw.items()}


def table_exists(table_name: str) -> bool:
    """
    Return True if a table name exists in TABLE_CONFIGS.
    """
    return table_name in load_table_configs()


def get_tables() -> list[str]:
    """
    Return the list of table names in TABLE_CONFIGS.
    """
    return list(load_table_configs().keys())


def get_table_config(name: str) -> TableConfig:
    """
    Return the config dict for a given table name.
    """
    cfgs = load_table_configs()
    try:
        return cfgs[name.lower()]
    except KeyError:
        raise KeyError(
            f'No config for table {name!r}. Add it to the JSON at: {NEMWEB_TABLE_CONFIG}. '
            f'Known tables: {sorted(cfgs)}'
        ) from None
