from pathlib import Path

from nemas.data import cache_data
from nemas.utils import tim

tim()
cache_data(
    # tables=['dispatch_price'],
    # tables=['dispatch_regionsum'],
    # tables=['dispatch_load'],
    tables=['dispatch_unit_solution'],
    # tables=['dispatch_unit_scada'],
    start_date='2026-01-01',
    end_date='2026-11-01',
    data_dir=Path.home() / 'dat/nem',
    save_zip=True,
)
tim('cache dispatch_unit_scada data')
ok = 1
