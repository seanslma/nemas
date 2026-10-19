from pathlib import Path

from nemas.data import cache_data


cache_data(
    tables='dispatch_price',
    start_date='2026-01-01',
    end_date='2026-03-01',
    data_dir=Path.home() / 'dat/nem',
    save_zip=True,
)
ok = 1
