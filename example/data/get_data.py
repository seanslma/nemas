from pathlib import Path

from nemas.data import get_data


df = get_data(
    table='dispatch_unit_solution',
    start_date='2026-02-01',
    end_date='2026-03-01',
    data_dir=Path.home() / 'dat/nem',
    save_zip=True,
)
ok = 1
