from pathlib import Path

from nemas.data import read_data
from nemas.utils import tim

tim()
df = read_data(
    table='dispatch_unit_solution',  #'dispatch_price',
    start_date='2026-01-01',
    end_date='2026-11-01',
    data_dir=Path.home() / 'dat/nem',
    columns=['duid', 'settlementdate', 'TOTALCLEARED', 'year', 'month'],
    filters="(duid = 'GSTONE1') and (runno = 1) and (intervention = 0)",
    # filters='(runno = 1) and (intervention = 0)',
)
tim('read dispatch_unit_solution data')
ok = 1
