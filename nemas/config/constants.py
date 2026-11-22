import os
from datetime import timedelta

URL_BASE = 'https://www.nemweb.com.au/'

M5, M30 = timedelta(minutes=5), timedelta(minutes=30)
# SETTLETIME_5MIN = datetime(2021, 10, 1)  # 5-minute settlement start

SPOOLEDTEMPORARYFILE_MAX_MB = int(
    os.environ.get('SPOOLEDTEMPORARYFILE_MAX_MB') or 512
)  # default 512 MB threshold
