from datetime import timedelta

URL_BASE = 'https://www.nemweb.com.au/'

M5, M30 = timedelta(minutes=5), timedelta(minutes=30)
# SETTLETIME_5MIN = datetime(2021, 10, 1)  # 5-minute settlement start


SPOOLEDTEMPORARYFILE_MAX_MEM_MiB = 32 * 1024 * 1024  # 32 MB threshold
