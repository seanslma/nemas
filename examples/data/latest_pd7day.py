import polars as pl
from nemas.data import get_url, read_zip
from nemas.utils import get_nem_today


def get_latest_pd7day_rrp():
    url = 'https://nemweb.com.au/Reports/CURRENT/PD7Day'
    latest = get_url(url, latest_n=1, url_only=True)
    zip_file_url = latest.item(0, 'url')
    print(zip_file_url)
    data = read_zip(
        zip_file_url,
        spooling=False,
        tables=['pd7day_pricesolution'],
        columns=['interval_datetime', 'regionid', 'RRP'],
        schemas={
            'pd7day_pricesolution': {
                'interval_datetime': pl.Datetime,
                'REGIONID': pl.Utf8,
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

    return df


if __name__ == '__main__':
    from nemas.utils import tim

    tim()
    df = get_latest_pd7day_rrp()
    tim('get latest pd7day rrp')

    print(df)
