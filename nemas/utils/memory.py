import os
import sys
import psutil

_proc = psutil.Process(os.getpid())
_last = None
_peak = None


def mem(tag=''):
    global _last, _peak
    f = sys._getframe(1)  # the caller
    co = f.f_code
    module_name = f.f_globals.get('__name__', '')
    function_name = getattr(co, 'co_qualname', co.co_name)
    where = f'{module_name}.{function_name}' if module_name else function_name
    info = f'{where}:{f.f_lineno} {tag}'

    rss = _proc.memory_info().rss / 1024**2  # MB
    delta = 0.0 if _last is None else rss - _last
    peak = rss if _peak is None else max(_peak, rss)
    _last = rss
    _peak = peak

    print(
        f'[MEM] {rss:8.1f} MB ({delta:+7.1f}, Peak {peak:8.1f} MB) | {info}',
        file=sys.stderr,
        flush=True,
    )
    return rss
