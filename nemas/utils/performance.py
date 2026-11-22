import os
import sys
import time

_tim0 = None


def tim(tag=''):
    global _tim0

    tim = time.time()
    delta = 0.0 if _tim0 is None else tim - _tim0
    _tim0 = tim

    if tag:
        print(
            f'[TIME] {delta:5.3f} seconds | {tag}',
            file=sys.stderr,
            flush=True,
        )
    return tim
