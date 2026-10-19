import polars as pl
from typing import Any


def merge_value_list(
    val1: Any | list,
    val2: Any | list,
) -> list:
    """
    Merge two value/list pairs into one list.
    """
    if isinstance(val1, list) and isinstance(val2, list):
        return val1 + val2
    elif isinstance(val1, list):
        return val1 + [val2]
    elif isinstance(val2, list):
        return [val1] + val2
    else:
        return [val1, val2]


def merge_dicts(
    dict1: dict[str, pl.DataFrame],
    dict2: dict[str, pl.DataFrame],
) -> dict[str, pl.DataFrame]:
    """
    Merge two dicts into one dict.

    Covert to list if there are multiple values for the same key.
    """
    if not dict1:
        return dict2
    elif not dict2:
        return dict1

    merged = {}
    all_keys = set(dict1.keys()) | set(dict2.keys())
    for key in all_keys:
        if key in dict1 and key in dict2:
            merged[key] = merge_value_list(dict1[key], dict2[key])
        elif key in dict1:
            merged[key] = dict1[key]
        else:
            merged[key] = dict2[key]
    return merged


def merge_dict_dfs(
    dict_dfs: dict[str, pl.DataFrame | list[pl.DataFrame]],
) -> dict[str, pl.DataFrame]:
    """
    Merge dict value with list of DataFrames into one Dataframe.
    """
    merged = {
        key: val
        if isinstance(val, pl.DataFrame)
        else pl.concat(val, how='vertical_relaxed')
        for key, val in dict_dfs.items()
    }
    return merged
