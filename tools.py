import re

import pandas as pd


def sanitize_column_names(cols: pd.Series | pd.Index) -> pd.Series:
    """Apply a set of rules to transform a pd.Series or pd.Index to a proper snake-case

    Args:
        cols (pd.Series | pd.Index): pandas object with string dtype to transform.

    Returns:
        pd.Series: properly formatted to snake-case.
    """
    if isinstance(cols, pd.Index):
        cols = cols.to_series()

    try:
        cols = cols.astype(pd.StringDtype()).str.lower()
    except AttributeError:
        print(f"[cols] must either be a pd.Series or pd.Index, received {type(cols)!s}")
        raise

    def exec_transform(x: str):
        # replace whitespaces, slashes, parentheses, minus signs with underscores
        x = re.sub(r"[\s\-/\(\)]+", "_", x)

        # remove any special characters
        x = re.sub(r"[^\w]+", "", x)

        # ensure no repeated underscores
        x = re.sub(r"_{2,}", "", x)

        # ensure no trailing and leading underscores
        x = x.strip("_")
        return x

    return cols.apply(func=exec_transform)
