import logging
import attrs
import numpy as np
import pandas as pd

from typing import Any
from tesci.scripts.context import Config, DataSource, Reader
from tesci.types import Aggregate

logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger(__name__)


def aggregate(
    function: str, columns: list[str] | None, group: list[str] | None, alias: str | None
) -> None:
    data = DataSource.get()
    config = Config()

    if group is not None:
        validate_columns(data, group)

    if "aggregate" not in config.content:
        config.content["aggregate"] = []

    aggregate_dict = attrs.asdict(Aggregate(function, columns, alias))

    if group is not None:
        aggregate_dict["grouped"] = group

    config.content["aggregate"].append(aggregate_dict)
    config.write()


def join(sources: list[str], columns: list[str] | None, how: str) -> None:
    """Store a join of tables on equal values in the config, once it is known to work."""
    config = Config()
    if (config.content.get("data") or {}).get("src"):
        raise ValueError(
            f"The configuration already reads one table, {config.content['data']['src']}. "
            "Remove src under data to join tables instead."
        )
    settings = {"src": sources, "how": how}
    if columns:
        settings["columns"] = columns
    previous = config.content.get("join") or {}
    kept = {key: value for key, value in previous.items() if key not in ("src", "how", "columns", "fuzzy")}
    config.content["join"] = {**kept, **settings}
    _join_tables([Reader(source).df for source in sources], columns, how, names=sources)
    config.write()


def preview() -> Any:
    """Preview the changes that will be applied to the dataset"""
    data = DataSource.get()
    config = Config()

    if (
        "aggregate" not in config.content
        and "include" not in config.content
        and "join" not in config.content
    ):
        logging.info("No transformations to apply to the dataset.")
        return

    if "include" in config.content:
        columns = config.content["include"]
        validate_columns(data, columns)
        logging.info("Included columns: %s", columns)

    print("Preview of the dataset:")
    df = preview_dataset(data, config)
    print(df.head(10))


def include(columns: list[str]) -> None:
    """Columns to include in the final dataset"""
    data = DataSource.get()
    validate_columns(data, columns)
    add_columns(columns)

    logging.info("Included columns: %s", columns)


def validate_columns(data: DataSource, columns: list[str]) -> None:
    """Validates that the columns exist in the dataset."""
    df_columns = _load(data).columns.tolist()

    for column in columns:
        if column not in df_columns:
            logging.error("Column '%s' does not exist in the dataset.", column)
            raise ValueError(f"Column '{column}' does not exist in the dataset.")


def add_columns(columns: list[str]) -> None:
    """Updates the config file with the columns to include."""
    config = Config()
    config.content["include"] = columns
    config.write()


def preview_dataset(data: DataSource, config: Config) -> None:
    """Applies the transformations of the dataframe."""

    columns = config.content.get("include")

    aggregations = config.content.get("aggregate")

    sort = config.content.get("sort")

    df = _load(data)

    if columns is not None:
        df = _apply_include(df, columns)
    elif aggregations is not None:
        # Include columns are missing, so we need to include the columns that are aggregated
        columns = [_as_list(aggregation["columns"]) for aggregation in aggregations]
        # Flatten to turn into a plain list
        columns = [item for sublist in columns for item in sublist]

    df = _apply_aggregations(df, aggregations, columns)
    df = _apply_sort(df, sort)

    return df


def _as_list(value: str | list[str]) -> list[str]:
    return [value] if isinstance(value, str) else list(value)


def _count_distinct(df: pd.DataFrame, columns: list[str], group: list[str] | None) -> pd.Series | int:
    """How many different values, or combinations of values, there are. Blanks are not counted."""
    names = list(dict.fromkeys([*(group or []), *columns]))
    rows = df[names].dropna(subset=columns).drop_duplicates()
    if group is None:
        return len(rows)
    every_group = df.groupby(group).size().index
    return rows.groupby(group).size().reindex(every_group, fill_value=0)


def _apply_aggregations(
    df: pd.DataFrame, aggregations: list[dict[str, str]], columns: list[str]
) -> pd.DataFrame:
    """Applies the aggregations to the dataframe."""
    if aggregations is None:
        return df

    data = {}
    for aggregation in aggregations:
        names = _as_list(aggregation["columns"])
        selected = names[0] if len(names) == 1 else names
        group = _as_list(aggregation["grouped"]) if aggregation.get("grouped") is not None else None
        if group is not None:
            df_aggregate = df.groupby(group)[selected]
        else:
            # without groupby, expected aggregate function is applied to a single column
            df_aggregate = df[selected]

        match aggregation["function"]:
            case "count":
                unmerged = len(df_aggregate) if group is None else df_aggregate.size()
            case "distinct":
                unmerged = _count_distinct(df, names, group)
            case "sum":
                unmerged = df_aggregate.sum()
            case "avg":
                unmerged = df_aggregate.mean()
            case "max":
                unmerged = df_aggregate.max()
            case "min":
                unmerged = df_aggregate.min()
            case _:
                raise ValueError(f"Function {aggregation['function']} not supported.")

        if group is not None:
            if isinstance(unmerged, pd.Series):
                unmerged = unmerged.reset_index(name=aggregation["alias"])
                df = df.merge(unmerged, on=group)
            else:
                unmerged = unmerged.reset_index()
                df = df.merge(unmerged, on=group)
        elif columns is not None:
            df[aggregation["alias"]] = unmerged
        else:
            # no columns included, create new dataframe with aggregated data
            data[aggregation["alias"]] = [unmerged]

    if columns is None and data != {}:
        df = pd.DataFrame(data)

    aggregated_aliases_columns = [aggregation["alias"] for aggregation in aggregations]
    grouped_columns = [_as_list(aggregation["grouped"]) for aggregation in aggregations if aggregation.get("grouped") is not None]
    # Flatten to turn into a plain list
    grouped_columns = [item for sublist in grouped_columns for item in sublist]

    columns = list(set(grouped_columns)) + list(set(aggregated_aliases_columns))
    df = df[columns]

    df = df.drop_duplicates()

    return df


def _load(data: DataSource) -> pd.DataFrame:
    """The table the config names, or the tables it names joined into one."""
    if data.join_sources is None:
        return data.source.load()
    if data.join_sources.fuzzy:
        raise ValueError(
            "join.fuzzy is not supported. To combine tables whose values are only similar, "
            "use tesci similarity merge."
        )
    sources = data.join_sources.sources
    names = data.config.content["join"]["src"]
    return _join_tables([s.df for s in sources], sources[0].columns, data.join_sources.how, names)


JOIN_KINDS = ("left", "inner", "right", "outer")


def _join_tables(
    tables: list[pd.DataFrame], columns: str | list[str] | None, how: str, names: list[str]
) -> pd.DataFrame:
    """Join tables one after another, on ``columns`` or else on every column they all have.

    A blank never equals another blank. A column that an earlier table already has gets the
    number of its table: ``salary_2`` comes from the second one.
    """
    if len(tables) < 2:
        raise ValueError("A join needs at least two tables.")
    if how not in JOIN_KINDS:
        raise ValueError(f'Unknown join "{how}". Use one of {", ".join(JOIN_KINDS)}.')
    if columns:
        columns = _as_list(columns)
    else:
        columns = [c for c in tables[0].columns if all(c in table.columns for table in tables)]
        if not columns:
            raise ValueError("The tables have no column in common to join on.")
    for name, table in zip(names, tables):
        missing = [c for c in columns if c not in table.columns]
        if missing:
            raise ValueError(f"{name} has no column to join on named {', '.join(missing)}.")

    joined = tables[0]
    for number, table in enumerate(tables[1:], start=2):
        taken = set(joined.columns)
        table = table.rename(columns={c: f"{c}_{number}" for c in table.columns if c in taken and c not in columns})
        # pandas joins blanks to each other, so every blank key gets a number of its own.
        sides = []
        for side, sign in ((joined, 1), (table, -1)):
            blank = side[columns].isna().any(axis=1)
            sides.append(side.assign(_tesci_blank=blank * np.arange(1, len(side) + 1) * sign))
        joined = sides[0].merge(sides[1], on=[*columns, "_tesci_blank"], how=how).drop(columns="_tesci_blank")
    return joined


def _apply_include(df: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    """Applies the include to the dataframe."""
    return df[columns]


def _apply_sort(df: pd.DataFrame, sort: dict[str, Any]) -> pd.DataFrame:
    if sort is None:
        return df

    sort_columns = []
    is_ascending = []

    for strategy, columns in sort.items():
        match strategy:
            case "ascending":
                sort_columns.extend(columns)
                is_ascending.extend([True] * len(columns))
            case "descending":
                sort_columns.extend(columns)
                is_ascending.extend([False] * len(columns))

    return df.sort_values(by=sort_columns, ascending=is_ascending)


def apply() -> None:
    data = DataSource.get()
    config = Config()

    df = preview_dataset(data, config)

    DataSource.save_to_file(df, config)
