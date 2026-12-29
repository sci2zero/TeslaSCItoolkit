from enum import Enum
from itertools import combinations
import logging
import math
import re
import numpy as np
import pandas as pd
from pathlib import Path
from rapidfuzz import fuzz, process, utils

from tesci.linkage import (
    MAX_FULLY_COMPARED,
    LearnedModel,
    assign_one_to_one,
    assign_self_dedup_clusters,
    binary_entropy,
    cluster_labels,
    extract_pair_features_and_levels,
    fit_fellegi_sunter_em,
    fit_logistic_regression,
    generate_candidate_pairs,
    is_identifier_column,
    missing_columns,
    normalise_identifier,
    predict_fellegi_sunter,
    select_active_band_indices,
    validate_decision_config,
)
from tesci.markup import strip_markup_text
from tesci.reconcile import reconcile_and_audit, validate_reconcile_config
from tesci.scripts.context import Config, DataSource, JoinSource, Reader

logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger(__name__)


class MergeState(Enum):
    EXACT = 0
    SUGGESTED = 1
    POTENTIAL = 2
    NO_MATCH = 3


SUGGEST_SAMPLE = 20
SUGGEST_SCORE = 90


def _text_values(column: pd.Series) -> list[str]:
    """The distinct texts of a column, prepared for comparison, in order of appearance."""
    texts = (utils.default_process(v) for v in column if isinstance(v, str))
    return [text for text in dict.fromkeys(texts) if text]


def suggest(first_src: Path, second_src: Path) -> list[dict]:
    """The columns of two tables that seem to hold the same thing, judged by their values.

    For a sample of each text column of the first table, count the values that the second table's
    columns have too, give or take small differences. A column is suggested when at least half of
    the sample is found. Numbers are left out, since unrelated columns often share them.
    """
    first, second = (Reader(Path(src)).df for src in (first_src, second_src))
    candidates = {name: values for name in second.columns if (values := _text_values(second[name]))}
    suggestions = []
    for into in first.columns:
        sample = _text_values(first[into])[:SUGGEST_SAMPLE]
        if not sample:
            continue
        found = {
            from_: sum(
                process.extractOne(value, values, scorer=fuzz.QRatio, score_cutoff=SUGGEST_SCORE) is not None
                for value in sample
            )
            for from_, values in candidates.items()
        }
        best = max(found, key=found.get, default=None)
        if best is not None and found[best] * 2 >= len(sample):
            suggestions.append({"from_": best, "into_": into, "found": found[best], "sampled": len(sample)})
    return suggestions


def safe_cast_to_str(df, col):
    if col in df.columns:
        # pandas 3 keeps missing values as NaN through astype(str), where pandas 2
        # wrote the string "nan". The merge depends on the string: its `== "nan"`
        # guards look for it, and extractOne returns None for a NaN query.
        df[col] = df[col].astype(str).where(df[col].notna(), "nan")


def _strip_substring(df, col, text):
    """Delete a literal from every non-blank cell; a cell left empty becomes blank."""
    present = ~df[col].map(_is_blank)
    stripped = df.loc[present, col].astype(str).str.replace(text, "", regex=False).str.strip()
    df[col] = df[col].where(~present, stripped.replace("", "nan"))


def safe_replace(df, col, replace):
    """Map whole values, and strip a URL prefix such as ``{"https://doi.org/": ""}``.

    Nothing else applies inside a longer value: ``{"Editorial": "Editorial Material"}`` would
    turn an existing "Editorial Material" into "Editorial Material Material", and ``{"nan": ""}``
    would eat into "nanotube". Use ``remove`` to delete text wherever it occurs.
    """
    if col in df.columns:
        df[col] = df[col].replace(replace)
        for old, new in replace.items():
            if new == "" and "://" in str(old):
                df[col] = df[col].map(
                    lambda v: v if _is_blank(v) else str(v).strip().removeprefix(str(old)) or "nan"
                )


def safe_remove(df, col, remove):
    if col in df.columns:
        for text in [remove] if isinstance(remove, str) else remove:
            _strip_substring(df, col, str(text))


def safe_strip_tags(df, col):
    if col in df.columns:
        df[col] = df[col].map(lambda v: v if _is_blank(v) else strip_markup_text(str(v)) or "nan")


def safe_truncate(df, col, truncate_after):
    if col in df.columns:
        for truncate_str in truncate_after:
            # regex=False: pandas treats a multi-character pattern as a regular
            # expression by default, so a separator like "; [" raises
            # "unterminated character set" instead of splitting on it literally.
            df[col] = df[col].str.split(truncate_str, regex=False).str[0]


def _get_reference_column(columns):
    return next(filter(lambda col: col.get("is_reference", False), columns), None)


def _is_blank(value) -> bool:
    return pd.isna(value) or value == "nan"


def _without_blanks(values: pd.Series) -> pd.Series:
    return values[~values.map(_is_blank)]


SCORERS = ("qratio", "numeric", "geo")
EARTH_RADIUS_KM = 6371.0


def _column_pairs(column) -> list[tuple[str, str]]:
    """Every (from_, into_) column name pair a column entry reads, longitude included."""
    pairs = [(column["from_"], column["into_"])]
    longitude = column["similarity"].get("longitude")
    if longitude:
        pairs.append((longitude["from_"], longitude["into_"]))
    return pairs


def _lowercase_column_names(column) -> None:
    column["from_"] = column["from_"].lower()
    column["into_"] = column["into_"].lower()
    longitude = column["similarity"].get("longitude")
    if longitude:
        longitude["from_"] = longitude["from_"].lower()
        longitude["into_"] = longitude["into_"].lower()


def validate_scorers(columns) -> None:
    """Reject a column whose scorer settings cannot be applied, before any data is read."""
    errors = []
    for column in columns:
        similarity = column["similarity"]
        scorer = similarity.get("scorer", "qratio")
        name = column["from_"]
        if scorer not in SCORERS:
            errors.append(f'Column "{name}": unknown scorer "{scorer}". Use one of {", ".join(SCORERS)}.')
            continue
        if scorer == "qratio":
            continue
        if column.get("is_reference"):
            errors.append(f'Column "{name}": the reference column must use the qratio scorer.')
        within, at_most = similarity.get("within"), similarity.get("at_most")
        if isinstance(within, bool) or not isinstance(within, (int, float)) or within < 0:
            errors.append(f'Column "{name}": a {scorer} scorer needs "within", a distance of 0 or more.')
        elif at_most is not None and (
            isinstance(at_most, bool) or not isinstance(at_most, (int, float)) or at_most < within
        ):
            errors.append(f'Column "{name}": "at_most" must be a number no smaller than "within".')
        if scorer == "geo":
            longitude = similarity.get("longitude")
            if not isinstance(longitude, dict) or not {"from_", "into_"} <= longitude.keys():
                errors.append(f'Column "{name}": a geo scorer needs "longitude" with "from_" and "into_".')
    if errors:
        raise ValueError("\n".join(errors))


def _as_number(value) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(number) else number


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in kilometres between two points given in decimal degrees."""
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    h = (
        math.sin((phi2 - phi1) / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    )
    return 2 * EARTH_RADIUS_KM * math.asin(min(1.0, math.sqrt(h)))


def column_distance(column, from_row, into_row) -> float | None:
    """Distance between two records on a numeric or geo column; None if either side is blank."""
    similarity = column["similarity"]
    if similarity["scorer"] == "numeric":
        a, b = _as_number(from_row[column["from_"]]), _as_number(into_row[column["into_"]])
        return None if a is None or b is None else abs(a - b)
    longitude = similarity["longitude"]
    values = [
        _as_number(v)
        for v in (
            from_row[column["from_"]],
            from_row[longitude["from_"]],
            into_row[column["into_"]],
            into_row[longitude["into_"]],
        )
    ]
    return None if None in values else haversine_km(*values)


def distance_state(distance: float, similarity) -> "MergeState":
    """Zero is exact, up to ``within`` suggested, up to ``at_most`` (unbounded if absent) potential."""
    if distance == 0:
        return MergeState.EXACT
    if distance <= similarity["within"]:
        return MergeState.SUGGESTED
    at_most = similarity.get("at_most")
    if at_most is None or distance <= at_most:
        return MergeState.POTENTIAL
    return MergeState.NO_MATCH


def _column_state(column, from_row, into_row, normalise_ids: bool = False) -> "MergeState | None":
    """How one configured column judges a candidate pair, or None if it has no value to judge.

    ``normalise_ids`` accepts identifiers written differently, such as a DOI with its URL prefix.
    """
    if column["similarity"].get("scorer", "qratio") != "qratio":
        distance = column_distance(column, from_row, into_row)
        return None if distance is None else distance_state(distance, column["similarity"])

    from_value, into_value = from_row[column["from_"]], into_row[column["into_"]]
    if pd.isna(from_value) or from_value == "nan" or pd.isna(into_value) or into_value == "nan":
        return None
    if normalise_ids and is_identifier_column(column):
        if normalise_identifier(from_value) == normalise_identifier(into_value):
            return MergeState.EXACT
    ratio = fuzz.QRatio(from_value, into_value, processor=utils.default_process)
    if ratio == 100:
        return MergeState.EXACT
    if ratio >= column["similarity"]["above"]:
        return MergeState.SUGGESTED
    if ratio >= column["similarity"]["cutoff"]:
        return MergeState.POTENTIAL
    return MergeState.NO_MATCH


def _preprocess_data(df1, df2, from_col, into_col, preprocess_config):
    remove = preprocess_config.get("remove", None)
    replace = preprocess_config.get("replace", None)
    truncate_after = preprocess_config.get("truncate_after", None)
    # Once per column: stripping tags twice would take "T<Tc", unescaped the first time, for a tag.
    names = dict.fromkeys((into_col, from_col))
    if preprocess_config.get("strip_tags"):
        for df in (df1, df2):
            for col in names:
                safe_strip_tags(df, col)
    if remove is not None:
        for df in (df1, df2):
            for col in names:
                safe_remove(df, col, remove)
    if replace is not None:
        for df, col in ((df1, into_col), (df2, from_col), (df1, from_col), (df2, into_col)):
            safe_replace(df, col, replace)
    if truncate_after is not None:
        for df, col in ((df1, into_col), (df2, from_col), (df1, from_col), (df2, into_col)):
            safe_truncate(df, col, truncate_after)


def assert_no_duplicate_columns(from_columns, into_columns):
    err_msg = ""
    for col in from_columns:
        if from_columns.count(col.lower()) > 1:
            err_msg += f"Duplicate column \"{col.upper()}\" found in 'from' columns.\n"
    for col in into_columns:
        if into_columns.count(col.lower()) > 1:
            err_msg += f"Duplicate column \"{col.upper()}\" found in 'into' columns.\n"

    if len(err_msg) > 0:
        err_msg += (
            "\nEnsure that each column in your configuration file is unique in 'from' and 'into'."
        )
        raise ValueError(err_msg)


def _self_dedup_configured(merge_section: dict) -> bool:
    decision = merge_section.get("decision")
    return bool(
        merge_section.get("self_dedup")
        or (isinstance(decision, dict) and decision.get("self_dedup"))
    )


def _is_self_dedup(sources: list, merge_section: dict) -> bool:
    """Whether to compare one source with itself, rejecting two different ones."""
    if len(sources) != 1 and not _self_dedup_configured(merge_section):
        return False
    if len({Path(src).resolve() for src in sources}) > 1:
        raise ValueError("self_dedup compares a source with itself. Provide exactly one source.")
    return True


def _record_id_columns(id_columns: dict, self_dedup: bool) -> tuple[str | None, str | None]:
    first = (id_columns.get("first") or "").lower() or None
    second = (id_columns.get("second") or "").lower() or None
    return (first or second, first or second) if self_dedup else (first, second)


def _validate_self_dedup_columns(columns: list[dict], decision_cfg: dict | None) -> None:
    pairs = [pair for column in columns for pair in _column_pairs(column)]
    pairs += [
        (entry["from_"], entry["into_"])
        for entry in (decision_cfg or {}).get("exact_blocking_columns") or []
    ]
    differing = [f'"{f}" / "{i}"' for f, i in pairs if f.lower() != i.lower()]
    if differing:
        raise ValueError(
            "Deduplicating a single source compares its columns with themselves, so from_ and "
            f"into_ must name the same column. Found: {', '.join(differing)}."
        )


def merge(sources: list[Path] | None, dest: Path | None):
    config = Config()
    if "similarity_config" not in config.content.get("join", {}).keys():
        logging.info(
            "No similarity_config to apply to the dataset. Are you using a config file that has similarity_config?"
        )
        return

    sources = list(sources)
    self_dedup = _is_self_dedup(sources, config.content["join"]["similarity_config"]["merge"])
    if self_dedup:
        if config.content["join"].get("multi_stage", False) or _has_stage_config(config):
            raise ValueError("A single source cannot be merged in stages. Remove multi_stage and the stage_ prefixes.")
        sources = [sources[0], sources[0]]

    if len(sources) > 2:
        if not config.content["join"].get("multi_stage", False):
            raise ValueError("More than two sources provided. Please set multi_stage join to True in the config file and add appropriate stage_ prefixes.")

    if config.content.get("join", {}).get("multi_stage", False) and len(sources) == 2:
        raise ValueError("Two sources provided. Please set multi_stage join to False in the config file and remove stage_ prefixes.")


    is_staged = _has_stage_config(config)
    n_merges = len(sources) - 1
    if is_staged or n_merges > 1:
        _validate_stages(config, n_merges)

    combined = None
    for number, src in enumerate(sources[1:], start=1):
        # A flat config keeps its columns directly under `merge`, with no `stage_N`
        # key to look up, so the stage number must not be passed through.
        stage = number if is_staged else None
        is_last = number == n_merges
        first, second = (sources[0], src) if number == 1 else _orient_stage(combined, src, config, number)
        combined = _merge_two_sources(
            first,
            second,
            config,
            stage=stage,
            save_to_disk_name_override="config-final.xls" if is_last else f"config-stage_{number}_merged.xls",
            dest=dest,
            self_dedup=self_dedup,
            is_last=is_last,
        )


def _validate_stages(config, n_merges: int) -> None:
    merge_section = config.content["join"]["similarity_config"]["merge"]
    expected = [f"stage_{n}" for n in range(1, n_merges + 1)]
    found = sorted(key for key in merge_section if key.startswith("stage_"))
    if found != sorted(expected):
        raise ValueError(
            f"Merging {n_merges + 1} sources needs exactly these stages under merge: {', '.join(expected)}. "
            f"The config has {', '.join(found) or 'none'}."
        )
    for name in expected:
        if not (merge_section[name] or {}).get("columns"):
            raise ValueError(f'{name} needs its "columns" directly under it.')


def _stage_settings(config, stage: int | None) -> dict:
    """The merge settings, where a stage's own take precedence over the ones all stages share."""
    shared = config.content["join"]["similarity_config"]["merge"]
    return shared if stage is None else {**shared, **shared[f"stage_{stage}"]}


def _orient_stage(combined: pd.DataFrame, src: Path, config, stage: int) -> tuple[pd.DataFrame, pd.DataFrame]:
    """The table merged so far and the next source, the one with the ``into_`` columns first."""
    settings = _stage_settings(config, stage)
    columns, decision = settings["columns"], settings.get("decision")
    added = Reader(Path(src)).df.rename(columns=str.lower)
    missing = missing_columns(combined, added, columns, decision)
    if not missing:
        return combined, added
    if not missing_columns(added, combined, columns, decision):
        return added, combined
    raise ValueError(
        f"stage_{stage} names columns that the tables do not have: {', '.join(missing)}. "
        "The first source is the table merged so far, and the second is the one this stage adds."
    )


def _resolve_config_relative_path(raw_path: str | Path) -> Path:
    p = Path(raw_path)
    if p.is_absolute() or p.exists():
        return p
    in_tesci = Path.cwd() / ".tesci" / p
    return in_tesci if in_tesci.exists() else p


def _match_labels_to_candidates(
    features_df: pd.DataFrame,
    df1: pd.DataFrame,
    df2: pd.DataFrame,
    labels_path: Path,
    first_id_col: str | None,
    second_id_col: str | None,
    self_dedup: bool = False,
) -> tuple[np.ndarray, np.ndarray]:
    """Align a labelled pairs CSV against candidate rows, returning ``(row_indices, y_binary)``."""
    # As text: a label or id column with blanks would otherwise turn 1 into 1.0.
    ldf = pd.read_csv(labels_path, dtype=str)
    cols_lower = {c.lower(): c for c in ldf.columns}

    def _parse_label(v) -> int | None:
        s = str(v).strip().lower()
        if s in ("1", "1.0", "true", "duplicate", "yes", "y", "same"):
            return 1
        if s in ("0", "0.0", "false", "not_duplicate", "unique", "no", "n", "different"):
            return 0
        return None

    def _id_text(v) -> str:
        if _is_blank(v):
            return ""
        # An integer id column with blanks is read, and exported, as 1.0.
        return re.sub(r"^(-?\d+)\.0$", r"\1", str(v).strip())

    def _check_id(df: pd.DataFrame, id_col: str | None, position: int, labelled, name: str) -> None:
        if not id_col or id_col not in df.columns or labelled is None or pd.isna(labelled):
            return
        actual = _id_text(df.iloc[position][id_col]) if position < len(df) else "no such row"
        if actual != _id_text(labelled):
            raise ValueError(
                f"{labels_path} labels {name} {labelled} at row {position}, but that row is now "
                f"{actual}. The source changed after the pairs were exported; export them again."
            )

    label_col = cols_lower.get("label")
    if {"first_index", "second_index"} <= set(cols_lower) and label_col:
        pair_to_y: dict[tuple[int, int], int] = {}
        for _, r in ldf.iterrows():
            yv = _parse_label(r[label_col])
            if yv is not None:
                pos1, pos2 = int(float(r[cols_lower["first_index"]])), int(float(r[cols_lower["second_index"]]))
                _check_id(df1, first_id_col, pos1, r.get(cols_lower.get("first_id")), "first_id")
                _check_id(df2, second_id_col, pos2, r.get(cols_lower.get("second_id")), "second_id")
                pair_to_y[tuple(sorted((pos1, pos2))) if self_dedup else (pos1, pos2)] = yv
        idx_list, y_list = [], []
        for idx, row in features_df.iterrows():
            key = (int(row["first_index"]), int(row["second_index"]))
            if key in pair_to_y:
                idx_list.append(int(idx))
                y_list.append(pair_to_y[key])
        return np.array(idx_list, dtype=int), np.array(y_list, dtype=float)

    if not first_id_col or not second_id_col:
        raise ValueError(
            'Training from ID-based "labels_path" requires "id_columns.first" and "id_columns.second" in config.'
        )

    # Support either explicit first_id/second_id columns or two non-label ID columns (e.g. gold pairs CSV)
    # Unnamed ID columns may list the sources in either order; named ones may not, since both
    # sources can use the same IDs for different records.
    named = {"first_id", "second_id"} <= set(cols_lower)
    pair_key_of = (lambda a, b: (a, b)) if named and not self_dedup else (lambda a, b: frozenset((a, b)))
    if named:
        c1, c2 = cols_lower["first_id"], cols_lower["second_id"]
    else:
        id_cands = [c for lc, c in cols_lower.items() if lc not in ("label", "pair_id", "pair_method")]
        if len(id_cands) < 2:
            raise ValueError(f"Could not identify two ID columns in {labels_path}.")
        c1, c2 = id_cands[0], id_cands[1]

    # A file without a label column lists the duplicates only, so every other candidate is a
    # negative. With one, a blank or unrecognised label means undecided and is left out.
    has_explicit_negatives = label_col is not None
    pos_sets: set = set()
    neg_sets: set = set()
    for _, r in ldf.iterrows():
        if not _id_text(r[c1]) or not _id_text(r[c2]):
            continue
        k = pair_key_of(_id_text(r[c1]), _id_text(r[c2]))
        yv = 1 if label_col is None else _parse_label(r[label_col])
        if yv == 1:
            pos_sets.add(k)
        elif yv == 0:
            neg_sets.add(k)

    if self_dedup and not has_explicit_negatives:
        # Listing a-b and b-c as duplicates also says that a and c are.
        ids = {value: i for i, value in enumerate(sorted({v for k in pos_sets for v in k}))}
        labels = cluster_labels(len(ids), [[ids[v] for v in k] for k in pos_sets if len(k) == 2])
        groups: dict[int, list[str]] = {}
        for value, i in ids.items():
            groups.setdefault(int(labels[i]), []).append(value)
        pos_sets = {frozenset(pair) for group in groups.values() for pair in combinations(group, 2)}

    idx_list, y_list = [], []
    for idx, row in features_df.iterrows():
        id1 = _id_text(df1.iloc[int(row["first_index"])].get(first_id_col, ""))
        id2 = _id_text(df2.iloc[int(row["second_index"])].get(second_id_col, ""))
        if not id1 or not id2:
            continue
        pair_key = pair_key_of(id1, id2)
        if pair_key in pos_sets:
            idx_list.append(int(idx))
            y_list.append(1)
        elif has_explicit_negatives:
            if pair_key in neg_sets:
                idx_list.append(int(idx))
                y_list.append(0)
        else:
            # Gold-positives-only file: unlabelled candidates are treated as non-duplicates
            idx_list.append(int(idx))
            y_list.append(0)

    return np.array(idx_list, dtype=int), np.array(y_list, dtype=float)


def _require_columns(df1: pd.DataFrame, df2: pd.DataFrame, columns: list[dict], decision_cfg: dict | None) -> None:
    missing = missing_columns(df1, df2, columns, decision_cfg)
    if missing:
        raise ValueError(f"The config names columns the sources do not have: {', '.join(missing)}.")


def train_model_or_active_band(
    first_src: Path,
    second_src: Path,
    out_path: Path,
    labels_path: Path | None = None,
    active_band_size: int | None = None,
    top_k: int | None = None,
    l2_penalty: float = 1.0,
    config: Config | None = None,
    self_dedup: bool = False,
) -> dict:
    """Export an active-band labelling queue via 0-label Fellegi-Sunter OR fit & save a LearnedModel."""
    cfg = config or Config()
    if _has_stage_config(cfg):
        raise ValueError(
            "Training needs a config with a single merge. Copy the stage to train into its own "
            "config, with its columns directly under merge."
        )
    merge_cfg = cfg.content["join"]["similarity_config"]["merge"]
    self_dedup = self_dedup or _is_self_dedup([first_src, second_src], merge_cfg)
    columns = [dict(c, similarity=dict(c["similarity"])) for c in merge_cfg["columns"]]
    validate_scorers(columns)
    if self_dedup:
        _validate_self_dedup_columns(columns, merge_cfg.get("decision"))

    df1 = JoinSource(Reader(Path(first_src)).load(), None).df.rename(columns=str.lower)
    df2 = JoinSource(Reader(Path(second_src)).load(), None).df.rename(columns=str.lower)
    for column in columns:
        _lowercase_column_names(column)
    if merge_cfg.get("drop_duplicates"):
        df1 = df1.drop_duplicates()
        df2 = df2.drop_duplicates()
    df1 = df1.reset_index(drop=True)
    df2 = df2.reset_index(drop=True)
    _require_columns(df1, df2, columns, merge_cfg.get("decision"))
    df1_raw, df2_raw = df1.copy(), df2.copy()

    for column in columns:
        if not column["similarity"].get("preprocess"):
            continue
        for df, col in ((df1, column["into_"]), (df2, column["from_"]), (df1, column["from_"]), (df2, column["into_"])):
            safe_cast_to_str(df, col)
        if column.get("preprocess") is not None:
            _preprocess_data(df1, df2, column["from_"], column["into_"], column["preprocess"])

    reference_column = _get_reference_column(columns)
    dec_cfg = merge_cfg.get("decision") or {}
    k = top_k if top_k is not None else int(dec_cfg.get("top_k", 1))
    exact_block = dec_cfg.get("exact_blocking_columns")
    candidates = generate_candidate_pairs(
        df1, df2, reference_column, top_k=k, exact_blocking_columns=exact_block, self_dedup=self_dedup
    )
    features_df, X_disc, n_levels, _, feature_names = extract_pair_features_and_levels(
        df1, df2, candidates, columns, column_distance
    )

    id_columns = merge_cfg.get("id_columns", {})
    first_id_col, second_id_col = _record_id_columns(id_columns, self_dedup)

    if active_band_size is not None:
        fs_model = fit_fellegi_sunter_em(X_disc, n_levels)
        probs, _ = predict_fellegi_sunter(X_disc, fs_model)
        ent = binary_entropy(probs)
        chosen = select_active_band_indices(probs, active_band_size)
        rows = []
        for idx in chosen:
            p1 = int(features_df.at[idx, "first_index"])
            p2 = int(features_df.at[idx, "second_index"])
            r1, r2 = df1_raw.iloc[p1], df2_raw.iloc[p2]
            entry = {
                "first_index": p1,
                "second_index": p2,
                "first_id": r1.get(first_id_col) if first_id_col else None,
                "second_id": r2.get(second_id_col) if second_id_col else None,
                "fs_probability": round(float(probs[idx]), 4),
                "fs_entropy": round(float(ent[idx]), 4),
                "label": "",
            }
            for col in columns:
                ic, fc = col["into_"], col["from_"]
                entry[f"first_{ic}"] = r1.get(ic)
                entry[f"second_{fc}"] = r2.get(fc)
            rows.append(entry)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(rows).to_csv(out_path, index=False)
        return {"mode": "active_band", "n_candidates": len(candidates), "exported_rows": len(rows), "path": str(out_path)}

    if labels_path is None:
        raise ValueError("Specify either --active-band N or --labels <path>.")

    tr_idx, y_tr = _match_labels_to_candidates(
        features_df, df1_raw, df2_raw, Path(labels_path), first_id_col, second_id_col, self_dedup=self_dedup
    )
    model = fit_logistic_regression(features_df.iloc[tr_idx], feature_names, y_tr, l2_penalty=l2_penalty)
    model.save(Path(out_path))
    return {
        "mode": "train_learned",
        "n_candidates": len(candidates),
        "n_training_pairs": int(len(tr_idx)),
        "n_features": len(feature_names),
        "path": str(out_path),
    }


def _undecided_cluster_pairs(
    n_rows: int, candidates: list[tuple[int, int, float]], states: list[MergeState]
) -> list[tuple[int, int]]:
    """Pairs merged through a third row without having been candidates themselves."""
    merged = (MergeState.EXACT, MergeState.SUGGESTED)
    decided = {(p1, p2) for p1, p2, _ in candidates}
    links = [(p1, p2) for (p1, p2, _), state in zip(candidates, states) if state in merged]
    members: dict[int, list[int]] = {}
    for pos, root in enumerate(cluster_labels(n_rows, links)):
        members.setdefault(int(root), []).append(pos)
    largest = max(map(len, members.values()), default=0)
    if largest > MAX_FULLY_COMPARED:
        logger.warning(
            "A group of %d merged rows is too large to list every pair. The pairs file has only "
            "the compared ones, so evaluating against it understates recall.",
            largest,
        )
    return [
        pair
        for rows in members.values()
        if len(rows) <= MAX_FULLY_COMPARED
        for pair in combinations(rows, 2)
        if pair not in decided
    ]


def _self_dedup_buckets(
    n_rows: int, candidates: list[tuple[int, int, float]], states: list[MergeState]
) -> dict[MergeState, list[int]]:
    """Row positions per bucket: the first row of each duplicate cluster, and every other row once."""
    merged_states = (MergeState.EXACT, MergeState.SUGGESTED)
    pairs = [(p1, p2) for p1, p2, _ in candidates]
    labels = cluster_labels(n_rows, [pair for pair, st in zip(pairs, states) if st in merged_states])
    state_of: dict[int, MergeState] = {}
    for (p1, p2), state in zip(pairs, states):
        if state in merged_states:
            root = int(labels[p1])
            if state_of.get(root) != MergeState.SUGGESTED:
                state_of[root] = state
    for (p1, p2), state in zip(pairs, states):
        if state == MergeState.POTENTIAL:
            for pos in (int(labels[p1]), int(labels[p2])):
                state_of.setdefault(pos, state)

    buckets: dict[MergeState, list[int]] = {state: [] for state in MergeState}
    for pos in range(n_rows):
        if labels[pos] == pos:
            buckets[state_of.get(pos, MergeState.NO_MATCH)].append(pos)
    return buckets


def _merge_two_sources(first_src: Path | pd.DataFrame, second_src: Path | pd.DataFrame, config: Config, stage: int | None, save_to_disk_name_override: str | None, dest: Path | None, self_dedup: bool = False, is_last: bool = True) -> pd.DataFrame | None:
    """Merge two sources and write the output files. Returns the combined table, if there is one.

    When it is not the last merge of a run, the combined table is made even if the config does
    not ask for it, because the next merge continues from it.
    """
    settings = _stage_settings(config, stage)
    columns = settings["columns"]
    drop_duplicates = settings.get("drop_duplicates")
    id_columns = settings.get("id_columns") or {}
    decision_cfg = settings.get("decision")
    reconcile_cfg = settings.get("reconcile")

    from_columns = [col["from_"].lower() for col in columns]
    into_columns = [col["into_"].lower() for col in columns]
    assert_no_duplicate_columns(from_columns, into_columns)
    validate_scorers(columns)
    validate_decision_config(decision_cfg, columns)
    validate_reconcile_config(reconcile_cfg)
    if self_dedup:
        _validate_self_dedup_columns(columns, decision_cfg)
        decision_cfg = decision_cfg or {}

    if first_src is not None and second_src is not None:
        df1, df2 = (
            src if isinstance(src, pd.DataFrame) else Reader(Path(src)).df for src in (first_src, second_src)
        )
    else:
        # FIXME: when src is specified through config
        data = DataSource.get()
        df1 = data.join_sources.sources[0].df
        df2 = data.join_sources.sources[1].df

    df1 = df1.rename(columns=str.lower)
    df2 = df2.rename(columns=str.lower)

    for column in columns:
        _lowercase_column_names(column)

    if drop_duplicates:
        # Matches are looked up by position below, so the labels may not have gaps.
        df1 = df1.drop_duplicates().reset_index(drop=True)
        df2 = df2.drop_duplicates().reset_index(drop=True)

    # Without a decision method, a self-deduplication applies the configured cutoffs to each
    # row's nearest other row, which the candidate pipeline already does.
    use_statistical_pipeline = self_dedup or bool(
        decision_cfg
        and (
            decision_cfg.get("method", "threshold") != "threshold"
            or int(decision_cfg.get("top_k", 1)) > 1
            or bool(decision_cfg.get("one_to_one", False))
            or bool(decision_cfg.get("exact_blocking_columns"))
        )
    )
    reconcile_enabled = not is_last or bool(reconcile_cfg and reconcile_cfg.get("enabled", True))

    if use_statistical_pipeline:
        _require_columns(df1, df2, columns, decision_cfg)

    df1_raw = df1.copy() if (reconcile_enabled or use_statistical_pipeline) else None
    df2_raw = df2.copy() if (reconcile_enabled or use_statistical_pipeline) else None

    for column in columns:
        from_col = column["from_"]
        into_col = column["into_"]
        similarity = column["similarity"]
        if not similarity.get("preprocess"):
           continue
        for df, col in ((df1, into_col), (df2, from_col), (df1, from_col), (df2, into_col)):
            safe_cast_to_str(df, col)
        if column.get("preprocess", None) is not None:
            preprocess_config = column["preprocess"]
            _preprocess_data(df1, df2, from_col, into_col, preprocess_config)

    # TODO: validate if columns are present in df1 and df2
    # TODO: auto-determine if column can be nullable, this useful for DOI or Year columns where 100% match is expected
    exact_matches = []
    suggested_matches = []
    potential_matches = []
    no_matches = []
    merged_exact_series = []
    merged_suggested_series = []
    # Which two records each decision was about. The buckets below only keep one
    # side's row, so without this the pairing the matcher chose is unrecoverable
    # from its output -- and pairing is what an evaluation has to score.
    pair_decisions: list[dict] = []
    first_id_col, second_id_col = _record_id_columns(id_columns, self_dedup)

    def _record_pair(
        first_pos: int,
        second_pos: int,
        state: MergeState,
        ref_score: float,
        match_prob: float | None = None,
        entropy: float | None = None,
    ):
        first_row, second_row = df1.iloc[first_pos], df2.iloc[second_pos]
        entry = {
            "bucket": state.name.lower(),
            "merged": state in (MergeState.EXACT, MergeState.SUGGESTED),
            "reference_score": ref_score,
            "first_index": first_pos,
            "second_index": second_pos,
            "first_id": first_row.get(first_id_col) if first_id_col else None,
            "second_id": second_row.get(second_id_col) if second_id_col else None,
        }
        if match_prob is not None:
            entry["match_probability"] = round(float(match_prob), 6)
        if entropy is not None:
            entry["entropy"] = round(float(entropy), 6)
        pair_decisions.append(entry)

    common_cols = df1.columns.intersection(df2.columns).tolist()
    print('[df1] Traversing columns: "', columns)
    reference_column = _get_reference_column(columns)

    if use_statistical_pipeline:
        method = decision_cfg.get("method", "threshold")
        top_k = int(decision_cfg.get("top_k", 1))
        threshold = float(decision_cfg.get("threshold", 0.5))
        pot_threshold = float(decision_cfg.get("potential_threshold", min(0.2, threshold)))
        default_1to1 = method in ("fellegi_sunter", "learned") and not self_dedup
        one_to_one = bool(decision_cfg.get("one_to_one", default_1to1))
        exact_block = decision_cfg.get("exact_blocking_columns")

        candidates = generate_candidate_pairs(
            df1,
            df2,
            reference_column,
            top_k=top_k,
            exact_blocking_columns=exact_block,
            self_dedup=self_dedup,
        )
        features_df, X_disc, n_levels, _, feature_names = extract_pair_features_and_levels(
            df1, df2, candidates, columns, column_distance
        )

        if len(candidates) == 0:
            probs = np.empty(0, dtype=float)
            ents = np.empty(0, dtype=float)
        elif method == "fellegi_sunter":
            fs_model = fit_fellegi_sunter_em(X_disc, n_levels)
            probs, _ = predict_fellegi_sunter(X_disc, fs_model)
            ents = binary_entropy(probs)
        elif method == "learned":
            if decision_cfg.get("model_path"):
                model = LearnedModel.load(_resolve_config_relative_path(decision_cfg["model_path"]))
            elif isinstance(decision_cfg.get("weights"), dict):
                model = LearnedModel.from_inline_weights(
                    decision_cfg["weights"], intercept=float(decision_cfg.get("intercept", 0.0))
                )
            else:
                lbl_path = _resolve_config_relative_path(decision_cfg["labels_path"])
                tr_idx, y_tr = _match_labels_to_candidates(
                    features_df, df1_raw, df2_raw, lbl_path, first_id_col, second_id_col, self_dedup=self_dedup
                )
                model = fit_logistic_regression(
                    features_df.iloc[tr_idx],
                    feature_names,
                    y_tr,
                    l2_penalty=float(decision_cfg.get("l2_penalty", 1.0)),
                )
                if decision_cfg.get("save_model_path"):
                    model.save(_resolve_config_relative_path(decision_cfg["save_model_path"]))
            probs = model.predict_proba(features_df)
            ents = binary_entropy(probs)
        else:
            # The cutoffs decide here, so these scores only rank the states against fixed
            # limits; comparing them with configured probabilities would merge potential pairs.
            threshold, pot_threshold = 0.5, 0.2
            state_scores = []
            for p1, p2, _ in candidates:
                r1, r2 = df1.iloc[p1], df2.iloc[p2]
                r_states = [st for col in columns if (st := _column_state(col, r2, r1, normalise_ids=True)) is not None]
                if not r_states or MergeState.NO_MATCH in r_states:
                    state_scores.append(0.0)
                elif MergeState.POTENTIAL in r_states:
                    state_scores.append(0.35)
                elif MergeState.SUGGESTED in r_states:
                    state_scores.append(0.85)
                else:
                    state_scores.append(1.0)
            probs = np.array(state_scores, dtype=float)
            ents = binary_entropy(np.clip(probs, 1e-6, 1.0 - 1e-6))

        if self_dedup:
            merged_mask = assign_self_dedup_clusters(
                len(df1),
                [(p1, p2) for p1, p2, _ in candidates],
                probs,
                threshold,
                one_to_one,
                similarity=features_df["reference_score"].to_numpy(),
            )
        elif len(candidates) > 0 and one_to_one:
            merged_mask = assign_one_to_one(
                features_df["first_index"].to_numpy(),
                features_df["second_index"].to_numpy(),
                probs,
                threshold,
                similarity=features_df["reference_score"].to_numpy() / 100.0,
            )
        else:
            merged_mask = probs >= threshold

        pair_states: list[MergeState] = []
        for idx, (p1, p2, ref_sc) in enumerate(candidates):
            prob = float(probs[idx])
            if bool(merged_mask[idx]):
                state = MergeState.EXACT if (prob >= 0.999 or ref_sc == 100.0 and prob >= 0.95) else MergeState.SUGGESTED
            elif prob >= pot_threshold:
                state = MergeState.POTENTIAL
            else:
                state = MergeState.NO_MATCH
            pair_states.append(state)
            _record_pair(p1, p2, state, ref_sc, match_prob=prob, entropy=float(ents[idx]))

        if self_dedup:
            for p1, p2 in _undecided_cluster_pairs(len(df1), candidates, pair_states):
                pair_decisions.append(
                    {
                        "bucket": "transitive",
                        "merged": True,
                        "first_index": p1,
                        "second_index": p2,
                        "first_id": df1.iloc[p1].get(first_id_col) if first_id_col else None,
                        "second_id": df2.iloc[p2].get(second_id_col) if second_id_col else None,
                    }
                )
            buckets = _self_dedup_buckets(len(df1), candidates, pair_states)
            exact_matches, suggested_matches, potential_matches, no_matches = (
                [(df1.iloc[pos], None) for pos in buckets[state]] for state in MergeState
            )
            merged_exact_series = [row for row, _ in exact_matches]
            merged_suggested_series = [row for row, _ in suggested_matches]
        else:
            # File each second-source row once, under its strongest pair.
            strongest: dict[int, int] = {}
            for idx, (_, p2, ref_sc) in enumerate(candidates):
                rank = (pair_states[idx].value, -float(probs[idx]), -ref_sc)
                held = strongest.get(p2)
                if held is None or rank < (pair_states[held].value, -float(probs[held]), -candidates[held][2]):
                    strongest[p2] = idx
            for p2 in range(len(df2)):
                idx = strongest.get(p2)
                state = MergeState.NO_MATCH if idx is None else pair_states[idx]
                if state == MergeState.NO_MATCH:
                    no_matches.append((df2.iloc[p2], None))
                    continue
                p1, _, ref_sc = candidates[idx]
                entry = (df2.iloc[p2].copy(), (None, ref_sc, p1))
                if state == MergeState.POTENTIAL:
                    potential_matches.append(entry)
                    continue
                merged_row = pd.concat([entry[0], df1.iloc[p1]], join="inner").groupby(level=0).last()
                if state == MergeState.EXACT:
                    exact_matches.append(entry)
                    merged_exact_series.append(merged_row)
                else:
                    suggested_matches.append(entry)
                    merged_suggested_series.append(merged_row)

            # A first-source row is represented by the merged partner filed above; any other row,
            # including one whose partner was filed under a stronger pair, is filed itself.
            represented = {
                candidates[idx][0]
                for idx in strongest.values()
                if pair_states[idx] in (MergeState.EXACT, MergeState.SUGGESTED)
            }
            best_first: dict[int, int] = {}
            for (p1, _, _), state in zip(candidates, pair_states):
                best_first[p1] = min(best_first.get(p1, state.value), state.value)
            bucket_of = {
                MergeState.EXACT: exact_matches,
                MergeState.SUGGESTED: suggested_matches,
                MergeState.POTENTIAL: potential_matches,
                MergeState.NO_MATCH: no_matches,
            }
            for p1 in range(len(df1)):
                if p1 not in represented:
                    state = MergeState(best_first.get(p1, MergeState.NO_MATCH.value))
                    bucket_of[state].append((df1.iloc[p1], None))
    else:
        # The column loops skip a blank value, so a blank reference would leave a pair with
        # nothing compared, and a pair with nothing compared falls through to exact. Keeping
        # blanks out of both the queries and the candidates means that can never happen.
        first_candidates = _without_blanks(df1[reference_column["into_"]])
        second_candidates = _without_blanks(df2[reference_column["from_"]])
        for pos2, (_, data2) in enumerate(df2.iterrows()):
            row_states = []  # [exact, suggested, potential, no]
            score = (
                None
                if _is_blank(data2[reference_column["from_"]])
                else process.extractOne(
                    data2[reference_column["from_"]],
                    first_candidates,
                    scorer=fuzz.QRatio,
                    processor=utils.default_process,
                )
            )
            if score is None:
                no_matches.append((data2, score))
                continue
            s2 = df1.iloc[score[2]].copy()
            for column in columns:
                state = _column_state(column, data2, s2)
                if state is not None:
                    row_states.append(state)

            try:
                s1 = data2
                if MergeState.NO_MATCH in row_states:
                    no_matches.append((data2, score))
                    _record_pair(score[2], pos2, MergeState.NO_MATCH, score[1])
                    continue
                if MergeState.POTENTIAL in row_states:
                    potential_matches.append((data2, score))
                    _record_pair(score[2], pos2, MergeState.POTENTIAL, score[1])
                    continue

                if MergeState.SUGGESTED in row_states:
                    suggested_matches.append((data2, score))
                    _record_pair(score[2], pos2, MergeState.SUGGESTED, score[1])
                    res = pd.concat([s1, s2], join="inner").groupby(level=0).last()
                    merged_suggested_series.append(res)
                    continue

                exact_matches.append((data2, score))
                _record_pair(score[2], pos2, MergeState.EXACT, score[1])
                res = pd.concat([s1, s2], join="inner").groupby(level=0).last()
                merged_exact_series.append(res)

            except TypeError:
                continue

        print('[df2] Traversing columns: "', columns)
        sorted_exact_matches = sorted(exact_matches, key=lambda x: x[1][2])
        sorted_suggested_matches = sorted(suggested_matches, key=lambda x: x[1][2])

        keys_to_match = {
            t2[2]: (t1, t2)
            for t1, t2 in (
                sorted_exact_matches
                + sorted_suggested_matches
                # + sorted_potential_matches
                # + sorted_no_matches
            )
        }
        skipped = 0
        for pos1, (idx, data1) in enumerate(df1.iterrows()):
            if idx in keys_to_match.keys():
                skipped += 1
                # already matched
                continue
            row_states = []  # [exact, suggested, potential, no]
            score = (
                None
                if _is_blank(data1[reference_column["into_"]])
                else process.extractOne(
                    data1[reference_column["into_"]],
                    second_candidates,
                    scorer=fuzz.QRatio,
                    processor=utils.default_process,
                )
            )
            if score is None:
                no_matches.append((data1, score))
                continue
            s2 = df2.iloc[score[2]].copy()
            for column in columns:
                state = _column_state(column, s2, data1)
                if state is not None:
                    row_states.append(state)

            try:
                s1 = data1

                if MergeState.NO_MATCH in row_states:
                    no_matches.append((data1, score))
                    _record_pair(pos1, score[2], MergeState.NO_MATCH, score[1])
                    continue
                if MergeState.POTENTIAL in row_states:
                    potential_matches.append((data1, score))
                    _record_pair(pos1, score[2], MergeState.POTENTIAL, score[1])
                    continue

                if MergeState.SUGGESTED in row_states:
                    suggested_matches.append((data1, score))
                    _record_pair(pos1, score[2], MergeState.SUGGESTED, score[1])
                    res = pd.concat([s1, s2], join="inner").groupby(level=0).last()
                    merged_suggested_series.append(res)
                    continue

                exact_matches.append((data1, score))
                _record_pair(pos1, score[2], MergeState.EXACT, score[1])
                res = pd.concat([s1, s2], join="inner").groupby(level=0).last()
                merged_exact_series.append(res)

            except TypeError:
                continue
            pass

    merged_exact_df = pd.DataFrame(merged_exact_series)
    merged_suggested_df = pd.DataFrame(merged_suggested_series)
    merged_df = pd.concat([merged_exact_df, merged_suggested_df])

    def _to_into_schema(row: pd.Series) -> pd.Series:
        # A first-source row has the into_ names already, and may have a column with a from_ name too.
        names = {f: i for column in columns for f, i in _column_pairs(column) if i not in row.index}
        return row.rename(names)

    exact_matches_series = [_to_into_schema(t[0]) for t in exact_matches]
    suggested_matches_series = [_to_into_schema(t[0]) for t in suggested_matches]
    potential_matches_series = [_to_into_schema(t[0]) for t in potential_matches]
    no_matches_series = [_to_into_schema(t[0]) for t in no_matches]

    exact_matches_df = pd.DataFrame(exact_matches_series)
    suggested_matches_df = pd.DataFrame(suggested_matches_series)
    potential_matches_df = pd.DataFrame(potential_matches_series)
    no_matches_df = pd.DataFrame(no_matches_series)
    if not self_dedup:
        no_matches_df = pd.concat([no_matches_df, potential_matches_df])
    final_df = pd.concat(
        [exact_matches_df, suggested_matches_df, potential_matches_df, no_matches_df]
    )
    # Count duplicates on whichever side of the reference column survived into the
    # merged record, rather than assuming a column literally named "title".
    dedup_subset = next(
        (
            col
            for col in (reference_column["into_"], reference_column["from_"])
            if col in merged_df.columns
        ),
        None,
    )
    analytics = {
        "exact_matches": len(exact_matches),
        "suggested_matches": len(suggested_matches),
        "potential_matches": len(potential_matches),
        "no_matches": len(no_matches),
        "sum of merged matches": len(exact_matches) + len(suggested_matches),
        "sum of non-merged matches": len(potential_matches) + len(no_matches),
        "total matches": len(exact_matches)
        + len(suggested_matches)
        + len(potential_matches)
        + len(no_matches),
        "df2 size": len(df2),
        "df1 size": len(df1),
        "merged_df size": len(merged_df),
        "duplicates in merged_df": (
            0
            if dedup_subset is None
            else len(merged_df[merged_df.duplicated(subset=dedup_subset, keep="first")])
        ),
    }
    import pprint

    pp = pprint.PrettyPrinter(indent=4)
    pp.pprint(analytics)
    df = merged_df

    path_override = Path(dest) if dest is not None else None
    for df, name in (
        (exact_matches_df, "exact"),
        (suggested_matches_df, "suggested"),
        (potential_matches_df, "potential"),
        (no_matches_df, "no"),
    ):
        DataSource.save_to_file(
            df,
            Config(),
            name_override=f"config-{name}-matches.xls",
            path_override=path_override,
        )
    if save_to_disk_name_override is not None:
        name_override = save_to_disk_name_override
    else:
        name_override = "config-final.xls"
    DataSource.save_to_file(final_df, Config(), name_override=name_override)

    pairs_name = f"{Path(name_override).stem}-pairs.csv"
    DataSource.save_to_file(
        pd.DataFrame(pair_decisions),
        Config(),
        name_override=pairs_name,
        path_override=path_override,
    )

    if reconcile_enabled and df1_raw is not None and df2_raw is not None:
        reconciled_df, conflicts_df, rec_summary = reconcile_and_audit(
            df1_raw=df1_raw,
            df2_raw=df2_raw,
            columns=columns,
            pair_decisions=pair_decisions,
            column_distance_fn=column_distance,
            reconcile_cfg=reconcile_cfg,
            first_id_col=first_id_col,
            second_id_col=second_id_col,
            self_dedup=self_dedup,
        )
        stem = Path(name_override).stem
        shared = config.content["join"]["similarity_config"]["merge"].get("reconcile")
        # File names that all stages share are for the last one, or the stages would overwrite each other.
        naming = {} if not is_last and reconcile_cfg is shared else reconcile_cfg or {}
        reconciled_name = naming.get("output") or f"{stem}-reconciled.csv"
        conflicts_name = naming.get("conflicts_output") or f"{stem}-conflicts.csv"
        DataSource.save_to_file(
            reconciled_df,
            Config(),
            name_override=reconciled_name,
            path_override=path_override,
        )
        DataSource.save_to_file(
            conflicts_df,
            Config(),
            name_override=conflicts_name,
            path_override=path_override,
        )
        pp.pprint(rec_summary)
        return reconciled_df
    return None


def _has_stage_config(config) -> bool:
    """
    Whether the merge config is split into stage_* blocks. A flat config declares
    `columns` directly under `merge`, so there is no stage key to look up.
    """
    join_config = config.content.get("join", {})
    stages_config = join_config.get("similarity_config", {}).get("merge", {}).keys()
    return any("stage_" in stage for stage in stages_config)