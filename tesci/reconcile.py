"""Stage-2 record reconciliation and consolidation paradata (conflict audit) export.

Separates entity linkage (Stage 1) from value fusion (Stage 2):
1. Prevents silent blank-cell overwrites (such as partial Web of Science Fast-5K rows
   erasing populated Scopus citation counts) by coalescing missing/``"nan"`` cells across
   linked records according to an explicit ``prefer`` policy and optional per-column
   ``field_rules`` (``"first"``, ``"second"``, ``"max"``, ``"min"``).
2. Preserves field-level disagreements across linked (and optionally ``potential``-band)
   pairs as an auditable consolidation paradata table (``*-conflicts.csv``) instead of
   silently discarding losing values.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
from rapidfuzz import fuzz, utils

from tesci.linkage import assign_one_to_one, is_identifier_column, normalise_identifier

PREFER_MODES = ("first", "second", "most_complete")
FIELD_RULES = ("first", "second", "max", "min")


def _is_blank_cell(value: Any) -> bool:
    if value is None or pd.isna(value):
        return True
    return str(value).strip().lower() in ("", "nan", "none")


def _as_float(value: Any) -> float | None:
    if _is_blank_cell(value):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return None if pd.isna(num) else num


def validate_reconcile_config(reconcile: dict | None) -> None:
    """Validate ``join.similarity_config.merge.reconcile`` before reading data."""
    if not reconcile:
        return
    if not isinstance(reconcile, dict):
        raise ValueError('"reconcile" configuration must be a mapping.')
    prefer = reconcile.get("prefer", "first")
    if prefer not in PREFER_MODES:
        raise ValueError(f'Unknown reconcile.prefer "{prefer}". Use one of {", ".join(PREFER_MODES)}.')
    field_rules = reconcile.get("field_rules") or {}
    if not isinstance(field_rules, dict):
        raise ValueError('"reconcile.field_rules" must be a mapping of column_name -> rule.')
    for col, rule in field_rules.items():
        if rule not in FIELD_RULES:
            raise ValueError(
                f'Column "{col}": unknown reconcile field rule "{rule}". Use one of {", ".join(FIELD_RULES)}.'
            )


def _column_mapping_from_to_into(columns: list[dict]) -> dict[str, str]:
    mapping: dict[str, str] = {}
    for col in columns:
        mapping[col["from_"].lower()] = col["into_"].lower()
        lon = col["similarity"].get("longitude")
        if lon:
            mapping[lon["from_"].lower()] = lon["into_"].lower()
    return mapping


def _count_non_blank(row: pd.Series, columns: list[str]) -> int:
    return sum(1 for c in columns if not _is_blank_cell(row[c]))


def _second_row_names(df2: pd.DataFrame, from_to_into: dict[str, str]) -> dict[str, str]:
    """Output name for each second-source column.

    A column that already has the name another one is mapped to keeps its values under a
    separate name, so that it cannot stand in for the mapped one.
    """
    targets = set(from_to_into.values())
    return {
        c: from_to_into.get(c, f"{c} (second source)" if c in targets else c) for c in df2.columns
    }


def _coordinates(rows: list[Any], lat: str, lon: str) -> tuple[Any, Any]:
    """Both coordinates from one record: the first complete one, or else the first with either."""
    points = [(row.get(lat), row.get(lon)) for row in rows]
    filled = [[not _is_blank_cell(v) for v in point] for point in points]
    for wanted in (all, any):
        for point, has in zip(points, filled):
            if wanted(has):
                return tuple(v if ok else None for v, ok in zip(point, has))
    return None, None


def _resolve_cell_value(v1: Any, v2: Any, rule: str, first_wins_ties: bool) -> Any:
    b1, b2 = _is_blank_cell(v1), _is_blank_cell(v2)
    if b1 and b2:
        return None
    if b1:
        return v2
    if b2:
        return v1
    if rule == "first":
        return v1
    if rule == "second":
        return v2
    if rule in ("max", "min"):
        n1, n2 = _as_float(v1), _as_float(v2)
        if n1 is not None and n2 is not None:
            if n1 == n2:
                return v1 if first_wins_ties else v2
            if rule == "max":
                return v1 if n1 > n2 else v2
            return v1 if n1 < n2 else v2
    return v1 if first_wins_ties else v2


def _best_one_to_one(pair_decisions: list[dict]) -> set[tuple[int, int]]:
    """The merged pairs to join: at most one per record, preferring the strongest."""
    merged = [d for d in pair_decisions if d.get("merged")]
    if not merged:
        return set()
    fallback = {"exact": 1.0, "suggested": 0.85}
    scores = [
        float(d["match_probability"]) if d.get("match_probability") is not None
        else fallback.get(str(d.get("bucket")), 0.5)
        for d in merged
    ]
    selected = assign_one_to_one(
        np.array([int(d["first_index"]) for d in merged]),
        np.array([int(d["second_index"]) for d in merged]),
        np.array(scores),
        threshold=min(scores),
        similarity=np.array([float(d.get("reference_score") or 0.0) / 100.0 for d in merged]),
    )
    return {
        (int(d["first_index"]), int(d["second_index"])) for d, keep in zip(merged, selected) if keep
    }


def reconcile_and_audit(
    df1_raw: pd.DataFrame,
    df2_raw: pd.DataFrame,
    columns: list[dict],
    pair_decisions: list[dict],
    column_distance_fn,
    reconcile_cfg: dict | None = None,
    first_id_col: str | None = None,
    second_id_col: str | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, dict]:
    """Build a non-destructively coalesced dataset and a consolidation paradata conflict table.

    Uses ``df1_raw`` and ``df2_raw`` (lowercased column headers, *before* string-cast/truncation
    preprocessing) so original titles, diacritics, and numeric types are preserved in the
    reconciled output while conflicts are audited cleanly across all mapped columns.

    Each record joins at most one other. When a matcher without ``one_to_one`` links several
    records to the same one, the best pair is joined and the other records keep their own rows;
    the summary counts them as ``merged_pairs_kept_separate``.
    """
    cfg = reconcile_cfg or {}
    prefer = cfg.get("prefer", "first")
    raw_rules = {str(k).lower(): v for k, v in (cfg.get("field_rules") or {}).items()}
    include_potential = bool(cfg.get("include_potential_conflicts", True))
    include_formatting = bool(cfg.get("include_formatting_conflicts", False))
    union_columns = bool(cfg.get("union_columns", True))

    from_to_into = _column_mapping_from_to_into(columns)
    # Build target schema order: all df1 columns first, plus unmapped df2 columns if union_columns
    target_cols = list(df1_raw.columns)
    second_names = _second_row_names(df2_raw, from_to_into)
    extra_df2_cols = [
        name for c, name in second_names.items()
        if c not in from_to_into and name not in df1_raw.columns
    ]
    if union_columns:
        target_cols.extend(extra_df2_cols)

    # Index configured column specs by into_ column for scorer-aware conflict checks
    col_spec_by_into: dict[str, dict] = {col["into_"].lower(): col for col in columns}

    conflicts: list[dict] = []
    reconciled_rows: list[dict] = []
    matched_first: set[int] = set()
    matched_second: set[int] = set()
    one_sided_missing_by_col: dict[str, int] = {}

    unknown_rules = sorted(set(raw_rules) - set(target_cols))
    if unknown_rules:
        raise ValueError(f"reconcile.field_rules names unknown columns: {', '.join(unknown_rules)}.")

    # Comparing the sources' own record ids would report every pair as a conflict.
    record_id_col = first_id_col if first_id_col == second_id_col and first_id_col not in col_spec_by_into else None
    geo_by_longitude = {
        col["similarity"]["longitude"]["into_"].lower(): col
        for col in columns
        if col["similarity"].get("longitude")
    }
    joined_pairs = _best_one_to_one(pair_decisions)
    into_to_from = {into: from_ for from_, into in from_to_into.items()}
    shared_columns = [
        (into, into_to_from.get(into, into))
        for into in df1_raw.columns
        if into in into_to_from or (into in df2_raw.columns and into not in from_to_into)
    ]

    # Deduplicate pair_decisions by (first_index, second_index), prioritising merged pairs
    seen_pairs: set[tuple[int, int]] = set()
    ordered_decisions = sorted(
        pair_decisions,
        key=lambda d: (0 if d.get("merged") else 1, d.get("first_index", 0), d.get("second_index", 0)),
    )

    for pair_ord, dec in enumerate(ordered_decisions):
        p1, p2 = int(dec["first_index"]), int(dec["second_index"])
        if (p1, p2) in seen_pairs:
            continue
        seen_pairs.add((p1, p2))

        is_merged = (p1, p2) in joined_pairs
        bucket = str(dec.get("bucket", ""))
        should_audit = bool(dec.get("merged")) or (include_potential and bucket == "potential")
        if not is_merged and not should_audit:
            continue

        r1 = df1_raw.iloc[p1]
        r2 = df2_raw.iloc[p2]
        r2_mapped = r2.rename(second_names)
        match_score = dec.get("match_probability", dec.get("reference_score"))

        pair_conflict_count = 0
        if should_audit:
            # Check all columns shared after mapping (configured columns + identical-name columns)
            audit_into_cols = list(
                dict.fromkeys(
                    list(from_to_into.values())
                    + [c for c in df1_raw.columns if c in df2_raw.columns and c not in from_to_into]
                )
            )
            inv_map = {v: k for k, v in from_to_into.items()}
            for into_c in audit_into_cols:
                from_c = inv_map.get(into_c, into_c)
                if into_c not in df1_raw.columns or from_c not in df2_raw.columns or into_c == record_id_col:
                    continue
                val1 = r1[into_c]
                val2 = r2[from_c]
                b1, b2 = _is_blank_cell(val1), _is_blank_cell(val2)
                if b1 and b2:
                    continue
                if b1 != b2:
                    if is_merged:
                        one_sided_missing_by_col[into_c] = one_sided_missing_by_col.get(into_c, 0) + 1
                    continue

                spec = col_spec_by_into.get(into_c)
                scorer = spec["similarity"].get("scorer", "qratio") if spec else "qratio"

                geo_col = geo_by_longitude.get(into_c)
                if geo_col is not None and into_c not in col_spec_by_into:
                    distance = column_distance_fn(geo_col, r2, r1)
                    if distance is not None and distance <= float(geo_col["similarity"].get("within", 0.0)):
                        continue
                is_identifier = is_identifier_column(spec or {"into_": into_c})
                same_identifier = is_identifier and normalise_identifier(val1) == normalise_identifier(val2)

                conflict_type: str | None = None
                metric_val: float | None = None

                # No distance when a value is not a number or half a coordinate is missing; the
                # values themselves are still compared below.
                dist = (
                    column_distance_fn(spec, r2, r1)
                    if spec is not None and scorer in ("numeric", "geo")
                    else None
                )
                if dist is not None:
                    if dist > float(spec["similarity"].get("within", 0.0)):
                        conflict_type = f"{scorer}_conflict"
                        metric_val = round(float(dist), 4)
                else:
                    # Compare numeric-looking fields (e.g. citation counts) numerically if both parse
                    n1, n2 = _as_float(val1), _as_float(val2)
                    if n1 is not None and n2 is not None and str(val1).strip() != str(val2).strip():
                        if n1 != n2:
                            conflict_type = "numeric_conflict"
                            metric_val = round(abs(n1 - n2), 4)
                    elif str(val1).strip() != str(val2).strip():
                        norm1 = utils.default_process(str(val1))
                        norm2 = utils.default_process(str(val2))
                        if norm1 == norm2 or same_identifier:
                            if include_formatting:
                                conflict_type = "formatting_or_case_only"
                                metric_val = 100.0
                        else:
                            q = float(fuzz.QRatio(str(val2), str(val1), processor=utils.default_process))
                            conflict_type = "value_conflict"
                            metric_val = round(q, 2)

                if conflict_type is not None:
                    pair_conflict_count += 1
                    conflicts.append(
                        {
                            "pair_order": pair_ord,
                            "bucket": bucket,
                            "merged": is_merged,
                            "match_score": match_score,
                            "first_index": p1,
                            "second_index": p2,
                            "first_id": dec.get("first_id"),
                            "second_id": dec.get("second_id"),
                            "into_column": into_c,
                            "from_column": from_c,
                            "first_value": val1,
                            "second_value": val2,
                            "conflict_type": conflict_type,
                            "similarity_or_distance": metric_val,
                        }
                    )

        if is_merged:
            matched_first.add(p1)
            matched_second.add(p2)

            if prefer == "first":
                first_wins = True
            elif prefer == "second":
                first_wins = False
            else:
                first_wins = _count_non_blank(r1, [i for i, _ in shared_columns]) >= _count_non_blank(
                    r2, [f for _, f in shared_columns]
                )

            default_rule = "first" if first_wins else "second"
            out_row: dict[str, Any] = {}
            for col_name in target_cols:
                v1 = r1[col_name] if col_name in r1.index else None
                v2 = r2_mapped[col_name] if col_name in r2_mapped.index else None
                rule = raw_rules.get(col_name, default_rule)
                out_row[col_name] = _resolve_cell_value(v1, v2, rule, first_wins)

            for lon, geo_col in geo_by_longitude.items():
                lat = geo_col["into_"].lower()
                rule = raw_rules.get(lat, default_rule)
                first_leads = first_wins if rule in ("max", "min") else rule == "first"
                rows = [r1, r2_mapped] if first_leads else [r2_mapped, r1]
                out_row[lat], out_row[lon] = _coordinates(rows, lat, lon)

            out_row["_tesci_source"] = "both"
            out_row["_tesci_first_id"] = dec.get("first_id")
            out_row["_tesci_second_id"] = dec.get("second_id")
            out_row["_tesci_match_score"] = match_score
            out_row["_tesci_conflict_count"] = pair_conflict_count
            reconciled_rows.append(out_row)

    # Append unmatched singletons from df1 and df2 so no unique work is lost
    for p1 in range(len(df1_raw)):
        if p1 in matched_first:
            continue
        r1 = df1_raw.iloc[p1]
        out_row = {col_name: (None if _is_blank_cell(r1.get(col_name)) else r1.get(col_name)) for col_name in target_cols}
        out_row["_tesci_source"] = "first"
        out_row["_tesci_first_id"] = r1.get(first_id_col) if first_id_col else None
        out_row["_tesci_second_id"] = None
        out_row["_tesci_match_score"] = None
        out_row["_tesci_conflict_count"] = 0
        reconciled_rows.append(out_row)

    for p2 in range(len(df2_raw)):
        if p2 in matched_second:
            continue
        r2 = df2_raw.iloc[p2]
        r2_mapped = r2.rename(second_names)
        out_row = {}
        for col_name in target_cols:
            if col_name in r2_mapped.index:
                v2 = r2_mapped[col_name]
                out_row[col_name] = None if _is_blank_cell(v2) else v2
            else:
                out_row[col_name] = None
        out_row["_tesci_source"] = "second"
        out_row["_tesci_first_id"] = None
        out_row["_tesci_second_id"] = r2.get(second_id_col) if second_id_col else None
        out_row["_tesci_match_score"] = None
        out_row["_tesci_conflict_count"] = 0
        reconciled_rows.append(out_row)

    conflict_cols = [
        "pair_order", "bucket", "merged", "match_score",
        "first_index", "second_index", "first_id", "second_id",
        "into_column", "from_column", "first_value", "second_value",
        "conflict_type", "similarity_or_distance",
    ]
    conflicts_df = pd.DataFrame(conflicts, columns=conflict_cols)
    reconciled_df = pd.DataFrame(reconciled_rows)
    summary = {
        "reconciled_total_rows": len(reconciled_df),
        "reconciled_merged_pairs": len(matched_first),
        "merged_pairs_kept_separate": len(
            {(int(d["first_index"]), int(d["second_index"])) for d in pair_decisions if d.get("merged")}
            - joined_pairs
        ),
        "reconciled_first_singletons": len(df1_raw) - len(matched_first),
        "reconciled_second_singletons": len(df2_raw) - len(matched_second),
        "conflict_paradata_rows": len(conflicts_df),
        "one_sided_missing_coalesced_by_column": one_sided_missing_by_col,
    }
    return reconciled_df, conflicts_df, summary
