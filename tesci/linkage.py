"""Statistical record linkage, active-band selection, and 1-to-1 bipartite assignment.

Implements Stage-1 linkage without adding external runtime dependencies beyond ``numpy``,
``pandas``, and ``rapidfuzz``:

1. Candidate generation: symmetric bidirectional ``top_k`` retrieval on the reference
   column plus optional exact-key blocking (e.g., normalised DOI or laboratory code).
2. Zero-label Fellegi-Sunter Expectation-Maximisation (EM): discretises configured
   ``qratio``, ``numeric``, and ``geo`` column comparisons into comparison levels with
   Missing-At-Random neutral weights on blank values, estimates ``m`` and ``u``
   probabilities without training labels, and computes posterior match probabilities
   plus Shannon entropy for active-band query selection.
3. Few-label / supervised linear matcher (``learned``): L2-regularised logistic
   regression over continuous similarity scores, missingness indicators, and exact-ID
   indicators, solved via damped Newton-Raphson (IRLS) in pure ``numpy`` and serialised
   as a compact JSON coefficient artifact.
4. Global 1-to-1 bipartite assignment: connected-component decomposition paired with an
   exact Kuhn-Munkres (Hungarian) maximum-weight bipartite solver so each record in
   source 1 links to at most one record in source 2.

A table can also be linked against itself (``self_dedup``): each unordered pair of distinct
rows is a candidate once, and linked rows are grouped into duplicate clusters.
"""

from __future__ import annotations

from dataclasses import dataclass
from itertools import combinations
import json
import logging
import math
from pathlib import Path
import re
from typing import Any

import numpy as np
import pandas as pd
from rapidfuzz import fuzz, process, utils

logger = logging.getLogger(__name__)

# Groups of identical or merged rows larger than this are not compared pair by pair: the work
# grows with the square of the group, and a title like "Editorial" can link thousands of rows.
MAX_FULLY_COMPARED = 50

# Below this share of matches, the label-free match class starts to absorb pairs that agree on a
# single common value.
LOW_PREVALENCE = 0.25

DECISION_METHODS = ("threshold", "fellegi_sunter", "learned")


def _is_blank_val(value: Any) -> bool:
    if value is None or pd.isna(value):
        return True
    return str(value).strip().lower() in ("", "nan", "none")


def normalise_identifier(value: Any) -> str | None:
    """Canonicalise an identifier such as a DOI or authority code for exact blocking/equality."""
    if _is_blank_val(value):
        return None
    text = str(value).strip().lower()
    text = re.sub(r"^(?:(?:https?://)?(?:dx\.)?doi\.org/|doi:\s*)", "", text)
    # pandas reads an integer column with blanks as floats, so 123 arrives as "123.0".
    text = re.sub(r"^(\d+)\.0$", r"\1", text)
    text = text.rstrip(" .")
    return text or None


def is_identifier_column(column: dict) -> bool:
    """Whether a configured column holds identifiers, to be compared after normalisation."""
    return bool(column.get("is_identifier")) or _slug(column["into_"]) == "doi"


def missing_columns(
    df1: pd.DataFrame, df2: pd.DataFrame, columns: list[dict], decision: dict | None = None
) -> list[str]:
    """Describe every configured column name that its source does not have."""
    pairs = []
    for column in columns:
        pairs.append((column["from_"], column["into_"]))
        longitude = column["similarity"].get("longitude")
        if longitude:
            pairs.append((longitude["from_"], longitude["into_"]))
    pairs += [(c["from_"], c["into_"]) for c in (decision or {}).get("exact_blocking_columns") or []]
    missing = [f'"{into}" (into_, first source)' for _, into in pairs if into.lower() not in df1.columns]
    missing += [f'"{from_}" (from_, second source)' for from_, _ in pairs if from_.lower() not in df2.columns]
    return list(dict.fromkeys(missing))


def validate_decision_config(decision: dict | None, columns: list[dict]) -> None:
    """Validate ``join.similarity_config.merge.decision`` before reading data."""
    if not decision:
        return
    if not isinstance(decision, dict):
        raise ValueError('"decision" configuration must be a mapping.')
    method = decision.get("method", "threshold")
    if method not in DECISION_METHODS:
        raise ValueError(
            f'Unknown decision method "{method}". Use one of {", ".join(DECISION_METHODS)}.'
        )
    top_k = decision.get("top_k", 1)
    if isinstance(top_k, bool) or not isinstance(top_k, int) or top_k < 1:
        raise ValueError('"decision.top_k" must be an integer of 1 or more.')
    threshold = decision.get("threshold", 0.5)
    if isinstance(threshold, bool) or not isinstance(threshold, (int, float)) or not (0.0 < threshold <= 1.0):
        raise ValueError('"decision.threshold" must be a probability in (0, 1].')
    pot_threshold = decision.get("potential_threshold", min(0.2, threshold))
    if (
        isinstance(pot_threshold, bool)
        or not isinstance(pot_threshold, (int, float))
        or not (0.0 <= pot_threshold <= threshold)
    ):
        raise ValueError('"decision.potential_threshold" must be a number in [0, threshold].')
    if method == "learned":
        has_weights = isinstance(decision.get("weights"), dict)
        has_model = bool(decision.get("model_path"))
        has_labels = bool(decision.get("labels_path"))
        if not (has_weights or has_model or has_labels):
            raise ValueError(
                'Decision method "learned" requires one of "weights", "model_path", or "labels_path".'
            )
    col_Check = decision.get("exact_blocking_columns") or []
    if not isinstance(col_Check, list):
        raise ValueError('"decision.exact_blocking_columns" must be a list of {from_, into_} mappings.')
    for entry in col_Check:
        if not isinstance(entry, dict) or not {"from_", "into_"} <= set(entry.keys()):
            raise ValueError('Each entry in "decision.exact_blocking_columns" needs "from_" and "into_".')
    if not isinstance(decision.get("self_dedup", False), bool):
        raise ValueError('"decision.self_dedup" must be yes or no.')


# ---------------------------------------------------------------------------
# 1. Candidate Retrieval (Symmetric Top-k + Exact Identifier Blocking)
# ---------------------------------------------------------------------------


def generate_candidate_pairs(
    df1: pd.DataFrame,
    df2: pd.DataFrame,
    reference_column: dict,
    top_k: int = 1,
    exact_blocking_columns: list[dict] | None = None,
    self_dedup: bool = False,
) -> list[tuple[int, int, float]]:
    """Generate unique ``(first_pos, second_pos, reference_score)`` candidate pairs.

    Combines symmetric bidirectional ``top_k`` retrieval on the reference column
    (ignoring blank values on both sides) with optional exact normalised identifier
    blocking (such as DOI equality).

    With ``self_dedup``, ``df1`` and ``df2`` are the same table: a row is never paired with
    itself, and every pair is returned once with ``first_pos < second_pos``.
    """
    into_col = reference_column["into_"]
    from_col = reference_column["from_"]

    first_valid_mask = ~df1[into_col].map(_is_blank_val)
    second_valid_mask = ~df2[from_col].map(_is_blank_val)

    # Keep positional indices (0..len-1) rather than DataFrame index labels so dropped
    # duplicate rows never cause iloc/loc mismatches.
    first_positions = np.flatnonzero(first_valid_mask.to_numpy())
    second_positions = np.flatnonzero(second_valid_mask.to_numpy())

    first_choices = {int(pos): df1.iloc[int(pos)][into_col] for pos in first_positions}
    second_choices = {int(pos): df2.iloc[int(pos)][from_col] for pos in second_positions}

    best_ref_score: dict[tuple[int, int], float] = {}

    if self_dedup:
        # Neighbours are ranked by distinct value: with rows, several identical ones could fill
        # top_k and hide the true duplicate behind the first of them.
        rows_with: dict[str, list[int]] = {}
        for pos, value in first_choices.items():
            rows_with.setdefault(utils.default_process(str(value)), []).append(pos)
        for value, rows in rows_with.items():
            if len(rows) > MAX_FULLY_COMPARED:
                logger.warning(
                    '%d rows share the reference value "%s"; each is compared only with the first. '
                    "Add exact_blocking_columns to compare more of them.",
                    len(rows),
                    value,
                )
                same = [(rows[0], other) for other in rows[1:]]
                rows_with[value] = rows[:1]
            else:
                same = list(combinations(rows, 2))
            best_ref_score.update((pair, 100.0) for pair in same if value)
        values = list(rows_with)
        for i, value in enumerate(values):
            hits = process.extract(value, values, scorer=fuzz.QRatio, processor=None, limit=top_k + 1)
            for other, sc, _ in [hit for hit in hits if hit[2] != i][:top_k]:
                for a in rows_with[value]:
                    for b in rows_with[other]:
                        best_ref_score[(min(a, b), max(a, b))] = float(sc)
    elif first_choices and second_choices:
        for pos2, query2 in second_choices.items():
            hits = process.extract(
                query2,
                first_choices,
                scorer=fuzz.QRatio,
                processor=utils.default_process,
                limit=top_k,
            )
            for _, sc, pos1 in hits:
                pair = (int(pos1), int(pos2))
                if sc > best_ref_score.get(pair, -1.0):
                    best_ref_score[pair] = float(sc)

        for pos1, query1 in first_choices.items():
            hits = process.extract(
                query1,
                second_choices,
                scorer=fuzz.QRatio,
                processor=utils.default_process,
                limit=top_k,
            )
            for _, sc, pos2 in hits:
                pair = (int(pos1), int(pos2))
                if sc > best_ref_score.get(pair, -1.0):
                    best_ref_score[pair] = float(sc)

    for block_col in exact_blocking_columns or []:
        b_into = block_col["into_"].lower()
        b_from = block_col["from_"].lower()
        if b_into not in df1.columns or b_from not in df2.columns:
            continue
        idx1: dict[str, list[int]] = {}
        for pos1 in range(len(df1)):
            key = normalise_identifier(df1.iloc[pos1][b_into])
            if key is not None:
                idx1.setdefault(key, []).append(pos1)
        for pos2 in range(len(df2)):
            key = normalise_identifier(df2.iloc[pos2][b_from])
            if key is not None and key in idx1:
                v2 = df2.iloc[pos2][from_col]
                for pos1 in idx1[key]:
                    if self_dedup and pos1 >= pos2:
                        continue
                    pair = (pos1, pos2)
                    if pair not in best_ref_score:
                        v1 = df1.iloc[pos1][into_col]
                        if _is_blank_val(v1) or _is_blank_val(v2):
                            sc = 0.0
                        else:
                            sc = float(fuzz.QRatio(v2, v1, processor=utils.default_process))
                        best_ref_score[pair] = sc

    return [(p1, p2, sc) for (p1, p2), sc in sorted(best_ref_score.items())]


# ---------------------------------------------------------------------------
# 2. Pair Feature Extraction & Fellegi-Sunter Comparison Discretisation
# ---------------------------------------------------------------------------


def _slug(name: str) -> str:
    return re.sub(r"[\W_]+", "_", name.strip().lower()).strip("_")


def extract_pair_features_and_levels(
    df1: pd.DataFrame,
    df2: pd.DataFrame,
    candidates: list[tuple[int, int, float]],
    columns: list[dict],
    column_distance_fn,
) -> tuple[pd.DataFrame, np.ndarray, list[int], list[str], list[str]]:
    """Compute continuous features for logistic regression and discrete levels for Fellegi-Sunter.

    Returns ``(features_df, X_disc, n_levels, fs_field_names, feature_names)``.
    """
    n = len(candidates)
    first_idx = np.array([c[0] for c in candidates], dtype=int)
    second_idx = np.array([c[1] for c in candidates], dtype=int)
    ref_scores = np.array([c[2] for c in candidates], dtype=float)

    feat_data: dict[str, np.ndarray] = {
        "first_index": first_idx,
        "second_index": second_idx,
        "reference_score": ref_scores,
    }
    feature_names: list[str] = []
    disc_cols: list[np.ndarray] = []
    n_levels: list[int] = []
    fs_names: list[str] = []

    # Move reference column first in FS comparisons so component orientation always checks index 0
    ordered_cols = sorted(columns, key=lambda c: 0 if c.get("is_reference") else 1)
    used_slugs: dict[str, int] = {}

    for col in ordered_cols:
        into_c = col["into_"]
        from_c = col["from_"]
        sim = col["similarity"]
        scorer = sim.get("scorer", "qratio")
        slug = _slug(into_c)
        used_slugs[slug] = used_slugs.get(slug, 0) + 1
        if used_slugs[slug] > 1:
            slug = f"{slug}_{used_slugs[slug]}"

        ratios_or_sim = np.zeros(n, dtype=float)
        missing_arr = np.zeros(n, dtype=float)
        lvl_arr = np.full(n, -1, dtype=int)

        is_exact_id_col = bool(
            col.get("is_identifier")
            or slug == "doi"
            or (scorer == "qratio" and sim.get("above") == 100 and sim.get("cutoff") == 100 and "doi" in slug)
        )
        exact_id_arr = np.zeros(n, dtype=float) if is_exact_id_col else None
        both_pres_arr = np.zeros(n, dtype=float) if is_exact_id_col else None

        if scorer == "qratio":
            above = float(sim.get("above", 90))
            cutoff = float(sim.get("cutoff", 70))
            binary_exact = above >= 100.0 and cutoff >= 100.0

            for idx, (p1, p2, _) in enumerate(candidates):
                v1 = df1.iloc[p1][into_c] if into_c in df1.columns else None
                v2 = df2.iloc[p2][from_c] if from_c in df2.columns else None
                b1, b2 = _is_blank_val(v1), _is_blank_val(v2)
                if b1 or b2:
                    missing_arr[idx] = 1.0
                    ratios_or_sim[idx] = 0.0
                    lvl_arr[idx] = -1
                else:
                    if is_exact_id_col:
                        n1, n2 = normalise_identifier(v1), normalise_identifier(v2)
                        both_pres_arr[idx] = 1.0
                        is_eq = float(n1 is not None and n1 == n2)
                        exact_id_arr[idx] = is_eq
                        r = 100.0 if is_eq else float(fuzz.QRatio(str(v2), str(v1), processor=utils.default_process))
                    else:
                        r = float(fuzz.QRatio(str(v2), str(v1), processor=utils.default_process))
                    ratios_or_sim[idx] = r
                    if binary_exact:
                        lvl_arr[idx] = 1 if r >= 100.0 else 0
                    else:
                        if r >= 100.0:
                            lvl_arr[idx] = 3
                        elif r >= above:
                            lvl_arr[idx] = 2
                        elif r >= cutoff:
                            lvl_arr[idx] = 1
                        else:
                            lvl_arr[idx] = 0

            disc_cols.append(lvl_arr)
            n_levels.append(2 if binary_exact else 4)
            fs_names.append(slug)
        else:
            within = float(sim["within"])
            at_most = sim.get("at_most")
            scale = max(within, float(at_most) if at_most is not None else 0.0, 1.0)
            has_at_most = at_most is not None and float(at_most) > within

            for idx, (p1, p2, _) in enumerate(candidates):
                dist = column_distance_fn(col, df2.iloc[p2], df1.iloc[p1])
                if dist is None:
                    missing_arr[idx] = 1.0
                    ratios_or_sim[idx] = 0.0
                    lvl_arr[idx] = -1
                else:
                    # Smooth [0, 100] similarity decay for linear scorer
                    ratios_or_sim[idx] = 100.0 / (1.0 + dist / scale)
                    if has_at_most:
                        if dist == 0:
                            lvl_arr[idx] = 3
                        elif dist <= within:
                            lvl_arr[idx] = 2
                        elif dist <= float(at_most):
                            lvl_arr[idx] = 1
                        else:
                            lvl_arr[idx] = 0
                    else:
                        if dist == 0:
                            lvl_arr[idx] = 2
                        elif dist <= within:
                            lvl_arr[idx] = 1
                        else:
                            lvl_arr[idx] = 0

            disc_cols.append(lvl_arr)
            n_levels.append(4 if has_at_most else 3)
            fs_names.append(slug)

        miss_key = f"miss_{slug}"
        ratio_key = f"ratio_{slug}"
        feat_data[miss_key] = missing_arr
        feat_data[ratio_key] = ratios_or_sim
        feature_names.extend([miss_key, ratio_key])

        if is_exact_id_col:
            ex_key = f"{slug}_exact"
            bp_key = f"{slug}_both_present"
            feat_data[ex_key] = exact_id_arr
            feat_data[bp_key] = both_pres_arr
            feature_names.extend([ex_key, bp_key])

    X_disc = np.column_stack(disc_cols) if disc_cols else np.empty((n, 0), dtype=int)
    return pd.DataFrame(feat_data), X_disc, n_levels, fs_names, feature_names


# ---------------------------------------------------------------------------
# 3. Zero-Label Fellegi-Sunter EM & Active-Band Entropy Selection
# ---------------------------------------------------------------------------


def fit_fellegi_sunter_em(
    X_disc: np.ndarray,
    n_levels: list[int],
    max_iter: int = 400,
    tol: float = 1e-8,
    alpha: float = 1.0,
    n_restarts: int = 5,
    seed: int = 42,
) -> dict:
    """Unsupervised 2-class Fellegi-Sunter EM in pure NumPy.

    Missing comparisons (``-1``) contribute zero log-weight under Missing-At-Random.
    Component label symmetry is broken without supervision by taking the class with the
    higher expected agreement across all fields as the match class.
    """
    n, n_fields = X_disc.shape
    if n == 0 or n_fields == 0:
        return {"pi": 0.5, "m_probs": [], "u_probs": [], "iterations": 0, "log_likelihood": 0.0}

    rng = np.random.default_rng(seed)
    best_model: dict | None = None

    for restart in range(n_restarts):
        if restart == 0:
            norm_score = np.zeros(n, dtype=float)
            cnt = np.zeros(n, dtype=float)
            for j, L in enumerate(n_levels):
                obs = X_disc[:, j] >= 0
                norm_score[obs] += X_disc[obs, j] / max(L - 1, 1)
                cnt[obs] += 1.0
            avg = norm_score / np.maximum(cnt, 1.0)
            med = float(np.median(avg))
            hi = avg > med if np.any(avg > med) else avg >= med
            gamma = np.clip(0.1 + 0.8 * hi.astype(float), 0.05, 0.95)
        else:
            gamma = rng.uniform(0.15, 0.85, size=n)

        prev_ll = -np.inf
        it = 0
        m_probs: list[np.ndarray] = []
        u_probs: list[np.ndarray] = []
        pi = 0.5

        for it in range(1, max_iter + 1):
            pi = float(np.clip(gamma.mean(), 1e-5, 1.0 - 1e-5))
            m_probs, u_probs = [], []
            log_m = np.zeros(n, dtype=float)
            log_u = np.zeros(n, dtype=float)

            for j, L in enumerate(n_levels):
                col = X_disc[:, j]
                obs = col >= 0
                g_obs = gamma[obs]
                u_obs = 1.0 - g_obs
                m_j = np.array([g_obs[col[obs] == lvl].sum() + alpha for lvl in range(L)], dtype=float)
                u_j = np.array([u_obs[col[obs] == lvl].sum() + alpha for lvl in range(L)], dtype=float)
                m_j /= m_j.sum()
                u_j /= u_j.sum()
                m_probs.append(m_j)
                u_probs.append(u_j)
                log_m[obs] += np.log(m_j[col[obs]])
                log_u[obs] += np.log(u_j[col[obs]])

            log_num_m = math.log(pi) + log_m
            log_num_u = math.log(1.0 - pi) + log_u
            max_log = np.maximum(log_num_m, log_num_u)
            log_denom = max_log + np.log(np.exp(log_num_m - max_log) + np.exp(log_num_u - max_log))
            ll = float(log_denom.sum())
            gamma = np.exp(log_num_m - log_denom)

            if abs(ll - prev_ll) < tol:
                break
            prev_ll = ll

        # The match class is the one whose fields agree more on average. Comparing only the top
        # level is not enough: when no pair reaches it, it holds nothing but smoothing mass.
        gain = sum(
            float((m_j - u_j) @ np.arange(len(m_j))) / max(len(m_j) - 1, 1)
            for m_j, u_j in zip(m_probs, u_probs)
        )
        if gain < 0:
            pi = 1.0 - pi
            m_probs, u_probs = u_probs, m_probs

        if best_model is None or prev_ll > best_model["log_likelihood"]:
            best_model = {
                "pi": pi,
                "m_probs": m_probs,
                "u_probs": u_probs,
                "iterations": it,
                "log_likelihood": float(prev_ll),
            }

    assert best_model is not None
    if n * min(best_model["pi"], 1.0 - best_model["pi"]) < 1.0:
        logger.warning(
            "Fellegi-Sunter put all %d candidate pairs in one class, so it could not tell matches "
            "from non-matches. Compare more columns or records, or use another decision method.",
            n,
        )
    elif best_model["pi"] < LOW_PREVALENCE:
        logger.warning(
            "Fellegi-Sunter estimates that only %.0f%% of the candidate pairs match. Without labels "
            "it is unreliable when matches are this rare: raise decision.threshold to 0.95, or label "
            "some pairs and use the learned method.",
            100 * best_model["pi"],
        )
    return best_model


def predict_fellegi_sunter(
    X_disc: np.ndarray,
    model: dict,
    pi_override: float | None = None,
) -> tuple[np.ndarray, np.ndarray]:
    """Return ``(posterior_probabilities, log_likelihood_ratios)`` for ``X_disc``."""
    n = X_disc.shape[0]
    if n == 0:
        return np.empty(0, dtype=float), np.empty(0, dtype=float)
    log_m = np.zeros(n, dtype=float)
    log_u = np.zeros(n, dtype=float)
    for j, (m_j, u_j) in enumerate(zip(model["m_probs"], model["u_probs"])):
        col = X_disc[:, j]
        obs = col >= 0
        log_m[obs] += np.log(np.asarray(m_j)[col[obs]])
        log_u[obs] += np.log(np.asarray(u_j)[col[obs]])
    llr = log_m - log_u
    pi = float(np.clip(model["pi"] if pi_override is None else pi_override, 1e-5, 1.0 - 1e-5))
    logit_post = llr + math.log(pi / (1.0 - pi))
    post = 1.0 / (1.0 + np.exp(-np.clip(logit_post, -40.0, 40.0)))
    # A fit on few pairs can put everything in the match class. Disagreeing on every field that
    # can be compared is never evidence for a match.
    post[(X_disc >= 0).any(axis=1) & (X_disc <= 0).all(axis=1)] = 0.0
    return post, llr


def binary_entropy(probs: np.ndarray) -> np.ndarray:
    """Binary Shannon entropy in bits ``H(p) in [0, 1]``; peaks at 1.0 when ``p = 0.5``."""
    p = np.clip(np.asarray(probs, dtype=float), 1e-12, 1.0 - 1e-12)
    return -(p * np.log2(p) + (1.0 - p) * np.log2(1.0 - p))


def select_active_band_indices(
    probs: np.ndarray,
    n_labels: int,
    uncertainty_share: float = 0.5,
    seed: int = 42,
) -> np.ndarray:
    """Select ``n_labels`` informative candidate-pair indices for few-label training.

    Combines top-entropy uncertain pairs from 0-label Fellegi-Sunter (``uncertainty_share``,
    default 50%) with stratified coverage across the remaining probability range so both
    anchor positives/negatives and boundary cases are represented even at low prevalence.
    """
    n = len(probs)
    if n_labels >= n:
        return np.arange(n, dtype=int)
    rng = np.random.default_rng(seed)
    ent = binary_entropy(probs)
    n_unc = int(round(n_labels * uncertainty_share))
    unc_order = np.argsort(-ent, kind="mergesort")
    chosen_unc = unc_order[:n_unc]

    rem_mask = np.ones(n, dtype=bool)
    rem_mask[chosen_unc] = False
    rem_idx = np.flatnonzero(rem_mask)
    n_strat = n_labels - len(chosen_unc)

    if n_strat <= 0 or len(rem_idx) == 0:
        return np.sort(chosen_unc)

    # Stratified quantile sampling across posterior probability on remaining pairs
    rem_order = rem_idx[np.argsort(probs[rem_idx], kind="mergesort")]
    bins = np.array_split(rem_order, min(n_strat, len(rem_order)))
    strat_picks: list[int] = []
    for b in bins:
        if len(b) > 0:
            strat_picks.append(int(rng.choice(b)))
    if len(strat_picks) < n_strat:
        still_left = np.setdiff1d(rem_order, np.array(strat_picks, dtype=int), assume_unique=True)
        extra = rng.choice(still_left, size=min(n_strat - len(strat_picks), len(still_left)), replace=False)
        strat_picks.extend(int(x) for x in extra)

    return np.sort(np.concatenate([chosen_unc, np.array(strat_picks[:n_strat], dtype=int)]))


# ---------------------------------------------------------------------------
# 4. Pure-NumPy Standardized L2 Logistic Regression ("learned" Scorer)
# ---------------------------------------------------------------------------


@dataclass
class LearnedModel:
    """Compact linear linkage rule over standardised comparison features."""

    feature_names: list[str]
    coef: list[float]
    intercept: float
    mean: list[float]
    scale: list[float]
    l2_penalty: float = 1.0

    def predict_proba(self, features_df: pd.DataFrame) -> np.ndarray:
        missing = [f for f in self.feature_names if f not in features_df.columns]
        if missing:
            raise ValueError(f"Feature table lacks columns required by LearnedModel: {missing}")
        if len(features_df) == 0:
            return np.empty(0, dtype=float)
        X = features_df[self.feature_names].to_numpy(dtype=float)
        mu = np.asarray(self.mean, dtype=float)
        sc = np.where(np.asarray(self.scale, dtype=float) == 0.0, 1.0, np.asarray(self.scale, dtype=float))
        Xs = (X - mu) / sc
        logits = Xs @ np.asarray(self.coef, dtype=float) + float(self.intercept)
        return 1.0 / (1.0 + np.exp(-np.clip(logits, -40.0, 40.0)))

    def to_dict(self) -> dict:
        return {
            "format": "tesci-learned-logistic-v1",
            "feature_names": list(self.feature_names),
            "coef": [round(float(c), 8) for c in self.coef],
            "intercept": round(float(self.intercept), 8),
            "mean": [round(float(m), 8) for m in self.mean],
            "scale": [round(float(s), 8) for s in self.scale],
            "l2_penalty": float(self.l2_penalty),
        }

    @classmethod
    def from_dict(cls, payload: dict) -> "LearnedModel":
        names = list(payload["feature_names"])
        k = len(names)
        mean = list(payload.get("mean", [0.0] * k))
        scale = list(payload.get("scale", [1.0] * k))
        return cls(
            feature_names=names,
            coef=[float(x) for x in payload["coef"]],
            intercept=float(payload.get("intercept", 0.0)),
            mean=[float(x) for x in mean],
            scale=[float(x) if float(x) != 0.0 else 1.0 for x in scale],
            l2_penalty=float(payload.get("l2_penalty", 1.0)),
        )

    @classmethod
    def from_inline_weights(cls, weights: dict[str, float], intercept: float = 0.0) -> "LearnedModel":
        names = list(weights.keys())
        return cls(
            feature_names=names,
            coef=[float(weights[n]) for n in names],
            intercept=float(intercept),
            mean=[0.0] * len(names),
            scale=[1.0] * len(names),
            l2_penalty=0.0,
        )

    def save(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(self.to_dict(), indent=2), encoding="utf-8")

    @classmethod
    def load(cls, path: Path) -> "LearnedModel":
        return cls.from_dict(json.loads(path.read_text(encoding="utf-8")))


def fit_logistic_regression(
    features_df: pd.DataFrame,
    feature_names: list[str],
    y: np.ndarray,
    l2_penalty: float = 1.0,
    max_iter: int = 100,
    tol: float = 1e-8,
) -> LearnedModel:
    """Fit standardised L2-regularised logistic regression via damped Newton-Raphson (IRLS).

    Optimises ``sum_i log(1 + exp(-y_i (w^T x_i + b))) + 0.5 * l2_penalty * ||w||_2^2``
    (matching ``StandardScaler`` + ``sklearn.linear_model.LogisticRegression(C=1/l2_penalty)``)
    without requiring ``scikit-learn`` at runtime.
    """
    y_arr = np.asarray(y, dtype=float)
    if len(y_arr) == 0:
        raise ValueError("Cannot train LearnedModel on zero labelled pairs.")
    if len(np.unique(y_arr)) < 2:
        raise ValueError("Training labels must contain at least one duplicate (1) and one non-duplicate (0).")

    X = features_df[feature_names].to_numpy(dtype=float)
    mean = X.mean(axis=0)
    scale = X.std(axis=0, ddof=0)
    safe_scale = np.where(scale == 0.0, 1.0, scale)
    Xs = (X - mean) / safe_scale

    n, d = Xs.shape
    Xb = np.column_stack([Xs, np.ones(n, dtype=float)])
    reg = np.diag(np.append(np.full(d, float(l2_penalty)), 0.0))
    theta = np.zeros(d + 1, dtype=float)

    def loss(th: np.ndarray) -> float:
        z = Xb @ th
        # Stable binary cross-entropy: max(z, 0) - z*y + log(1 + exp(-|z|))
        ce = np.maximum(z, 0.0) - z * y_arr + np.log1p(np.exp(-np.abs(z)))
        return float(ce.sum() + 0.5 * l2_penalty * np.dot(th[:d], th[:d]))

    cur_loss = loss(theta)
    for _ in range(max_iter):
        z = np.clip(Xb @ theta, -35.0, 35.0)
        p = 1.0 / (1.0 + np.exp(-z))
        grad = Xb.T @ (p - y_arr) + reg @ theta
        if float(np.max(np.abs(grad))) < tol:
            break
        w = np.maximum(p * (1.0 - p), 1e-9)
        H = (Xb.T * w) @ Xb + reg
        try:
            step = np.linalg.solve(H, grad)
        except np.linalg.LinAlgError:
            step = np.linalg.lstsq(H, grad, rcond=None)[0]

        # Backtracking line search guarantees monotone convergence
        step_size = 1.0
        while step_size >= 1e-6:
            cand_theta = theta - step_size * step
            cand_loss = loss(cand_theta)
            if cand_loss <= cur_loss + 1e-12:
                theta = cand_theta
                cur_loss = cand_loss
                break
            step_size *= 0.5
        if float(np.max(np.abs(step_size * step))) < tol:
            break

    # Zero out coefficients on constant columns cleanly
    coef = np.where(scale == 0.0, 0.0, theta[:d])
    return LearnedModel(
        feature_names=list(feature_names),
        coef=coef.tolist(),
        intercept=float(theta[d]),
        mean=mean.tolist(),
        scale=safe_scale.tolist(),
        l2_penalty=float(l2_penalty),
    )


# ---------------------------------------------------------------------------
# 5. Exact Global 1-to-1 Bipartite Assignment (Pure-Python/NumPy Kuhn-Munkres)
# ---------------------------------------------------------------------------


def _hungarian_min_cost(cost: np.ndarray) -> list[tuple[int, int]]:
    """Exact O(n^2 m) Kuhn-Munkres / Jonker-Volgenant shortest-augmenting-path solver.

    Expects ``n_rows <= n_cols`` and finds a minimum-cost assignment matching every row
    to a distinct column.
    """
    n, m = cost.shape
    u = np.zeros(n + 1, dtype=float)
    v = np.zeros(m + 1, dtype=float)
    p = np.zeros(m + 1, dtype=int)
    way = np.zeros(m + 1, dtype=int)

    for i in range(1, n + 1):
        p[0] = i
        j0 = 0
        minv = np.full(m + 1, np.inf, dtype=float)
        used = np.zeros(m + 1, dtype=bool)
        while True:
            used[j0] = True
            i0 = p[j0]
            free = ~used
            reduced = np.full(m + 1, np.inf, dtype=float)
            reduced[1:] = cost[i0 - 1] - u[i0] - v[1:]
            better = free & (reduced < minv)
            minv[better] = reduced[better]
            way[better] = j0
            j1 = int(np.argmin(np.where(free, minv, np.inf)))
            delta = minv[j1]
            # Used columns belong to distinct rows, so this indexed update hits each row once.
            u[p[used]] += delta
            v[used] -= delta
            minv[free] -= delta
            j0 = j1
            if p[j0] == 0:
                break
        while True:
            j1 = way[j0]
            p[j0] = p[j1]
            j0 = j1
            if j0 == 0:
                break

    return [(p[j] - 1, j - 1) for j in range(1, m + 1) if p[j] > 0]


def _logit(probs: np.ndarray) -> np.ndarray:
    p = np.clip(np.asarray(probs, dtype=float), 1e-12, 1.0 - 1e-12)
    return np.log(p / (1.0 - p))


def assign_one_to_one(
    first_indices: np.ndarray,
    second_indices: np.ndarray,
    scores: np.ndarray,
    threshold: float,
    similarity: np.ndarray | None = None,
) -> np.ndarray:
    """Select the most likely 1-to-1 subset of edges among candidates with ``score >= threshold``.

    Edges are weighted by log-odds above the threshold, so two doubtful pairs do not outvote a
    near-certain one the way they would if probabilities were summed.

    ``similarity``, in [0, 1], decides between edges whose scores are otherwise equal.

    Decomposes the thresholded bipartite graph into connected components first, so the cost is
    set by the largest group of linked records and not by the number of records.
    """
    n = len(scores)
    selected = np.zeros(n, dtype=bool)
    qual = np.flatnonzero(scores >= threshold)
    if len(qual) == 0:
        return selected
    log_odds = _logit(scores) - float(_logit(np.array([threshold]))[0])
    # The offset keeps an edge exactly at the threshold better than no edge.
    scores = log_odds + 1e-6 * (1.0 + (0.0 if similarity is None else np.asarray(similarity, dtype=float)))

    # Build adjacency across bipartite nodes ("1:<i1>", "2:<i2>") to isolate components
    adj: dict[tuple[int, int], list[tuple[tuple[int, int], int]]] = {}
    for edge_idx in qual:
        u = (1, int(first_indices[edge_idx]))
        v = (2, int(second_indices[edge_idx]))
        adj.setdefault(u, []).append((v, int(edge_idx)))
        adj.setdefault(v, []).append((u, int(edge_idx)))

    visited: set[tuple[int, int]] = set()
    for start in adj:
        if start in visited:
            continue
        stack = [start]
        visited.add(start)
        comp_u: list[int] = []
        comp_v: list[int] = []
        comp_edges: list[int] = []
        while stack:
            node = stack.pop()
            if node[0] == 1:
                comp_u.append(node[1])
            else:
                comp_v.append(node[1])
            for nbr, e_idx in adj[node]:
                if node[0] == 1:
                    comp_edges.append(e_idx)
                if nbr not in visited:
                    visited.add(nbr)
                    stack.append(nbr)

        # Fast path for single-edge component (most pairs!)
        if len(comp_edges) == 1:
            selected[comp_edges[0]] = True
            continue

        u_map = {uid: i for i, uid in enumerate(sorted(set(comp_u)))}
        v_map = {vid: j for j, vid in enumerate(sorted(set(comp_v)))}
        nu, nv = len(u_map), len(v_map)
        # Shift weights by M > max(w) so every matrix entry is strictly positive (preserving
        # dual feasibility u=0, v=0 in Kuhn-Munkres) while dummy columns j >= nv cost M (weight 0):
        # total cost of any matching E is nu * M - sum_{(u,v) in E} w_{u,v}.
        max_w = max(float(scores[e_idx]) for e_idx in comp_edges)
        M = max_w + 1.0
        cost = np.full((nu, nu + nv), M, dtype=float)
        # Non-existent real-column edges cost > M so dummy column (cost M) is always preferred over a non-edge
        cost[:, :nv] = M + 1e6
        best_edge: dict[tuple[int, int], int] = {}
        for e_idx in comp_edges:
            ui = u_map[int(first_indices[e_idx])]
            vj = v_map[int(second_indices[e_idx])]
            c_val = M - float(scores[e_idx])
            if c_val < cost[ui, vj]:
                cost[ui, vj] = c_val
                best_edge[(ui, vj)] = e_idx

        for r, c in _hungarian_min_cost(cost):
            if c < nv and (r, c) in best_edge:
                selected[best_edge[(r, c)]] = True

    return selected


# ---------------------------------------------------------------------------
# 6. Duplicate Clusters Within One Table
# ---------------------------------------------------------------------------


def cluster_labels(n_rows: int, edges) -> np.ndarray:
    """Label each row with the smallest row position it is connected to through ``edges``."""
    parent = list(range(n_rows))

    def find(x: int) -> int:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    for a, b in edges:
        ra, rb = find(int(a)), find(int(b))
        if ra != rb:
            parent[max(ra, rb)] = min(ra, rb)
    return np.array([find(x) for x in range(n_rows)], dtype=int)


def assign_self_dedup_clusters(
    n_rows: int,
    pairs: list[tuple[int, int]],
    scores: np.ndarray,
    threshold: float,
    one_to_one: bool = False,
    similarity: np.ndarray | None = None,
) -> np.ndarray:
    """Select which candidate ``pairs`` of a self-deduplication belong to one duplicate cluster.

    By default links are transitive: if A-B and B-C reach ``threshold``, then A-C is selected
    too, whatever its own score. With ``one_to_one`` each row joins at most one pair, taking the
    highest-scoring pairs first; ``similarity`` decides between equal scores.
    """
    qualifying = [idx for idx in range(len(pairs)) if scores[idx] >= threshold]
    selected = np.zeros(len(pairs), dtype=bool)
    if one_to_one:
        used: set[int] = set()
        ties = np.zeros(len(pairs)) if similarity is None else similarity
        for idx in sorted(qualifying, key=lambda i: (-float(scores[i]), -float(ties[i]), pairs[i])):
            if used.isdisjoint(pairs[idx]):
                selected[idx] = True
                used.update(pairs[idx])
        return selected

    labels = cluster_labels(n_rows, [pairs[idx] for idx in qualifying])
    for idx, (a, b) in enumerate(pairs):
        selected[idx] = labels[a] == labels[b]
    return selected
