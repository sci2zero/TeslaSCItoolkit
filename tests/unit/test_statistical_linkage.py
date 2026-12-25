"""Unit tests for Stage-1 statistical linkage, active-band selection, and 1-to-1 matching."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from tesci.linkage import (
    LearnedModel,
    assign_one_to_one,
    binary_entropy,
    extract_pair_features_and_levels,
    fit_fellegi_sunter_em,
    fit_logistic_regression,
    generate_candidate_pairs,
    normalise_identifier,
    predict_fellegi_sunter,
    select_active_band_indices,
    validate_decision_config,
)
from tesci.reconcile import validate_reconcile_config
from tesci.similarity import column_distance


def _sample_columns():
    return [
        {
            "from_": "title",
            "into_": "article title",
            "is_reference": True,
            "similarity": {"above": 90, "cutoff": 75, "preprocess": True},
        },
        {
            "from_": "authors",
            "into_": "authors",
            "similarity": {"above": 80, "cutoff": 40, "preprocess": True},
        },
        {
            "from_": "year",
            "into_": "publication year",
            "similarity": {"above": 100, "cutoff": 100, "preprocess": True},
        },
        {
            "from_": "doi",
            "into_": "doi",
            "is_identifier": True,
            "similarity": {"above": 100, "cutoff": 100, "preprocess": True},
        },
    ]


def test_normalise_identifier_strips_doi_url_prefixes_and_case():
    assert normalise_identifier("https://doi.org/10.1007/S11192-024-05006-6.") == "10.1007/s11192-024-05006-6"
    assert normalise_identifier("http://dx.doi.org/10.1016/J.JOI.2026.101770 ") == "10.1016/j.joi.2026.101770"
    assert normalise_identifier("nan") is None
    assert normalise_identifier(None) is None


@pytest.mark.parametrize(
    "cfg, match",
    [
        ({"method": "neural"}, "Unknown decision method"),
        ({"top_k": 0}, "top_k"),
        ({"top_k": True}, "top_k"),
        ({"threshold": 0.0}, "threshold"),
        ({"threshold": 0.5, "potential_threshold": 0.8}, "potential_threshold"),
        ({"method": "learned"}, 'requires one of "weights"'),
        ({"exact_blocking_columns": [{"from_": "doi"}]}, "exact_blocking_columns"),
    ],
)
def test_invalid_decision_configs_are_rejected(cfg, match):
    with pytest.raises(ValueError, match=match):
        validate_decision_config(cfg, _sample_columns())


@pytest.mark.parametrize(
    "cfg, match",
    [
        ({"prefer": "random"}, "Unknown reconcile.prefer"),
        ({"field_rules": {"citations": "median"}}, "unknown reconcile field rule"),
    ],
)
def test_invalid_reconcile_configs_are_rejected(cfg, match):
    with pytest.raises(ValueError, match=match):
        validate_reconcile_config(cfg)


def test_top_k_and_exact_blocking_recover_pairs_missed_at_top_1():
    """k=2 recovers a rank-2 title match; exact DOI blocking recovers a translated title."""
    df1 = pd.DataFrame(
        [
            {"article title": "Thermal Modelling of Urban Districts: A Survey", "doi": "10.1/survey"},
            {"article title": "Thermal Modelling of Urban Districts: Extensions", "doi": ""},
            {"article title": "Ispitivanje leteceg pepela u betonu", "doi": "10.1/translated"},
            {"article title": "Ispitivanje svojstava betona i maltera", "doi": ""},
            {"article title": "Fly ash applications in road construction", "doi": ""},
            {"article title": "nan", "doi": ""},
        ]
    )
    df2 = pd.DataFrame(
        [
            {"title": "Thermal Modelling of Urban Districts: A Survey", "doi": "10.1/survey"},
            # At top-1, df2[1] picks df1[0] (93.5 vs 88.9) and df1[1] picks df2[0] (86.9 vs 88.9 -> wait: make df2[0] score higher than df2[1]!)
            {"title": "Thermal Modelling of Urban Districts: A Survey Note", "doi": ""},
            # Completely translated title preempted on both sides at top-1, recoverable via exact DOI
            {"title": "Fly ash testing in concrete mixtures", "doi": "https://doi.org/10.1/TRANSLATED"},
            {"title": "Ispitivanje čvrstoće cementnog betona", "doi": ""},
            {"title": "Ispitivanje aditiva u svežem betonu", "doi": ""},
            {"title": "nan", "doi": ""},
        ]
    )
    ref_col = _sample_columns()[0]

    cands_k1 = generate_candidate_pairs(df1, df2, ref_col, top_k=1)
    pairs_k1 = {(a, b) for a, b, _ in cands_k1}
    assert (1, 1) not in pairs_k1
    assert (2, 2) not in pairs_k1

    cands_k2_doi = generate_candidate_pairs(
        df1,
        df2,
        ref_col,
        top_k=2,
        exact_blocking_columns=[{"from_": "doi", "into_": "doi"}],
    )
    pairs_k2_doi = {(a, b) for a, b, _ in cands_k2_doi}
    assert (1, 1) in pairs_k2_doi
    assert (2, 2) in pairs_k2_doi
    # Blank reference rows (index 5 in df1, index 5 in df2) never participate
    assert all(a != 5 and b != 5 for a, b in pairs_k2_doi)


def test_one_to_one_hungarian_beats_greedy_on_augmenting_path():
    """On path u0-v0 (0.80), u0-v1 (0.95), u1-v1 (0.85), greedy picks (u0,v1)=0.95
    leaving u1 and v0 unmatched; optimal 1-to-1 picks (u0,v0)+(u1,v1) = 1.65."""
    first = np.array([0, 0, 1])
    second = np.array([0, 1, 1])
    scores = np.array([0.80, 0.95, 0.85])

    selected = assign_one_to_one(first, second, scores, threshold=0.5)
    assert selected.tolist() == [True, False, True]


def test_fellegi_sunter_em_separates_matches_from_non_matches_without_labels():
    rng = np.random.default_rng(7)
    # 40 true matches (high agreement, some missing DOIs) + 60 non-matches
    matches = np.column_stack(
        [
            rng.choice([2, 3], size=40, p=[0.2, 0.8]),
            rng.choice([2, 3], size=40, p=[0.3, 0.7]),
            np.ones(40, dtype=int),
            rng.choice([-1, 1], size=40, p=[0.4, 0.6]),
        ]
    )
    non_matches = np.column_stack(
        [
            rng.choice([0, 1], size=60, p=[0.8, 0.2]),
            rng.choice([0, 1], size=60, p=[0.85, 0.15]),
            rng.choice([0, 1], size=60, p=[0.7, 0.3]),
            rng.choice([-1, 0], size=60, p=[0.5, 0.5]),
        ]
    )
    X_disc = np.vstack([matches, non_matches])
    model = fit_fellegi_sunter_em(X_disc, [4, 4, 2, 2])
    probs, _ = predict_fellegi_sunter(X_disc, model)

    assert probs[:40].min() > 0.8
    assert probs[40:].max() < 0.2

    # Active-band query selector prioritises highest-entropy uncertain pairs
    probs_with_uncertain = np.append(probs, [0.50, 0.49])
    chosen = select_active_band_indices(probs_with_uncertain, n_labels=6, uncertainty_share=0.5)
    assert 100 in chosen and 101 in chosen
    assert binary_entropy(np.array([0.5]))[0] == pytest.approx(1.0)


def test_learned_logistic_regression_handles_dual_doi_and_roundtrips_json(tmp_path):
    """A trained linear rule merges a same-paper-dual-DOI pair where title/authors/year agree."""
    cols = _sample_columns()
    df1 = pd.DataFrame(
        [
            {"article title": "Deep Learning for Grid Stability", "authors": "Nikolic D; Ivanovic D", "publication year": "2024", "doi": "10.1000/a"},
            {"article title": "Regional Conference on Bridges", "authors": "Petrovic M", "publication year": "2023", "doi": "nan"},
            {"article title": "Water Quality in Danube Basin", "authors": "Jovanovic S", "publication year": "1998", "doi": "10.1016/s0273"},
            {"article title": "Solar Inverters Under Faults", "authors": "Markovic A", "publication year": "2022", "doi": "10.1000/s1"},
        ]
    )
    df2 = pd.DataFrame(
        [
            {"title": "Deep Learning for Grid Stability", "authors": "Nikolic, D.; Ivanovic, D.", "year": "2024", "doi": "10.1000/a"},
            {"title": "Regional Conference on Bridges", "authors": "Petrovic, M.", "year": "2023", "doi": "nan"},
            # Same paper carrying a second publisher's DOI
            {"title": "Water Quality in Danube Basin", "authors": "Jovanovic, S.", "year": "1998", "doi": "10.2166/wst"},
            # Different paper
            {"title": "Wind Turbines Under Normal Load", "authors": "Kovacevic B", "year": "2019", "doi": "10.1000/w9"},
        ]
    )
    cands = [(0, 0, 100.0), (1, 1, 100.0), (2, 2, 100.0), (0, 3, 25.0), (1, 3, 20.0), (3, 3, 30.0)]
    feat_df, _, _, _, feat_names = extract_pair_features_and_levels(df1, df2, cands, cols, column_distance)
    y = np.array([1, 1, 1, 0, 0, 0], dtype=float)

    model = fit_logistic_regression(feat_df, feat_names, y, l2_penalty=0.5)
    model_file = tmp_path / "learned.json"
    model.save(model_file)
    reloaded = LearnedModel.load(model_file)

    probs = reloaded.predict_proba(feat_df)
    assert probs[0] > 0.85
    assert probs[1] > 0.85
    assert probs[2] > 0.75  # dual-DOI pair merged rather than vetoed!
    assert probs[3:].max() < 0.25
