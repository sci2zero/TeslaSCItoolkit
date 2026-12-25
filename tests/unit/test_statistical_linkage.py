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
    missing_columns,
    normalise_identifier,
    predict_fellegi_sunter,
    select_active_band_indices,
    validate_decision_config,
)
from tesci.reconcile import reconcile_and_audit, validate_reconcile_config
from tesci.similarity import _match_labels_to_candidates, column_distance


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


def test_fellegi_sunter_is_not_inverted_when_no_reference_value_matches_exactly():
    """16 pairs agree but their titles only reach level 2; 4 pairs agree on nothing."""
    levels = np.array([[2, 3, 1]] * 16 + [[0, 0, 0]] * 4)

    probs, _ = predict_fellegi_sunter(levels, fit_fellegi_sunter_em(levels, [4, 4, 2]))

    assert probs[:16].min() > 0.9
    assert probs[16:].max() < 0.1


def test_one_to_one_breaks_equal_scores_by_similarity():
    first, second, scores = np.array([0, 1]), np.array([0, 0]), np.array([0.85, 0.85])

    selected = assign_one_to_one(first, second, scores, 0.5, similarity=np.array([0.946, 0.977]))

    assert selected.tolist() == [False, True]


def test_one_to_one_finds_the_best_total_in_dense_groups():
    """Checked against every possible assignment."""
    from itertools import permutations

    rng = np.random.default_rng(3)
    for _ in range(20):
        probs = rng.uniform(0.5, 0.99, size=(5, 5))
        weights = np.log(probs / (1 - probs))
        first, second = (axis.ravel() for axis in np.indices(probs.shape))
        selected = assign_one_to_one(first, second, probs.ravel(), 0.5)
        best = max(weights[range(5), list(p)].sum() for p in permutations(range(5)))
        assert weights.ravel()[selected].sum() == pytest.approx(best, abs=1e-4)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [(123.0, "123"), (123, "123"), ("doi:10.1/A", "10.1/a"), ("doi.org/10.1/a", "10.1/a")],
)
def test_normalise_identifier_covers_numeric_ids_and_bare_doi_prefixes(raw, expected):
    assert normalise_identifier(raw) == expected


def test_non_latin_column_names_keep_separate_features():
    columns = [
        {"from_": name, "into_": name, "is_reference": i == 0, "similarity": {"above": 90, "cutoff": 70}}
        for i, name in enumerate(["\u043d\u0430\u0441\u043b\u043e\u0432", "\u0430\u0443\u0442\u043e\u0440\u0438", "a-b", "a b"])
    ]
    df = pd.DataFrame([["same title", "x", "1", "2"]], columns=[c["into_"] for c in columns])

    features, _, _, _, names = extract_pair_features_and_levels(df, df, [(0, 0, 100.0)], columns, column_distance)

    assert len(set(names)) == len(names) == 8
    assert set(names) <= set(features.columns)


def test_missing_columns_name_the_source_that_lacks_them():
    df1, df2 = pd.DataFrame(columns=["article title"]), pd.DataFrame(columns=["title", "doi"])
    columns = [{"from_": "title", "into_": "article titel", "similarity": {}}]

    found = missing_columns(df1, df2, columns, {"exact_blocking_columns": [{"from_": "DIO", "into_": "Article Title"}]})

    assert found == ['"article titel" (into_, first source)', '"DIO" (from_, second source)']


def _label_inputs():
    features = pd.DataFrame({"first_index": [0, 1, 0], "second_index": [1, 0, 0]})
    return features, pd.DataFrame({"id": [1, 2]}), pd.DataFrame({"id": [1, 2]})


def _labels(tmp_path, text):
    path = tmp_path / "labels.csv"
    path.write_text(text, encoding="utf-8")
    return path


def test_partly_filled_numeric_labels_are_read(tmp_path):
    features, df1, df2 = _label_inputs()
    path = _labels(tmp_path, "first_index,second_index,label\n0,1,1\n1,0,0\n0,0,\n")

    rows, y = _match_labels_to_candidates(features, df1, df2, path, "id", "id")

    assert rows.tolist() == [0, 1]
    assert y.tolist() == [1, 0]


def test_named_id_labels_keep_their_direction_when_sources_share_ids(tmp_path):
    features, df1, df2 = _label_inputs()
    path = _labels(tmp_path, "first_id,second_id,label\n1,2,duplicate\n2,1,not_duplicate\n")

    rows, y = _match_labels_to_candidates(features, df1, df2, path, "id", "id")

    assert dict(zip(rows.tolist(), y.tolist())) == {0: 1, 1: 0}


def test_labels_exported_from_an_older_source_are_refused(tmp_path):
    features, df1, df2 = _label_inputs()
    path = _labels(tmp_path, "first_index,second_index,first_id,second_id,label\n0,1,7,2,1\n")

    with pytest.raises(ValueError, match="source changed"):
        _match_labels_to_candidates(features, df1, df2, path, "id", "id")


def _title_column():
    return {"from_": "title", "into_": "title", "is_reference": True, "similarity": {"above": 90, "cutoff": 75}}


def test_reconcile_joins_the_best_of_several_merged_pairs_and_keeps_the_rest():
    df1 = pd.DataFrame({"title": ["same"], "cited": [None]})
    df2 = pd.DataFrame({"title": ["samme", "same"], "cited": [3, 5]})
    pairs = [
        {"first_index": 0, "second_index": j, "merged": True, "bucket": "suggested", "reference_score": s}
        for j, s in [(0, 88.9), (1, 100.0)]
    ]

    reconciled, _, summary = reconcile_and_audit(df1, df2, [_title_column()], pairs, column_distance)

    assert reconciled[["title", "cited", "_tesci_source"]].values.tolist() == [["same", 5, "both"], ["samme", 3, "second"]]
    assert summary["merged_pairs_kept_separate"] == 1


def test_values_that_agree_are_not_reported_as_conflicts():
    """Equal DOIs written differently, record ids, and a longitude within the geo tolerance."""
    geo = {
        "from_": "lat", "into_": "lat",
        "similarity": {"scorer": "geo", "within": 25, "longitude": {"from_": "lon", "into_": "lon"}},
    }
    df1 = pd.DataFrame({"id": ["A0"], "title": ["same"], "doi": ["10.1/a"], "lat": [45.0], "lon": [10.0]})
    df2 = pd.DataFrame({"id": ["B0"], "title": ["same"], "doi": ["https://doi.org/10.1/A"], "lat": [45.0], "lon": [10.0001]})
    pair = [{"first_index": 0, "second_index": 0, "merged": True, "bucket": "exact"}]

    _, near, _ = reconcile_and_audit(df1, df2, [_title_column(), geo], pair, column_distance, first_id_col="id", second_id_col="id")
    _, far, _ = reconcile_and_audit(df1, df2.assign(lon=12.0), [_title_column(), geo], pair, column_distance, first_id_col="id", second_id_col="id")

    assert near.empty
    assert set(far["into_column"]) == {"lat", "lon"}


def test_reconcile_rejects_rules_for_unknown_columns():
    df = pd.DataFrame({"title": ["same"]})

    with pytest.raises(ValueError, match="unknown columns: cites"):
        reconcile_and_audit(df, df, [_title_column()], [], column_distance, {"field_rules": {"Cites": "max"}})


def _reconcile_one_pair(df1, df2, columns, reconcile=None):
    pair = [{"first_index": 0, "second_index": 0, "merged": True, "bucket": "exact"}]
    return reconcile_and_audit(df1, df2, columns, pair, column_distance, reconcile)[0]


def test_reconciled_coordinates_come_from_one_record():
    geo = {
        "from_": "lat", "into_": "lat",
        "similarity": {"scorer": "geo", "within": 25, "longitude": {"from_": "lon", "into_": "lon"}},
    }
    df1 = pd.DataFrame({"title": ["same"], "lat": [45.0], "lon": [None]})
    df2 = pd.DataFrame({"title": ["same"], "lat": [10.0], "lon": [20.0]})

    assert _reconcile_one_pair(df1, df2, [_title_column(), geo])[["lat", "lon"]].values.tolist() == [[10.0, 20.0]]


def test_mapped_column_wins_over_one_already_named_like_its_target():
    column = {"from_": "title", "into_": "name", "is_reference": True, "similarity": {"above": 90, "cutoff": 75}}
    df1 = pd.DataFrame({"name": [None], "year": [2000]})
    df2 = pd.DataFrame({"name": ["other"], "title": ["right"]})

    row = _reconcile_one_pair(df1, df2, [column]).iloc[0]

    assert (row["name"], row["name (second source)"]) == ("right", "other")


def test_most_complete_ignores_columns_only_one_source_has():
    df1 = pd.DataFrame({"title": ["same"], "a": [1], "b": [None], "only1": ["x"], "only2": ["y"], "only3": ["z"]})
    df2 = pd.DataFrame({"title": ["same"], "a": [2], "b": [3]})

    row = _reconcile_one_pair(df1, df2, [_title_column()], {"prefer": "most_complete"}).iloc[0]

    assert (row["a"], row["b"], row["only1"]) == (2, 3, "x")


def test_low_threshold_needs_no_potential_threshold():
    validate_decision_config({"method": "fellegi_sunter", "threshold": 0.1}, _sample_columns())


@pytest.mark.parametrize("columns", ["first_index,second_index,first_id,second_id,label\n0,1,1.0,2.0,1.0", "first_id,second_id,label\n1.0,2.0,1"])
def test_integer_ids_read_as_floats_still_match(tmp_path, columns):
    features, _, _ = _label_inputs()
    df = pd.DataFrame({"id": [1, 2, None]})

    rows, y = _match_labels_to_candidates(features, df, df, _labels(tmp_path, columns + "\n"), "id", "id")

    assert (rows.tolist(), y.tolist()) == ([0], [1])


def test_undecided_labels_are_not_trained_as_negatives(tmp_path):
    features, df1, df2 = _label_inputs()
    path = _labels(tmp_path, "first_id,second_id,label\n1,2,duplicate\n2,1,\n1,1,unsure\n")

    rows, y = _match_labels_to_candidates(features, df1, df2, path, "id", "id")

    assert (rows.tolist(), y.tolist()) == ([0], [1])


@pytest.mark.parametrize("scores", [[1.0, 0.85, 0.85], [0.99, 0.51, 0.51]])
def test_two_weak_pairs_do_not_outvote_a_strong_one(scores):
    selected = assign_one_to_one(np.array([0, 0, 1]), np.array([0, 1, 0]), np.array(scores), 0.5)

    assert selected.tolist() == [True, False, False]


def test_an_edge_exactly_at_the_threshold_is_kept():
    first, second = np.array([0, 0]), np.array([0, 1])

    assert assign_one_to_one(first, second, np.array([0.5, 0.5]), 0.5).sum() == 1


def test_a_pair_that_disagrees_everywhere_is_never_a_match():
    levels = np.array([[3, 3]] * 5 + [[0, 0]])

    probs, _ = predict_fellegi_sunter(levels, fit_fellegi_sunter_em(levels, [4, 4]))

    assert probs[-1] == 0.0


def test_unparseable_and_partial_values_are_still_conflicts():
    year = {"from_": "year", "into_": "year", "similarity": {"scorer": "numeric", "within": 0}}
    df1, df2 = pd.DataFrame({"title": ["same"], "year": ["c. 1990"]}), pd.DataFrame({"title": ["same"], "year": ["2015"]})
    pair = [{"first_index": 0, "second_index": 0, "merged": True, "bucket": "exact"}]

    _, conflicts, _ = reconcile_and_audit(df1, df2, [_title_column(), year], pair, column_distance)

    assert conflicts[["into_column", "conflict_type"]].values.tolist() == [["year", "value_conflict"]]


def test_a_column_mapped_elsewhere_is_not_compared_with_its_namesake():
    column = {"from_": "year", "into_": "pubyear", "similarity": {"above": 90, "cutoff": 75}}
    df1 = pd.DataFrame({"title": ["same"], "pubyear": [2001], "year": [1999]})
    df2 = pd.DataFrame({"title": ["same"], "year": [2001]})
    pair = [{"first_index": 0, "second_index": 0, "merged": True, "bucket": "exact"}]

    _, conflicts, _ = reconcile_and_audit(df1, df2, [_title_column(), column], pair, column_distance)

    assert conflicts.empty


def test_blank_ids_never_match_a_label(tmp_path):
    features, _, _ = _label_inputs()
    df = pd.DataFrame({"id": [None, None]})
    path = _labels(tmp_path, "first_id,second_id,label\n,,duplicate\n")

    rows, _ = _match_labels_to_candidates(features, df, df, path, "id", "id")

    assert len(rows) == 0


@pytest.mark.parametrize(("matches", "warns"), [(5, True), (50, False)])
def test_label_free_matching_warns_when_matches_are_rare(caplog, matches, warns):
    rng = np.random.default_rng(1)
    unrelated = np.column_stack([rng.integers(0, 2, 80), rng.integers(0, 2, 80), rng.random(80) < 0.1])
    levels = np.vstack([[[3, 3, 1]] * matches, unrelated]).astype(int)

    fit_fellegi_sunter_em(levels, [4, 4, 2])

    assert ("matches are this rare" in caplog.text) == warns
