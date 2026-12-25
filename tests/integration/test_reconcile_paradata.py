"""Integration tests for Stage-1 statistical merge CLI and Stage-2 consolidation paradata."""

from __future__ import annotations

import pandas as pd
import pytest

from tesci import similarity
from tesci.scripts.context import Config
from tests.helpers import merge_column


def _consolidation_config(*, method: str = "fellegi_sunter", prefer: str = "first", field_rules: dict | None = None, model_path: str | None = None):
    decision = {
        "method": method,
        "threshold": 0.5,
        "potential_threshold": 0.2,
        "one_to_one": True,
        "top_k": 2,
        "exact_blocking_columns": [{"from_": "DOI", "into_": "DOI"}],
    }
    if model_path:
        decision["model_path"] = model_path
    return {
        "join": {
            "similarity": True,
            "similarity_config": {
                "merge": {
                    "id_columns": {"first": "ut", "second": "eid"},
                    "decision": decision,
                    "reconcile": {
                        "enabled": True,
                        "prefer": prefer,
                        "field_rules": field_rules or {},
                        "include_potential_conflicts": True,
                    },
                    "columns": [
                        merge_column("Title", "Article Title", above=90, cutoff=70, is_reference=True),
                        merge_column("Authors", "Authors", above=80, cutoff=40),
                        merge_column("Year", "Publication Year", above=100, cutoff=100),
                        {**merge_column("DOI", "DOI", above=100, cutoff=100), "is_identifier": True},
                    ],
                }
            },
        },
        "data": {"dest": "merged.xlsx"},
    }


def _two_bibliographic_sources(tesci_project):
    # Source 1 (WoS-like, with Fast-5K blank citations on W1 & W2)
    wos = tesci_project.add_csv(
        "wos.csv",
        [
            {"ut": "W1", "Article Title": "Graph Neural Networks for Citation Analysis", "Authors": "Nikolic D; Ivanovic D", "Publication Year": 2025, "DOI": "10.1000/gnn", "Times Cited": None},
            {"ut": "W2", "Article Title": "Regional Hydropower Optimization in Balkans", "Authors": "Petrovic M", "Publication Year": 2024, "DOI": None, "Times Cited": None},
            {"ut": "W3", "Article Title": "Radiocarbon Calibration in Central Europe", "Authors": "Markovic A", "Publication Year": 2023, "DOI": "10.1000/c14", "Times Cited": 12},
            {"ut": "W4", "Article Title": "Unique Web of Science Monograph", "Authors": "Ilic N", "Publication Year": 2021, "DOI": None, "Times Cited": 4},
        ],
    )
    # Source 2 (Scopus-like, with populated citations & a duplicate EID S3b for W3!)
    scopus = tesci_project.add_csv(
        "scopus.csv",
        [
            {"eid": "S1", "Title": "Graph Neural Networks for Citation Analysis", "Authors": "Nikolić, D.; Ivanović, D.", "Year": 2025, "DOI": "https://doi.org/10.1000/GNN", "Times Cited": 19},
            {"eid": "S2", "Title": "Regional Hydropower Optimization in Balkans", "Authors": "Petrović, M.", "Year": 2024, "DOI": None, "Times Cited": 7},
            {"eid": "S3a", "Title": "Radiocarbon Calibration in Central Europe", "Authors": "Markovic, A.", "Year": 2023, "DOI": "10.1000/c14", "Times Cited": 18},
            # Intra-Scopus duplicate copy of W3 without DOI -> 1-to-1 must prevent double-merging W3!
            {"eid": "S3b", "Title": "Radiocarbon Calibration in Central Europe", "Authors": "Markovic, A.", "Year": 2023, "DOI": None, "Times Cited": 17},
            {"eid": "S5", "Title": "Completely Unrelated Quantum Optics Paper", "Authors": "Kovacevic B", "Year": 2020, "DOI": "10.1000/qo", "Times Cited": 3},
        ],
    )
    return wos, scopus


@pytest.mark.integration
def test_fellegi_sunter_1to1_coalesces_blanks_and_exports_conflict_paradata(tesci_project, captured_outputs):
    tesci_project.write_config(_consolidation_config(method="fellegi_sunter", prefer="first"))
    wos, scopus = _two_bibliographic_sources(tesci_project)

    result = tesci_project.run("similarity", "merge", "-s", str(wos), "-s", str(scopus))
    assert result.exit_code == 0, result.output

    pairs = captured_outputs["config-final-pairs.csv"]
    merged_pairs = pairs[pairs["merged"] == True]
    # Exact 1-to-1: W1<->S1, W2<->S2, W3<->S3a (S3b blocked from double-linking W3!)
    assert len(merged_pairs) == 3
    assert merged_pairs["first_id"].nunique() == 3
    assert merged_pairs["second_id"].nunique() == 3
    assert set(zip(merged_pairs["first_id"], merged_pairs["second_id"])) == {
        ("W1", "S1"),
        ("W2", "S2"),
        ("W3", "S3a"),
    }

    reconciled = captured_outputs["config-final-reconciled.csv"]
    # 3 merged + 1 WoS singleton (W4) + 2 unmatched Scopus rows (S3b, S5) = 6 consolidated rows
    assert len(reconciled) == 6

    # Non-blank coalescing: even with prefer="first" (WoS first), blank WoS citations on W1 and W2
    # are filled from Scopus (19 and 7) rather than overwritten with NaN!
    by_first = reconciled.set_index("_tesci_first_id")
    assert by_first.loc["W1", "times cited"] == pytest.approx(19.0)
    assert by_first.loc["W2", "times cited"] == pytest.approx(7.0)
    # Where both sides have non-blank citations (W3=12 vs S3a=18), prefer="first" keeps 12 AND logs the conflict!
    assert by_first.loc["W3", "times cited"] == pytest.approx(12.0)

    conflicts = captured_outputs["config-final-conflicts.csv"]
    cite_conflicts = conflicts[
        (conflicts["first_id"] == "W3")
        & (conflicts["second_id"] == "S3a")
        & (conflicts["into_column"] == "times cited")
    ]
    assert len(cite_conflicts) == 1
    assert cite_conflicts.iloc[0]["conflict_type"] == "numeric_conflict"
    assert cite_conflicts.iloc[0]["similarity_or_distance"] == pytest.approx(6.0)


@pytest.mark.integration
def test_train_cli_exports_active_band_and_fits_learned_model_for_merge(tesci_project, captured_outputs, tmp_path):
    tesci_project.write_config(_consolidation_config(method="fellegi_sunter"))
    wos, scopus = _two_bibliographic_sources(tesci_project)

    band_csv = tmp_path / "active_band.csv"
    res_band = tesci_project.run(
        "similarity", "train", "-s", str(wos), "-s", str(scopus), "--active-band", "4", "-o", str(band_csv)
    )
    assert res_band.exit_code == 0, res_band.output
    band_df = pd.read_csv(band_csv)
    assert len(band_df) == 4
    assert {"first_id", "second_id", "fs_probability", "fs_entropy", "label"} <= set(band_df.columns)

    # Supply seed labels and train a compact JSON LearnedModel
    labels_csv = tmp_path / "labels.csv"
    pd.DataFrame(
        [
            {"first_id": "W1", "second_id": "S1", "label": "duplicate"},
            {"first_id": "W2", "second_id": "S2", "label": "duplicate"},
            {"first_id": "W3", "second_id": "S3a", "label": "duplicate"},
            {"first_id": "W1", "second_id": "S2", "label": "not_duplicate"},
            {"first_id": "W2", "second_id": "S1", "label": "not_duplicate"},
            {"first_id": "W1", "second_id": "S5", "label": "not_duplicate"},
        ]
    ).to_csv(labels_csv, index=False)

    model_json = tmp_path / "model.json"
    res_train = tesci_project.run(
        "similarity", "train", "-s", str(wos), "-s", str(scopus), "--labels", str(labels_csv), "-o", str(model_json)
    )
    assert res_train.exit_code == 0, res_train.output
    assert model_json.exists()

    # Run merge using method="learned" and field_rules={"times cited": "max"}
    tesci_project.write_config(
        _consolidation_config(
            method="learned",
            prefer="first",
            field_rules={"times cited": "max"},
            model_path=str(model_json),
        )
    )
    res_merge = tesci_project.run("similarity", "merge", "-s", str(wos), "-s", str(scopus))
    assert res_merge.exit_code == 0, res_merge.output

    reconciled = captured_outputs["config-final-reconciled.csv"].set_index("_tesci_first_id")
    # Under field_rules["times cited"] = "max", W3 (12) vs S3a (18) resolves to 18 while keeping conflict paradata!
    assert reconciled.loc["W3", "times cited"] == pytest.approx(18.0)


@pytest.mark.integration
def test_radiocarbon_geo_and_age_conflicts_are_exported_as_paradata(tesci_project, captured_outputs):
    """Geo (>25 km) and numeric age disagreements land in *-conflicts.csv with exact km and BP distances."""
    aida = tesci_project.add_csv(
        "aida.csv",
        [
            {"DateID": 1, "LabID": "R-350", "CRA": 6540, "Error": 75, "SiteName": "Grotta della Uzzo", "Latitude": 38.1086, "Longitude": 12.7905},
            {"DateID": 2, "LabID": "GrN-27229", "CRA": 6510, "Error": 70, "SiteName": "Grotta dell'Edera", "Latitude": 44.1960, "Longitude": 8.3200},
            {"DateID": 3, "LabID": "R-98", "CRA": 3075, "Error": 60, "SiteName": "Isolone del Mincio", "Latitude": 45.3700, "Longitude": 10.7100},
        ],
    )
    p3k = tesci_project.add_csv(
        "p3k.csv",
        [
            {"LabID": "R-350", "Age": 6540, "Error": 75, "SiteName": "Grotta dell'Uzzo", "Lat": 38.1086, "Long": 12.7905},
            {"LabID": "GRN-27229", "Age": 6510, "Error": 70, "SiteName": "Grotta dell'Edera (Trieste)", "Lat": 45.7560, "Long": 13.6960},
            {"LabID": "R-98", "Age": 3975, "Error": 60, "SiteName": "Isolone del Mincio", "Lat": 45.3700, "Long": 10.7100},
        ],
    )
    tesci_project.write_config(
        {
            "join": {
                "similarity": True,
                "similarity_config": {
                    "merge": {
                        "id_columns": {"first": "DateID", "second": "LabID"},
                        "reconcile": {"enabled": True, "prefer": "first", "include_potential_conflicts": True},
                        "columns": [
                            merge_column("LabID", "LabID", above=100, cutoff=100, is_reference=True),
                            {"from_": "Age", "into_": "CRA", "similarity": {"scorer": "numeric", "within": 0}},
                            {"from_": "Error", "into_": "Error", "similarity": {"scorer": "numeric", "within": 0}},
                            {
                                "from_": "Lat",
                                "into_": "Latitude",
                                "similarity": {
                                    "scorer": "geo",
                                    "within": 25,
                                    "longitude": {"from_": "Long", "into_": "Longitude"},
                                },
                            },
                        ],
                    }
                },
            },
            "data": {"dest": "merged.xlsx"},
        }
    )

    result = tesci_project.run("similarity", "merge", "-s", str(aida), "-s", str(p3k))
    assert result.exit_code == 0, result.output

    conflicts = captured_outputs["config-final-conflicts.csv"]
    geo_c = conflicts[conflicts["conflict_type"] == "geo_conflict"]
    age_c = conflicts[(conflicts["into_column"] == "cra") & (conflicts["conflict_type"] == "numeric_conflict")]

    assert len(geo_c) == 1
    assert geo_c.iloc[0]["similarity_or_distance"] == pytest.approx(457.0, abs=1.5)
    assert len(age_c) == 1
    assert age_c.iloc[0]["similarity_or_distance"] == pytest.approx(900.0)


@pytest.mark.integration
def test_potential_pairs_keep_both_rows_in_the_bucket_files(tesci_project, captured_outputs):
    config = _consolidation_config()
    config["join"]["similarity_config"]["merge"] = {
        "id_columns": {"first": "id", "second": "id"},
        "decision": {"one_to_one": True},
        "columns": [
            merge_column("Title", "Title", above=90, cutoff=75, is_reference=True),
            {"from_": "Year", "into_": "Year", "similarity": {"scorer": "numeric", "within": 0, "at_most": 1}},
        ],
    }
    tesci_project.write_config(config)
    one = tesci_project.add_csv("a.csv", [
        {"id": "A0", "Title": "graph neural networks for citations", "Year": 2000},
        {"id": "A1", "Title": "quantum optics in gases", "Year": 1990},
    ])
    two = tesci_project.add_csv("b.csv", [
        {"id": "B0", "Title": "graph neural networks for citations", "Year": 2001},
        {"id": "B1", "Title": "wind turbine fatigue", "Year": 1970},
    ])

    result = tesci_project.run("similarity", "merge", "-s", str(one), "-s", str(two))

    assert result.exit_code == 0, result.output
    assert sorted(captured_outputs["config-potential-matches.xls"]["id"]) == ["A0", "B0"]
    assert set(captured_outputs["config-final.xls"]["id"]) == {"A0", "A1", "B0", "B1"}


def _title_year_config(decision=None, at_most=1, **merge):
    config = _consolidation_config()
    section = {
        "id_columns": {"first": "id", "second": "id"},
        "columns": [
            merge_column("Title", "Title", above=90, cutoff=75, is_reference=True),
            {"from_": "Year", "into_": "Year", "similarity": {"scorer": "numeric", "within": 0, "at_most": at_most}},
        ],
        **merge,
    }
    if decision:
        section["decision"] = decision
    config["join"]["similarity_config"]["merge"] = section
    return config


@pytest.mark.integration
def test_low_thresholds_do_not_merge_what_the_cutoffs_call_potential(tesci_project, captured_outputs):
    tesci_project.write_config(
        _title_year_config({"one_to_one": True, "threshold": 0.3, "potential_threshold": 0.0}, at_most=2)
    )
    one = tesci_project.add_csv("a.csv", [{"id": "A0", "Title": "graph neural networks", "Year": 2000}])
    two = tesci_project.add_csv("b.csv", [
        {"id": "B0", "Title": "graph neural networks", "Year": 2001},
        {"id": "B1", "Title": "wind turbine fatigue", "Year": 1970},
    ])

    assert tesci_project.run("similarity", "merge", "-s", str(one), "-s", str(two)).exit_code == 0

    pairs = captured_outputs["config-final-pairs.csv"].set_index("second_id")
    assert pairs["bucket"].to_dict() == {"B0": "potential", "B1": "no_match"}


@pytest.mark.integration
def test_a_merged_record_is_not_also_listed_as_potential(tesci_project, captured_outputs):
    tesci_project.write_config(_title_year_config({"one_to_one": True, "top_k": 2}))
    one = tesci_project.add_csv("a.csv", [
        {"id": "A0", "Title": "graph neural networks for citations", "Year": 2000},
        {"id": "A1", "Title": "graph neural network for citation", "Year": 2000},
    ])
    two = tesci_project.add_csv("b.csv", [{"id": "B0", "Title": "graph neural networks for citations", "Year": 2000}])

    assert tesci_project.run("similarity", "merge", "-s", str(one), "-s", str(two)).exit_code == 0

    assert captured_outputs["config-exact-matches.xls"]["id"].tolist() == ["B0"]
    assert captured_outputs["config-potential-matches.xls"]["id"].tolist() == ["A1"]


@pytest.mark.integration
def test_misspelled_columns_stop_a_statistical_merge(tesci_project):
    config = _title_year_config({"method": "fellegi_sunter", "exact_blocking_columns": [{"from_": "DIO", "into_": "DIO"}]})
    tesci_project.write_config(config)
    table = str(tesci_project.add_csv("a.csv", [{"id": "A0", "Title": "graph", "Year": 2000}]))

    result = tesci_project.run("similarity", "merge", "-s", table, "-s", table)

    assert "DIO" in str(result.exception)


@pytest.mark.integration
def test_stages_inherit_duplicate_removal_and_id_columns(tesci_project, captured_outputs):
    columns = [merge_column("Title", "Title", above=90, cutoff=75, is_reference=True)]
    config = _title_year_config()
    config["join"]["multi_stage"] = True
    config["join"]["similarity_config"]["merge"] = {
        "drop_duplicates": True,
        "id_columns": {"first": "id", "second": "id"},
        "stage_1": {"columns": columns},
        "stage_2": {"columns": columns},
    }
    tesci_project.write_config(config)
    row = {"id": "B0", "Title": "graph neural networks"}
    one = tesci_project.add_csv("a.csv", [{"id": "A0", "Title": "graph neural networks"}])
    two = tesci_project.add_csv("b.csv", [row, row])

    similarity._merge_two_sources(one, two, Config(), stage=1, save_to_disk_name_override="stage.xls", dest=None)

    pairs = captured_outputs["stage-pairs.csv"]
    assert pairs[["first_id", "second_id"]].values.tolist() == [["A0", "B0"]]


@pytest.mark.integration
def test_training_on_a_staged_config_explains_the_limit(tesci_project, tmp_path):
    config = _title_year_config()
    config["join"]["similarity_config"]["merge"] = {"stage_1": {"columns": []}}
    tesci_project.write_config(config)
    table = str(tesci_project.add_csv("a.csv", [{"Title": "x"}]))

    result = tesci_project.run("similarity", "train", "-s", table, "-s", table, "--active-band", "5", "-o", str(tmp_path / "q.csv"))

    assert "single merge" in str(result.exception)


@pytest.mark.integration
def test_every_record_is_written_once_when_one_is_linked_twice(tesci_project, captured_outputs):
    tesci_project.write_config(_title_year_config({"top_k": 2}))
    one = tesci_project.add_csv("a.csv", [
        {"id": "A0", "Title": "graph neural network for citations", "Year": 2000},
        {"id": "A1", "Title": "graph neural networks for citations", "Year": 2000},
    ])
    two = tesci_project.add_csv("b.csv", [{"id": "B0", "Title": "graph neural networks for citations", "Year": 2000}])

    assert tesci_project.run("similarity", "merge", "-s", str(one), "-s", str(two)).exit_code == 0

    assert captured_outputs["config-final-pairs.csv"]["merged"].all()
    assert captured_outputs["config-exact-matches.xls"]["id"].tolist() == ["B0"]
    assert captured_outputs["config-suggested-matches.xls"]["id"].tolist() == ["A0"]


@pytest.mark.integration
def test_cutoff_rules_accept_a_doi_written_with_its_url(tesci_project, captured_outputs):
    config = _title_year_config({"exact_blocking_columns": [{"from_": "DOI", "into_": "DOI"}]})
    config["join"]["similarity_config"]["merge"]["columns"].append(merge_column("DOI", "DOI", above=100, cutoff=100))
    tesci_project.write_config(config)
    row = {"Title": "graph neural networks", "Year": 2000}
    one = tesci_project.add_csv("a.csv", [{"id": "A0", **row, "DOI": "10.1/x"}])
    two = tesci_project.add_csv("b.csv", [{"id": "B0", **row, "DOI": "https://doi.org/10.1/X"}])

    assert tesci_project.run("similarity", "merge", "-s", str(one), "-s", str(two)).exit_code == 0

    assert captured_outputs["config-final-pairs.csv"]["bucket"].tolist() == ["exact"]


@pytest.mark.integration
def test_rows_stay_aligned_after_duplicate_removal(tesci_project, captured_outputs):
    """The default matcher, whose lookups used to drift once a dropped row left a gap."""
    tesci_project.write_config(_title_year_config(drop_duplicates=True, reconcile={"enabled": True}))
    rows = [("A0", "wind turbine fatigue"), ("A0", "wind turbine fatigue"), ("A2", "graph neural networks"), ("A3", "quantum optics")]
    one = tesci_project.add_csv("a.csv", [{"id": i, "Title": t, "Year": 2000} for i, t in rows])
    two = tesci_project.add_csv("b.csv", [{"id": "B0", "Title": "graph neural networks", "Year": 2000}])

    result = tesci_project.run("similarity", "merge", "-s", str(one), "-s", str(two))

    assert result.exit_code == 0, result.output
    pairs = captured_outputs["config-final-pairs.csv"]
    assert pairs.loc[pairs["merged"], ["first_id", "second_id"]].values.tolist() == [["A2", "B0"]]


@pytest.mark.integration
def test_stages_inherit_the_decision_and_reconcile_settings(tesci_project, captured_outputs):
    config = _title_year_config()
    config["join"]["similarity_config"]["merge"] = {
        "decision": {"one_to_one": True},
        "reconcile": {"enabled": True},
        "stage_1": {"columns": [merge_column("Title", "Title", above=90, cutoff=75, is_reference=True)]},
    }
    tesci_project.write_config(config)
    table = tesci_project.add_csv("a.csv", [{"id": "A0", "Title": "graph neural networks"}])

    similarity._merge_two_sources(table, table, Config(), stage=1, save_to_disk_name_override="stage.xls", dest=None)

    assert "match_probability" in captured_outputs["stage-pairs.csv"]
    assert "stage-reconciled.csv" in captured_outputs
