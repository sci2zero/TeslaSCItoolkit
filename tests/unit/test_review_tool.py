"""Tests for the conflict review: grouping, decisions, replay and the local server."""

from __future__ import annotations

from collections import Counter
import io
import json
import shutil
import subprocess
import threading
import urllib.error
import urllib.request

import pandas as pd
import pytest
from click.testing import CliRunner

from tesci import review
from tesci.review import (
    ReviewSession,
    apply_review_decisions,
    build_review_items,
    load_annotations,
    load_sources,
    make_server,
    read_table,
)
from tesci.review_page import PAGE
from tesci.reconcile import reconcile_and_audit
from tesci.scripts.similarity import similarity_cli
from tesci.similarity import column_distance

GEO = {
    "into_": "latitude",
    "from_": "lat",
    "similarity": {"scorer": "geo", "within": 5, "longitude": {"into_": "longitude", "from_": "long"}},
}
COLUMNS = [
    {"into_": "labid", "from_": "code", "is_reference": True, "similarity": {"above": 90, "cutoff": 80}},
    {"into_": "cra", "from_": "age", "similarity": {"scorer": "numeric", "within": 0}},
    GEO,
]
FIRST = pd.DataFrame(
    [
        {"id": "A1", "labid": "X-1", "cra": 4840, "latitude": 37.2, "longitude": 13.7, "sitename": "Piano Vento", "note": None},
        {"id": "A2", "labid": "X-2", "cra": 3075, "latitude": 41.0, "longitude": 12.5, "sitename": "Site B", "note": "kept"},
        {"id": "A3", "labid": "X-3", "cra": 2000, "latitude": 45.0, "longitude": 9.0, "sitename": "Site C", "note": None},
        {"id": "A4", "labid": "X-4", "cra": 1000, "latitude": 44.0, "longitude": 8.0, "sitename": "Only first", "note": None},
    ]
)
SECOND = pd.DataFrame(
    [
        {"code": "X-1", "age": 4840, "lat": 42.8, "long": 11.1, "sitename": "Pian di Cerreto", "note": "from second", "extra": "e1"},
        {"code": "X-2", "age": 3975, "lat": 41.0, "long": 12.5, "sitename": "Site B", "note": None, "extra": "e2"},
        {"code": "X-3", "age": 2100, "lat": 45.0, "long": 9.0, "sitename": "Site C", "note": None, "extra": None},
        {"code": "Y-9", "age": 7777, "lat": 46.0, "long": 7.0, "sitename": "Only second", "note": None, "extra": "e4"},
    ]
)


def _pair(first, second, bucket="exact"):
    return {
        "bucket": bucket,
        "merged": bucket != "potential",
        "reference_score": 95.0,
        "first_index": first,
        "second_index": second,
        "first_id": f"A{first + 1}",
        "second_id": f"S{second + 1}",
    }


@pytest.fixture
def merged(tmp_path):
    """A merge with two joined pairs and one potential pair, written to disk as merge does."""
    pairs = [_pair(0, 0), _pair(1, 1), _pair(2, 2, "potential")]
    reconciled, conflicts, _ = reconcile_and_audit(FIRST, SECOND, COLUMNS, pairs, column_distance)
    paths = {name: tmp_path / f"{name}.csv" for name in ("first", "second", "reconciled", "conflicts")}
    for name, table in {"first": FIRST, "second": SECOND, "reconciled": reconciled, "conflicts": conflicts}.items():
        table.to_csv(paths[name], index=False)
    paths["decisions"] = tmp_path / "decisions.json"
    paths["out"] = tmp_path / "reviewed.csv"
    return paths


def _load(paths, with_sources=True):
    conflicts, reconciled = read_table(paths["conflicts"]), read_table(paths["reconciled"])
    sources = load_sources([paths["first"], paths["second"]], conflicts) if with_sources else None
    return reconciled, build_review_items(conflicts, reconciled, sources), sources


def _apply(paths, decisions, with_sources=True):
    reconciled, items, sources = _load(paths, with_sources)
    return apply_review_decisions(reconciled, items, decisions, sources)


def _row(table, column, value):
    found = table[table[column] == value]
    assert len(found) == 1
    return found.iloc[0]


def test_conflicts_are_grouped_into_one_card_per_pair_with_a_map(merged):
    _, items, _ = _load(merged)

    assert [i["id"] for i in items] == ["0-0", "1-1", "2-2"]
    card = items[0]
    assert {f["column"] for f in card["fields"]} == {"latitude", "longitude", "sitename"}
    assert card["map"]["first"] == [37.2, 13.7]
    assert card["map"]["second"] == [42.8, 11.1]
    assert 600 < card["map"]["km"] < 700
    context = {c["column"]: (c["first"], c["second"]) for c in card["context"]}
    assert context["note"] == ("", "from second")
    assert context["extra"] == ("", "e1")
    assert card["joined"] and not items[2]["joined"]
    assert items[1]["map"] is None


def test_half_a_position_is_never_joined_with_half_of_another():
    first = pd.DataFrame({"title": ["A"], "latitude": [40.0], "longitude": [None]})
    second = pd.DataFrame({"name": ["A"], "lat": [1.5], "long": [60.0]})
    reconciled, items, sources = _merge(first, second, [TITLE, GEO], [_pair(0, 0)])
    assert reconciled[["latitude", "longitude"]].values.tolist() == [["1.5", "60.0"]]
    table, _ = apply_review_decisions(reconciled, items, {"0-0": {"action": "keep_first"}}, sources)
    assert table[["latitude", "longitude"]].values.tolist() == [["40.0", ""]]


def test_every_action_changes_the_table_as_described(merged):
    before = read_table(merged["reconciled"])
    decisions = {
        "0-0": {
            "action": "custom",
            "fields": {
                "latitude": {"choice": "custom", "value": "43.05"},
                "longitude": {"choice": "custom", "value": "10.9"},
                "sitename": {"choice": "second"},
            },
            "comment": "both positions are wrong",
        },
        "1-1": {"action": "keep_second"},
        "2-2": {"action": "unsure", "comment": "ask the lab"},
    }
    table, summary = _apply(merged, decisions)

    fixed = _row(table, "id", "A1")
    assert (fixed["latitude"], fixed["longitude"], fixed["sitename"]) == ("43.05", "10.9", "Pian di Cerreto")
    assert (fixed["_tesci_review_status"], fixed["_tesci_review_comment"]) == ("custom", "both positions are wrong")
    assert _row(table, "id", "A2")["cra"] == "3975"
    unsure = table[table["_tesci_review_status"] == "unsure"]
    assert len(unsure) == 2 and set(unsure["_tesci_review_comment"]) == {"ask the lab"}
    assert summary["not_reviewed"] == 0 and summary["decisions"] == {"custom": 1, "keep_second": 1, "unsure": 1}

    untouched = table[table["_tesci_review_status"] == ""]
    pd.testing.assert_frame_equal(untouched[before.columns], before.loc[untouched.index])


def test_keep_both_splits_a_joined_row_into_the_original_records(merged):
    table, summary = _apply(merged, {"0-0": {"action": "keep_both"}})

    first = _row(table, "_tesci_source", "first_unmerged")
    second = _row(table, "_tesci_source", "second_unmerged")
    data = [c for c in table.columns if not c.startswith("_tesci_")]
    assert first[data].tolist() == ["A1", "X-1", "4840", "37.2", "13.7", "Piano Vento", "", ""]
    assert second[data].tolist() == ["", "X-1", "4840", "42.8", "11.1", "Pian di Cerreto", "from second", "e1"]
    assert (first["_tesci_first_id"], first["_tesci_second_id"]) == ("A1", "")
    assert (second["_tesci_first_id"], second["_tesci_second_id"]) == ("", "S1")
    assert summary["rows_split"] == 1 and summary["columns_not_restored"] == []


def test_splitting_without_sources_reports_what_it_could_not_restore(merged):
    table, summary = _apply(merged, {"0-0": {"action": "keep_both"}}, with_sources=False)

    assert _row(table, "_tesci_source", "first_unmerged")["sitename"] == "Piano Vento"
    assert _row(table, "_tesci_source", "second_unmerged")["sitename"] == "Pian di Cerreto"
    assert "note" in summary["columns_not_restored"]


def test_keeping_one_side_of_a_separate_pair_joins_its_rows(merged):
    before = read_table(merged["reconciled"])
    table, summary = _apply(merged, {"2-2": {"action": "keep_second"}})

    assert len(table) == len(before) - 1 and summary["rows_joined"] == 1
    joined = _row(table, "id", "A3")
    assert (joined["cra"], joined["_tesci_source"], joined["_tesci_second_id"]) == ("2100", "both", "S3")

    apart, _ = _apply(merged, {"2-2": {"action": "keep_both"}})
    pd.testing.assert_frame_equal(apart[before.columns], before)


def test_a_coordinate_choice_takes_both_halves(merged):
    decision = {"action": "keep_first", "fields": {"latitude": {"choice": "second"}}}
    row = _row(_apply(merged, {"0-0": decision})[0], "id", "A1")
    assert (row["latitude"], row["longitude"], row["sitename"]) == ("42.8", "11.1", "Piano Vento")


def _cluster(tmp_path):
    table = pd.DataFrame(
        {"id": ["r0", "r1", "r2", "r3"], "labid": ["Z-1"] * 3 + ["Q"], "cra": [100, 200, 200, 5], "site": ["a", "b", "b", None]}
    )
    columns = [
        {"into_": "labid", "from_": "labid", "similarity": {"above": 90, "cutoff": 80}},
        {"into_": "cra", "from_": "cra", "similarity": {"scorer": "numeric", "within": 0}},
    ]
    pairs = [_pair(0, 1), _pair(1, 2)]
    reconciled, conflicts, _ = reconcile_and_audit(
        table, table, columns, pairs, column_distance, first_id_col="id", self_dedup=True
    )
    reconciled.to_csv(tmp_path / "r.csv", index=False)
    conflicts.to_csv(tmp_path / "c.csv", index=False)
    reconciled, conflicts = read_table(tmp_path / "r.csv"), read_table(tmp_path / "c.csv")
    return reconciled, build_review_items(conflicts, reconciled, [table]), [table]


def test_splitting_a_cluster_keeps_agreeing_records_together(tmp_path):
    reconciled, items, sources = _cluster(tmp_path)
    assert [i["id"] for i in items] == ["0-1", "0-2"]
    table, _ = apply_review_decisions(reconciled, items, {"0-1": {"action": "keep_both"}}, sources)

    assert table["id"].tolist() == ["r0", "r1", "r3"]
    assert table["cra"].tolist() == ["100", "200", "5"]
    assert table["_tesci_source"].tolist() == ["first_unmerged", "cluster", "first"]
    assert table["_tesci_second_index"].tolist() == ["", "2", ""]


def test_contradictory_cluster_decisions_are_counted(tmp_path):
    reconciled, items, sources = _cluster(tmp_path)
    decide = {"0-1": {"action": "keep_first"}, "0-2": {"action": "keep_second"}}
    _, summary = apply_review_decisions(reconciled, items, decide, sources)
    assert summary["contradictions"] > 0

    agree = {"0-1": {"action": "keep_second"}, "0-2": {"action": "keep_second"}}
    table, summary = apply_review_decisions(reconciled, items, agree, sources)
    assert (table["cra"].iat[0], table["site"].iat[0], summary["contradictions"]) == ("200", "b", 0)


def _merge(first, second, columns, pairs, sources=None, **kwargs):
    """Merge two tables and read everything back from CSV text, as the command does."""
    reconciled, conflicts, _ = reconcile_and_audit(first, second, columns, pairs, column_distance, **kwargs)
    reconciled, conflicts = (
        pd.read_csv(io.StringIO(t.to_csv(index=False)), dtype=str, keep_default_na=False) for t in (reconciled, conflicts)
    )
    sources = sources or [first, second]
    return reconciled, build_review_items(conflicts, reconciled, sources), sources


TITLE = {"into_": "title", "from_": "name", "similarity": {"above": 90, "cutoff": 80}}


def test_moving_a_record_to_its_right_match(tmp_path):
    first = pd.DataFrame({"title": ["Paper", "Paper"], "year": [2001, 2002]})
    second = pd.DataFrame({"name": ["Paper"], "year": [2003]})
    reconciled, items, sources = _merge(first, second, [TITLE], [_pair(1, 0), _pair(0, 0, "potential")])
    decisions = {"1-0": {"action": "keep_both"}, "0-0": {"action": "keep_first"}}
    table, summary = apply_review_decisions(reconciled, items, decisions, sources)

    rows = table[["year", "_tesci_first_index", "_tesci_second_index"]].values.tolist()
    assert sorted(rows) == [["2001", "0", "0"], ["2002", "1", ""]]
    assert summary["contradictions"] == 0


def test_a_split_cluster_keeps_the_closest_records_and_their_score():
    table = pd.DataFrame({"title": ["T"] * 3, "a": [1, 9, 2], "b": [1, 2, 2], "c": [1, 2, 2]})
    columns = [{**TITLE, "from_": "title"}]
    reconciled, items, sources = _merge(table, table, columns, [_pair(0, 1), _pair(0, 2)], [table], self_dedup=True)
    result, _ = apply_review_decisions(reconciled, items, {"0-1": {"action": "keep_both"}}, sources)
    assert result["_tesci_first_index"].tolist() == ["0", "1"]
    assert result["_tesci_second_index"].tolist() == ["", "2"]
    assert result["_tesci_match_score"].tolist() == ["", "95.0"]


def test_split_rows_take_nothing_from_the_other_record():
    first = pd.DataFrame({"id": ["A0", "A1"], "title": ["One", "Two"], "year": [2015, 2016], "country": ["IT", "IT"]})
    second = pd.DataFrame({"name": ["One", "Two"], "year": [2017, 2016], "lat": [1.5, 2.5]})
    reconciled, items, sources = _merge(first, second, [TITLE], [_pair(0, 0), _pair(1, 1)])
    table, summary = apply_review_decisions(reconciled, items, {"0-0": {"action": "keep_both"}}, sources)

    split = _row(table, "_tesci_source", "second_unmerged")
    assert split[["id", "title", "year", "country", "lat"]].tolist() == ["", "One", "2017", "", "1.5"]
    assert summary["columns_not_restored"] == []


def test_whole_numbers_next_to_a_blank_stay_whole():
    first = pd.DataFrame({"title": [1, 2], "year": [2015, 2016], "code": [12345678901234567, 5], "size": [1.5, 2.5]})
    second = pd.DataFrame({"name": [1, 2], "year": [2017, None], "code": [12345678901234999, 5], "size": [1.7, 2.5]})
    reconciled, items, sources = _merge(first, second, [TITLE], [_pair(0, 0), _pair(1, 1)])
    assert reconciled["year"].tolist() == ["2015", "2016"]
    table, _ = apply_review_decisions(reconciled, items, {"0-0": {"action": "keep_second"}}, sources)
    assert table[["year", "code", "size"]].values.tolist() == [["2017", "12345678901234999", "1.7"], ["2016", "5", "2.5"]]


def test_text_that_looks_like_a_number_is_left_alone():
    first = pd.DataFrame({"title": ["One", "Two"], "section": ["1.2", "3.4"]})
    second = pd.DataFrame({"name": ["One", "Two"], "section": ["7", "n/a-x"]})
    reconciled, items, sources = _merge(first, second, [TITLE], [_pair(0, 0), _pair(1, 1)])
    table, _ = apply_review_decisions(reconciled, items, {"0-0": {"action": "keep_second"}}, sources)
    assert table["section"].tolist() == ["7", "3.4"]


def test_a_saved_pick_can_be_replayed_without_the_sources(merged):
    pick = {"action": "custom", "fields": {"note": {"choice": "first"}}}
    _session(merged).save_decisions({"0-0": pick})
    result = _review(merged, "--reconciled", str(merged["reconciled"]), "--out", str(merged["out"]), "--apply-only")
    assert result.exit_code == 0, result.output
    assert _row(read_table(merged["out"]), "id", "A1")["note"] == ""


def test_whole_numbers_are_written_like_the_rest_of_their_column():
    first = pd.DataFrame({"title": ["One", "Two"], "year": [2015, 2016], "size": [1.5, 2.5]})
    second = pd.DataFrame({"name": ["One", "Two"], "year": [2017, 2016], "size": [1.7, 2.5]})
    reconciled, items, sources = _merge(first, second, [TITLE], [_pair(0, 0), _pair(1, 1)])
    table, _ = apply_review_decisions(reconciled, items, {"0-0": {"action": "keep_both"}}, sources)
    assert sorted(table["year"]) == ["2015", "2016", "2017"]


def test_a_custom_join_takes_the_rest_from_the_first_record_of_the_pair():
    first = pd.DataFrame({"title": ["Paper", "Paper"], "year": [2001, 2002], "site": ["a", "b"]})
    second = pd.DataFrame({"name": ["Paper"], "year": [2001], "site": ["a"]})
    reconciled, items, sources = _merge(first, second, [TITLE], [_pair(0, 0), _pair(1, 0, "potential")])
    decision = {"action": "custom", "fields": {"year": {"choice": "custom", "value": "1999"}}}
    table, _ = apply_review_decisions(reconciled, items, {"1-0": decision}, sources)
    assert table[["year", "site"]].values.tolist() == [["1999", "b"]]


def test_a_longitude_is_found_by_distance_when_its_name_does_not_tell():
    first = pd.DataFrame({"title": ["Site"], "coord_y": [10.0], "coord_x": [20.0], "size": [3]})
    second = pd.DataFrame({"name": ["Site"], "coord_y": [50.0], "coord_x": [60.0], "size": [4]})
    geo = {"into_": "coord_y", "from_": "coord_y", "similarity": {"scorer": "geo", "within": 5, "longitude": {"into_": "coord_x", "from_": "coord_x"}}}
    reconciled, items, sources = _merge(first, second, [TITLE, geo], [_pair(0, 0)])
    assert items[0]["coordinates"] == [["coord_y", "coord_x"]] and items[0]["map"]["second"] == [50.0, 60.0]
    decision = {"action": "custom", "fields": {"coord_y": {"choice": "second"}}}
    table, _ = apply_review_decisions(reconciled, items, {"0-0": decision}, sources)
    assert table[["coord_y", "coord_x", "size"]].values.tolist() == [["50.0", "60.0", "3"]]


@pytest.mark.parametrize("with_ids", [True, False])
def test_a_decision_does_not_carry_over_to_another_pair_with_the_same_conflict(with_ids):
    def items_for(title, record):
        first = pd.DataFrame({"title": [title], "year": [2015]})
        second = pd.DataFrame({"name": [title], "year": [2016]})
        pair = {**_pair(0, 0), "first_id": record if with_ids else None, "second_id": record if with_ids else None}
        return _merge(first, second, [TITLE], [pair])

    _, (decided,), _ = items_for("Paper one", "W1")
    reconciled, items, sources = items_for("Totally other", "W2")
    decision = {"action": "keep_second", "fingerprint": decided["fingerprint"], "records": decided["records"]}
    table, summary = apply_review_decisions(reconciled, items, {"0-0": decision}, sources)
    assert (table["year"].tolist(), summary["stale_decisions"]) == (["2015"], 1)


def test_sources_are_read_the_way_merge_numbered_them(tmp_path):
    first = pd.DataFrame({"title": ["One"], "year": [2015], "ok": [True], "day": pd.to_datetime(["2015-01-01"])})
    second = pd.DataFrame(
        {"name": ["One", "dup", "dup", "last"], "year": [2016, 1, 1, 2], "ok": [False, True, True, True], "day": pd.to_datetime(["2015-02-01"] * 4)}
    )
    distinct = second.drop_duplicates().reset_index(drop=True)
    reconciled, conflicts, _ = reconcile_and_audit(first, distinct, [TITLE], [_pair(0, 0)], column_distance)
    for name, table in {"r": reconciled, "c": conflicts}.items():
        table.to_csv(tmp_path / f"{name}.csv", index=False)
    for name, table in {"first": first, "second": second}.items():
        table.to_excel(tmp_path / f"{name}.xlsx", index=False, engine="openpyxl")
    sources = load_sources(
        [tmp_path / "first.xlsx", tmp_path / "second.xlsx"], read_table(tmp_path / "c.csv"), read_table(tmp_path / "r.csv")
    )
    assert sources[1]["name"].tolist() == ["One", "dup", "last"]


def test_a_carriage_return_inside_a_cell_survives_the_export(merged):
    table = read_table(merged["reconciled"])
    table.loc[0, "note"] = "line1\rline2"
    table.to_csv(merged["reconciled"], index=False, lineterminator="\r\n")
    ReviewSession(merged["conflicts"], merged["decisions"], (), merged["reconciled"], None, merged["out"]).export()
    assert b'"line1\rline2"' in merged["out"].read_bytes()


def test_a_code_keeps_its_own_spelling():
    first = pd.DataFrame({"title": ["One", "Two"], "no": ["007", "e1"], "year": [2015, 2016]})
    second = pd.DataFrame({"name": ["One", "Two"], "no": ["7", "e1"], "year": [2017, 2016]})
    reconciled, items, sources = _merge(first, second, [TITLE], [_pair(0, 0), _pair(1, 1)])
    split, _ = apply_review_decisions(reconciled, items, {"0-0": {"action": "keep_both"}}, sources)
    assert split["no"].tolist() == ["007", "7", "e1"]
    pick = {"action": "custom", "fields": {"no": {"choice": "second"}}}
    picked, _ = apply_review_decisions(reconciled, items, {"0-0": pick}, sources)
    assert picked["no"].tolist() == ["7", "e1"]


def test_only_the_groups_a_reviewer_cut_are_regrouped(monkeypatch):
    n = 400
    table = pd.DataFrame({"title": ["Editorial"] * n + ["P", "P"], "year": [2000] * n + [1, 2]})
    pairs = [_pair(0, k) for k in range(1, n)] + [_pair(n, n + 1)]
    reconciled, items, sources = _merge(table, table, [{**TITLE, "from_": "title"}], pairs, [table], self_dedup=True)
    sizes = []
    split = review._split
    monkeypatch.setattr(review, "_split", lambda rows, *a: sizes.append(sum(map(len, rows))) or split(rows, *a))
    result, _ = apply_review_decisions(reconciled, items, {f"{n}-{n + 1}": {"action": "keep_both"}}, sources)
    assert sizes == [2] and len(result) == 3


def test_a_large_cluster_can_be_cut():
    members = [(0, k) for k in range(3000)]
    enemies = {members[0]: {members[7]}, members[7]: {members[0]}}
    groups = review._split([members], enemies, [], Counter({frozenset((members[0], members[9])): 1}))
    assert sorted(map(len, groups)) == [1, 2999]
    assert [members[7]] in groups


def test_only_columns_holding_coordinates_are_paired_by_name():
    first = pd.DataFrame({"title": ["A"], "lat": [10.0], "lon": [20.0], "long": ["short"], "y": [1], "x": ["left"]})
    second = pd.DataFrame({"title": ["A"], "lat": [50.0], "lon": [60.0], "long": ["longer"], "y": [2], "x": ["right"]})
    geo = {"into_": "lat", "from_": "lat", "similarity": {"scorer": "geo", "within": 5, "longitude": {"into_": "lon", "from_": "lon"}}}
    reconciled, items, sources = _merge(first, second, [{**TITLE, "from_": "title"}, geo], [_pair(0, 0)])
    assert items[0]["coordinates"] == [["lat", "lon"]]
    pick = {"action": "custom", "fields": {"lat": {"choice": "second"}, "y": {"choice": "second"}}}
    table, _ = apply_review_decisions(reconciled, items, {"0-0": pick}, sources)
    assert table[["lat", "lon", "long", "y", "x"]].values.tolist() == [["50.0", "60.0", "short", "2", "left"]]


def test_a_shared_longitude_does_not_pair_an_unrelated_column():
    first = pd.DataFrame({"title": ["A", "B"], "samples": [3, 8], "coord_y": [10.0, 40.0], "coord_x": [20.0, 30.0]})
    second = pd.DataFrame({"name": ["A", "B"], "samples": [3, 9], "coord_y": [50.0, 60.0], "coord_x": [20.0, 70.0]})
    geo = {"into_": "coord_y", "from_": "coord_y", "similarity": {"scorer": "geo", "within": 5, "longitude": {"into_": "coord_x", "from_": "coord_x"}}}
    _, items, _ = _merge(first, second, [TITLE, geo], [_pair(0, 0), _pair(1, 1)])
    assert items[0]["coordinates"] == [["coord_y", "coord_x"]]
    _, items, _ = _merge(first[:1], second[:1], [TITLE, geo], [_pair(0, 0)])
    assert items[0]["coordinates"] == []


@pytest.mark.parametrize("union_columns", [True, False])
def test_a_column_renamed_onto_a_taken_name_is_told_apart(union_columns):
    first = pd.DataFrame({"title": ["A"], "cra": [10], "site": ["x"]})
    second = pd.DataFrame({"name": ["A"], "age": [10], "cra": [777], "site": ["y"]})
    age = {"into_": "cra", "from_": "age", "similarity": {"scorer": "numeric", "within": 0}}
    reconciled, items, sources = _merge(
        first, second, [TITLE, age], [_pair(0, 0)], reconcile_cfg={"union_columns": union_columns}
    )
    table, _ = apply_review_decisions(reconciled, items, {"0-0": {"action": "keep_both"}}, sources)
    assert table["cra"].tolist() == ["10", "10"]


@pytest.mark.parametrize(
    "decisions, year",
    [
        ({"1-2": {"action": "keep_first"}}, "1"),
        (
            {
                "0-1": {"action": "custom", "fields": {"year": {"choice": "custom", "value": "1999"}}},
                "0-2": {"action": "keep_second"},
            },
            "1999",
        ),
    ],
)
def test_a_value_the_decisions_do_not_settle_is_counted(decisions, year):
    table = pd.DataFrame({"title": ["T"] * 3, "year": [1, 2, 3]})
    pairs = [_pair(0, 1), _pair(0, 2)]
    reconciled, items, sources = _merge(table, table, [{**TITLE, "from_": "title"}], pairs, [table], self_dedup=True)
    result, summary = apply_review_decisions(reconciled, items, decisions, sources)
    assert (result["year"].tolist(), summary["contradictions"]) == ([year], 1)


def test_a_partial_save_does_not_revive_a_stale_decision(merged):
    old = {"action": "keep_second", "comment": "about another pair", "fingerprint": "old"}
    merged["decisions"].write_text(json.dumps({"0-0": old}), encoding="utf-8")
    saved = _session(merged).save_decisions({"0-0": {"comment": "new"}})["0-0"]
    assert (saved.get("action"), saved["comment"]) == (None, "new")


def test_an_excel_merge_output_can_be_reviewed(merged, tmp_path):
    book = tmp_path / "reconciled.xlsx"
    pd.read_csv(merged["reconciled"]).to_excel(book, index=False, engine="openpyxl")
    merged["decisions"].write_text('{"1-1": {"action": "keep_second"}}', encoding="utf-8")
    result = _review(merged, "--reconciled", str(book), "--apply-only")
    assert result.exit_code == 0, result.output
    assert _row(read_table(tmp_path / "reconciled-reviewed.csv"), "id", "A2")["cra"] == "3975"
    assert "must be a .csv" in _review(merged, "--reconciled", str(book), "-o", str(tmp_path / "x.xlsx")).output


def test_columns_that_may_be_renamed_are_not_offered_without_the_reconciled_table():
    first = pd.DataFrame({"title": ["One"], "year": [2015]})
    second = pd.DataFrame({"name": ["One"], "year": [2016]})
    _, conflicts, _ = reconcile_and_audit(first, second, [TITLE], [_pair(0, 0)], column_distance)
    (item,) = build_review_items(conflicts, None, [first, second])
    context = {c["column"]: c for c in item["context"]}
    assert "name" not in context and context["title"]["second"] is None


def test_a_page_from_an_earlier_merge_cannot_save(merged):
    session = _session(merged)
    with pytest.raises(ValueError, match="Reload"):
        session.save_decisions({"0-0": {"action": "keep_first", "fingerprint": "old"}})
    current = {k: session.items[0][k] for k in ("fingerprint", "records")}
    assert session.save_decisions({"0-0": {"action": "keep_first", **current}})["0-0"]["action"] == "keep_first"
    assert session.save_decisions({"0-0": {"action": "", **current}}) == {"0-0": None}


def test_long_whole_numbers_are_kept_exactly(tmp_path):
    first = pd.DataFrame({"title": ["One"], "code": [12345678901234567], "size": [1.5]})
    second = pd.DataFrame({"name": ["One"], "code": [12345678901234999], "size": [1.7]})
    reconciled, conflicts, _ = reconcile_and_audit(first, second, [TITLE], [_pair(0, 0)], column_distance)
    for name, table in {"first": first, "second": second, "r": reconciled, "c": conflicts}.items():
        table.to_csv(tmp_path / f"{name}.csv", index=False)
    conflicts, reconciled = read_table(tmp_path / "c.csv"), read_table(tmp_path / "r.csv")
    assert conflicts["first_value"].iat[0] == "12345678901234567"
    sources = load_sources([tmp_path / "first.csv", tmp_path / "second.csv"], conflicts, reconciled)
    items = build_review_items(conflicts, reconciled, sources)
    table, _ = apply_review_decisions(reconciled, items, {"0-0": {"action": "keep_second"}}, sources)
    assert table["code"].tolist() == ["12345678901234999"]


def test_a_position_merged_field_by_field_is_replaced_as_a_whole():
    first = pd.DataFrame({"title": ["A"], "latitude": [40.0], "longitude": [None]})
    second = pd.DataFrame({"title": ["A"], "latitude": [41.0], "longitude": [12.0]})
    reconciled, items, sources = _merge(first, second, [{**TITLE, "from_": "title"}], [_pair(0, 0)])
    assert reconciled[["latitude", "longitude"]].values.tolist() == [["40.0", "12.0"]]
    table, summary = apply_review_decisions(reconciled, items, {"0-0": {"action": "keep_second"}}, sources)
    assert table[["latitude", "longitude"]].values.tolist() == [["41.0", "12.0"]]
    assert summary["contradictions"] == 0


@pytest.mark.parametrize("change", [{"note": "corrected"}, "dropped"])
def test_a_pick_is_stale_once_the_picked_value_changed(merged, change):
    pick = {"action": "custom", "fields": {"note": {"choice": "second"}}}
    saved = _session(merged).save_decisions({"0-0": pick})
    assert saved["0-0"]["fields"]["note"] == {"choice": "second", "value": "from second"}

    for name in ("second", "reconciled"):
        table = read_table(merged[name])
        if change == "dropped":
            table = table.drop(columns="note")
        else:
            table["note"] = table["note"].replace("from second", "corrected")
        table.to_csv(merged[name], index=False)
    if change == "dropped":
        table = read_table(merged["first"]).drop(columns="note")
        table.to_csv(merged["first"], index=False)
    session = _session(merged)
    assert session.decisions_for_page()["0-0"]["stale"]
    assert session.export()["stale_decisions"] == 1


def test_times_with_fractions_match_their_source(tmp_path):
    day = lambda *times: pd.to_datetime([f"2015-01-01 {t}" for t in times], format="ISO8601")  # noqa: E731
    first = pd.DataFrame({"title": ["One", "Two"], "at": day("12:30:00.500", "12:00:00")})
    second = pd.DataFrame({"title": ["One", "Two"], "at": day("12:31:00.250", "12:01:00")})
    reconciled, conflicts, _ = reconcile_and_audit(
        first, second, [{**TITLE, "from_": "title"}], [_pair(0, 0), _pair(1, 1)], column_distance
    )
    for name, table in {"r": reconciled, "c": conflicts}.items():
        table.to_csv(tmp_path / f"{name}.csv", index=False)
    for name, table in {"first": first, "second": second}.items():
        table.to_excel(tmp_path / f"{name}.xlsx", index=False, engine="openpyxl")
    paths = [tmp_path / "first.xlsx", tmp_path / "second.xlsx"]
    assert len(load_sources(paths, read_table(tmp_path / "c.csv"), read_table(tmp_path / "r.csv"))) == 2


@pytest.mark.skipif(shutil.which("node") is None, reason="needs Node.js to parse the page's script")
def test_the_script_of_the_page_parses(tmp_path):
    script = PAGE.split("<script>")[1].split("</script>")[0].replace("__META__", "{}")
    (tmp_path / "page.js").write_text(script, encoding="utf-8")
    result = subprocess.run(["node", "--check", str(tmp_path / "page.js")], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


def test_long_numbers_next_to_a_blank_match_their_source(tmp_path):
    first = pd.DataFrame({"title": ["One", "Two"], "code": [12345678901234568, None]})
    second = pd.DataFrame({"title": ["One"], "code": [22345678901234568]})
    reconciled, conflicts, _ = reconcile_and_audit(
        first, second, [{**TITLE, "from_": "title"}], [_pair(0, 0)], column_distance
    )
    for name, table in {"first": first, "second": second, "r": reconciled, "c": conflicts}.items():
        table.to_csv(tmp_path / f"{name}.csv", index=False)
    assert load_sources([tmp_path / "first.csv", tmp_path / "second.csv"], read_table(tmp_path / "c.csv"))


def test_ids_are_written_one_way():
    first = pd.DataFrame({"no": [11, 12, None], "title": ["One", "Two", "Three"], "year": [1, 2, 3]})
    second = pd.DataFrame({"title": ["One"], "year": [9]})
    pair = {**_pair(0, 0), "first_id": 11.0}
    reconciled, items, _ = _merge(first, second, [{**TITLE, "from_": "title"}], [pair], first_id_col="no")
    assert reconciled["_tesci_first_id"].tolist() == ["11", "12", ""] and items[0]["first_id"] == "11"


def test_a_reconciled_table_from_another_merge_is_refused():
    columns = [{**TITLE, "from_": "title"}]
    tables = [pd.DataFrame({"title": ["A"], "y": [y]}) for y in (1, 4, 7)]
    _, conflicts, _ = reconcile_and_audit(tables[0], tables[1], columns, [_pair(0, 0)], column_distance)
    other, _, _ = reconcile_and_audit(tables[2], tables[2], columns, [_pair(0, 0)], column_distance)
    apart, _, _ = reconcile_and_audit(tables[0], tables[1], columns, [_pair(0, 0, "potential")], column_distance)
    for reconciled in (other, apart):
        with pytest.raises(ValueError, match="same merge"):
            build_review_items(conflicts, reconciled)
    reviewed = other.assign(_tesci_review_status="")
    with pytest.raises(ValueError, match="reviewed already"):
        build_review_items(conflicts, reviewed)


def test_a_name_two_source_columns_could_explain_is_not_guessed():
    first = pd.DataFrame({"title": ["A"], "amount": [1], "site": ["x"]})
    second = pd.DataFrame({"title": ["A", "B"], "total": [1, 5], "amount": [2, 5], "site": ["y", "z"]})
    columns = [{**TITLE, "from_": "title"}, {"into_": "amount", "from_": "total", "similarity": {"scorer": "numeric", "within": 0}}]
    reconciled, items, sources = _merge(first, second, columns, [_pair(0, 0)], reconcile_cfg={"union_columns": False})
    table, summary = apply_review_decisions(reconciled, items, {"0-0": {"action": "keep_both"}}, sources)
    assert table["amount"].tolist() == ["1", "1", "5"]


def test_a_session_that_knows_less_keeps_what_a_decision_was_based_on(merged):
    saved = _session(merged).save_decisions({"0-0": {"action": "custom", "fields": {"note": {"choice": "second"}}}})
    less = ReviewSession(merged["conflicts"], merged["decisions"])
    less._by_id["0-0"]["records"] = ""
    merged["decisions"].write_text(json.dumps({"0-0": {**saved["0-0"], "records": "abc"}}), encoding="utf-8")
    again = less.save_decisions({"0-0": {"comment": "checked", "fields": saved["0-0"]["fields"]}})["0-0"]
    assert (again["fields"], again["records"]) == (saved["0-0"]["fields"], "abc")


def test_a_typed_half_does_not_need_the_unknown_other_half():
    first = pd.DataFrame({"title": ["A", "A"], "latitude": [10.0, 20.0], "longitude": [5.0, 6.0]})
    second = pd.DataFrame({"name": ["A"], "lat": [30.0], "long": [None]})
    pairs = [_pair(0, 0), _pair(1, 0, "potential")]
    reconciled, conflicts, _ = reconcile_and_audit(first, second, [TITLE, GEO], pairs, column_distance)
    items = build_review_items(conflicts, reconciled)
    decision = {"action": "keep_second", "fields": {"latitude": {"choice": "custom", "value": "41"}}}
    table, _ = apply_review_decisions(reconciled, items, {"1-0": decision})
    assert table["latitude"].tolist() == ["41"]


def test_a_reviewed_table_can_be_merged_and_reviewed_again():
    first = pd.DataFrame({"title": ["One"], "year": [1], "_tesci_review_status": ["custom"]})
    second = pd.DataFrame({"title": ["One"], "year": [2]})
    reconciled, items, _ = _merge(first, second, [{**TITLE, "from_": "title"}], [_pair(0, 0)])
    assert "_tesci_review_status" not in reconciled and len(items) == 1


def test_ids_may_come_from_an_earlier_merge():
    first = pd.DataFrame({"_tesci_first_id": ["W1", "W2"], "title": ["One", "Two"], "year": [1, 2]})
    second = pd.DataFrame({"_tesci_first_id": ["S1"], "title": ["One"], "year": [3]})
    columns = [{**TITLE, "from_": "title"}]
    ids = {"first_id_col": "_tesci_first_id", "second_id_col": "_tesci_first_id"}
    reconciled, items, _ = _merge(first, second, columns, [_pair(0, 0)], **ids)
    assert reconciled["_tesci_first_id"].tolist() == ["W1", "W2"] and items[0]["second_id"] == "S1"
    clusters, _, _ = _merge(first, first, columns, [_pair(0, 1)], [first], self_dedup=True, first_id_col="_tesci_first_id")
    assert clusters["_tesci_second_id"].tolist() == ["W2"]
    with pytest.raises(ValueError, match="cannot be compared"):
        _merge(first, second, [{**TITLE, "into_": "_tesci_first_id", "from_": "_tesci_first_id"}], [_pair(0, 0)])


def test_a_picked_position_is_replayed_whole_without_the_sources(merged):
    saved = _session(merged).save_decisions({"0-0": {"action": "custom", "fields": {"latitude": {"choice": "second"}}}})
    assert saved["0-0"]["fields"]["latitude"] == {"choice": "second", "value": "42.8", "with": {"longitude": "11.1"}}

    first = pd.DataFrame({"title": ["A"], "latitude": [40.0], "longitude": [10.0], "year": [1]})
    second = pd.DataFrame({"name": ["A"], "lat": [40.01], "long": [10.02], "year": [2]})
    reconciled, conflicts, _ = reconcile_and_audit(first, second, [TITLE, GEO], [_pair(0, 0)], column_distance)
    pick = {"choice": "second", "value": "40.01", "with": {"longitude": "10.02"}}
    items = build_review_items(conflicts, reconciled)
    table, _ = apply_review_decisions(reconciled, items, {"0-0": {"action": "custom", "fields": {"latitude": pick}}})
    assert table[["latitude", "longitude"]].values.tolist() == [["40.01", "10.02"]]


def test_a_value_a_field_rule_chose_is_counted_when_its_record_leaves():
    table = pd.DataFrame({"title": ["T"] * 3, "cited": [1, 2, 3]})
    columns, pairs = [{**TITLE, "from_": "title"}], [_pair(0, 1), _pair(0, 2)]
    decide = {"0-2": {"action": "keep_both"}, "1-2": {"action": "keep_both"}}
    for rules, expected in (({"field_rules": {"cited": "max"}}, 1), ({}, 0)):
        reconciled, items, sources = _merge(table, table, columns, pairs, [table], self_dedup=True, reconcile_cfg=rules)
        _, summary = apply_review_decisions(reconciled, items, decide, sources)
        assert summary["contradictions"] == expected


def test_a_custom_decision_is_stale_once_the_pair_is_joined(merged):
    session = _session(merged)
    saved = session.save_decisions({"2-2": {"action": "custom", "fields": {"cra": {"choice": "first"}}}})["2-2"]
    assert not review._is_stale(session.items[2], saved)
    assert review._is_stale({**session.items[2], "joined": True}, saved)


def test_a_latitude_whose_name_repeats_the_syllable_finds_its_longitude():
    assert review._longitudes_by_name("calculated_lat", ["calculated_lat", "calculated_lon"]) == ["calculated_lon"]


def test_ids_beyond_the_reach_of_a_float_are_not_made_up():
    first = pd.DataFrame({"no": [1234567890123456789, 1234567890123456790, None], "title": ["A", "B", "C"], "year": [1, 2, 3]})
    second = pd.DataFrame({"title": ["A"], "year": [9]})
    reconciled, _, _ = _merge(first, second, [{**TITLE, "from_": "title"}], [_pair(0, 0)], first_id_col="no")
    assert "e+18" in reconciled["_tesci_first_id"].iat[0]


def test_a_blank_id_in_a_cluster_stays_blank():
    table = pd.DataFrame({"no": ["1", None, "3"], "title": ["T"] * 3, "year": [1, 2, 3]})
    columns, pairs = [{**TITLE, "from_": "title"}], [_pair(0, 1), _pair(0, 2)]
    reconciled, items, sources = _merge(table, table, columns, pairs, [table], self_dedup=True, first_id_col="no")
    decide = {pair: {"action": "keep_both"} for pair in ("0-1", "1-2")}
    result, _ = apply_review_decisions(reconciled, items, decide, sources)
    assert dict(zip(result["_tesci_first_index"], result["_tesci_first_id"])) == {"0": "1", "1": ""}


def test_files_that_are_not_what_they_should_be_are_named(merged, tmp_path):
    merged["decisions"].write_text("{}", encoding="utf-8")
    assert "not a table that merge reconciled" in _review(merged, "-r", str(merged["first"]), "--apply-only").output
    other = tmp_path / "other.csv"
    read_table(merged["reconciled"]).drop(columns="sitename").to_csv(other, index=False)
    assert "same merge" in _review(merged, "-r", str(other), "--apply-only").output
    notes = tmp_path / "notes.json"
    for content in ({"0-0": "keep_first"}, [{"id": "0-0", "rationale": ["a", "b"]}]):
        notes.write_text(json.dumps(content), encoding="utf-8")
        with pytest.raises(ValueError, match="notes.json"):
            load_annotations(notes)


def test_a_save_based_on_an_older_entry_is_refused(merged):
    session = _session(merged)
    first = session.save_decisions({"0-0": {"comment": "checked with the lab", "seen": ""}})["0-0"]
    with pytest.raises(ValueError, match="another window"):
        session.save_decisions({"0-0": {"action": "keep_first", "comment": "", "seen": ""}})
    session.save_decisions({"0-0": {"action": "keep_first", "seen": first["updated"]}})
    assert session.load_decisions()["0-0"]["comment"] == "checked with the lab"


def test_line_breaks_compare_equal_whatever_their_kind():
    assert review._same("p\r\nq", "p\n\nq")


def test_outputs_saved_as_excel_match_sources_with_more_digits(tmp_path):
    first = pd.DataFrame({"title": ["One"], "size": [0.30000000000000004], "code": [12345678901234567]})
    second = pd.DataFrame({"title": ["One"], "size": [1.1000000000000001], "code": [22345678901234999]})
    reconciled, conflicts, _ = reconcile_and_audit(
        first, second, [{**TITLE, "from_": "title"}], [_pair(0, 0)], column_distance
    )
    for name, table in {"r": reconciled, "c": conflicts}.items():
        table.to_excel(tmp_path / f"{name}.xlsx", index=False, engine="openpyxl")
    for name, table in {"first": first, "second": second}.items():
        table.to_csv(tmp_path / f"{name}.csv", index=False)
    conflicts, reconciled = read_table(tmp_path / "c.xlsx"), read_table(tmp_path / "r.xlsx")
    sources = load_sources([tmp_path / "first.csv", tmp_path / "second.csv"], conflicts, reconciled)
    items = build_review_items(conflicts, reconciled, sources)
    table, _ = apply_review_decisions(reconciled, items, {"0-0": {"action": "keep_second"}}, sources)
    assert table["code"].tolist() == ["22345678901234999"]
    assert not review._written_from("007", "7")


def test_a_blank_renamed_column_does_not_hide_the_record_id():
    first = pd.DataFrame({"id": ["A0", "A1"], "title": ["One", "Two"], "year": [1, 2], "lon": [None, None]})
    second = pd.DataFrame({"id": ["B0", "B1"], "title": ["One", "Two"], "year": [3, 2], "x": [None, None]})
    columns = [{**TITLE, "from_": "title"}, {"into_": "lon", "from_": "x", "similarity": {"above": 90, "cutoff": 80}}]
    ids = {"first_id_col": "id", "second_id_col": "id"}
    reconciled, items, sources = _merge(first, second, columns, [_pair(0, 0), _pair(1, 1)], **ids)
    table, _ = apply_review_decisions(reconciled, items, {"0-0": {"action": "keep_both"}}, sources)
    assert table["id"].tolist() == ["A0", "B0", "A1"]


def test_a_filled_blank_shows_which_column_was_renamed():
    first = pd.DataFrame({"title": ["A"], "cra": [None], "site": ["x"]})
    second = pd.DataFrame({"title": ["A"], "age": [200], "cra": [100], "site": ["y"]})
    age = {"into_": "cra", "from_": "age", "similarity": {"scorer": "numeric", "within": 0}}
    reconciled, items, sources = _merge(
        first, second, [{**TITLE, "from_": "title"}, age], [_pair(0, 0)], reconcile_cfg={"union_columns": False}
    )
    table, _ = apply_review_decisions(reconciled, items, {"0-0": {"action": "keep_both"}}, sources)
    assert table["cra"].tolist() == ["", "200"]


def test_the_bookkeeping_of_an_earlier_merge_is_not_reviewed():
    first = pd.DataFrame({"title": ["One"], "year": [1], "_tesci_source": ["first"], "_tesci_first_index": [4]})
    second = pd.DataFrame({"title": ["One"], "year": [2], "_tesci_source": ["cluster"], "_tesci_first_index": [7]})
    columns = [{**TITLE, "from_": "title"}]
    reconciled, items, sources = _merge(first, second, columns, [_pair(0, 0, "potential")])
    assert [f["column"] for f in items[0]["fields"]] == ["year"]
    table, _ = apply_review_decisions(reconciled, items, {"0-0": {"action": "keep_second"}}, sources)
    assert table[["year", "_tesci_source", "_tesci_first_index"]].values.tolist() == [["2", "both", "0"]]


def test_a_failed_export_keeps_the_previous_file(merged, monkeypatch):
    session = _session(merged)
    session.export()
    before = merged["out"].read_bytes()

    def stops_half_way(self, path, **kwargs):
        path.write_text("id,lab")
        raise OSError("disk full")

    monkeypatch.setattr(pd.DataFrame, "to_csv", stops_half_way)
    with pytest.raises(OSError):
        session.export()
    assert merged["out"].read_bytes() == before


def test_decisions_on_changed_values_are_not_applied(merged):
    before = read_table(merged["reconciled"])
    table, summary = _apply(merged, {"1-1": {"action": "keep_second", "fingerprint": "old"}, "9-9": {"action": "unsure"}})
    pd.testing.assert_frame_equal(table[before.columns], before)
    assert (summary["stale_decisions"], summary["unknown_decisions"]) == (1, 1)


def test_sources_in_the_wrong_order_are_refused(merged):
    with pytest.raises(ValueError, match="does not match the sources"):
        load_sources([merged["second"], merged["first"]], read_table(merged["conflicts"]))


def test_annotations_attach_to_their_pair(merged, tmp_path):
    path = tmp_path / "notes.csv"
    pd.DataFrame(
        [{"first_index": 0, "second_index": 0, "suggested_action": "keep_second", "confidence": 0.9, "rationale": "p3k14c is right"}]
    ).to_csv(path, index=False)
    items = build_review_items(read_table(merged["conflicts"]), annotations=load_annotations(path))
    assert items[0]["annotation"]["suggested_action"] == "keep_second"
    assert items[0]["annotation"]["confidence"] == "high"
    assert items[1]["annotation"] is None


def _session(paths):
    return ReviewSession(
        paths["conflicts"], paths["decisions"], [paths["first"], paths["second"]], paths["reconciled"], None, paths["out"]
    )


@pytest.fixture
def server(merged):
    server = make_server(_session(merged), port=0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()
    thread.join()


def _request(url, body=None, **headers):
    data = None if body is None else json.dumps(body).encode()
    if data is not None:
        headers = {"Content-Type": "application/json", **headers}
    with urllib.request.urlopen(urllib.request.Request(url, data=data, headers=headers)) as response:
        return json.loads(response.read())


def test_server_saves_every_action_and_a_restart_finds_them(server, merged):
    assert len(_request(f"{server}/api/items")) == 3
    fields = {"cra": {"choice": "custom", "value": "3100"}}
    saved = {}
    for pair, decision in [
        ("0-0", {"action": "keep_first"}),
        ("0-0", {"action": "keep_both", "comment": "ß"}),
        ("1-1", {"action": "keep_second"}),
        ("1-1", {"action": "custom", "fields": fields}),
        ("2-2", {"action": "unsure", "comment": "later"}),
    ]:
        saved.update(_request(f"{server}/api/decision", {pair: decision}))

    reloaded = _session(merged).load_decisions()
    assert reloaded == saved == _request(f"{server}/api/decisions")
    assert reloaded["0-0"]["comment"] == "ß" and reloaded["1-1"]["fields"] == fields
    assert not list(merged["decisions"].parent.glob("*.tmp"))

    assert _request(f"{server}/api/export", {})["rows"] == len(read_table(merged["out"]))
    assert _request(f"{server}/api/decision", {"0-0": None}) == {"0-0": None}
    assert "0-0" not in _session(merged).load_decisions()


def test_parallel_saves_all_reach_the_file(merged):
    session = _session(merged)
    done = threading.Event()
    failures = []

    def read():
        while not done.is_set():
            try:
                session.decisions_for_page()
            except Exception as e:  # noqa: BLE001 - reported by the assertion below
                failures.append(e)

    reader = threading.Thread(target=read)
    reader.start()
    threads = [
        threading.Thread(target=session.save_decisions, args=({pair: {"comment": f"{pair} {n}"}},))
        for n in range(10)
        for pair in ("0-0", "1-1", "2-2")
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    done.set()
    reader.join()
    assert not failures
    assert set(session.load_decisions()) == {"0-0", "1-1", "2-2"}


@pytest.mark.parametrize(
    "headers",
    [{"Host": "evil.example"}, {"Origin": "http://evil.example"}, {"Content-Type": "text/plain"}],
)
def test_server_refuses_requests_from_other_sites(server, merged, headers):
    with pytest.raises(urllib.error.HTTPError) as refused:
        _request(f"{server}/api/decision", {"0-0": {"action": "keep_first"}}, **headers)
    assert refused.value.code == 403
    assert not merged["decisions"].exists()


def test_server_rejects_an_unknown_action(server):
    with pytest.raises(urllib.error.HTTPError) as refused:
        _request(f"{server}/api/decision", {"0-0": {"action": "delete"}})
    assert refused.value.code == 400


def test_an_unreadable_decisions_file_is_not_the_fault_of_the_decision(server, merged):
    merged["decisions"].write_text("{", encoding="utf-8")
    with pytest.raises(urllib.error.HTTPError) as failed:
        _request(f"{server}/api/decision", {"0-0": {"action": "unsure"}})
    assert failed.value.code == 500
    assert merged["decisions"].read_text(encoding="utf-8") == "{"


def _review(paths, *extra):
    return CliRunner().invoke(
        similarity_cli,
        ["review", "--conflicts", str(paths["conflicts"]), "--decisions", str(paths["decisions"]), *extra],
    )


def test_apply_only_writes_the_same_bytes_every_time(merged):
    decisions = {"0-0": {"action": "keep_both"}, "1-1": {"action": "keep_second"}, "2-2": {"action": "keep_first"}}
    merged["decisions"].write_text(json.dumps(decisions), encoding="utf-8")
    args = ["--reconciled", str(merged["reconciled"]), "--out", str(merged["out"]), "--apply-only"]

    written = []
    for _ in range(2):
        result = _review(merged, *args)
        assert result.exit_code == 0, result.output
        written.append(merged["out"].read_bytes())
    assert written[0] == written[1] and b"\r\n" in written[0]
    assert json.loads(result.output)["not_reviewed"] == 0


def test_apply_only_needs_a_reconciled_table_and_never_overwrites_it(merged):
    merged["decisions"].write_text("{}", encoding="utf-8")
    assert "--reconciled is needed" in _review(merged, "--apply-only").output
    same = str(merged["reconciled"])
    assert "would overwrite" in _review(merged, "--reconciled", same, "--out", same, "--apply-only").output
