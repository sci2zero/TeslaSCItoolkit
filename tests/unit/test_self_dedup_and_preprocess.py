"""Deduplicating a table against itself, the text preprocessors, and OpenAlex paging."""

from __future__ import annotations

from urllib.parse import parse_qs, urlparse

import pandas as pd
import pytest

from tesci.api.providers import openalex
from tesci.linkage import assign_self_dedup_clusters, generate_candidate_pairs
from tesci.markup import strip_markup_text
from tesci.reconcile import reconcile_and_audit
from tesci.similarity import (
    _preprocess_data,
    column_distance,
    safe_remove,
    safe_replace,
    _match_labels_to_candidates,
)
from tests.helpers import merge_column

REFERENCE = {"from_": "title", "into_": "title", "is_reference": True, "similarity": {"above": 90, "cutoff": 75}}


def _config(decision: dict | None = None, columns: list[dict] | None = None, **merge) -> dict:
    merge_section = {
        "id_columns": {"first": "id"},
        "reconcile": {"enabled": True, "prefer": "first"},
        "columns": columns
        or [
            merge_column("Title", "Title", above=90, cutoff=80, is_reference=True),
            {"from_": "Year", "into_": "Year", "similarity": {"scorer": "numeric", "within": 0, "at_most": 1}},
        ],
        **merge,
    }
    if decision:
        merge_section["decision"] = decision
    return {
        "join": {"similarity": True, "similarity_config": {"merge": merge_section}},
        "data": {"dest": "merged.xlsx"},
    }


def _table() -> list[dict]:
    """Rows 2, 5 and 8 are one work; the other titles share nothing."""
    titles = [
        "Seismic retrofitting of masonry bridges",
        "Quantum optics in cold atomic gases",
        "Radiocarbon calibration in central Europe",
        "Wind turbine blade fatigue under gusts",
        "Municipal waste sorting with robots",
        "Radiocarbon calibration in central Europe",
        "Fluid dynamics of glacier meltwater",
        "Bayesian phylogeny of alpine beetles",
        "Radiocarbon calibration in Central Europe",
    ]
    cited = [1, 2, None, 4, 5, 12, 7, 8, 18]
    return [
        {"id": f"r{i}", "Title": title, "Year": 2000 if i in (2, 5, 8) else 1950 + i, "Cited": c}
        for i, (title, c) in enumerate(zip(titles, cited))
    ]


@pytest.mark.parametrize("decision", [None, {"method": "fellegi_sunter", "top_k": 2}])
def test_single_source_collapses_a_three_row_cluster(tesci_project, captured_outputs, decision):
    tesci_project.write_config(_config(decision))
    table = tesci_project.add_csv("table.csv", _table())

    result = tesci_project.run("similarity", "merge", "--src", str(table))

    assert result.exit_code == 0, result.output
    pairs = captured_outputs["config-final-pairs.csv"]
    assert (pairs["first_index"] < pairs["second_index"]).all()
    assert not pairs.duplicated(["first_index", "second_index"]).any()

    reconciled = captured_outputs["config-final-reconciled.csv"].set_index("_tesci_first_id")
    assert sorted(reconciled.index) == ["r0", "r1", "r2", "r3", "r4", "r6", "r7"]
    assert reconciled.loc["r2", "_tesci_second_id"] == "r5;r8"
    assert reconciled.loc["r2", "cited"] == 12
    assert (reconciled["_tesci_source"] == "cluster").sum() == 1

    conflicts = captured_outputs["config-final-conflicts.csv"]
    cited = conflicts[conflicts["into_column"] == "cited"]
    assert cited[["first_id", "second_id"]].values.tolist() == [["r5", "r8"]]


def test_single_source_buckets_hold_one_row_per_record(tesci_project, captured_outputs):
    tesci_project.write_config(_config())
    table = tesci_project.add_csv("table.csv", _table())

    tesci_project.run("similarity", "merge", "--src", str(table))

    buckets = [captured_outputs[f"config-{name}-matches.xls"] for name in ("exact", "suggested", "no")]
    assert sorted(pd.concat(buckets)["id"]) == ["r0", "r1", "r2", "r3", "r4", "r6", "r7"]


def test_same_path_twice_needs_the_self_dedup_setting(tesci_project, captured_outputs):
    tesci_project.write_config(_config(self_dedup=True))
    table = str(tesci_project.add_csv("table.csv", _table()))

    assert tesci_project.run("similarity", "merge", "-s", table, "-s", table).exit_code == 0

    assert len(captured_outputs["config-final-reconciled.csv"]) == 7


def test_self_dedup_rejects_two_different_sources(tesci_project):
    tesci_project.write_config(_config({"self_dedup": True}))
    one, two = tesci_project.add_csv("a.csv", _table()), tesci_project.add_csv("b.csv", _table())

    result = tesci_project.run("similarity", "merge", "-s", str(one), "-s", str(two))

    assert isinstance(result.exception, ValueError)
    assert "exactly one source" in str(result.exception)


def test_self_dedup_rejects_columns_that_name_two_different_fields(tesci_project):
    columns = [merge_column("Title", "Article Title", above=90, cutoff=80, is_reference=True)]
    tesci_project.write_config(_config(columns=columns))
    table = tesci_project.add_csv("table.csv", _table())

    result = tesci_project.run("similarity", "merge", "-s", str(table))

    assert "must name the same column" in str(result.exception)


def test_train_exports_a_queue_from_a_single_source(tesci_project, tmp_path):
    tesci_project.write_config(_config({"method": "fellegi_sunter", "top_k": 2}))
    table = tesci_project.add_csv("table.csv", _table())
    queue = tmp_path / "queue.csv"

    result = tesci_project.run("similarity", "train", "-s", str(table), "--active-band", "5", "-o", str(queue))

    assert result.exit_code == 0, result.output
    exported = pd.read_csv(queue)
    assert len(exported) == 5
    assert (exported["first_index"] < exported["second_index"]).all()


def test_candidates_reach_past_identical_rows_and_block_on_exact_ids():
    df = pd.DataFrame(
        {
            "title": ["same", "same", "same", "samme", "entirely different words"],
            "doi": ["", "10.1/x", "", "", "https://doi.org/10.1/X"],
        }
    )

    pairs = {(a, b) for a, b, _ in generate_candidate_pairs(df, df, REFERENCE, top_k=1, self_dedup=True)}
    blocked = generate_candidate_pairs(
        df, df, REFERENCE, exact_blocking_columns=[{"from_": "doi", "into_": "doi"}], self_dedup=True
    )

    assert {(0, 1), (0, 2), (0, 3)} <= pairs
    assert all(a < b for a, b in pairs)
    assert (1, 4) in {(a, b) for a, b, _ in blocked}


def test_cluster_assignment_is_transitive_unless_one_to_one():
    pairs = [(0, 1), (0, 2), (1, 2), (3, 4)]
    scores = [0.9, 0.1, 0.8, 0.2]

    assert assign_self_dedup_clusters(5, pairs, scores, 0.5).tolist() == [True, True, True, False]
    assert assign_self_dedup_clusters(5, pairs, scores, 0.5, one_to_one=True).tolist() == [True, False, False, False]


def test_conflict_across_a_blank_member_is_reported():
    """The two linked pairs each have a blank side, so only comparing 0 with 2 shows it."""
    df = pd.DataFrame({"title": ["same"] * 3, "cited": [5, None, 6]})
    links = [{"first_index": a, "second_index": b, "merged": True, "bucket": "exact"} for a, b in [(0, 1), (1, 2)]]

    reconciled, conflicts, _ = reconcile_and_audit(df, df, [REFERENCE], links, column_distance, self_dedup=True)

    assert conflicts[["first_index", "second_index", "into_column", "bucket"]].values.tolist() == [
        [0, 2, "cited", "transitive"]
    ]
    assert reconciled["cited"].tolist() == [5]


@pytest.mark.parametrize(
    ("reconcile", "cited"),
    [({}, 3), ({"prefer": "second"}, 9), ({"prefer": "most_complete"}, 7), ({"field_rules": {"Cited": "max"}}, 9)],
)
def test_cluster_values_follow_the_reconcile_policy(reconcile, cited):
    df = pd.DataFrame({"title": ["same"] * 3, "cited": [3, 7, 9], "venue": [None, "V", None]})
    links = [{"first_index": 0, "second_index": b, "merged": True, "bucket": "exact"} for b in (1, 2)]

    reconciled, _, _ = reconcile_and_audit(df, df, [REFERENCE], links, column_distance, reconcile, self_dedup=True)

    assert reconciled[["cited", "venue"]].values.tolist() == [[cited, "V"]]


@pytest.mark.parametrize("preprocess", [{"replace": {"https://doi.org/": ""}}, {"remove": ["https://doi.org/"]}])
def test_doi_prefix_is_stripped_from_whole_dois(preprocess):
    df1 = pd.DataFrame({"doi": ["10.1000/a", "nan"]})
    df2 = pd.DataFrame({"doi": ["https://doi.org/10.1000/a", "nan"]})

    _preprocess_data(df1, df2, "doi", "doi", preprocess)

    assert df1["doi"].tolist() == df2["doi"].tolist() == ["10.1000/a", "nan"]


def test_removal_never_eats_into_a_blank_and_blanks_an_emptied_cell():
    df = pd.DataFrame({"doi": ["nan", "na", "xnay"]})

    safe_remove(df, "doi", ["na"])

    assert df["doi"].tolist() == ["nan", "nan", "xy"]


def test_label_replacement_leaves_longer_values_alone():
    df = pd.DataFrame({"type": ["Editorial", "Editorial Material", "nanotube", "-"]})

    safe_replace(df, "type", {"Editorial": "Editorial Material", "nan": "", "-": ""})

    assert df["type"].tolist() == ["Editorial Material", "Editorial Material", "nanotube", ""]


@pytest.mark.parametrize(
    ("raw", "plain"),
    [
        (
            "<mml:math><mml:mi>x</mml:mi><mml:annotation>x</mml:annotation></mml:math> &amp; <i>y</i>",
            "x & y",
        ),
        ("TiO<sub>2</sub>-Based Thick Film pH Sensor", "TiO2-Based Thick Film pH Sensor"),
        ("Effects at p < 0.05 and q > 2", "Effects at p < 0.05 and q > 2"),
        ('<math>\n <mi>k</mi><annotation encoding="TeX">$k$</annotation></math>  means', "k means"),
        ("Plain title", "Plain title"),
        ("Growth at T<Tc and P>Pc", "Growth at T<Tc and P>Pc"),
        ("Part one<br/>Part two", "Part one Part two"),
        ('<p class="x">One</p><p>Two</p>', "One Two"),
    ],
)
def test_strip_markup_text(raw, plain):
    assert strip_markup_text(raw) == plain


def test_strip_tags_setting_applies_to_both_sides_and_keeps_blanks():
    df1 = pd.DataFrame({"title": ["FD<sup>2</sup>", "nan"]})
    df2 = pd.DataFrame({"name": ["FD2", "<i></i>"]})

    _preprocess_data(df1, df2, "name", "title", {"strip_tags": True})

    assert df1["title"].tolist() == ["FD2", "nan"]
    assert df2["name"].tolist() == ["FD2", "nan"]


def test_works_without_an_id_are_not_repeats_of_each_other():
    df = pd.DataFrame({"id": ["W1", None, None, "W1"], "title": ["a", "b", "c", "a"]})

    assert openalex.drop_repeated_works(df)["title"].tolist() == ["a", "b", "c"]


def test_failed_download_reports_the_reason(tesci_project, monkeypatch):
    class _Refused:
        status_code = 401
        text = "API key required for cursor paging"

    monkeypatch.setattr(openalex.requests, "get", lambda url: _Refused())
    tesci_project.write_config(
        {"download": {"provider": "openalex", "url": "https://api.openalex.org/works", "dest": "works.csv"}}
    )

    result = tesci_project.run("download")

    assert "HTTP 401" in str(result.exception)
    assert "API key required" in str(result.exception)


@pytest.mark.parametrize(
    ("url", "expected_sort"),
    [
        ("https://api.openalex.org/works", openalex.DEFAULT_SORT),
        ("https://api.openalex.org/authors", None),
        ("https://api.openalex.org/works?filter=type:article", openalex.DEFAULT_SORT),
        ("https://api.openalex.org/works?sort=relevance_score:desc&cursor=*", "relevance_score:desc"),
    ],
)
def test_download_pages_in_a_stable_order_and_drops_repeated_ids(tesci_project, monkeypatch, url, expected_sort):
    pages = [
        {"results": [{"id": "W1"}, {"id": "W2"}], "meta": {"next_cursor": "abc"}},
        {"results": [{"id": "W2"}, {"id": "W3"}], "meta": {"next_cursor": None}},
    ]
    requested = []

    class _Response:
        status_code = 200

        def __init__(self, page):
            self.json = lambda: page

    def fake_get(requested_url):
        requested.append(parse_qs(urlparse(requested_url).query))
        return _Response(pages[len(requested) - 1])

    monkeypatch.setattr(openalex.requests, "get", fake_get)
    tesci_project.write_config({"download": {"provider": "openalex", "url": url, "dest": "works.csv"}})

    assert tesci_project.run("download").exit_code == 0

    assert tesci_project.read_output("works.csv")["id"].tolist() == ["W1", "W2", "W3"]
    assert [query["cursor"] for query in requested] == [["*"], ["abc"]]
    assert all(query.get("sort", [None]) == [expected_sort] for query in requested)


def test_cluster_coordinates_come_from_one_row_and_record_ids_are_not_conflicts():
    geo = {
        "from_": "lat", "into_": "lat",
        "similarity": {"scorer": "geo", "within": 25, "longitude": {"from_": "lon", "into_": "lon"}},
    }
    df = pd.DataFrame({"id": ["a", "b"], "title": ["same"] * 2, "lat": [45.0, 10.0], "lon": [None, 20.0]})
    link = [{"first_index": 0, "second_index": 1, "merged": True, "bucket": "exact"}]

    reconciled, conflicts, _ = reconcile_and_audit(
        df, df, [REFERENCE, geo], link, column_distance, first_id_col="id", self_dedup=True
    )

    assert reconciled[["lat", "lon"]].values.tolist() == [[10.0, 20.0]]
    assert "id" not in set(conflicts["into_column"])


def test_unescaped_angle_brackets_survive_when_both_sides_name_one_column():
    df = pd.DataFrame({"title": ["Growth at T&lt;Tc and P&gt;Pc"]})

    _preprocess_data(df, df.copy(), "title", "title", {"strip_tags": True})

    assert df["title"].tolist() == ["Growth at T<Tc and P>Pc"]


def test_every_pair_of_identical_titles_is_compared():
    """Rows 1 and 2 are the duplicates; row 0 shares their title but not their year."""
    df = pd.DataFrame({"title": ["Introduction"] * 3})

    pairs = generate_candidate_pairs(df, df, REFERENCE, top_k=1, self_dedup=True)

    assert [(a, b) for a, b, _ in pairs] == [(0, 1), (0, 2), (1, 2)]


def test_a_very_large_cluster_is_audited_against_its_first_row(caplog):
    df = pd.DataFrame({"title": ["Editorial"] * 60, "cited": range(60)})
    links = [{"first_index": 0, "second_index": b, "merged": True, "bucket": "exact"} for b in range(1, 60)]

    reconciled, conflicts, _ = reconcile_and_audit(df, df, [REFERENCE], links, column_distance, self_dedup=True)

    assert len(reconciled) == 1
    assert len(conflicts) == 59
    assert "too loose" in caplog.text


def test_pairs_file_has_ids_and_the_pairs_merged_through_a_third_row(tesci_project, captured_outputs):
    columns = [merge_column("Title", "Title", above=90, cutoff=80, is_reference=True)]
    tesci_project.write_config(_config(columns=columns))
    titles = ["graph neural networks for citation", "graph neural networks for citations", "graph neural networks for citationss"]
    table = tesci_project.add_csv("t.csv", [{"id": i, "Title": t} for i, t in zip("bac", titles)])

    assert tesci_project.run("similarity", "merge", "-s", str(table)).exit_code == 0

    pairs = captured_outputs["config-final-pairs.csv"]
    assert set(zip(pairs["first_id"], pairs["second_id"])) == {("b", "a"), ("a", "c"), ("b", "c")}
    assert pairs["merged"].all()
    assert "transitive" in set(pairs["bucket"])


def test_final_file_lists_a_potential_pair_once(tesci_project, captured_outputs):
    tesci_project.write_config(_config())
    rows = [("a", "graph neural networks", 2001), ("b", "graph neural networks", 2002), ("c", "wind turbine fatigue", 1970)]
    table = tesci_project.add_csv("t.csv", [{"id": i, "Title": t, "Year": y} for i, t, y in rows])

    assert tesci_project.run("similarity", "merge", "-s", str(table)).exit_code == 0

    assert sorted(captured_outputs["config-final.xls"]["id"]) == ["a", "b", "c"]


def test_training_respects_the_self_dedup_setting_and_one_id_column(tesci_project, tmp_path):
    tesci_project.write_config(_config({"method": "fellegi_sunter", "top_k": 2}, self_dedup=True))
    table = str(tesci_project.add_csv("table.csv", _table()))
    queue, labels, model = (tmp_path / name for name in ("queue.csv", "labels.csv", "model.json"))
    labels.write_text("first_id,second_id,label\nr5,r2,1\nr8,r2,1\nr0,r1,0\n" + "".join(
        f"r{a},r{b},0\n" for a in range(9) for b in range(a) if not {a, b} <= {2, 5, 8} and (a, b) != (1, 0)
    ), encoding="utf-8")

    exported = tesci_project.run("similarity", "train", "-s", table, "-s", table, "--active-band", "50", "-o", str(queue))
    trained = tesci_project.run("similarity", "train", "-s", table, "--labels", str(labels), "-o", str(model))

    assert exported.exit_code == 0, exported.output
    assert (pd.read_csv(queue)["first_index"] < pd.read_csv(queue)["second_index"]).all()
    assert trained.exit_code == 0, trained.output


def test_a_variant_title_reaches_every_row_sharing_the_nearest_title():
    df = pd.DataFrame({"title": ["graph neural networks", "graph neural networks", "graph neural networkss"]})

    pairs = generate_candidate_pairs(df, df, REFERENCE, top_k=1, self_dedup=True)

    assert {(a, b) for a, b, _ in pairs} == {(0, 1), (0, 2), (1, 2)}


def test_titles_differing_only_in_markup_are_not_a_conflict():
    df = pd.DataFrame({"title": ["TiO<sub>2</sub> thick film sensor", "TiO2 thick film sensor"]})
    link = [{"first_index": 0, "second_index": 1, "merged": True, "bucket": "exact"}]

    assert reconcile_and_audit(df, df, [REFERENCE], link, column_distance, self_dedup=True)[1].empty


def test_a_duplicates_only_label_file_is_read_transitively(tmp_path):
    features = pd.DataFrame({"first_index": [0, 0, 1, 0], "second_index": [1, 2, 2, 3]})
    df = pd.DataFrame({"id": list("abcd")})
    path = tmp_path / "gold.csv"
    path.write_text("one,two\na,b\nb,c\n", encoding="utf-8")

    _, y = _match_labels_to_candidates(features, df, df, path, "id", "id", self_dedup=True)

    assert y.tolist() == [1, 1, 1, 0]
