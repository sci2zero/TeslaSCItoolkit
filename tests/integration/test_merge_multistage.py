"""tesci.similarity.merge(): the multi-stage/two-source orchestration wrapper.

Unlike test_merge_synthetic.py (which drives ``_merge_two_sources`` directly
to test the matching *algorithm*), this exercises the public ``merge()``
entry point -- the part responsible for picking source pairs and stage
numbers and chaining stage outputs together.

With three or more sources, each stage merges the table combined so far with the
next source. Either of the two can be the ``into_`` side of a stage.
"""

from __future__ import annotations

import shutil

import pytest

from tests.helpers import merge_column, multi_stage_config, similarity_config
from tests.helpers.synthetic import scopus_like_frame, synthetic_similarity_columns, wos_like_frame


def test_two_source_merge_with_flat_config_succeeds(tesci_project, captured_outputs):
    # Source order is not free: `_merge_two_sources` reads ``into_`` off the FIRST
    # source and ``from_`` off the SECOND (see
    # test_source_order_follows_into_then_from below). synthetic_similarity_columns()
    # maps from_="title" into_="article title", and in these fixtures "title" lives
    # on wos_like_frame, so wos_like_frame has to be the *second* source.
    # NB the real WoS/Scopus exports are the other way round -- WoS carries
    # "Article Title" and Scopus carries "Title" -- so a real run passes WoS first.
    tesci_project.write_config(similarity_config(synthetic_similarity_columns()))
    wos = tesci_project.add_csv("wos.csv", wos_like_frame())
    scopus = tesci_project.add_csv("scopus.csv", scopus_like_frame())

    result = tesci_project.run("similarity", "merge", "-s", str(scopus), "-s", str(wos))

    assert result.exit_code == 0, result.output


def test_source_order_follows_into_then_from(tesci_project, captured_outputs):
    """Pin the orientation contract: ``--src <into_ side> --src <from_ side>``.

    ``_merge_two_sources`` resolves ``reference_column["into_"]`` against df1 (the
    first source) and ``reference_column["from_"]`` against df2 (the second), so
    passing the sources the other way round raises ``KeyError`` on the reference
    column. This is worth pinning because the ``from_``/``into_`` naming reads as
    though ``from_`` should belong to the first source, and because the order
    silently determines which schema the merged output is written in.
    """
    tesci_project.write_config(similarity_config(synthetic_similarity_columns()))
    wos = tesci_project.add_csv("wos.csv", wos_like_frame())
    scopus = tesci_project.add_csv("scopus.csv", scopus_like_frame())

    correct = tesci_project.run("similarity", "merge", "-s", str(scopus), "-s", str(wos))
    assert correct.exit_code == 0, correct.output

    reversed_ = tesci_project.run("similarity", "merge", "-s", str(wos), "-s", str(scopus))
    assert reversed_.exit_code != 0
    assert isinstance(reversed_.exception, KeyError)


def test_three_source_multistage_merge_chains_stage_outputs(tesci_project, captured_outputs):
    title_column = [merge_column("title", "title", above=90, cutoff=50, is_reference=True)]
    tesci_project.write_config(multi_stage_config([title_column, title_column]))
    a = tesci_project.add_csv("a.csv", [{"title": "Alpha Study"}, {"title": "Beta Study"}])
    b = tesci_project.add_csv("b.csv", [{"title": "Alpha Study"}, {"title": "Beta Study"}])
    c = tesci_project.add_csv("c.csv", [{"title": "Alpha Study"}, {"title": "Beta Study"}])

    result = tesci_project.run("similarity", "merge", "-s", str(a), "-s", str(b), "-s", str(c))

    assert result.exit_code == 0, result.output
    assert "config-final.xls" in captured_outputs


PAPERS = {
    "a": [
        {"id": "A1", "Name": "Alpha Study", "Year": 2020, "Funder": "EU"},
        {"id": "A2", "Name": "Quantum Optics", "Year": 2018, "Funder": None},
    ],
    "b": [
        {"id": "B1", "Title": "Alpha Study", "Published": 2020},
        {"id": "B2", "Title": "Citation Networks", "Published": 2019},
    ],
    "c": [
        {"id": "C1", "Label": "Alpha Study", "When": 2020, "Topic": "physics"},
        {"id": "C2", "Label": "Citation Networks", "When": 2019, "Topic": "metrics"},
        {"id": "C3", "Label": "Wind Turbine Fatigue", "When": 2021, "Topic": "energy"},
    ],
}


def _stage(from_title: str, into_title: str, from_year: str | None = None, into_year: str | None = None) -> dict:
    columns = [merge_column(from_title, into_title, above=90, cutoff=70, is_reference=True, cast_to_str=True)]
    if from_year:
        columns.append(merge_column(from_year, into_year, above=100, cutoff=100, cast_to_str=True))
    return {"columns": columns}


# Without the year, which leaves it blank for the records of the second source.
STAGE_1 = ("Title", "Name")
COMBINED_FIRST = ("Label", "Name", "When", "Year")
ADDED_FIRST = ("Name", "Label", "Year", "When")


def _write_stages(tesci_project, second: tuple, **shared) -> dict:
    config = multi_stage_config([])
    config["join"]["similarity_config"]["merge"] = {**shared, "stage_1": _stage(*STAGE_1), "stage_2": _stage(*second)}
    tesci_project.write_config(config)
    return config


def _merge_papers(tesci_project, names="abc"):
    sources = [str(tesci_project.add_csv(f"{name}.csv", PAPERS[name])) for name in names]
    return tesci_project.run("similarity", "merge", *(arg for src in sources for arg in ("-s", src)))


@pytest.mark.parametrize(
    ("second", "title", "year"),
    [(COMBINED_FIRST, "name", "year"), (ADDED_FIRST, "label", "when")],
    ids=["combined_table_first", "added_source_first"],
)
def test_three_sources_become_one_table(tesci_project, captured_outputs, second, title, year):
    """The years that stage 1 leaves blank must not turn 2020 into 2020.0 and stop the match."""
    _write_stages(tesci_project, second, reconcile={"enabled": True})

    result = _merge_papers(tesci_project)

    assert result.exit_code == 0, result.exception
    table = captured_outputs["config-final-reconciled.csv"].set_index(title)
    assert sorted(table.index) == ["Alpha Study", "Citation Networks", "Quantum Optics", "Wind Turbine Fatigue"]
    alpha = table.loc["Alpha Study"]
    assert (alpha["funder"], alpha["topic"], alpha[year]) == ("EU", "physics", 2020)
    assert table.loc["Citation Networks", "topic"] == "metrics"


def test_the_combined_table_of_a_stage_is_written_without_a_reconcile_section(tesci_project, captured_outputs):
    _write_stages(tesci_project, COMBINED_FIRST)

    assert _merge_papers(tesci_project).exit_code == 0

    assert len(captured_outputs["config-stage_1_merged-reconciled.csv"]) == 3
    assert "config-final-reconciled.csv" not in captured_outputs


def test_shared_output_names_belong_to_the_last_stage(tesci_project, captured_outputs):
    _write_stages(tesci_project, COMBINED_FIRST, reconcile={"output": "all.csv", "conflicts_output": "check.csv"})

    assert _merge_papers(tesci_project).exit_code == 0

    assert len(captured_outputs["config-stage_1_merged-reconciled.csv"]) == 3
    assert len(captured_outputs["all.csv"]) == 4
    assert {"config-stage_1_merged-conflicts.csv", "check.csv"} <= captured_outputs.keys()


def test_four_sources_are_chained(tesci_project, captured_outputs):
    config = _write_stages(tesci_project, COMBINED_FIRST, reconcile={"enabled": True})
    config["join"]["similarity_config"]["merge"]["stage_3"] = _stage("Title", "Name", "Published", "Year")
    tesci_project.write_config(config)
    PAPERS_D = [{"id": "D1", "Title": "Wind Turbine Fatigue", "Published": 2021, "Pages": "1-9"}]
    paths = [tesci_project.add_csv(f"{n}.csv", rows) for n, rows in [*PAPERS.items(), ("d", PAPERS_D)]]

    result = tesci_project.run("similarity", "merge", *(arg for p in paths for arg in ("-s", str(p))))

    assert result.exit_code == 0, result.exception
    table = captured_outputs["config-final-reconciled.csv"].set_index("name")
    assert len(table) == 4
    assert table.loc["Wind Turbine Fatigue", ["topic", "pages"]].tolist() == ["energy", "1-9"]


def test_misspelled_stage_columns_are_named(tesci_project, captured_outputs):
    _write_stages(tesci_project, ("Lable", "Name", "When", "Year"))

    result = _merge_papers(tesci_project)

    assert isinstance(result.exception, ValueError)
    assert '"Lable"' in str(result.exception)


@pytest.mark.parametrize("stages", [[], [1], [1, 3], [1, 2, 3]])
def test_stages_have_to_fit_the_number_of_sources(tesci_project, captured_outputs, stages):
    config = multi_stage_config([])
    config["join"]["similarity_config"]["merge"] = {f"stage_{n}": _stage(*STAGE_1) for n in stages}
    tesci_project.write_config(config)

    result = _merge_papers(tesci_project)

    assert "stage_1, stage_2" in str(result.exception)
    assert not captured_outputs


def test_example_07_merges_three_exports(repo_root, tesci_project, captured_outputs):
    shutil.copy(repo_root / "examples" / "07-config-multi-stage-similarity-join.yml", tesci_project.path("config.yml"))
    shared = {"Authors": "Petrov, A", "Source Title": "Scientometrics"}
    wos = tesci_project.add_csv("wos.csv", [
        {**shared, "Article Title": "Alpha Study", "Publication Year": 2020, "DOI": "10.1/a", "Document Type": "Article"},
    ])
    scopus = tesci_project.add_csv("scopus.csv", [
        {"Authors": "Petrov, A", "Title": "Alpha Study", "Year": 2020, "DOI": "10.1/a", "Source title": "Scientometrics", "Document Type": "Article"},
        {"Authors": "Lee, B", "Title": "Quantum Optics", "Year": 2021, "DOI": "10.1/b", "Source title": "Optik", "Document Type": "Article"},
    ])
    openalex = tesci_project.add_csv("openalex.csv", [
        {"title": title, "authorships.raw_author_name": author, "publication_year": year, "doi": f"https://doi.org/{doi}",
         "primary_location.source.display_name": journal, "type": "article"}
        for title, author, year, doi, journal in [
            ("Alpha Study", "A. Petrov", 2020, "10.1/a", "Scientometrics"),
            ("Quantum Optics", "B. Lee", 2021, "10.1/b", "Optik"),
        ]
    ])

    result = tesci_project.run("similarity", "merge", "-s", str(wos), "-s", str(scopus), "-s", str(openalex))

    assert result.exit_code == 0, result.exception
    assert captured_outputs["config-final-reconciled.csv"]["article title"].tolist() == ["Alpha Study", "Quantum Optics"]
