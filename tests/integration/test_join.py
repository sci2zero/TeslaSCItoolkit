"""tesci join, start and similarity suggest, through the command line."""

from __future__ import annotations

import shutil

import pandas as pd
import pytest
import yaml

from tests.helpers import aggregate_entry

PEOPLE = [{"email": "a@x", "age": 30}, {"email": "b@x", "age": 40}, {"email": None, "age": 50}]
PAY = [{"email": "a@x", "age": 31, "salary": 10}, {"email": "c@x", "age": 60, "salary": 20}, {"email": None, "age": 70, "salary": 30}]


@pytest.fixture
def two_tables(tesci_project, ci_env):
    tesci_project.add_csv("people.csv", PEOPLE)
    tesci_project.add_csv("pay.csv", PAY)
    return tesci_project


def _apply(project) -> pd.DataFrame:
    result = project.run("apply")
    assert result.exit_code == 0, result.exception
    return project.read_output("out.csv")


@pytest.mark.parametrize(("how", "rows"), [("inner", 1), ("left", 3), ("right", 3), ("outer", 5)])
def test_a_blank_never_joins_another_blank(two_tables, how, rows):
    assert two_tables.run("start", "-o", "out.csv").exit_code == 0
    result = two_tables.run("join", "-s", "people.csv", "-s", "pay.csv", "-c", "email", "--how", how)
    assert result.exit_code == 0, result.output

    out = _apply(two_tables)

    assert list(out.columns) == ["email", "age", "age_2", "salary"]
    assert len(out) == rows
    assert out.loc[out["email"] == "a@x", ["age", "age_2", "salary"]].values.tolist() == [[30, 31, 10]]


def test_three_tables_are_joined_on_the_columns_they_share(two_tables):
    two_tables.add_csv("city.csv", [{"email": "a@x", "age": 30, "city": "Novi Sad"}])
    two_tables.add_csv("team.csv", [{"email": "a@x", "age": 30, "team": "red"}])
    two_tables.run("start", "-o", "out.csv")
    assert two_tables.run("join", "-s", "people.csv", "-s", "city.csv", "-s", "team.csv", "--how", "inner").exit_code == 0

    assert _apply(two_tables).values.tolist() == [["a@x", 30, "Novi Sad", "red"]]


def test_a_joined_table_can_be_reduced_and_summarised(two_tables):
    two_tables.run("start", "-o", "out.csv")
    two_tables.run("join", "-s", "people.csv", "-s", "pay.csv", "-c", "email")
    assert two_tables.run("include", "--columns", "email,salary").exit_code == 0
    assert list(_apply(two_tables).columns) == ["email", "salary"]

    config = two_tables.read_config()
    del config["include"]
    two_tables.write_config({**config, "aggregate": [aggregate_entry("n", ["email"], "count")]})
    assert _apply(two_tables).values.tolist() == [[3]]


@pytest.mark.parametrize(
    ("arguments", "message"),
    [
        (["-s", "people.csv"], "at least two"),
        (["-s", "people.csv", "-s", "missing.csv"], "missing.csv"),
        (["-s", "people.csv", "-s", "pay.csv", "-c", "salary"], "people.csv has no column"),
    ],
)
def test_a_join_that_cannot_work_is_not_saved(two_tables, arguments, message):
    two_tables.run("start", "-o", "out.csv")

    result = two_tables.run("join", *arguments)

    assert result.exit_code != 0
    assert message in result.output
    assert "join" not in two_tables.read_config()


def test_applying_a_join_without_an_output_file_says_what_to_do(two_tables):
    two_tables.write_config({"join": {"src": ["people.csv", "pay.csv"], "columns": ["email"]}})

    assert "tesci start --output-dest" in str(two_tables.run("apply").exception)


def test_join_refuses_a_config_that_reads_one_table(two_tables):
    two_tables.run("start", "-d", "people.csv", "-o", "out.csv")

    result = two_tables.run("join", "-s", "people.csv", "-s", "pay.csv")

    assert result.exit_code != 0
    assert "Remove src under data" in result.output


def test_join_keeps_the_similarity_settings(two_tables):
    two_tables.write_config({"data": {"dest": "out.csv"}, "join": {"similarity_config": {"merge": {}}}})

    assert two_tables.run("join", "-s", "people.csv", "-s", "pay.csv", "-c", "email").exit_code == 0

    assert two_tables.read_config()["join"] == {
        "similarity_config": {"merge": {}}, "src": ["people.csv", "pay.csv"], "columns": ["email"], "how": "left",
    }


def test_example_01_joins_on_two_columns(repo_root, tesci_project, ci_env):
    shutil.copy(repo_root / "examples" / "01-config-join.yml", tesci_project.path("config.yml"))
    for name in ("simple.csv", "simple-join.csv"):
        shutil.copy(repo_root / "examples" / "simple" / name, tesci_project.path(name))

    assert tesci_project.run("apply").exit_code == 0

    out = tesci_project.read_output("exported-join.csv")
    assert out["email"].tolist() == ["john@mail.com", "jane@mail.com", "smith@mail.com"]
    assert out["hours-per-week"].tolist() == [40, 32, 40]


def test_start_works_without_a_tesci_folder(tesci_project):
    tesci_project.tesci_dir.rmdir()

    assert tesci_project.run("start", "-d", "in.csv", "-o", "out.csv").exit_code == 0

    assert tesci_project.read_config() == {"data": {"src": "in.csv", "dest": "out.csv"}}


def test_start_changes_only_what_it_is_given(tesci_project):
    tesci_project.write_config({"data": {"src": "in.csv", "dest": "old.csv"}, "include": ["a"]})

    assert tesci_project.run("start", "-o", "new.csv").exit_code == 0

    assert tesci_project.read_config() == {"data": {"src": "in.csv", "dest": "new.csv"}, "include": ["a"]}


def test_suggest_connects_the_text_columns_of_the_paper_samples(repo_root, tesci_project):
    papers = repo_root / "examples" / "papers"

    result = tesci_project.run("similarity", "suggest", "-s", str(papers / "web-of-science.csv"), "-s", str(papers / "scopus.csv"))

    assert result.exit_code == 0, result.exception
    pairs = {(s["from_"], s["into_"]) for s in yaml.safe_load(result.output)}
    assert pairs == {("Title", "Article Title"), ("Authors", "Authors"), ("DOI", "DOI")}


def test_suggest_says_when_nothing_is_shared(tesci_project):
    a = tesci_project.add_csv("a.csv", [{"x": "apples"}])
    b = tesci_project.add_csv("b.csv", [{"y": "seventeen"}, {"y": None}])

    result = tesci_project.run("similarity", "suggest", "-s", str(a), "-s", str(b))

    assert "No columns" in result.output
