"""Run the commands in the documentation and compare the results with what the pages show.

A page is read from top to bottom:

* each line of a ``bash`` block is run, except the installation commands;
* a ``yaml save=PATH`` block is written to PATH;
* each line of a ``text`` block must appear in the output of the last command;
* a table after ``<!-- check: PATH -->`` must have the same rows as that file. It may leave out columns.
  If the file does not exist yet, the table is compared at the end of the page.

Blocks marked ``sh`` need the reader's own data or a network connection, and are not run.
"""

from __future__ import annotations

import csv
from pathlib import Path
import re
import shlex
import shutil

import click
import pytest
import yaml

from tesci.review import ReviewSession
from tesci.scripts.tesci import cli
from tests.conftest import REPO_ROOT

TUTORIAL = "docs/tutorial.md"
PAGES_BEFORE = {
    "README.md": [],
    TUTORIAL: [],
    "docs/how-to/find-duplicates.md": [],
    "docs/how-to/merge-three-databases.md": [TUTORIAL],
    "docs/how-to/measure-merge-quality.md": [],
    "docs/how-to/summarise-and-publish.md": [],
}
GITHUB_FILES = "https://github.com/sci2zero/TeslaSCItoolkit/blob/main/"
INSTALLATION = ("git", "cd", "pip")
STEP = re.compile(
    r"^```(?P<info>[^\n]*)\n(?P<body>.*?)^```$|^<!-- check: (?P<file>\S+) -->\n(?P<table>(?:\|[^\n]*\n)+)",
    re.MULTILINE | re.DOTALL,
)
FENCE = re.compile(r"^ *```.*?^ *```$", re.MULTILINE | re.DOTALL)


def _pages() -> list[Path]:
    return [REPO_ROOT / "README.md", *(REPO_ROOT / "docs").rglob("*.md"), *(REPO_ROOT / "examples").rglob("*.md")]


def _name(path: Path) -> str:
    return path.relative_to(REPO_ROOT).as_posix()


def _keep_first(arguments: list[str]) -> None:
    """Do what the pages ask the reader to do in the browser: keep the first record, then export."""
    context = cli.commands["similarity"].commands["review"].make_context("review", arguments)
    given = context.params
    out = given["reconciled"].with_name(f"{given['reconciled'].stem}-reviewed.csv")
    decisions = given["conflicts"].with_name(f"{given['conflicts'].stem}-decisions.json")
    session = ReviewSession(given["conflicts"], decisions, given["src"], given["reconciled"], None, out)
    assert len(session.items) == 1
    session.save_decisions({session.items[0]["id"]: {"action": "keep_first"}})
    session.export()


def _run(project, line: str) -> str:
    program, *arguments = shlex.split(line)
    if program in INSTALLATION:
        return ""
    if program == "cp":
        shutil.copy(*arguments)
        return ""
    if program == "rm":
        Path(*arguments).unlink()
        return ""
    assert program == "tesci", f"do not know how to run: {line}"
    if arguments[:2] == ["similarity", "review"]:
        _keep_first(arguments[2:])
        return ""
    result = project.run(*arguments, input="y\n")
    assert result.exit_code == 0, f"{line}\n{result.output}\n{result.exception!r}"
    return result.output


def _table_rows(table: str) -> list[dict[str, str]]:
    lines = [[cell.strip().replace("`", "") for cell in line.strip().strip("|").split("|")] for line in table.splitlines()]
    header, _, *rows = lines
    assert all(len(row) == len(header) for row in rows), table
    return [dict(zip(header, row)) for row in rows]


def _check_table(path: str, table: str) -> None:
    shown = _table_rows(table)
    with open(path, encoding="utf-8", newline="") as fh:
        actual = [{name: row[name] for name in shown[0]} for row in csv.DictReader(fh)]
    assert shown == actual, path


def _follow(project, page: str) -> None:
    output = ""
    at_the_end = []
    for step in STEP.finditer((REPO_ROOT / page).read_text(encoding="utf-8")):
        if step["file"]:
            if Path(step["file"]).exists():
                _check_table(step["file"], step["table"])
            else:
                at_the_end.append((step["file"], step["table"]))
            continue
        kind, _, target = step["info"].partition(" save=")
        if target:
            Path(target).write_text(step["body"], encoding="utf-8")
        elif kind == "bash":
            for line in step["body"].splitlines():
                output = _run(project, line)
        elif kind == "text":
            printed = [" ".join(line.split()) for line in output.splitlines()]
            for line in step["body"].splitlines():
                assert any(" ".join(line.split()) in p for p in printed), f"{line}\nnot in\n{output}"
    for path, table in at_the_end:
        _check_table(path, table)


@pytest.mark.parametrize("page", PAGES_BEFORE)
def test_following_a_page_gives_the_results_it_shows(page, tesci_project):
    shutil.copytree(REPO_ROOT / "examples" / "papers", "examples/papers")
    shutil.copytree(REPO_ROOT / "examples" / "simple", "examples/simple")
    for name in [*PAGES_BEFORE[page], page]:
        _follow(tesci_project, name)


def test_every_page_with_commands_to_run_is_followed():
    with_commands = {
        _name(p) for p in _pages() if "```bash" in p.read_text(encoding="utf-8")
    }
    assert with_commands == set(PAGES_BEFORE)


def _anchors(path: Path) -> set[str]:
    text = FENCE.sub("", path.read_text(encoding="utf-8"))
    headings = re.findall(r"^#+ (.+)$", text, re.MULTILINE)
    return {re.sub(r"[^\w\- ]", "", h.lower()).replace(" ", "-") for h in headings}


@pytest.mark.parametrize("page", _pages(), ids=_name)
def test_links_lead_somewhere(page):
    for link in re.findall(r"\]\(([^)\s]+)\)", FENCE.sub("", page.read_text(encoding="utf-8"))):
        target, _, anchor = link.partition("#")
        if target.startswith(GITHUB_FILES):
            path = REPO_ROOT / target.removeprefix(GITHUB_FILES)
        elif "://" in target:
            continue
        else:
            path = (page.parent / target).resolve() if target else page
        assert path.exists(), link
        if anchor:
            assert anchor in _anchors(path), link


@pytest.mark.parametrize("page", _pages(), ids=_name)
def test_yaml_blocks_are_valid(page):
    for body in re.findall(r"^( *)```yaml[^\n]*\n(.*?)^ *```$", page.read_text(encoding="utf-8"), re.MULTILINE | re.DOTALL):
        assert yaml.safe_load(body[1]) is not None


def _commands(group: click.Group, prefix: str = "tesci"):
    for name, command in group.commands.items():
        if isinstance(command, click.Group):
            yield from _commands(command, f"{prefix} {name}")
        else:
            yield f"{prefix} {name}", command


def test_the_command_reference_covers_every_command_and_option():
    text = (REPO_ROOT / "docs" / "reference" / "commands.md").read_text(encoding="utf-8")
    missing = []
    for name, command in _commands(cli):
        if f"## {name}\n" in text:
            section = text.split(f"## {name}\n")[1].split("\n## ")[0]
        elif name in text:
            section = "\n".join(line for line in text.splitlines() if name in line)
        else:
            missing.append(name)
            continue
        options = [o for p in command.params if isinstance(p, click.Option) for o in p.opts]
        missing += [f"{name} {option}" for option in options if f"`{option}`" not in section]
    assert not missing
