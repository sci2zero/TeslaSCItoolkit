"""tesci adjudicate --conflicts: the prompt, the reply, the cache and the way into the review.

A stand-in replaces the model, so nothing here contacts a runtime.
"""

from __future__ import annotations


import pandas as pd
import pytest
from click.testing import CliRunner

from tesci.adjudicate import (
    CONFLICT_ACTIONS,
    CONFLICT_CATEGORIES,
    CONFLICT_PROMPT_VERSION,
    PROMPT_VERSION,
    DecisionCache,
    OllamaRuntime,
    conflict_response_schema,
    format_conflict_card,
    normalise_conflict_decision,
)
from tesci.review import build_review_items, load_annotations, read_table
from tesci.scripts.adjudicate import _is_local, adjudicate_cli

SUGGESTION = {
    "rationale": "The ages differ by exactly 900 years, which looks like a typing mistake.",
    "conflict_category": "entry_error",
    "suggested_action": "unsure",
    "confidence": "low",
}

CONFLICT = {
    "bucket": "potential", "merged": False, "match_score": 0.35, "first_index": 0, "second_index": 1,
    "first_id": "3716", "second_id": "3717", "into_column": "cra", "from_column": "cra",
    "first_value": "3975", "second_value": "3075", "conflict_type": "numeric_conflict",
    "similarity_or_distance": 900.0, "pair_order": 0,
}


@pytest.fixture
def conflicts(tmp_path):
    rows = [
        CONFLICT,
        {**CONFLICT, "into_column": "source", "from_column": "source", "first_value": "Alessio 1965",
         "second_value": "Capuzzo 2014", "conflict_type": "value_conflict"},
        {**CONFLICT, "pair_order": 1, "first_index": 2, "second_index": 3, "first_id": "1878", "second_id": "1879",
         "first_value": "10020", "second_value": "6261"},
    ]
    path = tmp_path / "config-final-conflicts.csv"
    pd.DataFrame(rows).to_csv(path, index=False)
    return path


@pytest.fixture
def model(monkeypatch):
    """A runtime that answers every prompt with SUGGESTION, or raises what `fail` holds."""

    class Model:
        def __init__(self):
            self.prompts = []
            self.fail = None
            self.digest = "d1"

    fake = Model()

    def decide(self, prompt, schema, system_prompt=None, parse=None):
        fake.prompts.append(prompt)
        if fake.fail:
            raise fake.fail
        return parse(dict(SUGGESTION)), {"seconds": 0.1}

    monkeypatch.setattr(OllamaRuntime, "decide", decide)
    monkeypatch.setattr(OllamaRuntime, "identity", lambda self: {"model": self.model, "digest": fake.digest})
    return fake


def _run(*args):
    return CliRunner().invoke(adjudicate_cli, [str(a) for a in args])


def _triage(conflicts, *args):
    out = conflicts.parent / "triage.csv"
    result = _run("--conflicts", conflicts, "--out", out, *args)
    assert result.exit_code == 0, result.output
    return pd.read_csv(out)


class TestCard:
    def item(self, **changes):
        item = {
            "joined": False, "first_id": "3716", "second_id": "3717", "map": None, "context": [],
            "fields": [{"column": "cra", "first": "3975", "second": "3075", "conflict_type": "numeric_conflict"}],
        }
        return {**item, **changes}

    def test_shows_both_values_of_every_conflict(self):
        card = format_conflict_card(self.item())
        assert "still two separate rows" in card
        assert "cra (numeric conflict):\n    First: 3975\n    Second: 3075" in card

    def test_tells_a_blank_from_a_value_that_is_not_known(self):
        context = [{"column": "site", "first": "", "second": None}]
        assert "site: first (missing), second (not known)" in format_conflict_card(self.item(context=context))

    def test_writes_a_field_both_records_share_once(self):
        context = [{"column": "site", "first": "Cava Romita", "second": "Cava Romita"}]
        assert "site: Cava Romita (both)" in format_conflict_card(self.item(context=context))

    def test_leaves_out_row_ids_because_they_differ_in_every_pair(self):
        context = [{"column": "dateid", "first": "3716", "second": "3717"}, {"column": "lab", "first": "R-98", "second": "R-98"}]
        card = format_conflict_card(self.item(context=context))
        assert "3716" not in card and "dateid" not in card
        assert "lab: R-98 (both)" in card

    def test_gives_the_distance_between_two_positions(self):
        assert "12.5 km apart" in format_conflict_card(self.item(map={"first": [1, 2], "second": [1, 2], "km": 12.5}))


class TestReply:
    def test_schema_offers_only_the_known_answers(self):
        properties = conflict_response_schema()["properties"]
        assert properties["suggested_action"]["enum"] == list(CONFLICT_ACTIONS)
        assert properties["conflict_category"]["enum"] == list(CONFLICT_CATEGORIES)
        assert next(iter(properties)) == "rationale"

    def test_a_valid_reply_passes_and_extra_keys_are_dropped(self):
        assert normalise_conflict_decision({**SUGGESTION, "extra": 1}) == SUGGESTION

    @pytest.mark.parametrize("change", [
        {"suggested_action": "merge"}, {"conflict_category": None}, {"confidence": 0.9}, {"rationale": ["x"]},
    ])
    def test_an_invalid_reply_is_refused(self, change):
        with pytest.raises(ValueError, match=next(iter(change))):
            normalise_conflict_decision({**SUGGESTION, **change})


class TestCommand:
    def test_writes_one_suggestion_per_pair(self, conflicts, model):
        triage = _triage(conflicts)
        assert triage["id"].tolist() == ["0-1", "2-3"]
        assert triage["first_id"].tolist() == [3716, 1878]
        assert (triage[list(SUGGESTION)] == pd.Series(SUGGESTION)).all().all()
        assert "Alessio 1965" in model.prompts[0]

    def test_a_second_run_is_answered_from_the_cache(self, conflicts, model):
        first = _triage(conflicts)
        asked = len(model.prompts)
        second = _triage(conflicts)
        assert not first["cache_hit"].any()
        assert second["cache_hit"].all()
        assert len(model.prompts) == asked
        assert second[list(SUGGESTION)].equals(first[list(SUGGESTION)])

    def test_a_different_model_is_asked_again(self, conflicts, model):
        _triage(conflicts)
        model.digest = "d2"
        assert not _triage(conflicts)["cache_hit"].any()

    def test_a_failure_is_recorded_and_asked_again_next_time(self, conflicts, model):
        model.fail = TimeoutError("too slow")
        failed = _triage(conflicts)
        assert failed["meta_error"].str.contains("too slow").all()
        assert failed["suggested_action"].isna().all()
        assert load_annotations(conflicts.parent / "triage.csv") == {}

        model.fail = None
        assert (_triage(conflicts)["suggested_action"] == "unsure").all()

    def test_the_sources_fill_in_the_fields_that_agree(self, conflicts, model):
        source = conflicts.parent / "aida.csv"
        pd.DataFrame({"DateID": ["3716", "3717", "1878", "1879"], "CRA": ["3975", "3075", "10020", "6261"],
                      "Source": ["Alessio 1965", "Capuzzo 2014", "x", "x"],
                      "LabID": ["R-98", "R-98", "LTL-201A", "LTL-201a"]}).to_csv(source, index=False)
        _triage(conflicts, "--src", source)
        assert "R-98 (both)" in model.prompts[0]
        assert "first LTL-201A, second LTL-201a" in model.prompts[1]

    def test_the_suggestions_load_into_the_review(self, conflicts, model):
        _triage(conflicts)
        items = build_review_items(read_table(conflicts), annotations=load_annotations(conflicts.parent / "triage.csv"))
        assert [item["annotation"]["suggested_action"] for item in items] == ["unsure", "unsure"]
        assert items[0]["annotation"]["rationale"] == SUGGESTION["rationale"]
        assert items[0]["annotation"]["confidence"] == "low"

    def test_a_merge_without_conflicts_gives_an_empty_file_the_review_can_load(self, conflicts, model):
        pd.read_csv(conflicts).iloc[:0].to_csv(conflicts, index=False)
        assert _triage(conflicts).empty
        assert load_annotations(conflicts.parent / "triage.csv") == {}

    def test_a_file_that_is_not_a_conflicts_table_is_refused(self, tmp_path, model):
        path = tmp_path / "other.csv"
        path.write_text("a,b\n1,2\n", encoding="utf-8")
        result = _run("--conflicts", path, "--out", tmp_path / "out.csv")
        assert result.exit_code == 1
        assert "Error" in result.output and not model.prompts


class TestOptions:
    @pytest.mark.parametrize("both", [True, False])
    def test_exactly_one_input_is_needed(self, conflicts, model, both):
        inputs = ["--pairs", conflicts, "--conflicts", conflicts] if both else []
        result = _run(*inputs, "--out", conflicts.parent / "out.csv")
        assert result.exit_code == 2
        assert "exactly one of --pairs or --conflicts" in result.output

    @pytest.mark.parametrize("given, other, message", [
        ("--conflicts", ["--terse"], "--terse can only be used with --pairs"),
        ("--conflicts", ["--fields", "title"], "--fields can only be used with --pairs"),
        ("--pairs", ["--src", "SELF"], "--src can only be used with --conflicts"),
    ])
    def test_an_option_of_the_other_mode_is_refused(self, conflicts, model, given, other, message):
        other = [conflicts if o == "SELF" else o for o in other]
        result = _run(given, conflicts, *other, "--out", conflicts.parent / "out.csv")
        assert result.exit_code == 2
        assert message in " ".join(result.output.split())


class TestLicensingGuard:
    @pytest.mark.parametrize("url", ["http://localhost:11434", "http://127.0.0.1:1", "http://[::1]:11434", "http://LOCALHOST"])
    def test_a_local_address_is_accepted(self, url):
        assert _is_local(url)

    @pytest.mark.parametrize("url", [
        "https://api.example.com/v1", "http://localhost:x@evil.example/", "http://localhost.evil.example",
        "http://evil.example/localhost", "localhost:11434", "http://[::1", "",
    ])
    def test_anything_else_counts_as_remote(self, url):
        assert not _is_local(url)

    @pytest.mark.parametrize("mode", ["--pairs", "--conflicts"])
    def test_a_remote_runtime_is_refused_before_any_record_is_sent(self, conflicts, model, mode):
        out = conflicts.parent / "out.csv"
        result = _run(mode, conflicts, "--out", out, "--base-url", "https://api.example.com")
        assert result.exit_code == 2
        assert "--allow-remote" in result.output
        assert not model.prompts and not out.exists()

    def test_allow_remote_lets_it_through(self, conflicts, model):
        _triage(conflicts, "--base-url", "https://api.example.com", "--allow-remote")
        assert model.prompts


class TestPairsMode:
    def test_the_output_keeps_its_columns(self, tmp_path, monkeypatch):
        answer = {"decision": "duplicate", "confidence": 0.9, "decided_by": ["title", "year"]}
        monkeypatch.setattr(OllamaRuntime, "decide", lambda self, prompt, schema, system_prompt=None, parse=None:
                            (parse(dict(answer)), {"seconds": 0.1}))
        monkeypatch.setattr(OllamaRuntime, "identity", lambda self: {"model": self.model, "digest": "d1"})
        pairs = tmp_path / "pairs.csv"
        pd.DataFrame({"pair_id": [7], "wos_title": ["A"], "scopus_title": ["a"]}).to_csv(pairs, index=False)

        result = _run("--pairs", pairs, "--out", tmp_path / "out.csv", "--fields", "title,year")
        assert result.exit_code == 0, result.output
        out = pd.read_csv(tmp_path / "out.csv")
        assert out.columns.tolist() == ["pair_id", "model", "model_digest", "decision", "confidence", "decided_by",
                                        "cache_hit", "meta_seconds"]
        assert out.loc[0, "decided_by"] == "title,year"

    def test_cache_entries_written_before_conflicts_existed_are_still_found(self):
        payload = {"identity": {"m": 1}, "schema": {"s": 1}, "prompt": "p"}
        assert DecisionCache.key(*payload.values()) == DecisionCache.key(*payload.values(), PROMPT_VERSION)
        assert DecisionCache.key(*payload.values()) != DecisionCache.key(*payload.values(), CONFLICT_PROMPT_VERSION)
