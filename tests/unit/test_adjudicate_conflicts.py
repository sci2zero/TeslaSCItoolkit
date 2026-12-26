"""tesci adjudicate --conflicts: the prompt, the reply, the cache and the way into the review.

A stand-in replaces the model, so nothing here contacts a runtime.
"""

from __future__ import annotations


import json
import socket
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pandas as pd
import pytest
from click.testing import CliRunner

from tesci.adjudicate import (
    CONFLICT_ACTIONS,
    CONFLICT_CATEGORIES,
    CONFLICT_PROMPT_VERSION,
    PROMPT_VERSION,
    DecisionCache,
    OllamaError,
    OllamaRuntime,
    conflict_response_schema,
    context_size,
    format_conflict_card,
    is_local,
    normalise_conflict_decision,
    record_number_columns,
)
from tesci.review import build_review_items, load_annotations, read_table
from tesci.scripts.adjudicate import adjudicate_cli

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
    """A runtime that answers with SUGGESTION, or times out on the prompts `fail` picks."""

    class Model:
        def __init__(self):
            self.prompts = []
            self.fail = None
            self.digest = "d1"
            self.reachable = True
            self.cloud = False

    fake = Model()

    def decide(self, prompt, schema, system_prompt=None, parse=None):
        fake.prompts.append(prompt)
        if fake.fail and fake.fail(prompt):
            raise TimeoutError("too slow")
        return parse(dict(SUGGESTION)), {"seconds": 0.1}

    monkeypatch.setattr(OllamaRuntime, "decide", decide)
    monkeypatch.setattr(OllamaRuntime, "identity", lambda self: {"model": self.model, "digest": fake.digest})
    monkeypatch.setattr(OllamaRuntime, "is_reachable", lambda self: fake.reachable)
    monkeypatch.setattr(OllamaRuntime, "is_cloud_model", lambda self: fake.cloud)
    return fake


@pytest.fixture
def ollama():
    """A small local server that stands in for Ollama and records what it is asked."""

    class Ollama(HTTPServer):
        replies = {"/api/tags": {"models": [{"name": "m", "digest": "d1"}]}, "/api/show": {}}
        asked = []

    class Handler(BaseHTTPRequestHandler):
        def answer(self):
            length = int(self.headers.get("Content-Length") or 0)
            self.server.asked.append((self.path, json.loads(self.rfile.read(length)) if length else None))
            reply = self.server.replies.get(self.path)
            self.send_response(200 if reply is not None else 404)
            self.end_headers()
            self.wfile.write(json.dumps(reply if reply is not None else {"error": "model not found"}).encode())

        do_GET = do_POST = answer

        def log_message(self, *args):
            pass

    server = Ollama(("127.0.0.1", 0), Handler)
    server.replies, server.asked = dict(Ollama.replies), []
    server.url = f"http://127.0.0.1:{server.server_port}"
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()
    server.server_close()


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

    def test_a_value_that_happens_to_equal_a_record_id_is_kept(self):
        items = [self.item(first_id="12", second_id="13", context=[{"column": "cited", "first": "12", "second": ""}]),
                 self.item(first_id="14", second_id="15", context=[{"column": "cited", "first": "3", "second": ""}])]
        assert record_number_columns(items) == set()
        assert "cited: first 12, second (missing)" in format_conflict_card(items[0], record_number_columns(items))

    def test_half_of_a_position_that_agrees_is_not_shown_as_a_conflict(self):
        fields = [{"column": "lat", "first": "45", "second": "46", "conflict_type": "geo_conflict"},
                  {"column": "lon", "first": "10", "second": "10", "conflict_type": ""}]
        disagree, other = format_conflict_card(self.item(fields=fields)).split("Other fields:")
        assert "lat" in disagree and "lon" not in disagree
        assert "lon: 10 (both)" in other

    def test_shows_an_id_that_is_not_a_plain_number(self):
        context = [{"column": "doi", "first": "10.1/a", "second": "10.1/b"}]
        card = format_conflict_card(self.item(first_id="10.1/a", second_id="10.1/b", context=context))
        assert "doi: first 10.1/a, second 10.1/b" in card

    def test_shows_what_the_joined_row_holds_when_the_sources_were_not_given(self):
        context = [{"column": "labid", "first": None, "second": None, "merged": "A-3951"},
                   {"column": "site", "first": None, "second": None, "merged": ""}]
        card = format_conflict_card(self.item(joined=True, context=context))
        assert "labid: A-3951 (in the joined row)" in card
        assert "site" not in card and "not known" not in card

    def test_long_values_are_clipped_to_where_they_differ(self):
        fields = [{"column": "authors", "first": "a" * 900 + "Smith", "second": "a" * 900 + "Jones", "conflict_type": ""}]
        card = format_conflict_card(self.item(fields=fields))
        assert "Smith" in card and "Jones" in card
        assert len(card) < 800

    def test_labels_ids_that_may_only_count_rows(self):
        context = [{"column": "dateid", "first": "3716", "second": "3717"}, {"column": "lab", "first": "R-98", "second": "R-98"}]
        item = self.item(context=context)
        assert record_number_columns([item]) == {"dateid"}
        card = format_conflict_card(item, {"dateid"})
        assert "dateid: first 3716, second 3717 (record numbers; if they only count rows" in card
        assert "lab: R-98 (both)" in card

    def test_leaves_out_row_numbers_that_only_one_source_has(self):
        context = [{"column": "aid", "first": "3716", "second": ""}, {"column": "bid", "first": None, "second": "3717"},
                   {"column": "site", "first": "", "second": "Cava Romita"}]
        item = self.item(context=context)
        card = format_conflict_card(item, record_number_columns([item]))
        assert "aid" not in card and "bid" not in card
        assert "site: first (missing), second Cava Romita" in card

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
        model.fail = lambda prompt: "10020" in prompt
        failed = _triage(conflicts)
        assert failed["meta_error"].notna().tolist() == [False, True]
        assert list(load_annotations(conflicts.parent / "triage.csv")) == ["0-1"]

        model.fail = None
        again = _triage(conflicts)
        assert (again["suggested_action"] == "unsure").all()
        assert again["cache_hit"].tolist() == [True, False]

    def test_nothing_is_written_when_every_pair_fails(self, conflicts, model):
        model.fail = lambda prompt: True
        result = _run("--conflicts", conflicts, "--out", conflicts.parent / "triage.csv")
        assert result.exit_code == 1
        assert "too slow" in result.output
        assert not (conflicts.parent / "triage.csv").exists()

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

    def test_a_stopped_runtime_leaves_earlier_suggestions_alone(self, conflicts, model):
        _triage(conflicts)
        written = (conflicts.parent / "triage.csv").read_bytes()
        model.reachable, model.digest = False, ""
        result = _run("--conflicts", conflicts, "--out", conflicts.parent / "triage.csv")
        assert result.exit_code == 1
        assert "Could not reach Ollama" in result.output
        assert (conflicts.parent / "triage.csv").read_bytes() == written

    def test_a_fully_cached_run_does_not_check_the_model_again(self, conflicts, model):
        _triage(conflicts)
        model.reachable = False
        assert _triage(conflicts)["cache_hit"].all()

    @pytest.mark.parametrize("flag", ["--out", "--cache"])
    def test_an_input_is_not_overwritten(self, conflicts, model, flag):
        written = conflicts.read_bytes()
        paths = {"--out": conflicts.parent / "out.csv", flag: conflicts}
        result = _run("--conflicts", conflicts, *[x for pair in paths.items() for x in pair])
        assert result.exit_code == 2
        assert "would overwrite" in result.output
        assert conflicts.read_bytes() == written and not model.prompts

    def test_an_output_the_review_could_not_read_is_refused(self, conflicts, model):
        result = _run("--conflicts", conflicts, "--out", conflicts.parent / "triage.json")
        assert result.exit_code == 2
        assert ".csv" in result.output and not model.prompts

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
        assert is_local(url)

    @pytest.mark.parametrize("url", [
        "https://api.example.com/v1", "http://localhost:x@evil.example/", "http://localhost.evil.example",
        "http://evil.example/localhost", "localhost:11434", "http://[::1", "",
    ])
    def test_anything_else_counts_as_remote(self, url):
        assert not is_local(url)

    @pytest.mark.parametrize("mode", ["--pairs", "--conflicts"])
    def test_a_remote_runtime_is_refused_before_any_record_is_sent(self, conflicts, model, mode):
        out = conflicts.parent / "out.csv"
        result = _run(mode, conflicts, "--out", out, "--base-url", "https://api.example.com")
        assert result.exit_code == 2
        assert "--allow-remote" in result.output
        assert not model.prompts and not out.exists()

    @pytest.mark.parametrize("mode", ["--pairs", "--conflicts"])
    def test_a_cloud_model_is_refused_although_the_address_is_local(self, conflicts, model, mode):
        model.cloud = True
        result = _run(mode, conflicts, "--out", conflicts.parent / "out.csv")
        assert result.exit_code == 2
        assert "cloud model" in result.output
        assert not model.prompts

    @pytest.mark.parametrize("name", ["gpt-oss:120b-cloud", "glm-4.6:cloud"])
    def test_a_cloud_model_is_known_by_its_name(self, name):
        assert OllamaRuntime(model=name, base_url="http://localhost:1").is_cloud_model()

    @pytest.mark.parametrize("path, reply, cloud", [
        ("/api/show", {"details": {}}, False),
        ("/api/show", {"remote_host": "https://ollama.com:443"}, True),
        ("/api/tags", {"models": [{"name": "m", "digest": "d1", "remote_model": "gpt-oss:120b"}]}, True),
        ("/api/tags", {"models": [{"name": "other", "remote_model": "gpt-oss:120b"}]}, False),
    ])
    def test_a_renamed_cloud_model_is_known_by_what_ollama_says_about_it(self, ollama, path, reply, cloud):
        ollama.replies[path] = reply
        assert OllamaRuntime(model="m", base_url=ollama.url).is_cloud_model() == cloud

    @pytest.mark.parametrize("mode", ["--pairs", "--conflicts"])
    def test_nothing_is_sent_when_ollama_does_not_say_where_the_model_runs(self, conflicts, ollama, mode):
        ollama.replies.update({"/api/show": [], "/api/chat": {}})
        result = _run(mode, conflicts, "--out", conflicts.parent / "out.csv", "--model", "m", "--base-url", ollama.url)
        assert result.exit_code == 1
        assert "Could not check the model" in result.output
        assert "/api/chat" not in [path for path, _ in ollama.asked]

    @pytest.mark.parametrize("reply", ["nonsense\r\n\r\n", "HTTP/1.1 200 OK\r\nContent-Length: 99\r\n\r\n{", "HTTP/1.1 200 OK\r\n\r\n[]"])
    def test_another_service_on_the_port_is_not_taken_for_ollama(self, reply):
        with socket.create_server(("127.0.0.1", 0)) as server:
            def answer():
                connection, _ = server.accept()
                with connection:
                    connection.recv(4096)
                    connection.sendall(reply.encode())

            threading.Thread(target=answer, daemon=True).start()
            assert not OllamaRuntime(model="m", base_url=f"http://127.0.0.1:{server.getsockname()[1]}").is_reachable()

    def test_a_missing_model_is_not_a_cloud_model(self, ollama):
        del ollama.replies["/api/show"]
        assert not OllamaRuntime(model="nope", base_url=ollama.url).is_cloud_model()

    def test_proxy_settings_are_ignored_for_a_local_runtime(self, ollama, monkeypatch):
        monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
        monkeypatch.setenv("http_proxy", "http://127.0.0.1:1")
        monkeypatch.delenv("NO_PROXY", raising=False)
        monkeypatch.delenv("no_proxy", raising=False)
        assert OllamaRuntime(model="m", base_url=ollama.url).identity()["digest"] == "d1"

    def test_allow_remote_lets_it_through(self, conflicts, model):
        _triage(conflicts, "--base-url", "https://api.example.com", "--allow-remote")
        assert model.prompts


class TestRuntime:
    def chat(self, ollama, **reply):
        ollama.replies["/api/chat"] = {"message": {"content": json.dumps(SUGGESTION)}, **reply}
        runtime = OllamaRuntime(model="m", base_url=ollama.url, num_ctx=8192)
        return runtime.decide("card", conflict_response_schema(), "system", normalise_conflict_decision)

    def test_a_prompt_that_does_not_fit_is_an_error_instead_of_being_cut(self, ollama):
        assert self.chat(ollama)[0] == SUGGESTION
        body = ollama.asked[-1][1]
        assert body["truncate"] is False
        assert body["options"]["num_ctx"] == 8192

    def test_an_answer_that_was_cut_off_says_so(self, ollama):
        with pytest.raises(ValueError, match="cut off after 512 tokens"):
            self.chat(ollama, done_reason="length", eval_count=512)

    def test_an_error_carries_what_the_runtime_said(self, ollama):
        with pytest.raises(OllamaError, match="404.*model not found"):
            OllamaRuntime(model="m", base_url=ollama.url).decide("card", {}, "system")

    def test_numbers_need_more_of_the_context_window_than_words(self):
        assert context_size(["a" * 5000], "", 512) == 4096
        assert context_size(["7" * 5000], "", 512) == 8192

    @pytest.mark.parametrize("length, size", [(0, 4096), (7000, 4096), (8000, 8192), (25_000, 16384), (10**6, 32768)])
    def test_the_context_window_grows_with_the_longest_prompt(self, length, size):
        assert context_size(["x", "x" * length], "", 512) == size


class TestPairsMode:
    def test_the_output_keeps_its_columns(self, tmp_path, monkeypatch):
        answer = {"decision": "duplicate", "confidence": 0.9, "decided_by": ["title", "year"]}
        monkeypatch.setattr(OllamaRuntime, "decide", lambda self, prompt, schema, system_prompt=None, parse=None:
                            (parse(dict(answer)), {"seconds": 0.1}))
        monkeypatch.setattr(OllamaRuntime, "identity", lambda self: {"model": self.model, "digest": "d1"})
        monkeypatch.setattr(OllamaRuntime, "is_cloud_model", lambda self: False)
        monkeypatch.setattr(OllamaRuntime, "is_reachable", lambda self: True)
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
