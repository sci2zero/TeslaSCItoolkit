from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import click
import pandas as pd
from click.core import ParameterSource

from tesci.adjudicate import (
    CONFLICT_PROMPT_VERSION,
    CONFLICT_SYSTEM_PROMPT,
    PROMPT_VERSION,
    DecisionCache,
    OllamaError,
    OllamaRuntime,
    conflict_response_schema,
    context_size,
    format_conflict_card,
    format_pair,
    format_pair_terse,
    is_local,
    normalise_conflict_decision,
    normalise_decision,
    record_number_columns,
    response_schema,
)
from tesci.review import build_review_items, load_sources, read_table

DEFAULT_FIELDS = "title,authors,year,doi,source_title,doc_type"
ONLY_WITH_PAIRS = {"fields": "--fields", "left_prefix": "--left-prefix", "right_prefix": "--right-prefix", "terse": "--terse"}
ONLY_WITH_CONFLICTS = {"src": "--src", "reconciled": "--reconciled"}


def _refuse_options(names: dict[str, str], needed: str) -> None:
    context = click.get_current_context()
    given = [flag for name, flag in names.items() if context.get_parameter_source(name) == ParameterSource.COMMANDLINE]
    if given:
        raise click.UsageError(f"{', '.join(given)} can only be used with {needed}.")


def _refuse_remote(reason: str) -> None:
    raise click.UsageError(
        f"{reason} Web of Science and Scopus licences do not "
        "permit processing licensed content through hosted AI services. Pass --allow-remote "
        "only for data you are certain may leave this machine."
    )


def _refuse_overwriting(out: Path, cache: Path, inputs: list[Path | None]) -> None:
    given = {p.resolve() for p in inputs if p is not None}
    for flag, path in (("--out", out), ("--cache", cache)):
        if path.resolve() in given:
            raise click.UsageError(f"{flag} would overwrite '{path}', which is one of the inputs.")
    if out.resolve() == cache.resolve():
        raise click.UsageError("--out and --cache must be different files.")


def _load_conflicts(path: Path, src: tuple[Path, ...], reconciled: Path | None) -> list[dict]:
    if len(src) > 2:
        raise click.UsageError("Provide the one or two sources the merge was run on.")
    try:
        conflicts = read_table(path)
        table = read_table(reconciled) if reconciled else None
        return build_review_items(conflicts, table, load_sources(src, conflicts, table) if src else None)
    except ValueError as e:
        raise click.ClickException(str(e)) from e


@click.option("-p", "--pairs", default=None, type=click.Path(exists=True, path_type=Path),
              help="CSV of candidate pairs to decide")
@click.option("-c", "--conflicts", default=None, type=click.Path(exists=True, dir_okay=False, path_type=Path),
              help="*-conflicts.csv of a merge. Writes one suggestion per pair of records, for "
                   "`tesci similarity review --annotations`")
@click.option("-s", "--src", multiple=True, type=click.Path(exists=True, dir_okay=False, path_type=Path),
              help="With --conflicts: the sources of the merge, to show the model whole records")
@click.option("-r", "--reconciled", default=None, type=click.Path(exists=True, dir_okay=False, path_type=Path),
              help="With --conflicts: the *-reconciled.csv of the merge, to show fields that agree")
@click.option("-o", "--out", required=True, type=click.Path(path_type=Path),
              help="Where to write the decisions")
@click.option("--fields", default=DEFAULT_FIELDS, show_default=True,
              help="Comma-separated logical field names to show the judge")
@click.option("--left-prefix", default="wos_", show_default=True)
@click.option("--right-prefix", default="scopus_", show_default=True)
@click.option("--model", default="qwen3.5:4b", show_default=True)
@click.option("--base-url", default="http://localhost:11434", show_default=True,
              help="Local runtime endpoint; a non-local host is refused")
@click.option("--seed", default=42, show_default=True)
@click.option("--cache", default=None, type=click.Path(path_type=Path),
              help="Decision cache JSONL [default: alongside --out]")
@click.option("--limit", default=0, help="Only decide the first N pairs (0 = all)")
@click.option("--terse", is_flag=True, default=False,
              help="One line per field and a single-letter answer. Far fewer output tokens, "
                   "which dominate latency on CPU, at the cost of the confidence and "
                   "deciding-fields detail.")
@click.option("--workers", default=1, show_default=True,
              help="Concurrent requests to the runtime. Raises throughput on a multi-core "
                   "host; per-request latency is unchanged.")
@click.option("--allow-remote", is_flag=True, default=False,
              help="Permit a non-local base URL or an Ollama cloud model. Licensed records must not leave the machine.")
@click.command(name="adjudicate")
def adjudicate_cli(pairs, conflicts, src, reconciled, out, fields, left_prefix, right_prefix, model,
                   base_url, seed, cache, limit, terse, workers, allow_remote):
    """Have a local model decide uncertain pairs, or suggest how to settle conflicts."""
    if (pairs is None) == (conflicts is None):
        raise click.UsageError("Specify exactly one of --pairs or --conflicts.")
    if pairs is not None:
        _refuse_options(ONLY_WITH_CONFLICTS, "--conflicts")
    else:
        _refuse_options(ONLY_WITH_PAIRS, "--pairs")
    cache = cache or out.with_suffix(".cache.jsonl")
    _refuse_overwriting(out, cache, [pairs, conflicts, reconciled, *src])
    if conflicts is not None and out.suffix.lower() != ".csv":
        raise click.UsageError("--out must end in .csv, so that the review can read it.")
    if not allow_remote and not is_local(base_url):
        _refuse_remote(f"'{base_url}' is not a local runtime.")

    if conflicts is not None:
        schema = conflict_response_schema()
        version, system_prompt, parse = CONFLICT_PROMPT_VERSION, CONFLICT_SYSTEM_PROMPT, normalise_conflict_decision
        num_predict = 512
        records = _load_conflicts(conflicts, src, reconciled)
        number_columns = record_number_columns(records)
        failed = {"suggested_action": "", "conflict_category": "", "confidence": "", "rationale": ""}

        def render(record) -> str:
            return format_conflict_card(record, number_columns)
    else:
        field_names = [f.strip() for f in fields.split(",") if f.strip()]
        schema = response_schema(field_names, terse=terse)
        version, system_prompt, parse = PROMPT_VERSION, None, normalise_decision
        num_predict = 24 if terse else 96
        records = [record for _, record in pd.read_csv(pairs).iterrows()]
        shown = {f"{prefix}{n}" for n in field_names for prefix in (left_prefix, right_prefix)}
        failed = {"decision": "error", "confidence": None, "decided_by": []}

        def render(record) -> str:
            pair_text = format_pair_terse if terse else format_pair
            return pair_text(record.to_dict(), field_names, left_prefix, right_prefix)

    if limit:
        records = records[:limit]
    prompts = [render(record) for record in records]
    num_ctx = context_size(prompts, system_prompt, num_predict) if conflicts is not None else 0
    runtime = OllamaRuntime(model=model, base_url=base_url, seed=seed, terse=terse, num_predict=num_predict, num_ctx=num_ctx)
    identity = runtime.identity()
    store = DecisionCache(cache)
    keys = [DecisionCache.key(identity, schema, prompt, version) for prompt in prompts]
    if any(store.get(key) is None for key in keys):
        try:
            if not allow_remote and runtime.is_cloud_model():
                _refuse_remote(f"'{model}' is a cloud model, which Ollama runs on a hosted service.")
        except OllamaError as e:
            raise click.ClickException(f"Could not check the model with Ollama. Is it running? {e}") from e
        if not runtime.is_reachable():
            raise click.ClickException(f"Could not reach Ollama at {base_url}. Is it running?")
    if not identity.get("digest"):
        click.echo(f"warning: could not read a digest for '{model}'; "
                   "cache keys will not detect the model changing underneath you", err=True)
    click.echo(f"{len(records)} pairs · model {identity['model']} "
               f"(digest {identity.get('digest','?')[:12]}) · cache holds {len(store)}")

    def describe(record, decision: dict) -> dict:
        used = {"model": identity["model"], "model_digest": identity.get("digest")}
        if conflicts is not None:
            keys = ("id", "first_index", "second_index", "first_id", "second_id", "fingerprint")
            return {**{k: record[k] for k in keys}, **decision, **used}
        return {
            **{k: record.get(k) for k in record.index if k not in shown},
            **used,
            "decision": decision.get("decision"),
            "confidence": decision.get("confidence"),
            "decided_by": ",".join(decision.get("decided_by") or []),
        }

    def decide_one(record, prompt: str, key: str) -> dict:
        entry = store.get(key)
        if entry is not None:
            decision, meta = entry["decision"], entry["meta"]
        else:
            try:
                decision, meta = runtime.decide(prompt, schema, system_prompt, parse)
            except Exception as exc:  # noqa: BLE001 - keep going, record the failure
                decision, meta = failed, {"error": f"{type(exc).__name__}: {exc}"}
            else:
                store.put(key, decision, meta)
        return {
            **describe(record, decision),
            "cache_hit": entry is not None,
            **{f"meta_{k}": v for k, v in meta.items()},
        }

    with click.progressbar(length=len(records), label="adjudicating", show_pos=True) as bar:
        if workers > 1:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                rows = []
                for row in pool.map(decide_one, records, prompts, keys):
                    rows.append(row)
                    bar.update(1)
        else:
            rows = []
            for asked in zip(records, prompts, keys):
                rows.append(decide_one(*asked))
                bar.update(1)

    result = pd.DataFrame(rows)
    out.parent.mkdir(parents=True, exist_ok=True)
    if result.empty:
        pd.DataFrame(columns=["id", *failed]).to_csv(out, index=False)
        click.echo(f"\nnothing to decide; wrote {out}")
        return
    errors = result["meta_error"].notna() if "meta_error" in result else pd.Series(False, index=result.index)
    if conflicts is not None and errors.all():
        raise click.ClickException(f"The model answered for none of the pairs, so nothing was written. "
                                   f"First failure: {result['meta_error'].iloc[0]}")
    result.to_csv(out, index=False)
    click.echo(f"\ncache hits {int(result['cache_hit'].sum())}/{len(result)}   failures {int(errors.sum())}")
    if errors.any():
        click.echo(f"first failure: {result.loc[errors, 'meta_error'].iloc[0]}", err=True)
    answer = "suggested_action" if conflicts is not None else "decision"
    click.echo(result[answer].value_counts().to_string())
    if "meta_seconds" in result and result["meta_seconds"].notna().any():
        secs = pd.to_numeric(result["meta_seconds"], errors="coerce")
        click.echo(f"wall-clock: total {secs.sum():.0f}s  mean {secs.mean():.1f}s/pair")
    click.echo(f"wrote {out}")
