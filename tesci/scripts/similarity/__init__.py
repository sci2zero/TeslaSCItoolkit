import json
from pathlib import Path
import click
import tesci.review as review_tool
import tesci.similarity as similarity


@click.group(name="similarity")
def similarity_cli():
    pass


@click.option(
    "-s",
    "--src",
    default=None,
    multiple=True,
    help="Path to a data source. Give one to deduplicate it against itself, or two or more to merge them",
)
@click.option(
    "-d",
    "--dest",
    type=str,
    default=None,
    help="Path to the destination of the combined data source",
)
@similarity_cli.command()
def merge(src, dest):
    """Merge datasets, or deduplicate a single one, using similarity matching"""
    sources = src
    if sources is None or len(sources) == 0:
        raise click.UsageError("At least one source path must be specified")
    for src in sources:
        if not Path(src).exists():
            raise click.UsageError(f"Path {src} not found. Does the path specified exist on disk?")

    if dest is not None and not Path(dest).exists():
        raise click.UsageError(f"Path {dest} not found. Does the path specified exist on disk?")
    similarity.merge(sources, dest)


@click.option(
    "-s",
    "--src",
    required=True,
    multiple=True,
    type=click.Path(exists=True, path_type=Path),
    help="Data source paths (--src <into_side> --src <from_side>), or one to deduplicate",
)
@click.option(
    "-o",
    "--out",
    required=True,
    type=click.Path(path_type=Path),
    help="Output path: CSV for --active-band, JSON for --labels",
)
@click.option(
    "--active-band",
    "active_band_size",
    type=int,
    default=None,
    help="Export N informative candidate pairs using 0-label Fellegi-Sunter entropy",
)
@click.option(
    "-l",
    "--labels",
    "labels_path",
    type=click.Path(exists=True, path_type=Path),
    default=None,
    help="Labelled pairs CSV to fit and save a compact LearnedModel JSON",
)
@click.option(
    "--top-k",
    type=int,
    default=None,
    help="Override bidirectional top-k candidate retrieval during training",
)
@click.option(
    "--l2-penalty",
    type=float,
    default=1.0,
    show_default=True,
    help="L2 regularisation penalty for the linear logistic model",
)
@similarity_cli.command()
def train(src, out, active_band_size, labels_path, top_k, l2_penalty):
    """Export an active-band labelling queue or train a compact linear matcher."""
    if len(src) not in (1, 2):
        raise click.UsageError("Provide one source, or two: --src <into_side> --src <from_side>.")
    if (active_band_size is None) == (labels_path is None):
        raise click.UsageError("Specify exactly one of --active-band N or --labels <path>.")
    summary = similarity.train_model_or_active_band(
        first_src=src[0],
        second_src=src[-1],
        self_dedup=len(src) == 1,
        out_path=out,
        labels_path=labels_path,
        active_band_size=active_band_size,
        top_k=top_k,
        l2_penalty=l2_penalty,
    )
    click.echo(json.dumps(summary, indent=2))


@click.option(
    "-c",
    "--conflicts",
    required=True,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="The *-conflicts.csv written by merge",
)
@click.option(
    "-s",
    "--src",
    multiple=True,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="Data sources the merge was run on, in the same order. Shows every field of a record, "
    "and restores the original values when a joined row is split",
)
@click.option(
    "-r",
    "--reconciled",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    default=None,
    help="The *-reconciled.csv from the same merge. Needed to export a reviewed table",
)
@click.option(
    "-a",
    "--annotations",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    default=None,
    help="CSV or JSON of suggestions to show next to the conflicts",
)
@click.option(
    "--decisions",
    type=click.Path(dir_okay=False, path_type=Path),
    default=None,
    help="Where decisions are kept [default: <conflicts>-decisions.json]",
)
@click.option(
    "-o",
    "--out",
    type=click.Path(dir_okay=False, path_type=Path),
    default=None,
    help="Where to write the reviewed table [default: <reconciled>-reviewed.csv]",
)
@click.option("--port", type=click.IntRange(0, 65535), default=review_tool.DEFAULT_PORT, show_default=True)
@click.option("--no-browser", is_flag=True, default=False, help="Do not open a browser window")
@click.option(
    "--apply-only",
    is_flag=True,
    default=False,
    help="Write the reviewed table from saved decisions and exit, without starting the server",
)
@similarity_cli.command()
def review(conflicts, src, reconciled, annotations, decisions, out, port, no_browser, apply_only):
    """Decide the conflicts of a merge in a browser, and write the reviewed table."""
    if len(src) > 2:
        raise click.UsageError("Provide the one or two sources the merge was run on.")
    if (apply_only or out) and reconciled is None:
        raise click.UsageError("--reconciled is needed to write a reviewed table.")
    decisions = decisions or conflicts.with_name(f"{conflicts.stem}-decisions.json")
    if apply_only and not decisions.exists():
        raise click.UsageError(f"There are no decisions at {decisions}.")
    if reconciled is not None:
        out = out or reconciled.with_name(f"{reconciled.stem}-reviewed.csv")
        inputs = [conflicts, reconciled, decisions, *src, *([annotations] if annotations else [])]
        if out.resolve() in {path.resolve() for path in inputs}:
            raise click.UsageError(f"--out would overwrite {out}, which this review reads.")
        if out.suffix.lower() != ".csv":
            raise click.UsageError("--out must be a .csv file.")
    try:
        session = review_tool.ReviewSession(conflicts, decisions, src, reconciled, annotations, out)
        if apply_only:
            click.echo(json.dumps(session.export(), indent=2))
            return
        review_tool.serve(session, port, open_browser=not no_browser)
    except (ValueError, OSError) as e:
        raise click.ClickException(str(e)) from e


@click.option(
    "-s",
    "--src",
    required=True,
    multiple=True,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="The two tables you want to merge, in the same order as for merge",
)
@similarity_cli.command()
def suggest(src):
    """Suggest which columns of two tables to compare, by looking for shared text values."""
    if len(src) != 2:
        raise click.UsageError("Provide two sources: --src <into_side> --src <from_side>.")
    suggestions = similarity.suggest(*src)
    if not suggestions:
        click.echo("No columns with similar text were found.")
        return
    for s in suggestions:
        click.echo(f"- from_: {json.dumps(s['from_'], ensure_ascii=False)}")
        click.echo(f"  into_: {json.dumps(s['into_'], ensure_ascii=False)}  # {s['found']} of {s['sampled']} sampled values found")
