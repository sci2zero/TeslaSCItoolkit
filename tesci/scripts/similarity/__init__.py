import json
from pathlib import Path
import click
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


@similarity_cli.command()
def suggest():
    """Suggest transformations to apply to the dataset"""
    similarity.suggest()
