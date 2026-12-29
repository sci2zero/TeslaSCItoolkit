import click

import tesci.transformations as transformations


@click.command()
@click.option(
    "-s",
    "--src",
    required=True,
    multiple=True,
    help="File name of a table in .tesci. Give two or more",
)
@click.option(
    "-c",
    "--columns",
    type=str,
    default=None,
    help="Comma separated columns that must be equal [default: all columns the tables share]",
)
@click.option(
    "--how",
    type=click.Choice(transformations.JOIN_KINDS),
    default="left",
    show_default=True,
    help="Which rows to keep when there is no equal row in the other table",
)
def join(src, columns, how):
    """Join tables on columns with equal values. Use preview and apply to see and write the result."""
    if len(src) < 2:
        raise click.UsageError("Give at least two tables, each with --src.")
    columns = [name.strip() for name in columns.split(",")] if columns else None
    try:
        transformations.join(list(src), columns, how)
    except (ValueError, FileNotFoundError) as e:
        raise click.ClickException(str(e)) from e
    click.echo(f"Added a {how} join of {', '.join(src)} to the configuration")
