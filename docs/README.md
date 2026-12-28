# tesci documentation

tesci merges tables that describe the same things and shows you where they disagree. If you are new, start
with the [tutorial](tutorial.md). It takes two small tables to one reviewed table, and the other pages
build on it.

## How-to guides

Each guide covers one task and assumes you have done the tutorial.

Merging your own data:

- [Merge your own tables](how-to/merge-your-own-tables.md): write a configuration for your columns.
- [Find duplicates in one table](how-to/find-duplicates.md): for when a single source lists things twice.
- [Merge three databases](how-to/merge-three-databases.md): add a source to a table you already merged.

Getting better matches:

- [Choose how matches are decided](how-to/choose-a-matching-method.md): adjust the cutoffs, or let a model decide.
- [Measure how good a merge is](how-to/measure-merge-quality.md): compare it with pairs you know are right.
- [Get suggestions from a local model](how-to/get-suggestions-from-a-local-model.md): a first opinion on each disagreement.

Before and after a merge:

- [Download papers from OpenAlex](how-to/download-from-openalex.md)
- [Summarise and publish a table](how-to/summarise-and-publish.md): share averages and counts instead of rows.

## Reference

Look things up here.

- [Configuration](reference/configuration.md): every setting and its default.
- [Output files](reference/output-files.md): what a merge writes, column by column.
- [Commands](reference/commands.md): what each command is for, and which ones don't work yet.

## Explanation

- [How matching works](explanation/how-matching-works.md): how tesci decides that two rows are the same thing.
- [Why tesci keeps disagreements](explanation/why-disagreements-are-kept.md): why it asks instead of guessing,
  and why it works on your own computer.

The [examples](../examples/README.md) folder has configurations to copy.
