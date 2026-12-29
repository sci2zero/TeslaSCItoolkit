# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

# [Unreleased]

## Added

- Similarity: `numeric` and `geo` scorers for a column, which compare by absolute difference and
  by great-circle distance in kilometres, with `within` and an optional `at_most` in place of
  `above` and `cutoff`. See `examples/radiocarbon/README.md`.
- Examples 08 to 10 and a radiocarbon sample, merging the AIDA and p3k14c databases.
- Similarity: `merge` and `train` accept a single `--src` and deduplicate it against itself. Each
  group of duplicates becomes one row in `*-reconciled.csv`, with its disagreements in
  `*-conflicts.csv`.
- Similarity: `preprocess.strip_tags` removes HTML, XML and MathML markup, and
  `preprocess.remove` deletes literal text.
- Similarity: `tesci similarity review` shows the conflicts of a merge in a browser, one card per
  pair of records, and applies the decisions to the reconciled table. `--apply-only` replays saved
  decisions without the browser.
- Adjudicate: `--conflicts` has a local model suggest how to settle each conflict of a merge. The
  suggestions show up in `tesci similarity review --annotations`.
- Example 12, deduplicating the AIDA radiocarbon sample against itself.
- Documentation in `docs/`: a tutorial, how-to guides, reference and explanation, with a made-up sample
  of papers in `examples/papers/`.

- Join: `tesci join` adds a join of tables on equal values to the configuration.
- Aggregate: `distinct` counts different values, and `count` works without a group.
- Example `papers/merge-three.yml`, merging three sources in one run.

## Changed

- Similarity: `tesci similarity suggest` takes the two tables with `--src` instead of reading them from the
  configuration, and prints column pairs to copy into it.
- Join: `join.fuzzy` is refused. It stopped in a debugger before. Use `tesci similarity merge`.

## Fixed

- Similarity: three or more sources can be merged in one run, with a `stage_` for each merge. A configuration
  whose stages don't fit the number of sources is refused.
- Similarity: a table that has both the `into_` and the `from_` name of a column no longer crashes the merge.
- Join: `join.src` works, and blank values are not joined to each other.
- Start: `tesci start` creates `.tesci/config.yml` if there is none, and changes only the settings it is given.
- Aggregate: `grouped` can be a single name.
- Similarity: `preprocess.replace` strips a URL prefix mapped to nothing, so
  `"https://doi.org/": ""` now works. Other replacements still apply to whole values only.
- Download: OpenAlex results are requested in a stable order, repeated work ids are dropped, and a
  failed request reports the reason.
- Similarity: `*-reconciled.csv` and `*-conflicts.csv` keep whole numbers as they were, instead of
  writing 2015 as 2015.0 when another cell in the column is blank or a decimal.
- Similarity: a source that is itself the output of a merge no longer has its `_tesci_` columns
  compared and carried over as data.
- Adjudicate: a remote address that contains a local host name no longer counts as local.
- Adjudicate: Ollama cloud models are refused without `--allow-remote`, since a local Ollama passes
  their prompts on to a hosted service.
- Adjudicate: proxy settings no longer apply to a local runtime.
- Adjudicate: `--out` and `--cache` can no longer overwrite an input file.
- Adjudicate: concurrent workers no longer lose entries from the decision cache.
- pandas 3 compatibility:
  - a blank value in a similarity merge's reference column no longer crashes the merge;
  - a blank title no longer crashes the legacy title-set evaluation;
  - replace `inplace=True` calls that pandas has deprecated.
- Similarity: a record with a blank reference value is now a no-match. It used to be paired
  with an arbitrary record, and marked exact when no other configured column could tell them apart.

# [1.0.1] - 2024-04-24

## Fixed

- Similarity:
  - make columns case insensitive;
  - assert no duplicate columns in yaml.


# [1.0.0] - 2024-03-15

- Initial release. See the README for the features available in this release.

[unreleased]: https://github.com/sci2zero/TeslaSCIToolkit/compare/1.0.1...HEAD
[1.0.1]: https://github.com/sci2zero/TeslaSCIToolkit//releases/tag/1.0.1
[1.0.0]: https://github.com/sci2zero/TeslaSCIToolkit//releases/tag/1.0.0