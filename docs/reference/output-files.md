# Output files

`tesci similarity merge` writes these files to `.tesci`, or to the folder given with `--dest`. Each run
replaces the files of the run before.

| File | Contents |
|--|--|
| [`config-final-reconciled.csv`](#reconciled-table) | **The merged table.** Written when `reconcile` is on |
| [`config-final-conflicts.csv`](#conflicts) | What needs a decision. Written when `reconcile` is on |
| [`config-final-pairs.csv`](#pairs) | Every pair that was compared, and the result |
| [`config-final.xls` and the four match files](#match-files) | The rows of each group |

`tesci similarity review` adds two more:

| File | Contents |
|--|--|
| `config-final-conflicts-decisions.json` | Your decisions, saved as you make them |
| `config-final-reconciled-reviewed.csv` | The merged table with your decisions applied |

When you merge three or more sources in one run, every stage but the last writes its own
`config-stage_1_merged-reconciled.csv`, `-conflicts.csv` and `-pairs.csv`, with the number of the stage. The match
files are those of the last stage.

## Reconciled table

One row per record after merging. It has all columns of the first table, then those only the second table has.
All column names are in lower case. These columns are added:

| Column | Meaning |
|--|--|
| `_tesci_source` | `both` for a joined row, `first` or `second` for a record found in one table. With a single source, `cluster` for joined duplicates and `first` for the rest |
| `_tesci_first_id`, `_tesci_second_id` | Record ids, if `id_columns` is set. Several ids are separated by `;` |
| `_tesci_first_index`, `_tesci_second_index` | Row numbers in the sources, counted from 0 |
| `_tesci_match_score` | The match probability, or the reference column's similarity if there is no probability |
| `_tesci_conflict_count` | How many conflicts the joined row has |

The reviewed table also has:

| Column | Meaning |
|--|--|
| `_tesci_review_status` | The decision: `keep_first`, `keep_second`, `keep_both`, `custom` or `unsure` |
| `_tesci_review_comment` | Your comment |

Rows that the review split have `first_unmerged` or `second_unmerged` as their `_tesci_source`.

## Conflicts

One row per column that two records disagree on.

| Column | Meaning |
|--|--|
| `pair_order` | Same number for all conflicts of one pair |
| `bucket` | The pair's result, as in [Pairs](#pairs) |
| `merged` | Whether the two records were joined |
| `match_score` | As in the reconciled table |
| `first_index`, `second_index`, `first_id`, `second_id` | The two records |
| `into_column`, `from_column` | The column's name in the first and the second table |
| `first_value`, `second_value` | The two values |
| `conflict_type` | See below |
| `similarity_or_distance` | How far apart the values are |

| `conflict_type` | Meaning | `similarity_or_distance` |
|--|--|--|
| `value_conflict` | Different text | Similarity from 0 to 100 |
| `numeric_conflict` | Different numbers | Difference |
| `geo_conflict` | Positions too far apart | Kilometres |
| `formatting_or_case_only` | Same text apart from case, punctuation or tags. Listed only with `include_formatting_conflicts` | 100 |

Not listed: a blank next to a value, and numbers or positions no further apart than `within`.

## Pairs

| Column | Meaning |
|--|--|
| `bucket` | `exact`, `suggested`, `potential` or `no_match`. With a single source also `transitive`: joined through a third row. With the statistical and trained methods, `exact` means a merged pair with a very high probability |
| `merged` | `True` for `exact`, `suggested` and `transitive` |
| `reference_score` | Similarity of the reference column, from 0 to 100 |
| `first_index`, `second_index`, `first_id`, `second_id` | The two records |
| `match_probability`, `entropy` | The probability of a match, and how uncertain it is from 0 to 1. Written with a single source or most `decision` settings |

With the default method, tesci looks for partners from both sides, so the same pair can be listed twice.

## Match files

`config-exact-matches.xls`, `config-suggested-matches.xls`, `config-potential-matches.xls` and
`config-no-matches.xls` hold the rows of each group, and `config-final.xls` holds all of them. They are useful
for a quick look, with three limits:

- A matched pair is shown as one of its two records, not as a combined row. Use the reconciled table for that.
- With two sources, `config-no-matches.xls` also repeats the potential matches.
- `config-final.xls` always goes to `.tesci`, even with `--dest`.

The files are in the newer Excel format despite their ending, so Excel may show a warning when you open them.
