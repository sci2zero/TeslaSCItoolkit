# Configuration

tesci reads its settings from `.tesci/config.yml`, relative to the folder where you run it. The file is
[YAML](https://learnxinyminutes.com/docs/yaml/). To use another file in `.tesci`, set the `TESCI_CONFIG_NAME`
environment variable to its name.

| Section | Used by |
|--|--|
| [`join`](#join) | `tesci similarity merge` and `train` |
| [`data`, `aggregate`, `include`, `sort`](#summaries) | `tesci preview` and `apply` |
| [`join.src`](#join-on-equal-values) | `tesci preview` and `apply` |
| [`release`](#release) | `tesci release` |
| [`download`](#download) | `tesci download` |
| `description` | Nothing. It is a note for people |

## Join

```yaml
join:
  similarity: yes
  similarity_config:
    merge:
      id_columns: {first: "UT", second: "EID"}
      columns: []          # see Columns
      decision: {}         # see Decision
      reconcile: {}        # see Reconcile
```

"First" and "second" always mean the order of `--src`. Column names can be in upper or lower case.

Settings under `merge`:

| Setting | Default | Meaning |
|--|--|--|
| `columns` | Required | The columns to compare. See [Columns](#columns) |
| `id_columns.first`, `id_columns.second` | None | The column that identifies a record in each table. Copied to the output |
| `drop_duplicates` | `no` | Remove rows that are identical in every column before matching |
| `self_dedup` | `no` | Treat two identical `--src` paths as one table. Not needed when you give one `--src` |
| `decision` | Cutoffs | How pairs are decided. See [Decision](#decision) |
| `reconcile` | Off | How matching records are combined. See [Reconcile](#reconcile) |

### Columns

Each entry connects one column of the first table to one of the second.

| Setting | Default | Meaning |
|--|--|--|
| `into_` | Required | Column name in the first table |
| `from_` | Required | Column name in the second table |
| `is_reference` | `no` | Use this column to look for partners. Exactly one column needs it, and it must compare text |
| `is_identifier` | `no` | Treat values as identifiers, so that a DOI matches with or without its web address. Always on for a column named `doi` in the first table. The default method uses it only with one `--src` or with a [wider search](#decision) |
| `similarity` | Required | How to compare the values. See below |
| `preprocess` | None | How to clean the values first. See [Preprocessing](#preprocessing) |

`similarity` has a `scorer`, which decides the other settings:

| `scorer` | Compares | Exact | Suggested | Potential | No match |
|--|--|--|--|--|--|
| `qratio` (default) | Text, as a similarity from 0 to 100 | 100 | `above` or higher | `cutoff` or higher | Below `cutoff` |
| `numeric` | Numbers, by their difference | 0 | Up to `within` | Up to `at_most` | Beyond `at_most` |
| `geo` | Positions, by their distance in kilometres | 0 | Up to `within` | Up to `at_most` | Beyond `at_most` |

| Setting | Scorer | Default | Meaning |
|--|--|--|--|
| `above`, `cutoff` | `qratio` | Required | Limits, as in the table above |
| `preprocess` | `qratio` | `no` | Read the values as text and run the column's `preprocess` steps. Use `yes` for every text column |
| `within` | `numeric`, `geo` | Required | Largest difference that still counts as agreement |
| `at_most` | `numeric`, `geo` | No limit | Largest difference that is worth a review. Without it, a large difference is `potential` and never `no_match` |
| `longitude` | `geo` | Required | `from_` and `into_` names of the longitude columns. The entry itself names the latitude columns |

Text is compared without regard to case, and punctuation counts as a space. A column that is blank in either
record is skipped.

```yaml
- from_: "Lat"
  into_: "Latitude"
  similarity:
    scorer: geo
    longitude:
      from_: "Long"
      into_: "Longitude"
    within: 25
```

### Preprocessing

These steps change values only for the comparison. The reconciled table keeps the originals. They need
`preprocess: yes` under `similarity`, and they run in this order:

| Setting | Example | Effect |
|--|--|--|
| `strip_tags` | `yes` | Removes HTML, XML and MathML tags |
| `remove` | `["[Retracted]"]` | Deletes this text wherever it occurs |
| `replace` | `{"Conference Paper": "Proceedings Paper"}` | Replaces a value when all of it matches. A web address replaced with `""` is also removed from the start of longer values |
| `truncate_after` | `["; "]` | Keeps only what comes before this text |

### Decision

| Setting | Default | Meaning |
|--|--|--|
| `method` | `threshold` | `threshold` uses the cutoffs in `columns`, `fellegi_sunter` estimates probabilities from the data, and `learned` uses a trained model |
| `threshold` | `0.5` | Probability from which a pair is merged. Not used by the `threshold` method |
| `potential_threshold` | `0.2`, or `threshold` if that is lower | Probability from which a pair is `potential`. Not used by the `threshold` method |
| `top_k` | `1` | How many of the most similar partners to compare for each record |
| `exact_blocking_columns` | None | Also compare all pairs that share a value in these columns, given as `from_` and `into_` |
| `one_to_one` | `yes` for `fellegi_sunter` and `learned` with two tables, otherwise `no` | Match each record with at most one other. Without it, several pairs can share a record, but the merged table of two sources still joins only the best one |
| `self_dedup` | `no` | Same as `self_dedup` under `merge` |

The `learned` method also needs one of these:

| Setting | Meaning |
|--|--|
| `model_path` | A model written by `tesci similarity train` |
| `labels_path` | A file of labelled pairs, to train during the merge. `l2_penalty` (default `1.0`) and `save_model_path` are optional |
| `weights` | Weights by feature name, with an optional `intercept` |

Relative paths are looked up in the current folder and then in `.tesci`.

### Reconcile

Without `reconcile`, tesci writes the matched pairs but no combined table.

| Setting | Default | Meaning |
|--|--|--|
| `enabled` | `yes` once `reconcile` has any setting | Write the combined table and the list of conflicts |
| `prefer` | `first` | Whose value wins when both records have one: `first`, `second` or `most_complete` |
| `field_rules` | None | Exceptions to `prefer` by column: `first`, `second`, `max` or `min`. Use the column's name in the combined table |
| `include_potential_conflicts` | `yes` | Also list the disagreements of `potential` pairs |
| `include_formatting_conflicts` | `no` | Also list values that differ only in case, punctuation or tags |
| `union_columns` | `yes` | Keep the columns that only the second table has |
| `output` | `config-final-reconciled.csv` | File name of the combined table |
| `conflicts_output` | `config-final-conflicts.csv` | File name of the conflicts |

A blank never wins over a value, whatever the rule.

### Stages

To merge more than two sources in one run, set `multi_stage: yes` under `join`, and put one stage for each merge
under `merge`. Three sources need `stage_1` and `stage_2`. See
[Merge three databases](../how-to/merge-three-databases.md#do-it-in-one-run).

- `stage_1` merges the first two sources. Each later stage merges the table combined so far with the next source.
- A stage has its own `columns`. All other settings can be in a stage, or directly under `merge` for every stage
  that doesn't have them.
- From `stage_2` on, `into_` can name the columns of the combined table or those of the added source, as long as
  `from_` names the other's. "First" is the one with the `into_` names, and the result uses its names.
- Every stage but the last writes its combined table even without `reconcile`, because the next one needs it.
- `output` and `conflicts_output` directly under `merge` name the files of the last stage only.

## Summaries

```yaml
data:
  src: simple.csv
  dest: exported.csv
aggregate:
  - alias: avg_salary_by_age
    columns: [salary]
    function: avg
    grouped: [age]
sort:
  descending: [avg_salary_by_age]
```

| Setting | Meaning |
|--|--|
| `data.src` | The table to read, in `.tesci`. Leave it out to [join tables](#join-on-equal-values) |
| `data.dest` | The table to write, in `.tesci`. The ending decides the format: `.csv` or `.xlsx` |
| `aggregate` | A list of summaries, each with the settings below |
| `include` | The columns to use. Without `aggregate`, the output has only these columns |
| `sort.ascending`, `sort.descending` | Lists of columns to sort by |

| Setting in `aggregate` | Meaning |
|--|--|
| `alias` | Name of the new column |
| `columns` | A list with the column to summarise |
| `function` | `sum`, `avg`, `max`, `min`, `count` for the number of rows, or `distinct` for the number of different values. `distinct` leaves out blanks, and with several columns it counts combinations |
| `grouped` | The columns to group by |

Column names here must match the table exactly, including upper and lower case.

### Join on equal values

Instead of reading one table with `data.src`, `preview` and `apply` can join several:

```yaml
data:
  dest: joined.csv
join:
  src: [people.csv, salaries.csv]
  columns: [email]
  how: left
```

| Setting | Default | Meaning |
|--|--|--|
| `join.src` | Required | Two or more tables, in `.tesci` |
| `join.columns` | All columns that every table has | The columns that must be equal. A blank doesn't equal another blank |
| `join.how` | `left` | Which rows to keep: `inner` keeps rows found in both tables, `left` all of the first table's, `right` all of the second's, and `outer` all of them |

If a table has another column with the same name as an earlier table, its number is added: `salary_2` comes from
the second table.

## Release

| Setting | Meaning |
|--|--|
| `url` | Address of a GitHub repository. `data.dest` is written to its top folder |
| `strategy` | `commit` or `tag`. In automated runs, only the entries that match `TESCI_RELEASE_STRATEGY` are released |

`release` is a list of entries. These environment variables apply:

| Variable | Meaning |
|--|--|
| `RELEASE_API_TOKEN` | GitHub token that can write to the repositories |
| `TESCI_RUN_FROM_CI` | If set, `apply` and `release` don't ask for confirmation |
| `TESCI_RELEASE_STRATEGY` | Which entries to release when `TESCI_RUN_FROM_CI` is set. If it isn't set, all of them |

## Download

| Setting | Meaning |
|--|--|
| `provider` | `openalex`, the only one available |
| `url` | An OpenAlex API address. tesci fetches every page of its results, which needs an `api_key` in the address if there is more than one |
| `dest` | The table to write, in `.tesci` |
