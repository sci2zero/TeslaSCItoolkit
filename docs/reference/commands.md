# Commands

Run `tesci COMMAND --help` for the short version of this page. Unless noted, paths are relative to the folder
where you run tesci.

## tesci similarity merge

Matches and combines two tables, or finds duplicates in one. Writes the [output files](output-files.md).

| Option | Meaning |
|--|--|
| `-s`, `--src` | A table to read. Give one to find duplicates, or two to merge: first the one with the `into_` names |
| `-d`, `--dest` | An existing folder for the output. Default: `.tesci` |

## tesci similarity review

Opens the conflicts of a merge in your browser. The page is served from your own computer until you press Ctrl+C.

| Option | Meaning |
|--|--|
| `-c`, `--conflicts` | The `*-conflicts.csv` file of the merge. Required |
| `-r`, `--reconciled` | The `*-reconciled.csv` file of the same merge. Needed to export the reviewed table |
| `-s`, `--src` | The merged tables, in the same order. Shows whole records, and restores the original values when you split a row |
| `-a`, `--annotations` | Suggestions to show, such as those from `tesci adjudicate` |
| `--decisions` | Where to save decisions. Default: next to the conflicts, ending in `-decisions.json` |
| `-o`, `--out` | The reviewed table. Default: next to the reconciled table, ending in `-reviewed.csv` |
| `--port` | Port of the page. Default: 8765 |
| `--no-browser` | Don't open a browser window |
| `--apply-only` | Write the reviewed table from saved decisions, without opening the page |

What each decision does:

| Decision | Records that were joined | Records that were kept apart |
|--|--|--|
| Keep first | The first record's values win | Joins them, and the first record's values win |
| Keep second | The second record's values win | Joins them, and the second record's values win |
| Keep both | Splits them into two rows | Leaves them apart |
| Custom | Changes only the values you pick | Joins them with the values you pick. The first record wins the rest |
| Unsure | Changes nothing and marks the row | Changes nothing and marks the rows |

## tesci similarity train

Exports pairs for you to label, or trains a model from labels. See
[Choose how matches are decided](../how-to/choose-a-matching-method.md#train-on-your-own-labels).

| Option | Meaning |
|--|--|
| `-s`, `--src` | One or two tables, in the same order as for `merge`. Required |
| `-o`, `--out` | The file to write. Required |
| `--active-band` | Export this many pairs to label |
| `-l`, `--labels` | Train from this labelled file. Use either this or `--active-band` |
| `--top-k` | How many partners to compare for each record. Default: the configuration's `top_k` |
| `--l2-penalty` | How strongly to hold the model back from fitting the labels too closely. Default: 1.0 |

## tesci adjudicate

Asks a model on your own computer about conflicts or uncertain pairs. See
[Get suggestions from a local model](../how-to/get-suggestions-from-a-local-model.md).

| Option | Meaning |
|--|--|
| `-c`, `--conflicts` | Suggest how to settle the conflicts in this file |
| `-p`, `--pairs` | Decide the pairs in this file. Use either this or `--conflicts` |
| `-o`, `--out` | The file to write. Required |
| `-s`, `--src`, `-r`, `--reconciled` | With `--conflicts`: the merged tables and the reconciled table, to show the model whole records |
| `--fields`, `--left-prefix`, `--right-prefix` | With `--pairs`: which columns to show. A field `title` is read from `wos_title` and `scopus_title` by default |
| `--terse` | With `--pairs`: ask for a one-letter answer, which is faster but gives no reasons |
| `--model` | The Ollama model. Default: `qwen3.5:4b` |
| `--base-url` | Address of Ollama. Default: `http://localhost:11434` |
| `--seed` | Random seed. Default: 42 |
| `--cache` | Where answers are saved. Default: next to `--out` |
| `--limit` | Decide only this many pairs. Default: all |
| `--workers` | How many requests to send at once. Default: 1 |
| `--allow-remote` | Allow a model that runs on another computer. Never use this with licensed records |

`merge` doesn't write a file for `--pairs`. You have to prepare one, with a row per pair and one column per
field and side.

## tesci eval

Scores a merge against pairs you know are right. See
[Measure how good a merge is](../how-to/measure-merge-quality.md).

| Option | Meaning |
|--|--|
| `-g`, `--gold` | CSV file with one known pair per row. If it has a `label` column, only rows marked `duplicate` count. Required |
| `-p`, `--predicted` | The `*-pairs.csv` file of the merge. Required |
| `--left-col`, `--right-col` | The id columns of the known pairs. Default: `scopus_eid` and `wos_ut` |
| `--all-buckets` | Count every compared pair, not only the merged ones |
| `--by-stratum` | Split the scores by this column of the known pairs. Can be repeated |
| `-o`, `--out` | Also write the scores as JSON |

## tesci download

Saves the results of an [OpenAlex query](../how-to/download-from-openalex.md) as a table in `.tesci`.

| Option | Meaning |
|--|--|
| `-d`, `--dest` | File name to write in `.tesci`. Default: `dest` in the configuration |

## Summaries and publishing

These use the table named under `data` in the configuration. See
[Summarise and publish a table](../how-to/summarise-and-publish.md).

| Command | Meaning |
|--|--|
| `tesci start` | Sets the table to read (`-d`, `--dataset`) and to write (`-o`, `--output-dest`) in the configuration |
| `tesci aggregate` | Adds a summary to the configuration: a function, then `-c`, `--columns`, `-g`, `--group` and `-a`, `--alias` |
| `tesci include` | Sets the columns to use, with `--columns` |
| `tesci preview` | Prints the first ten rows of the result |
| `tesci apply` | Writes the result, after asking you to confirm |
| `tesci release` | Sends the result to GitHub, after asking you to confirm |

## What doesn't work yet

| Command or setting | What happens | Instead |
|--|--|--|
| `tesci start` in a new folder | Fails, because it needs a `.tesci/config.yml` that already has a `data` section | Write the file yourself |
| `tesci join` | Does nothing | Use `tesci similarity merge` |
| `join.src`, for joining on equal values | Fails | Use `tesci similarity merge` with `above: 100` and `cutoff: 100` |
| `tesci similarity suggest` | Needs settings that nothing else uses | Choose the columns yourself |
| `tesci aggregate distinct`, and `count` without a group | Accepted, but `preview` and `apply` fail | Use `count` with a group |
| Merging three sources in one run | Fails | [Merge them one after another](../how-to/merge-three-databases.md) |
