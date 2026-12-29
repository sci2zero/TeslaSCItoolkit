# Examples

Copy an example to `.tesci/config.yml` and change the column names to match your tables. If you are new to tesci,
start with the [tutorial](../docs/tutorial.md).

## Ready to run

These come with sample data. The papers are made up. The radiocarbon dates are real, from two archaeological
databases.

| Example | What it shows | Guide |
|--|--|--|
| [papers/merge.yml](papers/merge.yml) | Merge two citation databases | [Tutorial](../docs/tutorial.md) |
| [papers/find-duplicates.yml](papers/find-duplicates.yml) | Find duplicates in one table | [Find duplicates](../docs/how-to/find-duplicates.md) |
| [papers/merge-three.yml](papers/merge-three.yml) | Merge three databases in one run | [Merge three databases](../docs/how-to/merge-three-databases.md#do-it-in-one-run) |
| [papers/add-openalex.yml](papers/add-openalex.yml) | Add a third database | [Merge three databases](../docs/how-to/merge-three-databases.md) |
| [08](08-config-radiocarbon-lab-code.yml) | Match on one code | [Radiocarbon sample](radiocarbon/README.md) |
| [09](09-config-radiocarbon-field-conflicts.yml) | Compare numbers and positions on a map | [Radiocarbon sample](radiocarbon/README.md) |
| [10](10-config-radiocarbon-lab-code-typos.yml) | Find mistyped codes | [Radiocarbon sample](radiocarbon/README.md) |
| [12](12-config-self-dedup-radiocarbon.yml) | Find records in one table that disagree with each other | [Radiocarbon sample](radiocarbon/README.md) |
| [02](02-config-adult.yml) | Count rows by group, with `adult/adult.csv` | [Summarise a table](../docs/how-to/summarise-and-publish.md) |
| [03](03-config-multiple-aggregations.yml) | Several summaries at once, with `simple/simple.csv` | [Summarise a table](../docs/how-to/summarise-and-publish.md) |
| [01](01-config-join.yml) | Join tables on equal values, with `simple/simple.csv` and `simple/simple-join.csv` | [Join tables first](../docs/how-to/summarise-and-publish.md#join-tables-first) |

For examples 01 to 03, copy the CSV files into `.tesci` as well.

## For your own data

| Example | What it shows | You need |
|--|--|--|
| [04](04-config-similarity-join.yml) | Merge Web of Science and Scopus on six columns | An export from each. Give Web of Science first |
| [07](07-config-multi-stage-similarity-join.yml) | Merge Web of Science, Scopus and OpenAlex in one run | An export from each, in that order |
| [bibliometric-study](bibliometric-study/config.yml) | The same settings as example 04 | The same |
| [11](11-config-statistical-paradata.yml) | Statistical matching with a combined table | An export from each. Give Web of Science first |
| [05](05-config-release.yml) | Publish a summary to GitHub | Your own repositories and a token |
| [06](06-download.yml) | Download papers from OpenAlex | A free OpenAlex key in the `url` |
