# Tutorial: merge two databases

In this tutorial you will merge two small tables of papers, settle one disagreement in your browser and
end up with one clean table. The papers are made up and come with tesci.

You need Python 3.10 or newer and Git. The commands work in PowerShell and in a macOS or Linux terminal.

## 1. Install tesci

```bash
git clone https://github.com/sci2zero/TeslaSCItoolkit.git
cd TeslaSCItoolkit
pip install .
```

Stay in this folder for the rest of the tutorial.

If pip says that the environment is externally managed, create a
[virtual environment](https://docs.python.org/3/library/venv.html), activate it and run `pip install .` again.

## 2. Look at the two tables

`examples/papers/web-of-science.csv` has four papers:

<!-- check: examples/papers/web-of-science.csv -->
| UT | Article Title | Publication Year | DOI | Times Cited |
|--|--|--|--|--|
| W1 | Mapping science with open data | 2020 | 10.5555/papers.1 | 12 |
| W2 | A survey of record linkage methods | 2019 | | 40 |
| W3 | Citation patterns in small journals | 2021 | 10.5555/papers.3 | 5 |
| W4 | Peer review under pressure | 2018 | 10.5555/papers.4 | 9 |

`examples/papers/scopus.csv` has four as well. Three are the same papers, with small differences:

<!-- check: examples/papers/scopus.csv -->
| EID | Title | Year | DOI | Cited by |
|--|--|--|--|--|
| S1 | Mapping science with open data | 2020 | 10.5555/papers.1 | 15 |
| S2 | A survey of record-linkage methods | 2019 | 10.5555/papers.2 | 40 |
| S3 | Citation patterns in small journals | 2022 | 10.5555/papers.3 | 5 |
| S5 | Funding and collaboration networks | 2020 | 10.5555/papers.5 | 7 |

The column names differ too: `Article Title` in one table is `Title` in the other.

## 3. Copy the configuration

tesci reads its settings from `.tesci/config.yml`. Copy the ready-made one:

```bash
cp examples/papers/merge.yml .tesci/config.yml
```

Open the file and find the first column entry:

```yaml
- from_: "Title"
  into_: "Article Title"
  is_reference: yes
  similarity:
    above: 90
    cutoff: 70
    preprocess: yes
```

It says that `Article Title` in the first table and `Title` in the second hold the same thing.
`is_reference` makes the title the column that tesci uses to look for a partner. The other entries
connect the year, the DOI and the citation count.

## 4. Merge

```bash
tesci similarity merge --src examples/papers/web-of-science.csv --src examples/papers/scopus.csv
```

The order matters: `into_` names belong to the first `--src`, and `from_` names to the second.

tesci prints two summaries. In the first one, look for these lines:

```text
'exact_matches': 1,
'suggested_matches': 1,
'potential_matches': 2,
'no_matches': 2,
```

- The **exact** match is W2 and S2. The hyphen in the title doesn't count as a difference.
- The **suggested** match is W1 and S1. Only the citation counts differ, and the configuration allows that.
- The two **potential** matches are W3 and S3, counted once from each side. The years differ, so tesci
  isn't sure.
- The two papers with **no match** are W4 and S5.

## 5. Look at the merged table

Open `.tesci/config-final-reconciled.csv`. If you can't see the `.tesci` folder, your file manager is hiding it because
its name starts with a dot. These are the main columns:

<!-- check: .tesci/config-final-reconciled.csv -->
| ut | eid | article title | publication year | doi | times cited | _tesci_source |
|--|--|--|--|--|--|--|
| W1 | S1 | Mapping science with open data | 2020 | 10.5555/papers.1 | 15 | both |
| W2 | S2 | A survey of record linkage methods | 2019 | 10.5555/papers.2 | 40 | both |
| W3 | | Citation patterns in small journals | 2021 | 10.5555/papers.3 | 5 | first |
| W4 | | Peer review under pressure | 2018 | 10.5555/papers.4 | 9 | first |
| | S3 | Citation patterns in small journals | 2022 | 10.5555/papers.3 | 5 | second |
| | S5 | Funding and collaboration networks | 2020 | 10.5555/papers.5 | 7 | second |

Notice three things:

- W2 had no DOI. It now has the one from Scopus.
- W1 has 15 citations, the higher of the two counts.
- "Citation patterns in small journals" is there twice, because tesci didn't want to guess.

The open question is in `.tesci/config-final-conflicts.csv`:

<!-- check: .tesci/config-final-conflicts.csv -->
| first_id | second_id | into_column | first_value | second_value |
|--|--|--|--|--|
| W3 | S3 | publication year | 2021 | 2022 |

## 6. Settle the disagreement

Start the review:

```bash
tesci similarity review --conflicts .tesci/config-final-conflicts.csv --reconciled .tesci/config-final-reconciled.csv --src examples/papers/web-of-science.csv --src examples/papers/scopus.csv
```

Your browser opens a page like this one:

![The review page shows the pair W3 / S3 with the years 2021 and 2022 side by side, and buttons to keep the first, the second or both.](images/review.png)

1. Open **Other fields**. The title, authors and DOI are the same, so this is one paper.
2. Choose **Keep first**. This joins the two rows and keeps the year 2021.
3. Choose **Export reviewed table**.

Go back to the terminal and press Ctrl+C to stop the review.

## 7. Open the result

`.tesci/config-final-reconciled-reviewed.csv` now has five papers, each listed once:

<!-- check: .tesci/config-final-reconciled-reviewed.csv -->
| ut | eid | article title | publication year | doi | times cited |
|--|--|--|--|--|--|
| W1 | S1 | Mapping science with open data | 2020 | 10.5555/papers.1 | 15 |
| W2 | S2 | A survey of record linkage methods | 2019 | 10.5555/papers.2 | 40 |
| W3 | S3 | Citation patterns in small journals | 2021 | 10.5555/papers.3 | 5 |
| W4 | | Peer review under pressure | 2018 | 10.5555/papers.4 | 9 |
| | S5 | Funding and collaboration networks | 2020 | 10.5555/papers.5 | 7 |

You have merged two databases, filled in a missing DOI and settled a disagreement.

## Where to go next

- [Merge your own tables](how-to/merge-your-own-tables.md)
- [Find duplicates in one table](how-to/find-duplicates.md)
- [How matching works](explanation/how-matching-works.md), to see why each pair got its result
