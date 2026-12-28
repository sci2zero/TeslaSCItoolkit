# Find duplicates in one table

Give tesci a single `--src` and it compares the table with itself. Each group of duplicates becomes one row.

The sample `examples/papers/openalex.csv` lists one paper twice, once with HTML tags in the title and no DOI:

<!-- check: examples/papers/openalex.csv -->
| id | title | publication_year | doi | cited_by_count |
|--|--|--|--|--|
| A1 | Mapping science with open data | 2020 | https://doi.org/10.5555/papers.1 | 14 |
| A4 | Peer review under pressure | 2018 | https://doi.org/10.5555/papers.4 | 11 |
| A6 | Tracking `<i>Daphnia</i>` research over time | 2022 | | 2 |
| A7 | Tracking Daphnia research over time | 2022 | https://doi.org/10.5555/papers.6 | 6 |

## 1. Write the configuration

Use the same settings as for two tables, with two differences: `from_` and `into_` name the same column, and
`id_columns` needs only `first`.

```yaml
id_columns:
  first: "id"
columns:
  - from_: "title"
    into_: "title"
    is_reference: yes
    similarity:
      above: 90
      cutoff: 70
      preprocess: yes
    preprocess:
      strip_tags: yes
```

The full version is in [find-duplicates.yml](../../examples/papers/find-duplicates.yml).

## 2. Run it

```bash
cp examples/papers/find-duplicates.yml .tesci/config.yml
tesci similarity merge --src examples/papers/openalex.csv
```

The second summary says how many rows were duplicates:

```text
'duplicate_clusters': 1,
'reconciled_total_rows': 3,
'rows_collapsed': 1}
```

## 3. Check the result

`.tesci/config-final-reconciled.csv` has one row per paper:

<!-- check: .tesci/config-final-reconciled.csv -->
| id | title | doi | cited_by_count | _tesci_source | _tesci_second_id |
|--|--|--|--|--|--|
| A1 | Mapping science with open data | https://doi.org/10.5555/papers.1 | 14 | first | |
| A4 | Peer review under pressure | https://doi.org/10.5555/papers.4 | 11 | first | |
| A7 | Tracking Daphnia research over time | https://doi.org/10.5555/papers.6 | 6 | cluster | A6 |

A7 was kept because of `prefer: most_complete`, which starts from the row with the fewest blanks.
`_tesci_second_id` lists the rows that were joined to it.

Rows that are close but not clear stay apart and go to `config-final-conflicts.csv`. Review them with
`tesci similarity review`, giving it the same single `--src`.

## Things to know

- **Groups grow through shared members.** If A matches B and B matches C, all three become one row, even if A
  and C don't match on their own. Add `decision: {one_to_one: yes}` under `merge` to join rows only in pairs.
- **Common values cause false matches.** Many papers are called "Editorial". Add a column that tells them
  apart, such as the DOI or the page numbers.
- [Example 12](../../examples/12-config-self-dedup-radiocarbon.yml) does this with real radiocarbon data. It
  merges nothing, because the rows that share a laboratory code disagree on the measurement and need a person.
