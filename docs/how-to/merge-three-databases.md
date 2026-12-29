# Merge three databases

Merge two sources first, then merge the result with the third. Steps 1 to 3 do this one merge at a time, so
you can settle the disagreements of the first merge before it feeds into the second. If you would rather
review at the end, you can [do it in one run](#do-it-in-one-run).

This guide continues from the [tutorial](../tutorial.md) and adds OpenAlex to the reviewed Web of Science and
Scopus table.

## 1. Set the first result aside

Every merge writes to the same file names, so copy the reviewed table before you run another one:

```bash
cp .tesci/config-final-reconciled-reviewed.csv wos-scopus.csv
```

If you had nothing to review, copy `.tesci/config-final-reconciled.csv` instead.

## 2. Remove duplicates from the third source

The OpenAlex sample lists one paper twice. Clean it first, as described in
[Find duplicates in one table](find-duplicates.md):

```bash
cp examples/papers/find-duplicates.yml .tesci/config.yml
tesci similarity merge --src examples/papers/openalex.csv
cp .tesci/config-final-reconciled.csv openalex-clean.csv
```

## 3. Merge the third source

[add-openalex.yml](../../examples/papers/add-openalex.yml) connects the OpenAlex columns to the names in the
merged table. The table from step 1 goes first, because its names are the `into_` names:

```bash
cp examples/papers/add-openalex.yml .tesci/config.yml
tesci similarity merge --src wos-scopus.csv --src openalex-clean.csv
```

The result is in `.tesci/config-final-reconciled.csv`. The ids show where each paper was found:

<!-- check: .tesci/config-final-reconciled.csv -->
| ut | eid | id | article title | times cited |
|--|--|--|--|--|
| W1 | S1 | A1 | Mapping science with open data | 15 |
| W4 | | A4 | Peer review under pressure | 11 |
| W2 | S2 | | A survey of record linkage methods | 40 |
| W3 | S3 | | Citation patterns in small journals | 5 |
| | S5 | | Funding and collaboration networks | 7 |
| | | A7 | Tracking Daphnia research over time | 6 |

The `_tesci_` columns describe only this last merge. Columns with that prefix from earlier merges are left
out, which is why the sources' own ids are worth keeping.

Repeat steps 1 to 3 for a fourth source.

## Do it in one run

Give `merge` all the sources, and a configuration with one stage for each merge. `stage_1` merges the first two
sources, and `stage_2` merges the result with the third:

```yaml
join:
  similarity: yes
  multi_stage: yes
  similarity_config:
    merge:
      reconcile:
        enabled: yes
      stage_1:
        columns: []     # as in merge.yml
      stage_2:
        columns: []     # as in add-openalex.yml
```

[merge-three.yml](../../examples/papers/merge-three.yml) is the full version. It still needs the cleaned OpenAlex
table from step 2:

```bash
cp examples/papers/merge-three.yml .tesci/config.yml
tesci similarity merge --src examples/papers/web-of-science.csv --src examples/papers/scopus.csv --src openalex-clean.csv
```

<!-- check: .tesci/config-final-reconciled.csv -->
| ut | eid | id | article title | publication year |
|--|--|--|--|--|
| W1 | S1 | A1 | Mapping science with open data | 2020 |
| W4 | | A4 | Peer review under pressure | 2018 |
| W2 | S2 | | A survey of record linkage methods | 2019 |
| W3 | | | Citation patterns in small journals | 2021 |
| | S3 | | Citation patterns in small journals | 2022 |
| | S5 | | Funding and collaboration networks | 2020 |
| | | A7 | Tracking Daphnia research over time | 2022 |

W3 and S3 are still two rows, because their years differ and nobody has decided about them. Each stage lists its
own disagreements, so look in both `config-stage_1_merged-conflicts.csv` and `config-final-conflicts.csv`.
