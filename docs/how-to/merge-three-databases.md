# Merge three databases

Merge two sources first, then merge the result with the third. This guide continues from the
[tutorial](../tutorial.md) and adds OpenAlex to the reviewed Web of Science and Scopus table.

> The `multi_stage` setting is meant to do this in one run, but it currently fails with three or more
> sources. The steps below work today.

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
