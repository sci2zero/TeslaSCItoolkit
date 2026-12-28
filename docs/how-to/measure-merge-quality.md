# Measure how good a merge is

If you know which records belong together, `tesci eval` can tell you how many of those pairs a merge found.

## 1. List the pairs you know

Make a CSV file with one row per true pair and one column of ids for each table. The sample is
`examples/papers/known-pairs.csv`:

<!-- check: examples/papers/known-pairs.csv -->
| web_of_science | scopus |
|--|--|
| W1 | S1 |
| W2 | S2 |
| W3 | S3 |

To test your own data, pick a random set of records and find their partners by hand. List every pair for the
records you merge, because a correct pair that is missing from the file counts as a mistake.

## 2. Merge with ids

The configuration must name the id columns under `id_columns`, as `merge.yml` does:

```bash
cp examples/papers/merge.yml .tesci/config.yml
tesci similarity merge --src examples/papers/web-of-science.csv --src examples/papers/scopus.csv
```

## 3. Score it

```bash
tesci eval --gold examples/papers/known-pairs.csv --predicted .tesci/config-final-pairs.csv --left-col web_of_science --right-col scopus
```

```text
gold pairs 3   predicted pairs 2
TP     FP     FN        P        R        F   Jaccard
overall                         2      0      1   100.00    66.67    80.00     66.67
```

| Column | Meaning | Here |
|--|--|--|
| TP | Known pairs that were merged | W1–S1 and W2–S2 |
| FP | Merged pairs that aren't in your list | None |
| FN | Known pairs that weren't merged | W3–S3, which is waiting for review |
| P (precision) | Share of the merged pairs that are right | 100% |
| R (recall) | Share of the known pairs that were found | 66.67% |
| F | Precision and recall in one number | 80 |

The score covers what tesci merged by itself. Decisions you make in the review don't change it.

## Find out where it goes wrong

- Add `--by-stratum COLUMN` to split the scores by a column of your pairs file, such as the document type.
- Add `--all-buckets` to count every pair tesci compared. If recall goes up a lot, the right pairs were found
  but not merged, so your cutoffs may be too strict.
