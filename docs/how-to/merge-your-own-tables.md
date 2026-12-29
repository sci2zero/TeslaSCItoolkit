# Merge your own tables

This guide shows how to write a configuration for your own two tables. If you haven't merged anything with
tesci yet, do the [tutorial](../tutorial.md) first.

## 1. Check the tables

- Save each table as `.csv`, `.xls` or `.xlsx`, with one record per row and the column names in the first row.
- Find the column that best tells you two rows are the same thing, such as a title or a laboratory code.
  This is your *reference column*.
- Pick two or three more columns to confirm a match, such as a year or a DOI.

If you aren't sure which columns belong together, `tesci similarity suggest --src first.csv --src second.csv`
lists the text columns that share values.

## 2. Write the configuration

In the folder where you will run tesci, create a folder named `.tesci` with a file named `config.yml` in it.
Start from this and change the names in quotes:

```yaml
join:
  similarity: yes
  similarity_config:
    merge:
      id_columns:
        first: "UT"
        second: "EID"
      columns:
        - from_: "Title"
          into_: "Article Title"
          is_reference: yes
          similarity:
            above: 90
            cutoff: 70
            preprocess: yes
        - from_: "Year"
          into_: "Publication Year"
          similarity:
            scorer: numeric
            within: 0
            at_most: 1
        - from_: "DOI"
          into_: "DOI"
          similarity:
            above: 100
            cutoff: 100
            preprocess: yes
      reconcile:
        enabled: yes
        prefer: first
```

- `into_` is the column's name in the first table and `from_` its name in the second. Upper and lower case
  don't matter.
- Exactly one column has `is_reference: yes`.
- `id_columns` names the column that identifies a row in each table. It is optional, but it makes the output
  much easier to read.
- Text columns use `above` and `cutoff`, which are similarities from 0 to 100. Numbers use
  `scorer: numeric` with the largest difference you accept.

## 3. Run the merge

```sh
tesci similarity merge --src first-table.csv --src second-table.csv
```

Give the tables in this order: the one with the `into_` names first. A `KeyError` with a column name usually
means that the order is reversed or that a name in the configuration has a typo.

## 4. Check the pairs before you trust the result

Open `.tesci/config-final-pairs.csv`. It lists every pair tesci compared, with its `bucket` and both ids.
Look at a few rows of each kind:

| If you see | Change |
|--|--|
| Different things merged | Raise `above` and `cutoff`, or add a column that tells them apart |
| The same things left as `no_match` | Lower `cutoff`, or clean the column first (see below) |
| Too many pairs in `potential` | Lower `above`, or allow a larger `within` |

Then run the merge again. It replaces the earlier output.

## 5. Clean values that are written differently

Add `preprocess` to a column to clean it before the comparison. The merged table keeps the original values.

```yaml
- from_: "doi"
  into_: "DOI"
  similarity:
    above: 100
    cutoff: 100
    preprocess: yes
  preprocess:
    replace:
      "https://doi.org/": ""
```

You can also strip HTML tags, delete text, cut a value at a separator, and map one word to another. See
[Preprocessing](../reference/configuration.md#preprocessing).

## Next

Settle what tesci left open with `tesci similarity review`, as in
[step 6 of the tutorial](../tutorial.md#6-settle-the-disagreement).
