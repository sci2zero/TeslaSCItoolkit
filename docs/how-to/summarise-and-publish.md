# Summarise and publish a table

Sometimes you can share averages or counts but not the rows behind them. tesci can write a summary table and
send it to a GitHub repository. This part of tesci is separate from merging.

## 1. Put the table in `.tesci`

Unlike `merge`, these commands look for the table inside the `.tesci` folder:

```bash
cp examples/simple/simple.csv .tesci/simple.csv
```

The sample has five people with an age and a salary.

## 2. Write the configuration

Save this as `.tesci/config.yml`:

```yaml save=.tesci/config.yml
data:
  src: simple.csv
  dest: exported.csv
aggregate:
  - alias: avg_salary
    columns: [salary]
    function: avg
  - alias: avg_age
    columns: [age]
    function: avg
```

## 3. Check it, then write it

```bash
tesci preview
tesci apply
```

`preview` prints the first ten rows and changes nothing. `apply` asks you to confirm and writes
`.tesci/exported.csv`:

<!-- check: .tesci/exported.csv -->
| avg_salary | avg_age |
|--|--|
| 155400.0 | 39.2 |

## Summarise by group

Add `grouped` to get one row per group:

```yaml save=.tesci/config.yml
data:
  src: simple.csv
  dest: exported.csv
aggregate:
  - alias: avg_salary_by_age
    columns: [salary]
    function: avg
    grouped: [age]
```

```bash
tesci apply
```

<!-- check: .tesci/exported.csv -->
| age | avg_salary_by_age |
|--|--|
| 33 | 89500.0 |
| 44 | 200000.0 |
| 55 | 300000.0 |
| 31 | 98000.0 |

Besides `avg`, the functions are `sum`, `max`, `min`, `count` for the number of rows, and `distinct` for the
number of different values. All of them work with and without groups.

A group with one row shows that row's value. Here, three of the four averages are one person's salary, so check
the group sizes before you publish.

## Join tables first

If the numbers and the groups are in different tables, join them on a column they share. This needs equal values.
For values that are only similar, [merge the tables](merge-your-own-tables.md) instead.

```bash
cp examples/simple/simple-join.csv .tesci/simple-join.csv
rm .tesci/config.yml
tesci start --output-dest joined.csv
tesci join --src simple.csv --src simple-join.csv --columns email --how inner
tesci include --columns email,age,hours-per-week
tesci apply
```

<!-- check: .tesci/joined.csv -->
| email | age | hours-per-week |
|--|--|--|
| john@mail.com | 33 | 40 |
| jane@mail.com | 44 | 32 |
| smith@mail.com | 55 | 40 |

Both tables also have a row without an email. Those two are not joined, because a blank doesn't equal another
blank.

## Publish to GitHub

1. List the repositories in the configuration:

   ```yaml
   release:
     - url: https://github.com/YOUR_NAME/YOUR_REPOSITORY
       strategy: commit
   ```

2. Put a GitHub token that can write to the repository in the `RELEASE_API_TOKEN` environment variable. Don't
   write it in the configuration file.

3. Run `tesci release` and confirm. The exported file is added to the repository, or updated if it is already
   there.

`strategy` matters only in automated runs. See
[Release](../reference/configuration.md#release).
