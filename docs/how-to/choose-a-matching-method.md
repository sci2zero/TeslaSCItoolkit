# Choose how matches are decided

tesci has three ways to decide whether two records match. Start with cutoffs, and change only if they don't
work well on your data.

| Method | Use it when | You need |
|--|--|--|
| Cutoffs (`threshold`, the default) | You can say what counts as a match | Nothing more |
| Statistical (`fellegi_sunter`) | The tables are large and cutoffs are hard to choose | Many records and several columns |
| Trained (`learned`) | You can label some pairs by hand | A file of labelled pairs |

Whichever you choose, [measure the result](measure-merge-quality.md) before you rely on it.

## Adjust the cutoffs

Run a merge and sort `.tesci/config-final-pairs.csv` by `reference_score`. Find where the right pairs end and
the wrong ones begin, then set the reference column's `cutoff` a little below that point and `above` a little
over it.

One column in the wrong group is enough to stop a match. If good pairs end up in `no_match`, check every
column and not only the reference.

## Let statistics decide

Add this under `merge`:

```yaml
decision:
  method: fellegi_sunter
  threshold: 0.5
  potential_threshold: 0.2
```

tesci then estimates from the data how much each column says about a match, and gives every pair a
probability. Pairs at or above `threshold` are merged, and those between the two values go to `potential`.

It needs many pairs to learn from, both matching and not. On a small table it can merge nearly everything. If
you see this message, don't use the result:

```
Fellegi-Sunter put all 13 candidate pairs in one class, so it could not tell matches from non-matches.
```

## Train on your own labels

1. Export the pairs that would teach the model most. Give the sources in the same order as for `merge`:

   ```sh
   tesci similarity train --src first.csv --src second.csv --active-band 50 --out to-label.csv
   ```

2. Open `to-label.csv` and fill in the `label` column with 1 for the same thing and 0 for different things.
   Leave it blank if you can't tell. You need some of each.

3. Train the model:

   ```sh
   tesci similarity train --src first.csv --src second.csv --labels to-label.csv --out model.json
   ```

4. Use it by adding this under `merge`:

   ```yaml
   decision:
     method: learned
     model_path: model.json
   ```

Train again if you change the compared columns or their settings.

## Compare more candidates

By default each record is compared only with its most similar partner on the reference column. If the right
partner is often the second best, or a title differs but an identifier is the same, widen the search:

```yaml
decision:
  top_k: 3
  exact_blocking_columns:
    - from_: "DOI"
      into_: "DOI"
```

This also works with the default method. All the settings are in
[Decision](../reference/configuration.md#decision).
