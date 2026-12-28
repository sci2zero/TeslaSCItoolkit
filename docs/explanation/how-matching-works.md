# How matching works

tesci never sees "the same paper". It sees two rows of text and numbers, and has to decide whether they
describe one thing. This page follows the pairs from the [tutorial](../tutorial.md) through that decision.

![Each record is paired with its most similar partner, and each column is compared. The weakest result decides: exact or suggested pairs are joined, potential pairs are kept apart and you are asked, and pairs with no match are kept apart.](../images/matching.png)

<!-- Mermaid source of the image:
flowchart LR
    A[First table] ==> C[Find the most<br>similar partner]
    B[Second table] ==> C
    C ==> D[Compare<br>each column]
    D ==> E{Weakest<br>result}
    E ==>|exact or suggested| F[Join the records]
    E ==>|potential| G[Keep apart<br>and ask you]
    E ==>|no match| H[Keep apart]
-->

## Step 1: find a likely partner

Comparing every row with every other row in full would be slow, and nearly all of those pairs have nothing in
common. So tesci first uses one column, the *reference column*, to pick a partner for each record. In the
tutorial that is the title.

For S3, "Citation patterns in small journals", the most similar title in the other table is W3's. That pair goes
on to step 2. The search then runs the other way, from the first table to the second.

This is why the reference column matters so much. If it is blank, tesci has nothing to search with and leaves the
record unmatched. If it is a poor clue, the right partner may never be compared.

## Step 2: compare each column

Every column you configured now gives its own answer about the pair:

| Answer | Meaning |
|--|--|
| Exact | The values are the same, ignoring case and punctuation |
| Suggested | They are close enough to trust |
| Potential | They might be the same, but someone should look |
| No match | They are too different |

You set the limits. `above: 90` and `cutoff: 70` for a title mean that a similarity of 90 or more is suggested,
70 or more is potential, and anything lower is no match. For a year, `within: 0` and `at_most: 1` mean that one
year apart is potential and two years apart is no match.

If a value is blank on either side, the column gives no answer. A missing DOI is not evidence that two papers
differ.

## Step 3: the weakest answer wins

| Pair | Title | Year | DOI | Citations | Result |
|--|--|--|--|--|--|
| W2 and S2 | Exact | Exact | Blank in W2 | Exact | **Exact** |
| W1 and S1 | Exact | Exact | Exact | 12 and 15: suggested | **Suggested** |
| W3 and S3 | Exact | 2021 and 2022: potential | Exact | Exact | **Potential** |
| W4 and S2 | 33 out of 100: no match | 2018 and 2019: potential | Different: no match | 9 and 40: suggested | **No match** |

Exact and suggested pairs are joined. Potential pairs stay apart until you decide.

One strong disagreement is enough to stop a match, however well the rest agrees. That is deliberate. Two parts of
a series can share the authors, the year and most of the title, and only the DOI shows that they are different
papers.

It also means that every column you add makes matching stricter. Choose columns that should agree when two records
are the same, and leave out the ones that often differ for no good reason.

## Step 4: combine the records

For each joined pair, tesci builds one row:

- If only one record has a value, that value is used. W2 gets its DOI from S2 this way.
- If both have one, `prefer` says which record wins, and `field_rules` makes exceptions. The tutorial uses `max`
  for citations, so W1 gets 15.

Values that disagree by more than your limits are also written to a separate list. W1's count of 12 isn't on it, because
the configuration says that citation counts may differ. [Why tesci keeps disagreements](why-disagreements-are-kept.md)
explains what the list is for.

## When limits aren't enough

Fixed limits treat all columns alike: a different year counts as much as a different title. The other two methods
weigh the evidence instead and give each pair a probability.

- The **statistical** method, known as Fellegi-Sunter, looks at all compared pairs together. It notices, for
  example, that a shared DOI hardly ever happens by chance, while a shared year often does. It needs no examples
  from you, but it needs enough data to see those patterns.
- The **trained** method learns the weights from pairs that you have labelled.

With either method, strong agreement on one column can make up for a difference in another.
[Choose how matches are decided](../how-to/choose-a-matching-method.md) helps you pick one.
