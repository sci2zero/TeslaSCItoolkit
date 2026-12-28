# Why tesci keeps disagreements

Most merging tools give you one clean table. tesci gives you a table and a list of everything it wasn't sure
about. This page explains why, and why it does its work on your own computer.

## Databases disagree for different reasons

When two databases list the same thing with different values, the cause decides what you should do:

- **One has a mistake.** Someone typed 3075 instead of 3975.
- **Both are right.** A paper appeared online in 2021 and in a printed issue in 2022.
- **The value changes over time.** Citation counts depend on the day they were exported.
- **They aren't the same thing.** Two laboratory samples have codes that differ only in upper and lower case.

A program can see that the values differ, but usually not why. If it picks one silently, a mistake may survive and
you will never know there was a choice.

## What tesci does instead

- **It fills in what is missing.** A blank next to a value is not a disagreement, so tesci uses the value.
- **It follows your rules where you have one.** If you want the higher citation count, say so once.
- **It lists what is left.** Even for records it joined, the list shows the value that was not used, unless the
  difference is within the limit you set.
- **It joins only what it is confident about.** Potential pairs stay as separate rows. A duplicate you can see is
  easier to fix than two papers that were wrongly turned into one.

Your decisions are saved in a file next to the list. Run `tesci similarity review` with `--apply-only` and you get
the same reviewed table again. If a source changes, a decision made on the old values is not used, and the pair
comes back for review. This lets you explain, in a paper for example, how each value was chosen.

## Why it works on your computer

Web of Science and Scopus licences don't allow their records to be processed by hosted AI services. tesci is
built around that limit:

- Matching, combining and scoring make no network requests.
- The review page is served by your own computer, and other computers can't reach it. There is one exception to
  working offline: when two records have different positions, the page loads a map from the internet. That tells
  the map service which area you are looking at, but doesn't send it your records.
- Suggestions come from a model on your own computer, and tesci refuses remote ones unless you allow them.

Only the commands meant for it use the network: `download` fetches data from OpenAlex, and `release` sends a file
to the GitHub repositories you list.
