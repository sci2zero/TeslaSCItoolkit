# tesci

[![PyPI](https://img.shields.io/pypi/v/tesci.svg)](https://pypi.org/project/tesci/)
[![License-1](https://img.shields.io/badge/License-Apache-blue.svg)](https://github.com/sci2zero/TeslaSCItoolkit/blob/main/LICENSE-APACHE)
[![License-2](https://img.shields.io/badge/License-MIT-green.svg)](https://github.com/sci2zero/TeslaSCItoolkit/blob/main/LICENSE-MIT)

**tesci merges tables that describe the same things and shows you where they disagree.**

It was built for citation databases such as Web of Science, Scopus and OpenAlex, which list many of the
same papers with slightly different details. It works on any CSV or Excel tables with one record per row.
You describe the match rules in a small configuration file and run tesci from the command line.

## What it does

Say you exported papers from two databases:

**Web of Science**

<!-- check: examples/papers/web-of-science.csv -->
| UT | Article Title | Publication Year | DOI | Times Cited |
|--|--|--|--|--|
| W1 | Mapping science with open data | 2020 | 10.5555/papers.1 | 12 |
| W2 | A survey of record linkage methods | 2019 | | 40 |
| W3 | Citation patterns in small journals | 2021 | 10.5555/papers.3 | 5 |
| W4 | Peer review under pressure | 2018 | 10.5555/papers.4 | 9 |

**Scopus**

<!-- check: examples/papers/scopus.csv -->
| EID | Title | Year | DOI | Cited by |
|--|--|--|--|--|
| S1 | Mapping science with open data | 2020 | 10.5555/papers.1 | 15 |
| S2 | A survey of record-linkage methods | 2019 | 10.5555/papers.2 | 40 |
| S3 | Citation patterns in small journals | 2022 | 10.5555/papers.3 | 5 |
| S5 | Funding and collaboration networks | 2020 | 10.5555/papers.5 | 7 |

tesci works out which rows are the same paper:

| Papers | What tesci does |
|--|--|
| W1 and S1 | Joins them and keeps the higher citation count, 15, because the configuration says so |
| W2 and S2 | Joins them although the titles are written differently, and fills in the missing DOI |
| W3 and S3 | Notices that the years differ, keeps both rows and asks you |
| W4, S5 | Keeps them, since each is in one database only |

Once you have answered the question about W3 and S3, the eight rows are five papers:

<!-- check: .tesci/config-final-reconciled-reviewed.csv -->
| ut | eid | article title | publication year | doi | times cited |
|--|--|--|--|--|--|
| W1 | S1 | Mapping science with open data | 2020 | 10.5555/papers.1 | 15 |
| W2 | S2 | A survey of record linkage methods | 2019 | 10.5555/papers.2 | 40 |
| W3 | S3 | Citation patterns in small journals | 2021 | 10.5555/papers.3 | 5 |
| W4 | | Peer review under pressure | 2018 | 10.5555/papers.4 | 9 |
| | S5 | Funding and collaboration networks | 2020 | 10.5555/papers.5 | 7 |

## Try it

You need Python 3.10 or newer and Git. The version on PyPI is older than this page, so install from GitHub:

```bash
git clone https://github.com/sci2zero/TeslaSCItoolkit.git
cd TeslaSCItoolkit
pip install .
```

Merge the two tables above, which come with the repository:

```bash
cp examples/papers/merge.yml .tesci/config.yml
tesci similarity merge --src examples/papers/web-of-science.csv --src examples/papers/scopus.csv
```

Then answer the open question in your browser:

```bash
tesci similarity review --conflicts .tesci/config-final-conflicts.csv --reconciled .tesci/config-final-reconciled.csv --src examples/papers/web-of-science.csv --src examples/papers/scopus.csv
```

Choose **Keep first**, then **Export reviewed table**. The five papers are in
`.tesci/config-final-reconciled-reviewed.csv`. The
[tutorial](https://github.com/sci2zero/TeslaSCItoolkit/blob/main/docs/tutorial.md) goes through the same
steps and explains what you see.

## How a merge works

1. **Match.** tesci compares each record with the most similar one in the other table, using the columns
   you choose.
2. **Combine.** Matching records become one row. Blanks are filled from the other record, and your rules
   decide which value to keep.
3. **Review.** Pairs that are close but not clear stay apart. You settle them in the browser, and your
   decisions are saved so that you can repeat them.

Your files stay on your computer while you match, combine and review.
[How matching works](https://github.com/sci2zero/TeslaSCItoolkit/blob/main/docs/explanation/how-matching-works.md)
follows the pairs above through each step.

## Documentation

| You want to | Read |
|--|--|
| Learn tesci by using it | [Tutorial: merge two databases](https://github.com/sci2zero/TeslaSCItoolkit/blob/main/docs/tutorial.md) |
| Do a specific task, such as finding duplicates in one table | [How-to guides](https://github.com/sci2zero/TeslaSCItoolkit/blob/main/docs/README.md#how-to-guides) |
| Look up a setting, a command or an output file | [Reference](https://github.com/sci2zero/TeslaSCItoolkit/blob/main/docs/README.md#reference) |
| Understand how tesci decides | [Explanation](https://github.com/sci2zero/TeslaSCItoolkit/blob/main/docs/README.md#explanation) |
| Start from a working configuration | [Examples](https://github.com/sci2zero/TeslaSCItoolkit/blob/main/examples/README.md) |

## Citing tesci

If you find tesci useful in your research, please support our work by citing our paper.

Nikolić, D., Ivanović, D., & Ivanović, L. (2024).
An open-source tool for merging data from multiple citation databases.
*Scientometrics*, 1-23.
https://doi.org/10.1007/s11192-024-05076-2

## License

Licensed under either of the [Apache License, Version 2.0](https://github.com/sci2zero/TeslaSCItoolkit/blob/main/LICENSE-APACHE)
or the [MIT license](https://github.com/sci2zero/TeslaSCItoolkit/blob/main/LICENSE-MIT).
