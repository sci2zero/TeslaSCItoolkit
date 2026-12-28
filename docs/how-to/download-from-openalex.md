# Download papers from OpenAlex

[OpenAlex](https://openalex.org) is a free database of research papers. tesci can save the results of an
OpenAlex query as a table.

## 1. Get a key

Create an account on OpenAlex and copy your free [API key](https://openalex.org/settings/api). OpenAlex needs it for
any query with more than one page of results. Without it, the download stops after the first page and saves nothing.

## 2. Write the query

Build a query with the [OpenAlex works API](https://help.openalex.org/data/works/) and put its address in
`.tesci/config.yml`:

```yaml
download:
  provider: openalex
  url: "https://api.openalex.org/works?filter=title.search:%22record+linkage%22,publication_year:2023&per_page=100&api_key=YOUR_API_KEY"
  dest: openalex.csv
```

Replace `YOUR_API_KEY` with your key. The key is now part of the address, which `tesci download` also prints, so remove
it before you share this file or the output.

Open the address in a browser first. The `count` near the top tells you how many papers you will get.

## 3. Download

```sh
tesci download
```

tesci fetches every page of results and writes them to `.tesci/openalex.csv`. It warns you if the address has no
`mailto`. You can ignore that when you use a key.

## 4. Use it in a merge

Give the file to `merge` as `--src .tesci/openalex.csv`. These columns are the most useful ones to compare:

| OpenAlex column | Holds |
|--|--|
| `id` | The paper's OpenAlex address, for `id_columns` |
| `title` | Title, sometimes with HTML tags. Use `strip_tags: yes` |
| `publication_year` | Year |
| `doi` | DOI with `https://doi.org/` in front. Use `replace` to remove it |
| `authorships.raw_author_name` | Authors, separated by <code>&#124;</code> |
| `primary_location.source.display_name` | Journal or other source |
| `cited_by_count` | Citations |

[Merge three databases](merge-three-databases.md) has a configuration that uses them.
