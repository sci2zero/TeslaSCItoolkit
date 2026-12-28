# Get suggestions from a local model

A language model on your own computer can suggest how to settle each disagreement before you review it. It only
suggests. Nothing changes until you decide.

## 1. Install a model

Install [Ollama](https://ollama.com) and download the default model:

```sh
ollama pull qwen3.5:4b
```

## 2. Ask for suggestions

Run this after a merge, with the same sources in the same order:

```sh
tesci adjudicate --conflicts .tesci/config-final-conflicts.csv --reconciled .tesci/config-final-reconciled.csv --src examples/papers/web-of-science.csv --src examples/papers/scopus.csv --out .tesci/suggestions.csv
```

This can take a while. On a desktop computer without a suitable graphics card, expect around half a minute for
each pair. Add `--limit 5` to try a few pairs first. Answers are saved, so running the command again doesn't
ask the same question twice.

## 3. See them in the review

Add `--annotations` to the review command:

```sh
tesci similarity review --conflicts .tesci/config-final-conflicts.csv --reconciled .tesci/config-final-reconciled.csv --src examples/papers/web-of-science.csv --src examples/papers/scopus.csv --annotations .tesci/suggestions.csv
```

Each pair now shows a suggested action, a reason and how confident the model says it is. For the pair in the
tutorial, it answered "unsure": the DOI is the same, but nothing shows which year is right.

## Before you rely on it

- **Treat the suggestions as hints.** A small model can be wrong and still report high confidence.
- **Keep licensed data on your computer.** Web of Science and Scopus don't allow their records to be sent to
  hosted AI services. tesci refuses remote models unless you add `--allow-remote`. Use that only for data you
  are free to share.
