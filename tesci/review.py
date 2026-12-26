"""Review the disagreements in ``*-conflicts.csv`` in a browser and apply the decisions.

``merge`` writes one conflict row per field. Here they are grouped into one card per pair of
records, a person decides each pair, and the decisions are replayed onto ``*-reconciled.csv``.
Decisions live in a JSON file next to the conflicts, so the reviewed table can be rebuilt at any
time without the browser.

What an action does depends on whether ``merge`` had joined the two records:

============= ===================================== =====================================
action        joined into one row                   still two rows
============= ===================================== =====================================
keep_first    the first record wins every conflict  join them, the first record wins
keep_second   the second record wins                join them, the second record wins
custom        only the listed ``fields`` change     join them, the first record wins the rest
keep_both     split them into two rows              leave them apart
unsure        nothing changes, the row is tagged    nothing changes, the rows are tagged
============= ===================================== =====================================

``fields`` overrides single columns under the first three actions, for example
``{"year": {"choice": "second"}, "site": {"choice": "custom", "value": "Pian di Cerreto"}}``.
"""

from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
from functools import lru_cache
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import combinations
import json
import math
import os
from pathlib import Path
import re
import threading
import time
from typing import Any, Iterable
import webbrowser

import pandas as pd
from rapidfuzz import utils

from tesci.linkage import MAX_FULLY_COMPARED, cluster_labels, normalise_identifier
from tesci.markup import strip_markup_text
from tesci.reconcile import CONFLICT_COLUMNS, _as_float, _coordinates, _is_blank_cell, source_cells
from tesci.review_page import PAGE
from tesci.scripts.context import Reader
from tesci.similarity import haversine_km

ACTIONS = ("keep_first", "keep_second", "keep_both", "custom", "unsure")
FIELD_CHOICES = ("first", "second", "custom")
DEFAULT_PORT = 8765
SECOND_SUFFIX = " (second source)"

Record = tuple[int, int]
"""A source record: which table it came from (0 or 1) and its position there."""


def _text(value: Any) -> str:
    if _is_blank_cell(value):
        return ""
    # Whether a CSV shows the midnight of a plain date depends on the rest of its column.
    return str(value).removesuffix(" 00:00:00") if isinstance(value, datetime) else str(value)


def _key(value: Any) -> str:
    """What two cells are compared by, so that ``2015`` and ``2015.0`` are the same value.

    Other spellings of a number stay apart: ``007`` and ``7`` may be two different codes.
    """
    text = _text(value).strip()
    if re.search(r":\d\d\.\d+$", text):
        text = text.rstrip("0").rstrip(".")
    # An Excel file does not keep the kind of line break a cell had.
    text = re.sub(r"[\r\n]+", "\n", text.removesuffix(" 00:00:00"))
    return text.removesuffix(".0") if re.fullmatch(r"-?\d+\.0", text) else text


def _agree(first: str, second: str) -> bool:
    """Whether ``merge`` could have compared two values without reporting a conflict."""
    if not first or not second or _same(first, second):
        return True
    if _as_float(first) is not None and _as_float(second) is not None:
        return True
    plain = [utils.default_process(strip_markup_text(v)) for v in (first, second)]
    return plain[0] == plain[1] or normalise_identifier(first) == normalise_identifier(second)


def _same(first: Any, second: Any) -> bool:
    return _key(first) == _key(second)


def _written_from(source: Any, cell: Any) -> bool:
    """Whether a cell of a merge output is a source value, allowing for the 15 digits Excel keeps."""
    if _same(source, cell):
        return True
    numbers = _as_float(source), _as_float(cell)
    is_long = any(len(re.sub(r"\D", "", _text(v))) >= 15 for v in (source, cell))
    return is_long and None not in numbers and math.isclose(*numbers, rel_tol=1e-14)


def _text_rows(table: pd.DataFrame) -> list[dict]:
    return [{c: _text(v) for c, v in row.items()} for row in table.to_dict("records")]


def _within(values: Iterable[str], limit: float) -> bool:
    """Whether a column looks like coordinates. A few bad cells do not rule it out."""
    numbers = [_as_float(v) for v in values if v]
    return not numbers or 2 * sum(n is not None and abs(n) <= limit for n in numbers) > len(numbers)


def _longitudes_by_name(latitude: str, columns: list[str]) -> list[str]:
    names = [
        latitude[: at.start()] + lon + latitude[at.end() :]
        for at in reversed(list(re.finditer("lat", latitude)))
        for lon in ("long", "lon", "lng")
    ]
    return [name for name in names if name in columns]


def read_table(path: Path) -> pd.DataFrame:
    """Read a file written by ``merge`` as text, so that untouched cells are written back as is."""
    if path.suffix.lower() in (".xlsx", ".xls"):
        return pd.read_excel(path, dtype=str, keep_default_na=False)
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def _matches_conflicts(sources: list[pd.DataFrame], conflicts: pd.DataFrame) -> bool:
    first, second = sources[0], sources[-1]
    sides = (
        (first, "first_index", "into_column", "first_value"),
        (second, "second_index", "from_column", "second_value"),
    )
    for table, index, column, value in sides:
        for pos, name, expected in zip(conflicts[index], conflicts[column], conflicts[value]):
            if name not in table.columns or int(pos) >= len(table):
                return False
            if not _written_from(table[name].iat[int(pos)], expected):
                return False
    return True


def load_sources(
    paths: Iterable[Path], conflicts: pd.DataFrame, reconciled: pd.DataFrame | None = None
) -> list[pd.DataFrame]:
    """Read the tables ``merge`` was run on and check that its output came from them."""
    sizes: Counter = Counter()
    if reconciled is not None:
        sizes.update(side for members in _Records(reconciled, None).members for side, _ in members)

    def fits(tables: list[pd.DataFrame]) -> bool:
        return all(len(tables[side]) == size for side, size in sizes.items() if side < len(tables)) and (
            _matches_conflicts([source_cells(table) for table in tables], conflicts)
        )

    sources = [Reader(path).load().rename(columns=str.lower) for path in paths]
    if fits(sources):
        return sources
    # merge counts positions after dropping identical rows when drop_duplicates is set.
    sources = [table.drop_duplicates().reset_index(drop=True) for table in sources]
    if fits(sources):
        return sources
    raise ValueError(
        "The merge output does not match the sources. Pass the files the merge was run on, in the same order."
    )


def _confidence_level(value: Any) -> str:
    number = _as_float(value)
    if number is None:
        return _text(value).strip().lower()
    return "high" if number >= 0.8 else "medium" if number >= 0.5 else "low"


def load_annotations(path: Path) -> dict[str, dict]:
    """Read suggestions from a CSV or JSON file, keyed by pair."""
    if path.suffix.lower() == ".json":
        content = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(content, dict):
            content = [{"id": k, **v} if isinstance(v, dict) else {k: v} for k, v in content.items()]
        rows = content
    else:
        rows = read_table(path).to_dict("records")
    annotations = {}
    for row in rows:
        if not isinstance(row, dict) or any(isinstance(v, (list, dict)) for v in row.values()):
            raise ValueError(f"{path.name}: every suggestion must be an object with plain values, not {json.dumps(row)[:80]}.")
        pair = _text(row.get("id"))
        if not pair:
            if _is_blank_cell(row.get("first_index")) or _is_blank_cell(row.get("second_index")):
                raise ValueError(f"{path.name} needs an id, or first_index and second_index, on every row.")
            pair = f"{int(float(row['first_index']))}-{int(float(row['second_index']))}"
        note = {
            "suggested_action": _text(row.get("suggested_action")),
            "conflict_category": _text(row.get("conflict_category")),
            "confidence": _confidence_level(row.get("confidence")),
            "rationale": _text(row.get("rationale")),
        }
        if any(note.values()):
            annotations[pair] = {**note, "fingerprint": _text(row.get("fingerprint"))}
    return annotations


class _Records:
    """Looks up which reconciled row holds a source record, and the record's own values."""

    def __init__(self, reconciled: pd.DataFrame | None, sources: list[pd.DataFrame] | None):
        self.rows: list[dict] = [] if reconciled is None else _text_rows(reconciled)
        self.columns = [c for c in (reconciled.columns if reconciled is not None else []) if not c.startswith("_tesci_")]
        self.sources = [source_cells(table) for table in sources or []]
        if reconciled is not None and "_tesci_review_status" in reconciled.columns:
            raise ValueError("This table has been reviewed already. Pass the *-reconciled.csv that merge wrote.")
        written = [f"_tesci_{name}" for name in ("source", "first_id", "second_id", "first_index", "second_index")]
        if reconciled is not None and not set(written) <= set(reconciled.columns):
            raise ValueError("This is not a table that merge reconciled. Pass the *-reconciled.csv it wrote.")
        kinds = {row["_tesci_source"] for row in self.rows}
        self.one_table = (
            "cluster" in kinds or not kinds & {"both", "second"} if self.rows else len(self.sources) == 1
        )
        if self.rows and self.sources and not self.one_table and len(self.sources) != 2:
            raise ValueError("The reconciled table was merged from two sources, so --src is needed twice.")
        self.members: list[list[Record]] = [self._members(row) for row in self.rows]
        self.row_of = {record: n for n, members in enumerate(self.members) for record in members}
        self.known: dict[tuple[Record, str], str] = {}
        self.ids: dict[Record, str] = {}
        self.incomplete: set[str] = set()
        self._names: list[dict[str, str]] = []
        self._source_columns: list[dict[str, str]] = []
        self._possible: dict[str, list[str]] = {}

    def record(self, side: int, pos: int) -> Record:
        return (0 if self.one_table else side, pos)

    def pair(self, item: dict) -> tuple[Record, Record]:
        return self.record(0, item["first_index"]), self.record(1, item["second_index"])

    def _members(self, row: dict) -> list[Record]:
        return [
            self.record(side, int(float(pos)))
            for side, column in enumerate(("_tesci_first_index", "_tesci_second_index"))
            for pos in row[column].split(";")
            if pos
        ]

    def id_of(self, record: Record) -> str:
        n = self.row_of[record]
        row = self.rows[n]
        firsts = len([p for p in row["_tesci_first_index"].split(";") if p])
        at = self.members[n].index(record)
        column, at = ("_tesci_first_id", at) if at < firsts else ("_tesci_second_id", at - firsts)
        count = firsts if column == "_tesci_first_id" else len(self.members[n]) - firsts
        ids = [row[column]] if count == 1 else row[column].split(";")
        return (ids[at] if len(ids) == count else "") or self.ids.get(record, "")

    def name_source_columns(self, mapping: dict[str, str]) -> None:
        self._names = self._find_names(mapping)
        self._source_columns = [{target: c for c, target in names.items()} for names in self._names]

    def _find_names(self, mapping: dict[str, str]) -> list[dict[str, str]]:
        """Work out which reconciled column each source column ended up in.

        ``mapping`` holds the second source's renamed columns seen in the conflicts file. For the
        others, a row only the second source had is a plain copy, and a joined row without a
        conflict in a column means the two records agreed on it.
        """
        if not self.sources:
            return []
        own = {c: c for c in self.sources[0].columns}
        if self.one_table or not self.rows:
            # Only the reconciled table can show whether the other columns were renamed.
            return [own, own if self.one_table else dict(mapping)]
        first, second = ([[_text(v) for v in t[c]] for c in t.columns] for t in self.sources)
        first, second = (dict(zip(t.columns, values)) for t, values in zip(self.sources, (first, second)))
        copies = [(row, m[0][1]) for row, m in zip(self.rows, self.members) if row["_tesci_source"] == "second"]
        joined = [(row, m[0][1], m[1][1]) for row, m in zip(self.rows, self.members) if [s for s, _ in m] == [0, 1]]
        names = dict(mapping)

        def copied(c: str, target: str) -> bool:
            return all(_written_from(second[c][pos], row[target]) for row, pos in copies)

        def possible(c: str, target: str) -> bool:
            if not copied(c, target):
                return False
            if target not in first:
                return all(_written_from(second[c][q], row[target]) for row, _, q in joined)
            # Where the first record is blank, a joined row shows what the second one had.
            return all(
                _agree(first[target][p], second[c][q]) if first[target][p]
                else not second[c][q] or not row[target] or _written_from(second[c][q], row[target])
                for row, p, q in joined
            )

        def supported(c: str, target: str) -> bool:
            if any(second[c][pos] for _, pos in copies):
                return True
            both = [(first[target][p] or row[target], second[c][q]) for row, p, q in joined] if target in first else []
            both = [(a, b) for a, b in both if a and b]
            return bool(both) and all(_same(a, b) or _as_float(a) is None for a, b in both)

        def place(c: str, targets: list[str], only: bool = False) -> None:
            taken = set(names.values())
            free = [n for n in targets if n not in taken]
            if free and (len(free) == 1 or not only):
                names[c] = free[0]

        by_name = {c: [n for n in (f"{c}{SECOND_SUFFIX}", c) if n in self.columns] for c in second}
        renamed = [c for c in second if not by_name[c]]

        @lru_cache(maxsize=None)
        def fits(c: str, target: str) -> bool:
            return possible(c, target) and supported(c, target)

        def contested(c: str, target: str, test=possible) -> bool:
            """Whether a column that was renamed may be the one behind a name ``c`` shares."""
            return target == c and any(r not in names and test(r, target) for r in renamed)

        # A shared name is weak evidence, since the column may have been left out to make room for
        # a renamed one, so names that the values confirm go first.
        for c in second:
            if c not in names:
                place(c, [n for n in by_name[c] if possible(c, n) and (n not in first or fits(c, n) and not contested(c, n, fits))])
        for c in second:
            if c not in names:
                free = {n for n in self.columns if n not in second or n in names or not fits(n, n)} - set(names.values())
                place(c, [n for n in self.columns if n in free and fits(c, n)], only=True)
        for c in second:
            if c not in names:
                place(c, [n for n in by_name[c] if possible(c, n) and not contested(c, n)])
        for c in second:
            # Record ids share a name and always differ, and merge does not report them.
            if c not in names:
                place(c, [n for n in by_name[c] if copied(c, n) and not contested(c, n, fits)])
        for c in second:
            if c not in names:
                for n in self.columns:
                    if n not in names.values() and (possible(c, n) or n in by_name[c] and copied(c, n)):
                        self._possible.setdefault(n, []).append(c)
        return [own, names]

    def cell(self, record: Record, column: str) -> str | None:
        """The value a source record had in a column, or None when it cannot be told."""
        value = self._look_up(record, column)
        n = self.row_of.get(record)
        if value is None and n is not None and len(self.members[n]) == 2 and column in self.rows[n]:
            (other,) = (r for r in self.members[n] if r != record)
            others = self._look_up(other, column)
            if others is not None and not _written_from(others, self.rows[n][column]):
                return self.rows[n][column]
        return value

    def _look_up(self, record: Record, column: str) -> str | None:
        side, pos = record
        if self.sources and column in self._source_columns[side]:
            return _text(self.sources[side][self._source_columns[side][column]].iat[pos])
        if (record, column) in self.known:
            return self.known[record, column]
        n = self.row_of.get(record)
        if n is not None and len(self.members[n]) == 1:
            return self.rows[n][column] if column in self.rows[n] else None
        if not self.sources:
            return None
        if side == 1 and not self.rows:
            return None
        unplaced = self._possible.get(column, []) if side == 1 else []
        return None if any(_text(self.sources[side][c].iat[pos]) for c in unplaced) else ""


def _map_points(first: tuple, second: tuple) -> dict | None:
    points = [[_as_float(v) for v in point] for point in (first, second)]
    if any(v is None for point in points for v in point):
        return None
    if any(abs(lat) > 90 or abs(lon) > 180 for lat, lon in points):
        return None
    return {"first": points[0], "second": points[1], "km": round(haversine_km(*points[0], *points[1]), 2)}


def _fitting_longitudes(
    latitude: str, grouped: dict, records: _Records, columns: list[str]
) -> tuple[list[str], list[str]]:
    """The columns that give the distance every geo conflict on ``latitude`` reports.

    Any column whose values agree fits when the two longitudes are equal, so the columns that also
    differ somewhere are returned again as the second list.
    """
    points = []
    for (first, second), rows in grouped.items():
        for row in rows:
            if row["into_column"] == latitude and row["conflict_type"] == "geo_conflict":
                lat = [_as_float(row["first_value"]), _as_float(row["second_value"])]
                distance = _as_float(row["similarity_or_distance"])
                if None not in lat and distance is not None:
                    points.append(((records.record(0, first), records.record(1, second)), lat, distance))

    fits, telling = [], []
    for column in columns:
        differ = 0
        for pair, lat, distance in points:
            lon = [_as_float(records.cell(record, column)) for record in pair]
            if None in lon:
                continue
            if max(map(abs, lon)) > 360 or abs(haversine_km(lat[0], lon[0], lat[1], lon[1]) - distance) > 0.001:
                break
            differ += lon[0] != lon[1]
        else:
            fits.append(column)
            if differ:
                telling.append(column)
    return fits, telling


def _find_coordinates(
    rows: list[dict], grouped: dict, records: _Records, columns: list[str]
) -> list[tuple[str, str]]:
    """``(latitude, longitude)`` columns, from the reported distances where there are any, or else by name."""
    if records.rows:
        values = {c: [row[c] for row in records.rows] for c in columns}
    else:
        values = {c: [] for c in columns}
        for row in rows:
            values[row["into_column"]] += [row["first_value"], row["second_value"]]
    in_conflict = {row["into_column"] for row in rows if row["conflict_type"] == "geo_conflict"}

    pairs = []
    for latitude in columns:
        named = [c for c in _longitudes_by_name(latitude, columns) if _within(values[c], 360)]
        if latitude in in_conflict:
            others = [c for c in columns if c != latitude and any(values[c])]
            fits, telling = _fitting_longitudes(latitude, grouped, records, others)
            named = telling if len(telling) == 1 else [c for c in named if c in fits]
        elif not _within(values[latitude], 90):
            continue
        if named:
            pairs.append((latitude, named[0]))
    return pairs


def _check_same_merge(records: _Records, first: Record, second: Record, found: list[dict]) -> None:
    """Refuse a reconciled table that does not hold the pair the way the conflicts describe it."""
    homes = [records.row_of[record] for record in (first, second)]
    joined = homes[0] == homes[1]
    same = joined == (found[0]["merged"].lower() == "true")
    same &= all(row["into_column"] in records.columns for row in found)
    for row in found if same else ():
        values = [row["first_value"], row["second_value"]]
        if joined and len(records.members[homes[0]]) == 2:
            same &= any(_written_from(v, records.rows[homes[0]][row["into_column"]]) for v in values)
        elif not joined:
            same &= all(
                len(records.members[n]) > 1 or _written_from(v, records.rows[n][row["into_column"]]) for n, v in zip(homes, values)
            )
    if not same:
        raise ValueError(
            f"The conflicts of records {first[1]} and {second[1]} do not match the reconciled table. "
            "Both files must come from the same merge, unedited."
        )


def build_review_items(
    conflicts: pd.DataFrame,
    reconciled: pd.DataFrame | None = None,
    sources: list[pd.DataFrame] | None = None,
    annotations: dict[str, dict] | None = None,
) -> list[dict]:
    """Group conflict rows into one item per pair of records.

    ``fields`` holds the columns the two records disagree on, and ``context`` the others whose
    values are known, from the sources or from rows that were never joined. Half of a coordinate
    whose other half disagrees is a field too, because the two are only correct together.
    """
    missing = [c for c in CONFLICT_COLUMNS if c not in conflicts.columns]
    if missing:
        raise ValueError(f"Not a conflicts file, missing columns: {', '.join(missing)}.")
    rows = _text_rows(conflicts)
    records = _Records(reconciled, sources)
    records.name_source_columns({row["from_column"]: row["into_column"] for row in rows})
    for row in rows:
        records.known[records.record(0, int(row["first_index"])), row["into_column"]] = row["first_value"]
        records.known[records.record(1, int(row["second_index"])), row["into_column"]] = row["second_value"]

    grouped: dict[tuple[int, int], list[dict]] = {}
    for row in rows:
        grouped.setdefault((int(row["first_index"]), int(row["second_index"])), []).append(row)

    if records.columns:
        columns = records.columns
    else:
        named = [name for names in records._names for name in names.values()]
        columns = list(dict.fromkeys(named + [row["into_column"] for row in rows]))
    coordinates = _find_coordinates(rows, grouped, records, columns)

    items = []
    for (first_index, second_index), found in grouped.items():
        head = found[0]
        item = {
            "id": f"{first_index}-{second_index}",
            "first_index": first_index,
            "second_index": second_index,
            "first_id": head["first_id"],
            "second_id": head["second_id"],
            "bucket": head["bucket"],
            "match_score": head["match_score"],
        }
        first, second = records.pair(item)
        n = records.row_of.get(first)
        if records.rows and (n is None or second not in records.row_of):
            raise ValueError(
                f"Records {first_index} and {second_index} are not in the reconciled table. "
                "The conflicts and the reconciled table must come from the same merge."
            )
        joined = n == records.row_of[second] if records.rows else head["merged"].lower() == "true"
        merged_row = records.rows[n] if records.rows and joined else {}
        if records.rows:
            _check_same_merge(records, first, second, found)

        fields = [
            {
                "column": row["into_column"],
                "from_column": row["from_column"],
                "first": records.cell(first, row["into_column"]),
                "second": records.cell(second, row["into_column"]),
                "merged": merged_row.get(row["into_column"], ""),
                "conflict_type": row["conflict_type"],
                "similarity_or_distance": row["similarity_or_distance"],
            }
            for row in found
        ]
        ids = [head["first_id"], head["second_id"]]
        fingerprint = _digest([[_key(i) for i in ids], [[row["into_column"], _key(row["first_value"]), _key(row["second_value"])] for row in found]])
        rows_now = [] if all(ids) or not records.rows else [records.rows[records.row_of[r]] for r in (first, second)]
        conflicting = {f["column"]: f for f in fields}

        points = None
        for lat, lon in coordinates:
            involved = {lat, lon} & set(conflicting)
            if not involved:
                continue
            is_geo = any(conflicting[c]["conflict_type"] == "geo_conflict" for c in involved)
            halves = {c: (records.cell(first, c), records.cell(second, c)) for c in (lat, lon)}
            if is_geo:
                # Both points were complete, so a half with no conflict of its own is the same twice.
                halves = {
                    c: tuple(merged_row.get(c) if v is None else v for v in pair) for c, pair in halves.items()
                }
            for c in {lat, lon} - involved:
                if halves[c] != (None, None):
                    fields.append(
                        {
                            "column": c,
                            "from_column": "",
                            "first": halves[c][0],
                            "second": halves[c][1],
                            "merged": merged_row.get(c, ""),
                            "conflict_type": "",
                            "similarity_or_distance": "",
                        }
                    )
            if is_geo and points is None:
                points = _map_points(*zip(halves[lat], halves[lon]))

        shown = {f["column"] for f in fields}
        context = []
        for c in columns:
            if c in shown:
                continue
            values = records.cell(first, c), records.cell(second, c)
            merged_value = merged_row.get(c, "")
            if any(values) or merged_value:
                context.append({"column": c, "first": values[0], "second": values[1], "merged": merged_value})

        item.update(
            joined=joined,
            fields=fields,
            context=context,
            map=points,
            coordinates=[list(pair) for pair in coordinates],
            fingerprint=fingerprint,
            records=_digest([[_key(row[c]) for c in records.columns] for row in rows_now]) if rows_now else "",
        )
        note = (annotations or {}).get(item["id"])
        if note and note.get("fingerprint") in (None, "", item["fingerprint"]):
            item["annotation"] = {k: v for k, v in note.items() if k != "fingerprint"}
        else:
            item["annotation"] = None
        items.append(item)
    return items


class RefusedDecision(ValueError):
    """A decision that would be refused again if it were sent again."""


def validate_decision(decision: Any) -> None:
    if not isinstance(decision, dict):
        raise RefusedDecision("A decision must be an object.")
    action = decision.get("action") or ""
    if action and action not in ACTIONS:
        raise RefusedDecision(f'Unknown action "{action}". Use one of {", ".join(ACTIONS)}.')
    if not isinstance(decision.get("comment") or "", str):
        raise RefusedDecision("A comment must be text.")
    fields = decision.get("fields") or {}
    if not isinstance(fields, dict):
        raise RefusedDecision('"fields" must map a column to a choice.')
    for column, field in fields.items():
        if not isinstance(field, dict) or field.get("choice") not in FIELD_CHOICES:
            raise RefusedDecision(f'Column "{column}": the choice must be one of {", ".join(FIELD_CHOICES)}.')
        if field["choice"] == "custom" and not isinstance(field.get("value"), (str, int, float)):
            raise RefusedDecision(f'Column "{column}": a custom choice needs a value.')


def _digest(content: Any) -> str:
    return hashlib.sha256(json.dumps(content).encode()).hexdigest()[:12]


def _is_stale(item: dict, decision: dict, columns: Iterable[str] | None = None) -> bool:
    """Whether the pair is no longer the one that was decided.

    Without record ids the conflicting values alone do not identify a pair, so ``records`` also
    covers the rows it is in, when the reconciled table is there to tell. A field picked where the
    records did not conflict is checked by the value it had when it was picked, and by whether the
    reconciled table still has its column.
    """
    if any(decision.get(k) and item[k] and decision[k] != item[k] for k in ("fingerprint", "records")):
        return True
    if not decision.get("fingerprint"):
        return False
    # Only this action means something else once merge joins or separates the pair.
    if decision.get("action") == "custom" and decision.get("joined", item["joined"]) != item["joined"]:
        return True
    shown = {f["column"]: f for f in item["fields"] + item["context"]}
    for column, field in (decision.get("fields") or {}).items():
        if columns is not None and column not in columns:
            return True
        if field.get("choice") == "custom" or "value" not in field:
            continue
        for name, value in {column: field["value"], **(field.get("with") or {})}.items():
            now = shown.get(name, {}).get(field["choice"])
            if now is not None and not _same(now, value):
                return True
    return False


def _with_picked_values(item: dict, fields: dict[str, dict]) -> dict[str, dict]:
    """The fields with the value each pick stands for, so that it can be checked and replayed later.

    A picked half of a position also records the other half, under ``with``.
    """
    partner = {c: other for pair in item["coordinates"] for c, other in (pair, pair[::-1])}
    shown = {f["column"]: f for f in item["fields"] + item["context"]}
    out = {}
    for column, field in fields.items():
        value = None if field["choice"] == "custom" else shown.get(column, {}).get(field["choice"])
        if value is None:
            out[column] = field
            continue
        out[column] = {"choice": field["choice"], "value": value}
        half = shown.get(partner.get(column), {}).get(field["choice"])
        if half is not None:
            out[column]["with"] = {partner[column]: half}
    return out


def _fold(rows: list[dict], columns: list[str], coordinates: list[tuple[str, str]]) -> dict:
    """One row from several, taking the first value present and both coordinates from one of them."""
    out = {c: next((row[c] for row in rows if row[c]), "") for c in columns}
    for lat, lon in coordinates:
        out[lat], out[lon] = (_text(v) for v in _coordinates(rows, lat, lon))
    return out


def _split(
    rows: list[list[Record]], enemies: dict[Record, set[Record]], together: list[frozenset], disagreements: Counter
) -> list[list[Record]]:
    """Regroup the records of some reconciled rows so that no record shares a group with one of its ``enemies``.

    The pairs a reviewer joined come first. The rest of each row then stays together as far as
    possible, starting with the records that disagree on the fewest fields.
    """
    distance: dict[frozenset, float] = {}
    for members in rows:
        if len(members) <= MAX_FULLY_COMPARED:
            distance.update((pair, disagreements[pair]) for pair in map(frozenset, combinations(members, 2)))
            continue
        # merge compares the records of a group this large with its first one only.
        compared = min(members)
        for anchor in dict.fromkeys([compared, *(r for r in members if r in enemies)]):
            for pair in (frozenset((anchor, r)) for r in members if r != anchor):
                unknown = compared not in pair and pair not in disagreements
                distance.setdefault(pair, float("inf") if unknown else disagreements[pair])
    links = together + sorted(distance, key=distance.get)
    group = {record: [record] for members in rows for record in members}
    for link in links:
        other, one = sorted((group[record] for record in link), key=len)
        if one is other or any(group.get(e) is one for r in other for e in enemies.get(r, ())):
            continue
        one.extend(other)
        group.update(dict.fromkeys(other, one))
    order = {record: n for n, record in enumerate(group)}
    unique = {id(members): members for members in group.values()}
    return [sorted(members, key=order.get) for members in unique.values()]


class _Votes:
    """Collects the values reviewers preferred for one output row and settles each column.

    A value from a record nobody compared with the winner stays, and counts as a contradiction.
    """

    def __init__(self) -> None:
        self.custom: dict[str, str] = {}
        self.won: dict[tuple[str, ...], dict[tuple, tuple]] = {}
        self.lost: dict[tuple[str, ...], set[tuple]] = {}
        self.contradictions: set[str] = set()

    def prefer(self, columns: tuple[str, ...], winner: tuple, loser: tuple) -> None:
        won, lost = tuple(map(_key, winner)), tuple(map(_key, loser))
        self.won.setdefault(columns, {}).setdefault(won, winner)
        if won != lost:
            self.lost.setdefault(columns, set()).add(lost)

    def write(self, column: str, value: str) -> None:
        if self.custom.setdefault(column, value) != value:
            self.contradictions.add(column)

    def settle(self, row: dict) -> None:
        for columns in sorted(self.won, key=len, reverse=True):
            current = tuple(_key(row[c]) for c in columns)
            unbeaten = {k: v for k, v in self.won[columns].items() if k not in self.lost.get(columns, ())}
            if len(unbeaten) != 1:
                self.contradictions.update(columns)
            lost = self.lost.get(columns, set())
            # Without a geo rule, merge fills each half of a position separately.
            mixed = len(columns) > 1 and all(any(k[n] == half for k in lost | set(unbeaten)) for n, half in enumerate(current))

            def among(values: Iterable[tuple]) -> bool:
                return any(all(map(_written_from, value, current)) for value in values)

            if among(unbeaten) or not unbeaten:
                pass
            elif among(lost) or mixed:
                row.update(zip(columns, next(iter(unbeaten.values()))))
            else:
                self.contradictions.update(columns)
            for n, column in enumerate(columns):
                if any(_key(self.custom.get(column, value[n])) != _key(value[n]) for value in unbeaten.values()):
                    self.contradictions.add(column)
        row.update(self.custom)


def _collect_votes(
    votes: _Votes, item: dict, decision: dict, records: _Records, coordinates: list[tuple[str, str]]
) -> None:
    pair = records.pair(item)
    fields = {f["column"]: f for f in item["fields"]}
    overrides = decision.get("fields") or {}
    unknown = sorted(set(overrides) - set(records.columns))
    if unknown:
        raise ValueError(f"Decision {item['id']} names columns the reconciled table does not have: {', '.join(unknown)}.")

    default = {"keep_first": "first", "keep_second": "second"}.get(decision["action"], None if item["joined"] else "first")
    choices = {c: {"choice": default} for c in fields} if default else {}
    choices.update(overrides)

    def value(column: str, choice: str) -> str | None:
        found = fields[column][choice] if column in fields else records.cell(pair[choice == "second"], column)
        if found is not None:
            return found
        saved = {}
        for name, field in overrides.items():
            if field["choice"] == choice:
                saved.update({name: field.get("value"), **(field.get("with") or {})})
        return saved.get(column)

    def prefer(columns: tuple[str, ...], choice: str) -> None:
        other = "second" if choice == "first" else "first"
        winner = tuple(value(c, choice) for c in columns)
        if None in winner:
            raise ValueError(f"Decision {item['id']} picks a value of {', '.join(columns)} that needs --src to look up.")
        # A value that cannot be told apart is the one in the row the losing record is in.
        row = records.rows[records.row_of[pair[other == "second"]]]
        votes.prefer(columns, winner, tuple(row[c] if value(c, other) is None else value(c, other) for c in columns))

    for column in [c for c in choices if c not in overrides and value(c, choices[c]["choice"]) is None]:
        del choices[column]
        records.incomplete.add(column)
    for lat, lon in coordinates:
        for column, partner in ((lat, lon), (lon, lat)):
            choice = choices.get(column, {}).get("choice", "custom")
            if choice == "custom" or partner in overrides:
                continue
            if value(partner, choice) is None:
                choices.pop(partner, None)
                records.incomplete.add(partner)
            elif column in overrides or partner not in choices:
                choices[partner] = choices[column]
        kinds = {choices[c]["choice"] for c in (lat, lon) if c in choices}
        if lat in choices and lon in choices and len(kinds) == 1 and "custom" not in kinds:
            prefer((lat, lon), kinds.pop())
            del choices[lat], choices[lon]
    for column, field in choices.items():
        if field["choice"] == "custom":
            votes.write(column, str(field["value"]))
        else:
            prefer((column,), field["choice"])


def apply_review_decisions(
    reconciled: pd.DataFrame,
    items: list[dict],
    decisions: dict[str, dict],
    sources: list[pd.DataFrame] | None = None,
) -> tuple[pd.DataFrame, dict]:
    """Replay decisions onto a reconciled table and return it with a summary.

    The same inputs always give the same table. Decisions made on other values than the items now
    hold are left out and counted as ``stale_decisions``.

    Splitting a row needs the original records. Without ``sources``, cells the conflicts file does
    not mention keep the joined value on both rows, and ``columns_not_restored`` lists them.
    ``contradictions`` counts the values that the decisions leave open.
    """
    records = _Records(reconciled, sources)
    mapping = {}
    for item in items:
        first, second = records.pair(item)
        records.ids.update({first: item["first_id"], second: item["second_id"]})
        for f in item["fields"]:
            for record, side in ((first, "first"), (second, "second")):
                if f[side] is not None:
                    records.known[record, f["column"]] = f[side]
        mapping.update({f["from_column"]: f["column"] for f in item["fields"] if f["from_column"]})
    records.name_source_columns(mapping)
    coordinates = [tuple(pair) for pair in items[0]["coordinates"]] if items else []

    decided: list[tuple[dict, dict]] = []
    stale = 0
    for item in items:
        decision = decisions.get(item["id"])
        if not decision:
            continue
        validate_decision(decision)
        if _is_stale(item, decision, records.columns):
            stale += 1
        elif decision.get("action") or decision.get("comment"):
            decided.append((item, decision))

    def pair_key(item: dict) -> frozenset:
        return frozenset(records.pair(item))

    joining = [(i, d) for i, d in decided if d.get("action") in ("keep_first", "keep_second", "custom")]
    together = dict.fromkeys(pair_key(i) for i, _ in joining)
    apart = {pair_key(i) for i, d in decided if d.get("action") == "keep_both"}
    disagreements = Counter({pair_key(i): sum(bool(f["conflict_type"]) for f in i["fields"]) for i in items})
    losses = Counter(
        records.row_of[records.pair(i)[0 if d["action"] == "keep_second" else 1]]
        for i, d in joining
        if not i["joined"]
    )

    labels = cluster_labels(
        len(records.rows), [tuple(records.row_of[r] for r in records.pair(i)) for i, _ in joining]
    )
    components: dict[int, list[int]] = {}
    for n, label in enumerate(labels):
        components.setdefault(int(label), []).append(n)

    def label_of(record: Record) -> int:
        return int(labels[records.row_of[record]])

    cut = {label_of(one) for one, other in map(tuple, apart) if label_of(one) == label_of(other)}
    enemies: dict[Record, set[Record]] = {}
    for one, other in map(tuple, apart):
        enemies.setdefault(one, set()).add(other)
        enemies.setdefault(other, set()).add(one)
    joins: dict[int, list[frozenset]] = {}
    for pair in together:
        joins.setdefault(label_of(next(iter(pair))), []).append(pair)

    group_of: dict[Record, int] = {}
    groups: list[tuple[list[int], list[Record]]] = []
    for label, origins in components.items():
        origins = sorted(origins, key=lambda n: (losses[n], n))
        members = [record for n in origins for record in records.members[n]]
        rows_here = [records.members[n] for n in origins]
        for group in _split(rows_here, enemies, joins.get(label, []), disagreements) if label in cut else [members]:
            group_of.update(dict.fromkeys(group, len(groups)))
            groups.append((origins, group))

    votes: dict[int, _Votes] = {}
    contradictions = 0
    for item, decision in joining:
        homes = {group_of[r] for r in records.pair(item)}
        if len(homes) > 1:
            contradictions += 1
            continue
        _collect_votes(votes.setdefault(homes.pop(), _Votes()), item, decision, records, coordinates)

    tags: dict[int, list[tuple[str, str]]] = {}
    for item, decision in decided:
        for n in sorted({group_of[r] for r in records.pair(item)}):
            tags.setdefault(n, []).append((decision.get("action") or "", (decision.get("comment") or "").strip()))
    inside: dict[int, list[dict]] = {}
    for item in items:
        homes = {group_of[r] for r in records.pair(item)}
        if len(homes) == 1:
            inside.setdefault(homes.pop(), []).append(item)

    by_rule: set[tuple[int, str]] = set()

    def part(n: int, group: set[Record]) -> dict:
        """What a reconciled row contributes to a group that holds only some of its records."""
        row = records.rows[n]
        mine = [r for r in records.members[n] if r in group]
        if len(mine) == len(records.members[n]):
            return row
        paired = {c for pair in coordinates for c in pair}
        units = coordinates + [(c,) for c in records.columns if c not in paired]
        filled = {c for columns in units if any(row[c] for c in columns) for c in columns}
        own = []
        for record in mine:
            values = {c: records.cell(record, c) for c in records.columns}
            records.incomplete.update(c for c, v in values.items() if v is None and (records.sources or c in filled))
            own.append({c: row[c] if v is None else v for c, v in values.items()})
        out = _fold(own, records.columns, coordinates)
        every = [{c: records.cell(record, c) for c in records.columns} for record in records.members[n]]
        for columns in units:
            if any(all(_same(row[c], r[c]) for c in columns) for r in own):
                out.update((c, row[c]) for c in columns)
            elif len(own) > 1 and len(columns) == 1:
                # The value came from a field rule, which this table does not say, if it was not the first one.
                (c,) = columns
                if len({_key(r[c]) for r in own if r[c]}) > 1 and not _same(next((r[c] for r in every if r[c]), ""), row[c]):
                    by_rule.add((n, c))
        return out

    rows = []
    for n, (origins, group) in enumerate(groups):
        held = set(group)
        origins = [o for o in origins if held & set(records.members[o])]
        whole = len(origins) == 1 and len(group) == len(records.members[origins[0]])
        if whole:
            row = dict(records.rows[origins[0]])
        else:
            row = _fold([part(o, held) for o in origins], records.columns, coordinates)
        if n in votes:
            votes[n].settle(row)
            contradictions += len(votes[n].contradictions)
        if not whole:
            kept = [records.rows[o] for o in origins if len(held & set(records.members[o])) > 1]
            row.update(_describe_group(records, group, inside.get(n, []), together, kept))
        actions = dict.fromkeys(a for a, _ in tags.get(n, []) if a)
        comments = dict.fromkeys(c for _, c in tags.get(n, []) if c)
        row["_tesci_review_status"] = ";".join(actions)
        row["_tesci_review_comment"] = " | ".join(comments)
        rows.append(row)

    columns = list(dict.fromkeys([*reconciled.columns, "_tesci_review_status", "_tesci_review_comment"]))
    summary = {
        "rows": len(rows),
        "decisions": dict(sorted(Counter(d["action"] for _, d in decided if d.get("action")).items())),
        "not_reviewed": len(items) - sum(1 for _, d in decided if d.get("action")),
        "rows_joined": sum(len({records.row_of[r] for r in group}) > 1 for _, group in groups),
        "rows_split": sum(len({group_of[r] for r in m}) > 1 for m in records.members),
        "contradictions": contradictions + len(by_rule),
        "stale_decisions": stale,
        "unknown_decisions": len(set(decisions) - {item["id"] for item in items}),
        "columns_not_restored": sorted(records.incomplete),
    }
    return pd.DataFrame(rows, columns=columns), summary


def _describe_group(
    records: _Records, group: list[Record], items: list[dict], together: Iterable, kept_rows: list[dict]
) -> dict:
    """The ``_tesci_`` columns of a row the review created."""
    if records.one_table:
        first, second = group[:1], group[1:]
    else:
        first, second = ([r for r in group if r[0] == side] for side in (0, 1))
    if len(group) == 1:
        source = "first_unmerged" if first else "second_unmerged"
    elif records.one_table:
        source = "cluster"
    else:
        source = "both" if first and second else "first" if first else "second"
    scores = [_as_float(i["match_score"]) for i in items if frozenset(records.pair(i)) in together]
    scores += [_as_float(row["_tesci_match_score"]) for row in kept_rows]
    scores = [s for s in scores if s is not None]

    def joined(values: Iterable[Any]) -> str:
        values = [str(v) for v in values]
        return ";".join(values) if any(values) else ""

    return {
        "_tesci_source": source,
        "_tesci_first_id": joined(records.id_of(r) for r in first),
        "_tesci_second_id": joined(records.id_of(r) for r in second),
        "_tesci_first_index": joined(r[1] for r in first),
        "_tesci_second_index": joined(r[1] for r in second),
        "_tesci_match_score": str(min(scores)) if scores else "",
        "_tesci_conflict_count": str(sum(bool(f["conflict_type"]) for i in items for f in i["fields"])),
    }


def _replace_file(path: Path, write) -> None:
    """Write a file in full before it takes the place of the previous one."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    write(tmp)
    for wait in (0.05, 0.1, 0.2, None):
        try:
            return tmp.replace(path)
        except PermissionError:
            # Windows refuses while anything, such as a virus scanner, has the old file open.
            if wait is None:
                raise
            time.sleep(wait)


class ReviewSession:
    """The files behind one review: what to decide, the decisions so far, and the export."""

    def __init__(
        self,
        conflicts_path: Path,
        decisions_path: Path,
        source_paths: Iterable[Path] = (),
        reconciled_path: Path | None = None,
        annotations_path: Path | None = None,
        out_path: Path | None = None,
    ):
        conflicts = read_table(conflicts_path)
        source_paths = list(source_paths)
        self.names = [p.name for p in source_paths]
        self.title = conflicts_path.name
        self.decisions_path = decisions_path
        self.out_path = out_path
        self.reconciled = read_table(reconciled_path) if reconciled_path else None
        self.sources = load_sources(source_paths, conflicts, self.reconciled) if source_paths else None
        annotations = load_annotations(annotations_path) if annotations_path else None
        self.items = build_review_items(conflicts, self.reconciled, self.sources, annotations)
        self._columns = None if self.reconciled is None else list(self.reconciled.columns)
        self._by_id = {item["id"]: item for item in self.items}
        self._lock = threading.RLock()
        self.load_decisions()

    def load_decisions(self) -> dict[str, dict]:
        if not self.decisions_path.exists():
            return {}
        try:
            decisions = json.loads(self.decisions_path.read_text(encoding="utf-8"))
        except ValueError as e:
            raise ValueError(f"{self.decisions_path} is not valid JSON: {e}") from e
        if not isinstance(decisions, dict):
            raise ValueError(f"{self.decisions_path} must hold an object keyed by pair.")
        return decisions

    def decisions_for_page(self) -> dict[str, dict]:
        """The saved decisions, with the ones that no longer apply marked ``stale``."""
        with self._lock:
            decisions = self.load_decisions()
        return {
            pair: {**d, "stale": True} if pair in self._by_id and _is_stale(self._by_id[pair], d, self._columns) else d
            for pair, d in decisions.items()
        }

    def save_decisions(self, changes: dict[str, dict | None]) -> dict[str, dict | None]:
        """Merge changes into the decisions file and return the entries as saved.

        Keys an entry leaves out keep their saved value. None, or an entry with nothing left in
        it, removes the decision. An entry may carry the ``fingerprint`` and ``records`` of the
        card it was made on, and is refused when that is not the card this review has. With
        ``seen``, the ``updated`` time of the entry it is based on, it is also refused when the
        entry has changed since.
        """
        with self._lock:
            decisions = self.load_decisions()
            saved: dict[str, dict | None] = {}
            for pair, change in changes.items():
                if pair not in self._by_id:
                    raise RefusedDecision(f'There is no pair "{pair}" in this review.')
                if change is None:
                    decisions.pop(pair, None)
                    saved[pair] = None
                    continue
                validate_decision(change)
                if _is_stale(self._by_id[pair], change):
                    raise RefusedDecision("this page shows an earlier merge. Reload it.")
                entry = dict(decisions.get(pair) or {})
                if change.get("seen", entry.get("updated", "")) != entry.get("updated", ""):
                    raise RefusedDecision("this pair was decided in another window. Reload the page.")
                if _is_stale(self._by_id[pair], entry, self._columns):
                    entry = {}
                entry.update({k: change[k] for k in ("action", "fields", "comment") if k in change})
                if not any(entry.get(k) for k in ("action", "fields", "comment")):
                    decisions.pop(pair, None)
                    saved[pair] = None
                    continue
                if entry.get("fields"):
                    entry["fields"] = _with_picked_values(self._by_id[pair], entry["fields"])
                entry["fingerprint"] = self._by_id[pair]["fingerprint"]
                entry["joined"] = self._by_id[pair]["joined"]
                entry["records"] = self._by_id[pair]["records"] or entry.get("records", "")
                entry["updated"] = datetime.now(timezone.utc).isoformat(timespec="microseconds")
                decisions[pair] = saved[pair] = entry
            text = json.dumps(decisions, indent=1, ensure_ascii=False)
            _replace_file(self.decisions_path, lambda path: path.write_text(text, encoding="utf-8"))
            return saved

    def export(self) -> dict:
        if self.reconciled is None or self.out_path is None:
            raise ValueError("Pass --reconciled to export a reviewed table.")
        with self._lock:
            decisions = self.load_decisions()
        reviewed, summary = apply_review_decisions(self.reconciled, self.items, decisions, self.sources)

        def write(path: Path) -> None:
            # Fixed so that every platform writes the same bytes. With "\n", Python before 3.13 leaves a
            # bare carriage return inside a cell unquoted, which splits the row.
            reviewed.to_csv(path, index=False, encoding="utf-8", lineterminator="\r\n")

        with self._lock:
            _replace_file(self.out_path, write)
        return {"out": str(self.out_path), **summary}


class _Server(ThreadingHTTPServer):
    daemon_threads = True
    # On Windows this option lets a second review bind a port that is already in use.
    allow_reuse_address = os.name != "nt"


def make_server(session: ReviewSession, port: int = DEFAULT_PORT) -> ThreadingHTTPServer:
    """A server for one review, reachable from this machine only."""
    meta = {
        "title": session.title,
        "first": session.names[0] if session.names else "First record",
        "second": session.names[-1] if session.names else "Second record",
        "hasSources": session.sources is not None,
        "out": session.out_path.name if session.reconciled is not None and session.out_path else "",
    }
    page = PAGE.replace("__META__", json.dumps(meta).replace("<", "\\u003c"))

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _send(self, status: int, body: Any, kind: str = "application/json") -> None:
            data = (body if isinstance(body, str) else json.dumps(body)).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", f"{kind}; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.end_headers()
            self.wfile.write(data)

        def _is_local(self) -> bool:
            # Any website can send requests to localhost, so one that did not come from this page is refused.
            hosts = {f"{name}:{self.server.server_port}" for name in ("127.0.0.1", "localhost")}
            if self.server.server_port == 80:
                hosts |= {"127.0.0.1", "localhost"}
            origin = self.headers.get("Origin")
            return self.headers.get("Host") in hosts and (origin is None or origin in {f"http://{h}" for h in hosts})

        def do_GET(self):
            if not self._is_local():
                return self._send(403, {"error": "Open the review at its own address."})
            if self.path == "/":
                return self._send(200, page, "text/html")
            if self.path == "/api/items":
                return self._send(200, session.items)
            if self.path == "/api/decisions":
                return self._answer(session.decisions_for_page)
            return self._send(404, {"error": "Not found."})

        def do_POST(self):
            is_json = (self.headers.get("Content-Type") or "").split(";")[0].strip() == "application/json"
            if not self._is_local() or not is_json:
                return self._send(403, {"error": "Refused."})
            raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            if self.path == "/api/decision":
                return self._answer(lambda: session.save_decisions(json.loads(raw)))
            if self.path == "/api/export":
                return self._answer(session.export)
            return self._send(404, {"error": "Not found."})

        def _answer(self, action) -> None:
            try:
                result = action()
            except RefusedDecision as e:
                self._send(400, {"error": str(e)})
            except Exception as e:  # noqa: BLE001 - the page has to show whatever went wrong
                self._send(500, {"error": str(e) if isinstance(e, ValueError) else f"{type(e).__name__}: {e}"})
            else:
                self._send(200, result)

    return _Server(("127.0.0.1", port), Handler)


def serve(session: ReviewSession, port: int = DEFAULT_PORT, open_browser: bool = True) -> None:
    """Serve the review until interrupted."""
    server = make_server(session, port)
    url = f"http://127.0.0.1:{server.server_port}/"
    print(f"{len(session.items)} pairs to review at {url} (Ctrl+C to stop)")
    print(f"Decisions are saved to {session.decisions_path}")
    if open_browser:
        threading.Timer(0.5, webbrowser.open, (url,)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
