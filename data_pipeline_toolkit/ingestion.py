"""File ingestion helpers for delimited text, JSON and JSON-lines.

Rows are represented throughout the toolkit as ``list[dict]`` so the
library stays dependency-free and easy to reason about.
"""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

Row = dict[str, Any]


def read_csv(path: str | Path, *, delimiter: str | None = None, encoding: str = "utf-8") -> list[Row]:
    """Read a delimited file with a header row into a list of dicts.

    By default, .tsv uses tabs and other paths use commas. Pass an
    explicit delimiter to override the default.

    Empty strings are preserved as ``""``; type conversion is left to
    :func:`data_pipeline_toolkit.transform.cast_types` so ingestion
    never silently mangles data.
    """
    if delimiter is None:
        delimiter = "\t" if Path(path).suffix.lower() == ".tsv" else ","
    with open(path, newline="", encoding=encoding) as fh:
        reader = csv.DictReader(fh, delimiter=delimiter)
        if reader.fieldnames is None:
            return []
        return [dict(row) for row in reader]


def write_csv(
    rows: Sequence[Mapping[str, Any]],
    path: str | Path,
    *,
    fieldnames: Sequence[str] | None = None,
    delimiter: str = ",",
    encoding: str = "utf-8",
) -> Path:
    """Write rows to a CSV file, inferring columns from the first row."""
    path = Path(path)
    if fieldnames is None:
        fieldnames = list(rows[0].keys()) if rows else []
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding=encoding) as fh:
        writer = csv.DictWriter(fh, fieldnames=list(fieldnames), delimiter=delimiter,
                                extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: ("" if row.get(k) is None else row.get(k)) for k in fieldnames})
    return path


def read_json(path: str | Path, *, encoding: str = "utf-8") -> list[Row]:
    """Read a JSON file containing a list of objects."""
    with open(path, encoding=encoding) as fh:
        data = json.load(fh)
    if isinstance(data, dict):
        return [data]
    if not isinstance(data, list) or not all(isinstance(item, dict) for item in data):
        raise ValueError("JSON input must be an object or a list of objects")
    return data


def read_json_lines(path: str | Path, *, encoding: str = "utf-8") -> list[Row]:
    """Read a JSON-lines (NDJSON) file, skipping blank lines."""
    rows: list[Row] = []
    with open(path, encoding=encoding) as fh:
        for lineno, line in enumerate(fh, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"Invalid JSON on line {lineno}: {exc}") from exc
            if not isinstance(obj, dict):
                raise ValueError(f"Line {lineno} is not a JSON object")
            rows.append(obj)
    return rows


def write_json(rows: Iterable[Mapping[str, Any]], path: str | Path, *, indent: int = 2) -> Path:
    """Write rows to a JSON file as a list of objects."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump([dict(r) for r in rows], fh, indent=indent, default=str)
        fh.write("\n")
    return path
