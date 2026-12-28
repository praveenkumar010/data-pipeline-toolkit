"""Command-line interface.

Examples:
    python -m data_pipeline_toolkit profile sample_data/orders.csv
    python -m data_pipeline_toolkit convert in.csv out.json
    python -m data_pipeline_toolkit dedupe in.csv out.csv --keys order_id
    python -m data_pipeline_toolkit load in.csv app.db orders --primary-key order_id
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

from .ingestion import read_csv, read_json, read_json_lines, write_csv, write_json
from .schema import Column, Schema
from .sqlite_target import load_rows
from .transform import dedupe


def _read(path: str, delimiter: str | None) -> list[dict]:
    suffix = Path(path).suffix.lower()
    if suffix in (".csv", ".tsv"):
        return read_csv(path, delimiter=delimiter)
    if suffix == ".json":
        return read_json(path)
    if suffix in (".ndjson", ".jsonl"):
        return read_json_lines(path)
    raise SystemExit(f"unsupported input format: {suffix}")


def _write(rows: list[dict], path: str) -> None:
    suffix = Path(path).suffix.lower()
    if suffix == ".csv":
        write_csv(rows, path)
    elif suffix == ".json":
        write_json(rows, path)
    else:
        raise SystemExit(f"unsupported output format: {suffix}")


def cmd_profile(args: argparse.Namespace) -> int:
    rows = _read(args.input, args.delimiter)
    columns = list(rows[0].keys()) if rows else []
    print(f"rows: {len(rows)}")
    print(f"columns: {len(columns)}")
    for col in columns:
        nulls = sum(1 for r in rows if r.get(col) in (None, ""))
        distinct = len({str(r.get(col)) for r in rows})
        print(f"  {col}: nulls={nulls} distinct={distinct}")
    return 0


def cmd_convert(args: argparse.Namespace) -> int:
    rows = _read(args.input, args.delimiter)
    _write(rows, args.output)
    print(f"converted {len(rows)} rows -> {args.output}")
    return 0


def cmd_dedupe(args: argparse.Namespace) -> int:
    rows = _read(args.input, args.delimiter)
    keys = [k.strip() for k in args.keys.split(",")] if args.keys else None
    result = dedupe(rows, keys, keep=args.keep)
    _write(result, args.output)
    print(f"dedupe: {len(rows)} -> {len(result)} rows -> {args.output}")
    return 0


def _print_value_counts_table(top: list[tuple[str, int]], total: int,
                              percentages: bool) -> None:
    table = [["value", "count"] + (["percentage"] if percentages else [])]
    for value, count in top:
        # Quote unusual values so each entry fits on one unambiguous ASCII line.
        if (not value or not value.isascii() or not value.isprintable()
                or value != value.strip()
                or any(char in value for char in ('|', '"', "\\"))):
            value = json.dumps(value)
        cells = [value, str(count)]
        if percentages:
            cells.append(f"{round(100 * count / total, 2):.2f}%")
        table.append(cells)
    widths = [max(map(len, column)) for column in zip(*table)]
    for cells in table:
        print(" | ".join(
            cell.ljust(width) if i == 0 else cell.rjust(width)
            for i, (cell, width) in enumerate(zip(cells, widths))
        ))


def cmd_value_counts(args: argparse.Namespace) -> int:
    rows = _read(args.input, args.delimiter)
    counts = Counter(str(r.get(args.column)) for r in rows)
    top = counts.most_common(args.top)
    if args.format == "table":
        _print_value_counts_table(top, len(rows), args.percentages)
        return 0
    if args.percentages:
        # Use all input rows, not just the displayed top values.
        result = {value: {"count": count,
                          "percentage": round(100 * count / len(rows), 2)}
                  for value, count in top}
    else:
        result = dict(top)
    print(json.dumps(result, indent=2))
    return 0


def _read_load_schema(path: str) -> Schema:
    try:
        columns = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(columns, list) or not columns:
            raise ValueError("expected a non-empty array of column definitions")
        return Schema([Column(**column) for column in columns])
    except (OSError, ValueError, TypeError) as exc:
        raise SystemExit(f"invalid load schema {path}: {exc}") from exc


def cmd_load(args: argparse.Namespace) -> int:
    rows = _read(args.input, args.delimiter)
    keys = ([k.strip() for k in args.primary_key.split(",")]
            if args.primary_key else None)
    schema = _read_load_schema(args.schema) if args.schema else None
    result = load_rows(args.db, args.table, rows, schema=schema, primary_key=keys,
                       reject_path=args.rejects, dry_run=args.dry_run)
    action = "dry run" if args.dry_run else "load"
    print(f"{action} {args.input} -> {args.db}.{args.table}: {result.summary()}")
    return 0


def _nonnegative_int(value: str) -> int:
    try:
        number = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected a non-negative integer") from exc
    if number < 0:
        raise argparse.ArgumentTypeError("expected a non-negative integer")
    return number


def _delimiter(value: str) -> str:
    if len(value) != 1 or value in ("\n", "\r", "\0"):
        raise argparse.ArgumentTypeError("delimiter must be one character other than a newline or NUL")
    return value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="data-pipeline-toolkit",
                                     description="ETL utility toolkit")
    input_options = argparse.ArgumentParser(add_help=False)
    input_options.add_argument("--delimiter", type=_delimiter,
                               help="override the delimiter for CSV or TSV input")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("profile", parents=[input_options], help="show row/column/null/distinct stats")
    p.add_argument("input")
    p.set_defaults(func=cmd_profile)

    p = sub.add_parser("convert", parents=[input_options], help="convert CSV, TSV or JSON input to CSV or JSON")
    p.add_argument("input")
    p.add_argument("output")
    p.set_defaults(func=cmd_convert)

    p = sub.add_parser("dedupe", parents=[input_options], help="remove duplicate rows")
    p.add_argument("input")
    p.add_argument("output")
    p.add_argument("--keys", help="comma-separated key columns")
    p.add_argument("--keep", choices=("first", "last"), default="first")
    p.set_defaults(func=cmd_dedupe)

    p = sub.add_parser("value-counts", parents=[input_options], help="count values in a column")
    p.add_argument("input")
    p.add_argument("column")
    p.add_argument("--top", type=_nonnegative_int, default=10,
                   help="maximum values to show, highest count first (default: 10)")
    p.add_argument("--percentages", action="store_true",
                   help="include percentage of all input rows alongside each count")
    p.add_argument("--format", choices=("json", "table"), default="json",
                   help="output format (default: json)")
    p.set_defaults(func=cmd_value_counts)

    p = sub.add_parser("load", parents=[input_options], help="load CSV, TSV or JSON rows into a SQLite table")
    p.add_argument("input")
    p.add_argument("db", help="SQLite database file")
    p.add_argument("table")
    p.add_argument("--primary-key",
                   help="comma-separated key columns; enables upsert")
    p.add_argument("--rejects", help="CSV path for rejected rows")
    p.add_argument("--schema", help="JSON file containing an array of column definitions")
    p.add_argument("--dry-run", action="store_true",
                   help="preview load counts without writing the database or reject CSV")
    p.set_defaults(func=cmd_load)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.delimiter is not None and Path(args.input).suffix.lower() not in (".csv", ".tsv"):
        parser.error("--delimiter is supported only for CSV and TSV input")
    return args.func(args)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
