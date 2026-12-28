# Data Pipeline Toolkit

[![tests](https://github.com/Vivekbhamboo7/data-pipeline-toolkit/actions/workflows/tests.yml/badge.svg)](https://github.com/Vivekbhamboo7/data-pipeline-toolkit/actions/workflows/tests.yml)

A personal Python ETL utility library by **Vivek Bhamboo**, started in
**December 2026**. It packages the small, reusable pieces of data
engineering work — ingestion, schema validation, data-quality checks,
transformations, safe SQL generation, and incremental-load tracking —
into one dependency-free package.

All code here is original and written for this project. It does not
contain any employer code or data. The design is informed by ETL
concepts from tools such as Informatica and warehouse platforms such
as Snowflake (staging, merge/upsert loads, watermarks, reject
reporting), reimplemented in plain Python.

## What it does

- **Ingestion** (`ingestion.py`) — read/write CSV, JSON and JSON-lines
  files as lists of dicts, without silently converting types.
- **Schema validation** (`schema.py`) — declarative columns with type,
  nullability, uniqueness, range, allowed-value and regex-pattern
  checks; collects every problem instead of failing on the first.
- **Data quality** (`quality.py`) — null checks, duplicate-key checks,
  numeric range checks, referential-integrity checks against a
  reference set, minimum row-count checks, date freshness and
  allowed-value distribution checks, returned as one report.
- **Transformations** (`transform.py`) — dedupe (keep first/last),
  type casting with raise-or-null error modes, multi-format date
  parsing, column renaming, filtering, derived columns, trimming,
  and group-by aggregation (sum/count/avg/min/max).
- **SQL builder** (`sql_builder.py`) — parameterised SELECT/INSERT
  generation with validated, quoted identifiers (values are always
  bind parameters, never interpolated), plus a Snowflake-style MERGE
  template for upsert loads.
- **Watermarks** (`watermark.py`) — JSON-backed per-source watermark
  store and a helper to filter only rows newer than the last load,
  for incremental ETL.
- **SQLite load target** (`sqlite_target.py`) — creates a table from
  a schema (or inferred types), inserts rows, upserts by primary key
  (`ON CONFLICT ... DO UPDATE`, the local equivalent of a warehouse
  MERGE), and writes rows that fail validation to a reject CSV with
  the reason instead of aborting the load. Returns inserted /
  updated / rejected counts.
- **Pipeline runner** (`pipeline.py`) — chains named transformation
  steps, records row counts and timing per step, then runs schema
  validation and quality checks, can load the result into SQLite,
  and reports success/failure.
- **Config & logging** (`config.py`) — layered config
  (defaults < JSON file < `DPT_` environment variables) and a
  consistently formatted logger and a JSON-driven pipeline loader.
- **CLI** (`cli.py`) — `profile`, `convert`, `dedupe`,
  `value-counts` and `load` (into SQLite, with optional upsert key
  and reject file) commands over CSV, TSV and JSON files.

The core uses only the Python standard library (Python 3.10+), so it
runs without installing dependencies. Pandas is optional and is only
imported when an adapter function is called.

## Project structure

```
data-pipeline-toolkit/
├── data_pipeline_toolkit/   # the package
│   ├── __init__.py
│   ├── __main__.py          # python -m data_pipeline_toolkit
│   ├── cli.py
│   ├── config.py
│   ├── ingestion.py
│   ├── pandas_adapter.py   # optional, lazy pandas import
│   ├── pipeline.py
│   ├── quality.py
│   ├── schema.py
│   ├── sqlite_target.py
│   ├── sql_builder.py
│   ├── transform.py
│   └── watermark.py
├── examples/
│   └── demo_pipeline.py     # runnable end-to-end demo
├── sample_data/
│   ├── orders.csv           # includes a duplicate + a missing amount
│   └── customers.json
├── tests/
│   ├── test_toolkit.py
│   └── test_sqlite_target.py
├── pyproject.toml
├── LICENSE
└── README.md
```

## How to run

Run the demo pipeline (cleans the sample orders file, validates it,
runs quality checks including a referential check against the sample
customers, and writes `examples/output/orders_clean.csv`):

```bash
python3 examples/demo_pipeline.py
```

To check that a feed is up to date and uses expected status values:

```python
from data_pipeline_toolkit import run_quality_checks

rows = [{"loaded_on": "2026-12-24", "status": "ready"}]
report = run_quality_checks(
    rows,
    freshness={"loaded_on": 3},
    as_of="2026-12-26",
    allowed_values={"status": ["ready", "pending"]},
)
print(report.summary())  # OK: 1 rows, no quality findings
```

Freshness compares the newest usable date to an explicit as-of date,
using calendar days (the maximum age is inclusive). Date and datetime
objects or YYYY-MM-DD strings are accepted; invalid or future dates and
a column with no usable date are findings. Allowed-value checks report
unexpected values with their occurrence counts. Both checks ignore
null/blank values; use `not_null_columns` to enforce completeness.
The same options work with `Pipeline.with_quality_checks(...)`.

The `unique_columns` option checks a single column or a composite key,
reporting each repeated complete key with its total occurrence count
(in first-seen order). Missing, `None`, empty and whitespace-only key
components are ignored; combine with `not_null_columns` if completeness
is also required. Key values must be hashable, as with `key_columns`.
The existing aggregate duplicate check (`key_columns`) is unchanged.
You can also import `check_unique` directly for its list of findings.

```python
rows = [{"region": "W", "order": 1}, {"region": "W", "order": 1},
        {"region": "E", "order": 1}, {"region": "W", "order": None}]
report = run_quality_checks(rows, unique_columns=["region", "order"])
print(report.findings[0].count)  # 2
```

Run the tests:

```bash
python3 -m unittest discover -s tests -v
# or, if pytest is installed:
python3 -m pytest tests/
```

Use the CLI:

```bash
python3 -m data_pipeline_toolkit profile sample_data/orders.csv
python3 -m data_pipeline_toolkit convert sample_data/orders.csv orders.json
python3 -m data_pipeline_toolkit dedupe sample_data/orders.csv clean.csv --keys order_id
python3 -m data_pipeline_toolkit value-counts sample_data/orders.csv status
python3 -m data_pipeline_toolkit value-counts sample_data/orders.csv status --top 3 --percentages
python3 -m data_pipeline_toolkit load sample_data/orders.csv app.db orders --primary-key order_id --rejects rejects.csv
```

Preview a load by adding `--dry-run`. It reports the inserted, updated
and rejected counts using an in-memory snapshot of the target database
when it exists. It leaves the target database and reject CSV unchanged.
The snapshot requires memory proportional to the database size.

With `--schema columns.json`, both preview and regular loads validate input
against a JSON array of `Column` definitions, for example
`[{"name": "order_id", "type": "int", "nullable": false}]`.
Use JSON input for typed values: CSV cells are read as strings.

CSV input uses commas and `.tsv` input uses tabs. Use `--delimiter ';'`
on any input command to read a CSV or TSV file with a different field
separator. This option changes input parsing only. Conversion output
is still CSV or JSON.

`value-counts` prints a JSON object in descending count order (ties keep
their first-seen order). By default it shows up to 10 values with integer
counts; use `--top N` to change the limit (0 shows an empty object).
`--percentages` keeps the JSON output script-friendly and replaces each
integer with an object containing `count` and `percentage`. Percentages
are numeric values on the 0–100 scale, rounded to two decimal places,
using **all** input rows even when only the top values are shown.
Missing keys and JSON nulls are counted under the string `"None"`;
empty strings (including blank CSV cells) have their own `""` key.
As with the count-only output, keys are stringified, so a literal
`"None"` is grouped with missing values. An empty input produces `{}`.

Use `--format table` for aligned text columns instead. It shows the same
values, counts and order, with a percentage column when `--percentages`
is supplied. Unusual values are JSON-quoted/escaped to stay on one line;
an empty input or `--top 0` prints only the header. The default JSON
format is unchanged.

Use it as a library:

```python
from data_pipeline_toolkit import Pipeline, Schema, Column, read_csv, cast_types, dedupe

rows = read_csv("sample_data/orders.csv")
result = (
    Pipeline("orders")
    .add_step("cast", lambda r: cast_types(r, {"order_id": "int", "amount": "float"}, on_error="null"))
    .add_step("dedupe", lambda r: dedupe(r, ["order_id"], keep="last"))
    .with_schema(Schema([Column("order_id", "int", nullable=False, unique=True)]))
    .with_quality_checks(key_columns=["order_id"], ranges={"amount": (0, 100000)})
    .run(rows)
)
print(result.summary())
```

### Define transformations in JSON

Save this as `pipeline.json`:

```json
{
  "name": "orders",
  "steps": [
    {"op": "trim"},
    {"op": "cast_types", "casts": {"order_id": "int", "amount": "float"}, "on_error": "null"},
    {"op": "dedupe", "key_columns": ["order_id"], "keep": "last"},
    {"op": "rename_columns", "mapping": {"amount": "order_amount"}}
  ]
}
```

```python
from data_pipeline_toolkit import load_pipeline_config, read_csv

pipeline = load_pipeline_config("pipeline.json")
result = pipeline.run(read_csv("sample_data/orders.csv"))
print(result.summary())
```

Steps run in the specified order. Supported operations and parameters:

| Operation | Parameters |
|---|---|
| `trim` | None; strips all string values. |
| `cast_types` | `casts` (required column-to-type object); `on_error` (`"raise"` by default or `"null"`). |
| `dedupe` | `key_columns` (array of column names; omitted/null/empty means whole rows); `keep` (`"first"` by default or `"last"`). |
| `rename_columns` | `mapping` (required old-to-new column name object). |

`name` is optional (defaults to `"pipeline"`); `steps` is required and
may be empty. Unknown operations, invalid parameters and unexpected
fields raise `ValueError` when loading the configuration. No Python code
from the configuration is evaluated. The returned `Pipeline` can also
be chained with `.with_schema()`, `.with_quality_checks()` or
`.load_to_sqlite()` like a manually constructed pipeline.
### Schema validation errors

`validate_rows` checks every row and collects all problems instead of stopping at the first error:

```python
from data_pipeline_toolkit import Column, Schema, cast_types, read_csv, validate_rows

rows = read_csv("sample_data/orders.csv")
rows = cast_types(rows, {"order_id": "int", "amount": "float"}, on_error="null")

schema = Schema([
    Column("order_id", "int", nullable=False, unique=True),
    Column("customer_id", "str", nullable=False, pattern=r"C\d{3}"),
    Column("order_date", "str", nullable=False),
    Column("amount", "float", nullable=False, min_value=0),
    Column("status", "str", allowed_values=["pending", "shipped", "delivered", "cancelled"]),
])

for err in validate_rows(rows, schema):
    print(err)
```

Output:

```text
row 5, column 'order_id': duplicate value 1005 for unique column
row 6, column 'amount': null value not allowed
```

### SQLite load with reject CSV

`load_rows` validates rows before loading, writes invalid rows to a CSV with a `_reject_reason` column, and reports inserted, updated, and rejected counts:

```python
import tempfile
from pathlib import Path
from data_pipeline_toolkit import Column, Schema, cast_types, load_rows, read_csv

rows = read_csv("sample_data/orders.csv")
rows = cast_types(rows, {"order_id": "int", "amount": "float"}, on_error="null")

schema = Schema([
    Column("order_id", "int", nullable=False, unique=True),
    Column("customer_id", "str", nullable=False, pattern=r"C\d{3}"),
    Column("order_date", "str", nullable=False),
    Column("amount", "float", nullable=False, min_value=0),
    Column("status", "str", allowed_values=["pending", "shipped", "delivered", "cancelled"]),
])

with tempfile.TemporaryDirectory() as tmp:
    db = Path(tmp) / "orders.db"
    rejects = Path(tmp) / "rejects.csv"

    first = load_rows(db, "orders", rows, schema=schema, primary_key="order_id", reject_path=rejects)
    print("First load:", first.summary())
    print(rejects.read_text(encoding="utf-8").strip())

    # Upsert an existing order (1001) and pass one invalid row (1011)
    update_batch = [
        {"order_id": 1001, "customer_id": "C001", "order_date": "2026-12-01", "amount": 1599.0, "status": "delivered"},
        {"order_id": 1011, "customer_id": "C007", "order_date": "2026-12-12", "amount": -50.0, "status": "pending"},
    ]
    second = load_rows(db, "orders", update_batch, schema=schema, primary_key="order_id", reject_path=rejects)
    print("Second load:", second.summary())
    print(rejects.read_text(encoding="utf-8").strip())
```

Output (paths in `rejects -> ...` vary per run):

```text
First load: inserted=9 updated=0 rejected=2 rejects -> /tmp/<dir>/rejects.csv
order_id,customer_id,order_date,amount,status,_reject_reason
1005,C002,2026-12-05,1799.25,delivered,order_id: duplicate value 1005 for unique column
1006,C004,2026-12-06,,pending,amount: null value not allowed
Second load: inserted=0 updated=1 rejected=1 rejects -> /tmp/<dir>/rejects.csv
order_id,customer_id,order_date,amount,status,_reject_reason
1011,C007,2026-12-12,-50.0,pending,amount: value -50.0 below minimum 0
```

### Optional pandas adapter

If you already work with pandas DataFrames, the adapter lets you move
between DataFrames and the toolkit's row dictionaries. Install pandas
only if you need these functions:

```bash
python3 -m pip install pandas
```

```python
from data_pipeline_toolkit import rows_to_dataframe, dataframe_to_rows

rows = [{"id": 1, "amount": 10.5}, {"id": 2, "amount": 20.0}]
frame = rows_to_dataframe(rows)
filtered = frame[frame["amount"] > 15]
print(dataframe_to_rows(filtered))  # [{"id": 2, "amount": 20.0}]
```

Conversions use pandas' normal dtype inference and records conversion,
so missing values may use pandas' missing-value representations.
The DataFrame index is not included in the returned rows. If pandas
is not installed, calling either adapter function raises an ImportError
with installation instructions. All other toolkit functions remain
available, and pandas-specific conversion tests are skipped.

## Roadmap

- [x] SQLite load target (create table from schema, insert, upsert)
- [x] Reject-file output: rows that fail validation written separately
- [x] Aggregation helpers (group-by sum/count/average)
- [x] Config-driven pipeline definition from a JSON file
- [x] Optional pandas adapter for larger files

## License

MIT — see [LICENSE](LICENSE).
