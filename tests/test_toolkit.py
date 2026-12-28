"""Tests for data_pipeline_toolkit. Run: python3 -m unittest discover -s tests -v"""

import io
import json
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from data_pipeline_toolkit import (  # noqa: E402
    Column, Pipeline, Schema, SelectQuery, WatermarkStore, build_insert,
    cast_types, dedupe, parse_dates, quote_identifier, read_csv, read_json,
    read_json_lines, rename_columns, run_quality_checks, validate_rows,
    write_csv, write_json,
)
from data_pipeline_toolkit.cli import main as cli_main  # noqa: E402
from data_pipeline_toolkit.config import Config  # noqa: E402
from data_pipeline_toolkit.sql_builder import build_merge_hint  # noqa: E402
from data_pipeline_toolkit.transform import add_column, filter_rows, trim_strings  # noqa: E402
from data_pipeline_toolkit.watermark import filter_new_rows  # noqa: E402


class TestIngestion(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_csv_roundtrip(self):
        rows = [{"id": "1", "name": "Asha"}, {"id": "2", "name": "Rohan"}]
        path = write_csv(rows, self.dir / "a.csv")
        self.assertEqual(read_csv(path), rows)

    def test_csv_empty(self):
        path = self.dir / "empty.csv"
        path.write_text("id,name\n")
        self.assertEqual(read_csv(path), [])

    def test_json_roundtrip(self):
        rows = [{"id": 1, "ok": True}]
        path = write_json(rows, self.dir / "a.json")
        self.assertEqual(read_json(path), rows)

    def test_json_single_object(self):
        path = self.dir / "one.json"
        path.write_text(json.dumps({"id": 1}))
        self.assertEqual(read_json(path), [{"id": 1}])

    def test_json_lines(self):
        path = self.dir / "a.ndjson"
        path.write_text('{"id": 1}\n\n{"id": 2}\n')
        self.assertEqual(read_json_lines(path), [{"id": 1}, {"id": 2}])

    def test_json_lines_bad_line(self):
        path = self.dir / "bad.ndjson"
        path.write_text('{"id": 1}\nnot json\n')
        with self.assertRaises(ValueError):
            read_json_lines(path)


class TestSchema(unittest.TestCase):
    def setUp(self):
        self.schema = Schema(columns=[
            Column("id", "int", nullable=False, unique=True),
            Column("status", "str", allowed_values=["a", "b"]),
            Column("amount", "float", min_value=0, max_value=100),
        ])

    def test_valid_rows(self):
        rows = [{"id": 1, "status": "a", "amount": 10.0}]
        self.assertEqual(validate_rows(rows, self.schema), [])

    def test_null_and_missing(self):
        errors = validate_rows([{"id": None, "status": "a"}], self.schema)
        messages = [e.message for e in errors]
        self.assertIn("null value not allowed", messages)
        self.assertIn("column missing", messages)

    def test_type_allowed_range_unique(self):
        rows = [
            {"id": 1, "status": "z", "amount": 500.0},
            {"id": 1, "status": "a", "amount": -1.0},
            {"id": "x", "status": "a", "amount": 1.0},
        ]
        errors = validate_rows(rows, self.schema)
        self.assertGreaterEqual(len(errors), 5)

    def test_pattern(self):
        schema = Schema(columns=[Column("code", "str", pattern=r"C\d{3}")])
        self.assertEqual(validate_rows([{"code": "C001"}], schema), [])
        self.assertEqual(len(validate_rows([{"code": "X1"}], schema)), 1)

    def test_unknown_type_rejected(self):
        with self.assertRaises(ValueError):
            Column("x", "blob")


class TestQuality(unittest.TestCase):
    ROWS = [
        {"id": 1, "cust": "C1", "amount": 10.0},
        {"id": 1, "cust": "C9", "amount": -5.0},
        {"id": 2, "cust": None, "amount": 20.0},
    ]

    def test_all_checks_fire(self):
        report = run_quality_checks(
            self.ROWS, not_null_columns=["cust"], key_columns=["id"],
            ranges={"amount": (0, 100)}, references={"cust": ["C1", "C2"]})
        self.assertFalse(report.passed)
        checks = {f.check for f in report.findings}
        self.assertEqual(checks, {"nulls", "duplicates", "range", "referential"})

    def test_clean_rows_pass(self):
        rows = [{"id": 1, "cust": "C1", "amount": 10.0}]
        report = run_quality_checks(rows, not_null_columns=["cust"],
                                    key_columns=["id"], ranges={"amount": (0, 100)},
                                    references={"cust": ["C1"]})
        self.assertTrue(report.passed)
        self.assertIn("OK", report.summary())

    def test_min_rows(self):
        report = run_quality_checks([], min_rows=1)
        self.assertFalse(report.passed)


class TestTransform(unittest.TestCase):
    def test_dedupe_first_and_last(self):
        rows = [{"id": 1, "v": "a"}, {"id": 1, "v": "b"}, {"id": 2, "v": "c"}]
        self.assertEqual(dedupe(rows, ["id"])[0]["v"], "a")
        self.assertEqual(dedupe(rows, ["id"], keep="last")[0]["v"], "b")
        self.assertEqual(len(dedupe(rows)), 3)

    def test_cast_types(self):
        rows = [{"id": "5", "amount": "12.5", "active": "yes", "note": ""}]
        out = cast_types(rows, {"id": "int", "amount": "float",
                                "active": "bool", "note": "str"})
        self.assertEqual(out[0]["id"], 5)
        self.assertEqual(out[0]["amount"], 12.5)
        self.assertIs(out[0]["active"], True)
        self.assertIsNone(out[0]["note"])

    def test_cast_error_modes(self):
        with self.assertRaises(ValueError):
            cast_types([{"id": "abc"}], {"id": "int"})
        out = cast_types([{"id": "abc"}], {"id": "int"}, on_error="null")
        self.assertIsNone(out[0]["id"])

    def test_parse_dates(self):
        out = parse_dates([{"d": "2026-12-01"}, {"d": "02/12/2026"}, {"d": "junk"}],
                          ["d"])
        self.assertEqual(out[0]["d"], date(2026, 12, 1))
        self.assertEqual(out[1]["d"], date(2026, 12, 2))
        self.assertIsNone(out[2]["d"])

    def test_rename_filter_add_trim(self):
        rows = [{"name": " Asha ", "amount": 5}, {"name": "Rohan", "amount": 50}]
        rows = trim_strings(rows)
        rows = rename_columns(rows, {"name": "customer"})
        rows = filter_rows(rows, lambda r: r["amount"] > 10)
        rows = add_column(rows, "tax", lambda r: r["amount"] * 0.18)
        self.assertEqual(rows, [{"customer": "Rohan", "amount": 50, "tax": 9.0}])


class TestSqlBuilder(unittest.TestCase):
    def test_select(self):
        sql, params = (SelectQuery("orders", ["order_id", "amount"])
                       .where("status", "=", "delivered")
                       .where_between("amount", 100, 1000)
                       .order_by("amount", descending=True)
                       .limit(10)
                       .build())
        self.assertIn('SELECT "order_id", "amount" FROM "orders"', sql)
        self.assertIn("WHERE", sql)
        self.assertEqual(params, ["delivered", 100, 1000])
        self.assertTrue(sql.endswith("LIMIT 10"))

    def test_where_in_and_join(self):
        sql, params = (SelectQuery("orders")
                       .join("customers", "orders.customer_id", "customers.customer_id")
                       .where_in("status", ["shipped", "delivered"])
                       .build())
        self.assertIn("INNER JOIN", sql)
        self.assertEqual(params, ["shipped", "delivered"])

    def test_unsafe_identifier(self):
        with self.assertRaises(ValueError):
            quote_identifier("orders; DROP TABLE users")
        self.assertEqual(quote_identifier("dw.orders"), '"dw"."orders"')

    def test_insert(self):
        sql, params = build_insert("orders", [{"id": 1, "amount": 10},
                                              {"id": 2, "amount": 20}])
        self.assertEqual(sql.count("(?, ?)"), 2)
        self.assertEqual(params, [1, 10, 2, 20])

    def test_merge_hint(self):
        sql = build_merge_hint("dw_orders", "stg_orders", ["order_id"], ["amount"])
        self.assertIn("MERGE INTO", sql)
        self.assertIn("WHEN MATCHED THEN UPDATE", sql)


class TestWatermark(unittest.TestCase):
    def test_store_roundtrip(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = WatermarkStore(Path(tmp) / "wm.json")
            self.assertIsNone(store.get("orders"))
            store.set("orders", "2026-12-01")
            reloaded = WatermarkStore(Path(tmp) / "wm.json")
            self.assertEqual(reloaded.get("orders"), "2026-12-01")
            self.assertTrue(reloaded.reset("orders"))
            self.assertIsNone(reloaded.get("orders"))

    def test_filter_new_rows(self):
        rows = [{"d": "2026-12-01"}, {"d": "2026-12-03"}, {"d": None}]
        new, wm = filter_new_rows(rows, "d", "2026-12-01")
        self.assertEqual(new, [{"d": "2026-12-03"}])
        self.assertEqual(wm, "2026-12-03")


class TestPipelineAndConfig(unittest.TestCase):
    def test_pipeline_success(self):
        schema = Schema(columns=[Column("id", "int", nullable=False)])
        result = (Pipeline("t")
                  .add_step("cast", lambda r: cast_types(r, {"id": "int"}))
                  .with_schema(schema)
                  .with_quality_checks(key_columns=["id"])
                  .run([{"id": "1"}, {"id": "2"}]))
        self.assertTrue(result.succeeded)
        self.assertEqual(result.rows, [{"id": 1}, {"id": 2}])
        self.assertIn("SUCCESS", result.summary())

    def test_pipeline_validation_failure(self):
        schema = Schema(columns=[Column("id", "int", nullable=False)])
        result = Pipeline("t").with_schema(schema).run([{"id": "x"}])
        self.assertFalse(result.succeeded)

    def test_config_layers(self):
        config = Config(defaults={"output_dir": "out", "batch": 100})
        self.assertEqual(config.get("output_dir"), "out")
        self.assertEqual(config.require("batch"), 100)
        with self.assertRaises(KeyError):
            config.require("missing")


class TestCli(unittest.TestCase):
    def test_convert_tsv_uses_tab_delimiter(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "in.TSV"
            src.write_text('id\tname\n1\t"Smith, Jo"\n', encoding="utf-8")
            out = Path(tmp) / "out.json"
            with redirect_stdout(io.StringIO()):
                self.assertEqual(cli_main(["convert", str(src), str(out)]), 0)
            self.assertEqual(read_json(out), [{"id": "1", "name": "Smith, Jo"}])
            self.assertEqual(read_csv(src), read_json(out))

    def test_delimiter_overrides_default_for_csv_and_tsv(self):
        with tempfile.TemporaryDirectory() as tmp:
            for suffix in (".csv", ".tsv"):
                with self.subTest(suffix=suffix):
                    src = Path(tmp) / f"in{suffix}"
                    src.write_text("id;status\n1;ready\n2;ready\n", encoding="utf-8")
                    out = io.StringIO()
                    with redirect_stdout(out):
                        self.assertEqual(cli_main([
                            "value-counts", str(src), "status", "--delimiter", ";",
                        ]), 0)
                    self.assertEqual(json.loads(out.getvalue()), {"ready": 2})

    def test_delimiter_rejects_invalid_values_and_json(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name, delimiter, error in (
                ("in.csv", "::", "one character"),
                ("in.json", ";", "CSV and TSV"),
            ):
                with self.subTest(name=name), redirect_stderr(io.StringIO()) as stderr:
                    with self.assertRaises(SystemExit) as exc:
                        cli_main(["profile", str(root / name), "--delimiter", delimiter])
                    self.assertEqual(exc.exception.code, 2)
                    self.assertIn(error, stderr.getvalue())

    def test_profile_convert_dedupe(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "in.csv"
            write_csv([{"id": "1"}, {"id": "1"}, {"id": "2"}], src)
            self.assertEqual(cli_main(["profile", str(src)]), 0)
            out_json = Path(tmp) / "out.json"
            self.assertEqual(cli_main(["convert", str(src), str(out_json)]), 0)
            self.assertEqual(len(read_json(out_json)), 3)
            out_csv = Path(tmp) / "deduped.csv"
            self.assertEqual(
                cli_main(["dedupe", str(src), str(out_csv), "--keys", "id"]), 0)
            self.assertEqual(len(read_csv(out_csv)), 2)
            self.assertEqual(cli_main(["value-counts", str(src), "id"]), 0)

    def _value_counts(self, src, *options):
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(cli_main(["value-counts", str(src), "status", *options]), 0)
        return json.loads(output.getvalue())

    def test_value_counts_top_and_percentages(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "in.json"
            write_json([{"status": value} for value in
                        ("rare", "common", "second", "common", "second", "common")], src)
            counts = self._value_counts(src, "--top", "2")
            self.assertEqual(list(counts.items()), [("common", 3), ("second", 2)])
            result = self._value_counts(src, "--top", "2", "--percentages")
            self.assertEqual(list(result), ["common", "second"])
            self.assertEqual(result, {
                "common": {"count": 3, "percentage": 50.0},
                "second": {"count": 2, "percentage": 33.33},
            })

    def test_value_counts_missing_and_empty(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "in.json"
            write_json([{}, {"status": None}, {"status": ""}, {"status": "ok"}], src)
            self.assertEqual(self._value_counts(src, "--percentages"), {
                "None": {"count": 2, "percentage": 50.0},
                "": {"count": 1, "percentage": 25.0},
                "ok": {"count": 1, "percentage": 25.0},
            })
            write_json([], src)
            self.assertEqual(self._value_counts(src, "--percentages"), {})

    def test_value_counts_rejects_negative_top(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "in.json"
            write_json([{"status": "ok"}], src)
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as exc:
                cli_main(["value-counts", str(src), "status", "--top", "-1"])
            self.assertEqual(exc.exception.code, 2)

    def _run_value_counts_cli(self, src, *options):
        return subprocess.run(
            [sys.executable, "-m", "data_pipeline_toolkit", "value-counts",
             str(src), "status", *options],
            cwd=Path(__file__).resolve().parents[1],
            capture_output=True, check=False, timeout=10,
        )

    def test_value_counts_cli_json_default_unchanged(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "in.json"
            write_json([{"status": value} for value in
                        ("rare", "common", "second", "common", "second", "common")], src)
            cases = [
                ((), {"common": 3, "second": 2, "rare": 1}),
                (("--top", "2", "--percentages"), {
                    "common": {"count": 3, "percentage": 50.0},
                    "second": {"count": 2, "percentage": 33.33},
                }),
            ]
            for options, expected in cases:
                with self.subTest(options=options):
                    default = self._run_value_counts_cli(src, *options)
                    explicit = self._run_value_counts_cli(src, *options, "--format", "json")
                    self.assertEqual(default.returncode, 0, default.stderr)
                    self.assertEqual(explicit.returncode, 0, explicit.stderr)
                    self.assertEqual(default.stderr, b"")
                    self.assertEqual(explicit.stderr, b"")
                    self.assertEqual(default.stdout, explicit.stdout)
                    self.assertEqual(default.stdout.splitlines(),
                                     json.dumps(expected, indent=2).encode("ascii").splitlines())

    def test_value_counts_cli_table_top_and_percentages(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "in.json"
            write_json([{"status": value} for value in
                        ("rare", "common", "second", "common", "second", "common")], src)
            plain = self._run_value_counts_cli(src, "--format", "table", "--top", "2")
            self.assertEqual(plain.returncode, 0, plain.stderr)
            self.assertEqual(plain.stderr, b"")
            self.assertEqual(plain.stdout.splitlines(), [
                b"value  | count",
                b"common |     3",
                b"second |     2",
            ])
            percent = self._run_value_counts_cli(
                src, "--format", "table", "--top", "2", "--percentages")
            self.assertEqual(percent.returncode, 0, percent.stderr)
            self.assertEqual(percent.stderr, b"")
            self.assertEqual(percent.stdout.splitlines(), [
                b"value  | count | percentage",
                b"common |     3 |     50.00%",
                b"second |     2 |     33.33%",
            ])

    def test_value_counts_cli_table_preserves_ties_and_escapes_values(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "in.json"
            values = ("", None, "a\nb", "two|words", "café", "  lead", "x\ty")
            write_json([{"status": value} for value in values], src)
            result = self._run_value_counts_cli(src, "--format", "table")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stderr, b"")
            lines = result.stdout.decode("ascii").splitlines()
            self.assertEqual(len(lines), len(values) + 1)
            self.assertEqual(len({len(line) for line in lines}), 1)
            self.assertEqual([line.rsplit(" | ", 1)[0].rstrip() for line in lines[1:]], [
                '""', "None", '"a\\nb"', '"two|words"', '"caf\\u00e9"',
                '"  lead"', '"x\\ty"',
            ])
            self.assertTrue(all(line.rsplit(" | ", 1)[1] == "    1"
                                for line in lines[1:]))

    def test_value_counts_cli_table_empty_and_top_zero(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "in.json"
            for rows, options in (([], ()), ([{"status": "ok"}], ("--top", "0"))):
                write_json(rows, src)
                for flags, expected in (
                    ((), b"value | count"),
                    (("--percentages",), b"value | count | percentage"),
                ):
                    with self.subTest(rows=rows, flags=flags):
                        result = self._run_value_counts_cli(src, "--format", "table",
                                                            *options, *flags)
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(result.stderr, b"")
                        self.assertEqual(result.stdout.splitlines(), [expected])

    def test_value_counts_cli_rejects_unknown_format(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "in.json"
            write_json([{"status": "ok"}], src)
            result = self._run_value_counts_cli(src, "--format", "xml")
            self.assertEqual(result.returncode, 2)
            self.assertEqual(result.stdout, b"")
            self.assertIn(b"invalid choice", result.stderr)


if __name__ == "__main__":
    unittest.main()
