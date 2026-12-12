"""Offline regression checks; these do not replace a real Oracle integration run."""

import importlib.util
import os
import sys
import tempfile
import unittest
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("oracle_olist_loader", ROOT / "tools/oracle/load_olist.py")
loader = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(loader)


class OracleLoaderTests(unittest.TestCase):
    def test_values_preserve_zip_precision_and_normalize_blank_cells(self):
        self.assertEqual(loader.convert_value("00123", "text"), "00123")
        self.assertIsNone(loader.convert_value(" \n ", "text"))
        self.assertEqual(loader.convert_value("13664.08", "decimal"), Decimal("13664.08"))
        self.assertIsInstance(loader.convert_value("13664.08", "decimal"), Decimal)
        self.assertEqual(loader.convert_value("1.0", "int"), 1)
        self.assertEqual(loader.convert_value("2026-11-17 12:30:15", "timestamp"), datetime(2026, 11, 17, 12, 30, 15))

    def test_values_reject_numeric_overflow_fraction_and_bad_timestamp(self):
        for value, kind in (("-1", "int"), ("1.5", "int"), ("1e10", "int"),
                            ("NaN", "decimal"), ("1.001", "decimal"), ("1e10", "decimal"),
                            ("2026-13-17 12:30:15", "timestamp")):
            with self.subTest(value=value, kind=kind), self.assertRaises((ValueError, ArithmeticError)):
                loader.convert_value(value, kind)

    def test_config_uses_application_password_and_environment_precedence(self):
        fake_dotenv = SimpleNamespace(dotenv_values=lambda _: {
            "ORACLE_PASSWORD": "admin-placeholder", "ORACLE_APP_USER": "olist",
            "ORACLE_APP_PASSWORD": "file-placeholder", "ORACLE_PORT": "1521"})
        with tempfile.TemporaryDirectory() as directory:
            env_file = Path(directory) / ".env"
            env_file.touch()
            with patch.dict(sys.modules, {"dotenv": fake_dotenv}), patch.dict(
                    os.environ, {"ORACLE_APP_PASSWORD": "env-placeholder", "ORACLE_PORT": "1522"}, clear=True):
                options = loader.connection_options(env_file)
        self.assertEqual(options, {"user": "olist", "password": "env-placeholder", "dsn": "127.0.0.1:1522/FREEPDB1"})

    def test_config_never_uses_admin_password_as_application_password(self):
        with patch.dict(os.environ, {"ORACLE_PASSWORD": "admin-placeholder"}, clear=True):
            with self.assertRaisesRegex(ValueError, "ORACLE_APP_PASSWORD"):
                loader.connection_options(Path("/not-an-existing-olist-env-file"))

    def test_input_rejects_header_changes_and_duplicate_primary_keys(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / loader.SPECS["product_category_name_translation"]["file"]
            source.write_text("wrong_header\nvalue\n", encoding="utf-8")
            with patch.object(loader, "TABLES", ("product_category_name_translation",)):
                with self.assertRaisesRegex(ValueError, "header"):
                    loader.profile_sources(Path(directory))
                source.write_text("product_category_name,product_category_name_english\na,a\na,a\n", encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "duplicate primary key"):
                    loader.profile_sources(Path(directory))

    def test_nonempty_database_is_rejected(self):
        cursor = MagicMock()
        cursor.fetchone.return_value = (1,)
        with patch.object(loader, "TABLES", ("orders",)):
            with self.assertRaisesRegex(ValueError, "must all be empty"):
                loader.require_empty_tables(cursor)

    def test_reconciliation_compares_decimal_values_without_string_scale(self):
        columns = loader.SPECS["order_payments"]["columns"]
        cursor = MagicMock()
        cursor.fetchone.return_value = (1, 1, *([0] * len(columns)), 1, 1, 1, 1, Decimal("2"), Decimal("2"))
        expected = {"rows": 1, "columns": {col: {"empty": 0} for col in columns}}
        for col in ("payment_sequential", "payment_installments"):
            expected["columns"][col].update(min=1, max=1)
        expected["columns"]["payment_value"].update(min=Decimal("2.00"), max=Decimal("2.00"))
        self.assertEqual(loader.reconcile_table(cursor, "order_payments", expected), 1)

    def test_failed_load_rolls_back_all_tables_without_committing(self):
        connection = MagicMock()
        connection.__enter__.return_value = connection
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = ("OLIST", "FREEPDB1")
        driver = SimpleNamespace(defaults=SimpleNamespace(), connect=MagicMock(return_value=connection))
        with patch.dict(sys.modules, {"oracledb": driver}), patch.object(
                loader, "connection_options", return_value={}), patch.object(loader, "verify_schema"), patch.object(
                loader, "require_empty_tables"), patch.object(loader, "copy_table", side_effect=ValueError("bad batch")):
            with self.assertRaisesRegex(ValueError, "bad batch"):
                loader.load(Path("."), Path(".env"), {})
        connection.rollback.assert_called_once()
        connection.commit.assert_not_called()


if __name__ == "__main__":
    unittest.main()
