"""Validate the eight Olist CSVs, then explicitly load an empty Oracle schema.

`check` uses only the standard library and never connects to a database.
`load` inserts and reconciles all eight tables in one transaction.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import os
import re
import sys
from datetime import datetime
from decimal import Decimal
from pathlib import Path


SPECS = {
    "product_category_name_translation": {
        "file": "product_category_name_translation.csv",
        "columns": {"product_category_name": "text", "product_category_name_english": "text"},
        "references": [],
    },
    "customers": {
        "file": "olist_customers_dataset.csv",
        "columns": {"customer_id": "text", "customer_unique_id": "text",
                    "customer_zip_code_prefix": "text", "customer_city": "text", "customer_state": "text"},
        "references": [],
    },
    "sellers": {
        "file": "olist_sellers_dataset.csv",
        "columns": {"seller_id": "text", "seller_zip_code_prefix": "text",
                    "seller_city": "text", "seller_state": "text"},
        "references": [],
    },
    "products": {
        "file": "olist_products_dataset.csv",
        "columns": {"product_id": "text", "product_category_name": "text",
                    "product_name_lenght": "int", "product_description_lenght": "int",
                    "product_photos_qty": "int", "product_weight_g": "int",
                    "product_length_cm": "int", "product_height_cm": "int", "product_width_cm": "int"},
        "references": [("product_category_name", "product_category_name_translation", "product_category_name")],
    },
    "orders": {
        "file": "olist_orders_dataset.csv",
        "columns": {"order_id": "text", "customer_id": "text", "order_status": "text",
                    "order_purchase_timestamp": "timestamp", "order_approved_at": "timestamp",
                    "order_delivered_carrier_date": "timestamp", "order_delivered_customer_date": "timestamp",
                    "order_estimated_delivery_date": "timestamp"},
        "references": [("customer_id", "customers", "customer_id")],
    },
    "order_items": {
        "file": "olist_order_items_dataset.csv",
        "columns": {"order_id": "text", "order_item_id": "int", "product_id": "text",
                    "seller_id": "text", "shipping_limit_date": "timestamp", "price": "decimal", "freight_value": "decimal"},
        "references": [("order_id", "orders", "order_id"), ("product_id", "products", "product_id"),
                       ("seller_id", "sellers", "seller_id")],
    },
    "order_payments": {
        "file": "olist_order_payments_dataset.csv",
        "columns": {"order_id": "text", "payment_sequential": "int", "payment_type": "text",
                    "payment_installments": "int", "payment_value": "decimal"},
        "references": [("order_id", "orders", "order_id")],
    },
    "order_reviews": {
        "file": "olist_order_reviews_dataset.csv",
        "columns": {"review_id": "text", "order_id": "text", "review_score": "int",
                    "review_comment_title": "text", "review_comment_message": "text",
                    "review_creation_date": "timestamp", "review_answer_timestamp": "timestamp"},
        "references": [("order_id", "orders", "order_id")],
    },
}
TABLES = tuple(SPECS)  # Parents precede their children.
PRIMARY_KEYS = {
    "product_category_name_translation": ("product_category_name",),
    "customers": ("customer_id",), "sellers": ("seller_id",), "products": ("product_id",),
    "orders": ("order_id",), "order_items": ("order_id", "order_item_id"),
    "order_payments": ("order_id", "payment_sequential"), "order_reviews": ("review_id", "order_id"),
}
NULLABLE = {
    "product_category_name_translation": {"product_category_name_english"},
    "products": set(SPECS["products"]["columns"]) - {"product_id"},
    "orders": {"order_approved_at", "order_delivered_carrier_date", "order_delivered_customer_date"},
    "order_reviews": {"review_comment_title", "review_comment_message", "review_answer_timestamp"},
}


def convert_value(value: str, kind: str):
    if not value.strip():
        return None
    if kind == "text":
        return value
    if kind == "timestamp":
        return datetime.strptime(value, "%Y-%m-%d %H:%M:%S")
    number = Decimal(value)
    if not number.is_finite() or number < 0:
        raise ValueError("Expected a finite, non-negative number")
    if kind == "int":
        if number != number.to_integral_value() or number >= Decimal("1e10"):
            raise ValueError("Expected an integer that fits NUMBER(10)")
        return int(number)
    if number != number.quantize(Decimal("0.01")) or number >= Decimal("1e10"):
        raise ValueError("Expected a value that fits NUMBER(12,2)")
    return number


def text_limit(column: str) -> int:
    if column.endswith("_zip_code_prefix"):
        return 5
    if column.endswith("_state"):
        return 2
    if column.endswith("_city"):
        return 255
    if column.endswith("_id"):
        return 32
    return {"review_comment_title": 1000, "review_comment_message": 4000,
            "order_status": 20, "payment_type": 30}.get(column, 100)


def file_digest(path: Path) -> str:
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def profile_sources(data_dir: Path) -> dict:
    """Build the reconciliation baseline from these CSVs, not another project."""
    profiles, key_sets = {}, {}
    for table in TABLES:
        spec = SPECS[table]
        columns = list(spec["columns"])
        path = data_dir / spec["file"]
        digest = file_digest(path)
        stats = {col: {"empty": 0, "min": None, "max": None} for col in columns}
        keys = set()
        relations = [dict(column=local, parent_table=parent, parent_column=field,
                          non_empty_rows=0, orphan_rows=0)
                     for local, parent, field in spec["references"]]
        row_count = 0
        for batch in csv_batches(path, columns, kinds=list(spec["columns"].values())):
            for values in batch:
                row_count += 1
                row = dict(zip(columns, values))
                for col, value in row.items():
                    if value is None:
                        stats[col]["empty"] += 1
                        if col not in NULLABLE.get(table, set()):
                            raise ValueError(f"{table}.{col}: required value is empty at CSV record {row_count}")
                    elif spec["columns"][col] == "text":
                        if len(value) > text_limit(col) or len(value.encode("utf-8")) > 4000:
                            raise ValueError(f"{table}.{col}: text exceeds Oracle column capacity")
                        if col.endswith("_zip_code_prefix") and not re.fullmatch(r"[0-9]{5}", value):
                            raise ValueError(f"{table}.{col}: ZIP must contain exactly 5 digits")
                        if col.endswith("_state") and len(value) != 2:
                            raise ValueError(f"{table}.{col}: state must contain exactly 2 characters")
                    else:
                        stats[col]["min"] = value if stats[col]["min"] is None else min(stats[col]["min"], value)
                        stats[col]["max"] = value if stats[col]["max"] is None else max(stats[col]["max"], value)
                if table == "order_reviews" and not 1 <= row["review_score"] <= 5:
                    raise ValueError("order_reviews.review_score must be between 1 and 5")
                for col in ("order_item_id", "payment_sequential"):
                    if col in row and row[col] < 1:
                        raise ValueError(f"{table}.{col} must be at least 1")
                key = tuple(row[col] for col in PRIMARY_KEYS[table])
                if key in keys:
                    raise ValueError(f"{table}: duplicate primary key at CSV record {row_count}")
                keys.add(key)
                for relation in relations:
                    value = row[relation["column"]]
                    if value is not None:
                        relation["non_empty_rows"] += 1
                        if (value,) not in key_sets[relation["parent_table"]]:
                            relation["orphan_rows"] += 1
        if not row_count:
            raise ValueError(f"{table}: CSV is empty")
        for relation in relations:
            if relation["orphan_rows"] and table != "products":
                raise ValueError(f"{table}.{relation['column']}: foreign key has orphan records")
        if file_digest(path) != digest:
            raise ValueError(f"{path.name}: file changed during profiling")
        profiles[table] = {"rows": row_count, "columns": stats, "foreign_keys": relations, "sha256": digest}
        key_sets[table] = keys
    return profiles


def ora_ident(name: str) -> str:
    """Chuẩn hóa định danh Oracle (viết hoa, bọc ngoặc kép an toàn)."""
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", name):
        raise ValueError(f"Invalid identifier: {name}")
    return f'"{name.upper()}"'


def qualified_ora(table: str) -> str:
    return f'"OLIST".{ora_ident(table)}'


def connection_options(env_file: Path) -> dict:
    """Đọc cấu hình kết nối Oracle từ .env hoặc biến môi trường."""
    values = {}
    if env_file.is_file():
        from dotenv import dotenv_values
        values = {k: v for k, v in dotenv_values(env_file).items() if v is not None}
    for key in ("ORACLE_APP_USER", "ORACLE_APP_PASSWORD", "ORACLE_HOST", "ORACLE_PORT", "ORACLE_SERVICE"):
        if key in os.environ:
            values[key] = os.environ[key]

    password = values.get("ORACLE_APP_PASSWORD")
    if not password:
        raise ValueError("Missing ORACLE_APP_PASSWORD; ORACLE_PASSWORD belongs to SYS/SYSTEM, not OLIST")
    user = values.get("ORACLE_APP_USER") or "olist"
    if user.upper() != "OLIST":
        raise ValueError("ORACLE_APP_USER must be olist to match oracle/olist_source.sql")

    host = values.get("ORACLE_HOST") or "127.0.0.1"
    port = values.get("ORACLE_PORT") or "1521"
    if not port.isdigit() or not 1 <= int(port) <= 65535:
        raise ValueError("ORACLE_PORT must be between 1 and 65535")
    service = values.get("ORACLE_SERVICE") or "FREEPDB1"
    return {
        "user": user,
        "password": password,
        "dsn": f"{host}:{port}/{service}",
    }


def verify_schema(cur) -> None:
    for table in TABLES:
        cur.execute(
            "SELECT LOWER(column_name) FROM all_tab_columns "
            "WHERE owner = 'OLIST' AND table_name = :1 ORDER BY column_id",
            [table.upper()],
        )
        found = [row[0] for row in cur.fetchall()]
        if found != list(SPECS[table]["columns"]):
            raise ValueError(f"Oracle table/column mismatch: olist.{table}")


def require_empty_tables(cur) -> None:
    occupied = []
    for table in TABLES:
        cur.execute(f"SELECT COUNT(*) FROM {qualified_ora(table)}")
        count = cur.fetchone()[0]
        if count:
            occupied.append(f"{table}={count}")
    if occupied:
        raise ValueError("Source tables must all be empty before load: "
                         + ", ".join(occupied))


def csv_batches(path: Path, columns: list[str], batch_size: int = 5000, kinds=None):
    """Preserve text, normalize blank cells, and bind numbers/timestamps as Python types."""
    kinds = kinds or ["text"] * len(columns)
    with path.open("r", encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source)
        if next(reader, None) != columns:
            raise ValueError(f"CSV header changed while loading: {path.name}")
        batch = []
        for row_number, row in enumerate(reader, 2):
            if len(row) != len(columns):
                raise ValueError(f"Malformed CSV row while loading: {path.name}")
            try:
                converted = [convert_value(value, kind) for value, kind in zip(row, kinds)]
            except (ValueError, ArithmeticError) as error:
                raise ValueError(f"{path.name}: invalid value at CSV record {row_number}") from error
            batch.append(converted)
            if len(batch) >= batch_size:
                yield batch
                batch = []
        if batch:
            yield batch


def copy_table(cur, table: str, data_dir: Path, batch_size: int = 5000) -> None:
    import oracledb

    columns = list(SPECS[table]["columns"])
    col_list = ", ".join(ora_ident(col) for col in columns)
    binds = ", ".join(f":{i + 1}" for i in range(len(columns)))
    statement = f"INSERT INTO {qualified_ora(table)} ({col_list}) VALUES ({binds})"

    kinds = list(SPECS[table]["columns"].values())
    # Fix bind types even when the first batch contains only NULL timestamps/numbers.
    cur.setinputsizes(*[oracledb.DB_TYPE_TIMESTAMP if kind == "timestamp" else
                       oracledb.DB_TYPE_NUMBER if kind in ("int", "decimal") else None
                       for kind in kinds])
    for batch in csv_batches(data_dir / SPECS[table]["file"], columns, batch_size, kinds):
        cur.executemany(statement, batch)


def reconcile_table(cur, table: str, expected: dict) -> int:
    columns = list(SPECS[table]["columns"])
    key = PRIMARY_KEYS[table]
    if len(key) == 1:
        key_expr = ora_ident(key[0])
    else:
        key_expr = "(" + " || CHR(31) || ".join(ora_ident(k) for k in key) + ")"

    bounded = [col for col in columns if SPECS[table]["columns"][col] != "text"]
    metrics = [
        "COUNT(*)",
        f"COUNT(DISTINCT {key_expr})",
    ]
    metrics += [
        f"COUNT(CASE WHEN {ora_ident(col)} IS NULL THEN 1 END)"
        for col in columns
    ]
    for col in bounded:
        ident = ora_ident(col)
        metrics.extend([f"MIN({ident})", f"MAX({ident})"])

    cur.execute(f"SELECT {', '.join(metrics)} FROM {qualified_ora(table)}")
    values = cur.fetchone()
    row_count, distinct_keys = values[:2]
    null_counts = values[2:2 + len(columns)]
    bounds = values[2 + len(columns):]

    if row_count != expected["rows"]:
        raise ValueError(f"olist.{table}: rows {row_count} != CSV {expected['rows']}")
    if distinct_keys != row_count:
        raise ValueError(f"olist.{table}: primary key count differs from row count")
    for column, count in zip(columns, null_counts):
        expected_nulls = expected["columns"][column]["empty"]
        if count != expected_nulls:
            raise ValueError(
                f"olist.{table}.{column}: NULL count {count} != CSV empty {expected_nulls}"
            )
    for index, column in enumerate(bounded):
        actual = tuple(bounds[2 * index:2 * index + 2])
        expected_bounds = (expected["columns"][column]["min"],
                           expected["columns"][column]["max"])
        if actual != expected_bounds:
            raise ValueError(
                f"olist.{table}.{column}: min/max {actual} != CSV {expected_bounds}"
            )
    return row_count


def reconcile_relations(cur, table: str, expected: dict) -> None:
    for local, parent, parent_field in SPECS[table]["references"]:
        relation = next(
            (item for item in expected["foreign_keys"]
             if (item["column"], item["parent_table"], item["parent_column"])
             == (local, parent, parent_field)),
            None,
        )
        if relation is None:
            raise ValueError(f"Missing baseline relation: {table}.{local}")

        local_id = ora_ident(local)
        parent_id = ora_ident(parent_field)
        cur.execute(
            f"SELECT COUNT(c.{local_id}), "
            f"COUNT(CASE WHEN c.{local_id} IS NOT NULL AND p.{parent_id} IS NULL THEN 1 END) "
            f"FROM {qualified_ora(table)} c LEFT JOIN {qualified_ora(parent)} p "
            f"ON c.{local_id} = p.{parent_id}"
        )
        non_empty, orphans = cur.fetchone()
        if (non_empty != relation["non_empty_rows"]
                or orphans != relation["orphan_rows"]):
            raise ValueError(
                f"olist.{table}.{local}: relation counts "
                f"({non_empty}, {orphans}) != CSV "
                f"({relation['non_empty_rows']}, {relation['orphan_rows']})"
            )


def load(data_dir: Path, env_file: Path, expected_tables: dict, batch_size: int = 5000) -> dict[str, int]:
    import oracledb

    oracledb.defaults.fetch_decimals = True
    counts = {}
    with oracledb.connect(**connection_options(env_file)) as conn:
        conn.autocommit = False
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT SYS_CONTEXT('USERENV', 'SESSION_USER'), SYS_CONTEXT('USERENV', 'CON_NAME') FROM dual")
                if tuple(cur.fetchone()) != ("OLIST", "FREEPDB1"):
                    raise ValueError("Connect as OLIST in FREEPDB1 before loading")
                verify_schema(cur)
                tables_sql = ", ".join(qualified_ora(t) for t in TABLES)
                cur.execute(f"LOCK TABLE {tables_sql} IN EXCLUSIVE MODE NOWAIT")
                require_empty_tables(cur)
                for table in TABLES:
                    copy_table(cur, table, data_dir, batch_size)
                    print(f"Inserted {table}; awaiting reconciliation and COMMIT", flush=True)
                for table in TABLES:
                    counts[table] = reconcile_table(cur, table, expected_tables[table])
                    reconcile_relations(cur, table, expected_tables[table])
                    if file_digest(data_dir / SPECS[table]["file"]) != expected_tables[table]["sha256"]:
                        raise ValueError(f"{table}: CSV changed after validation; rolling back")
            # Commit only after all eight tables and relationships reconcile.
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
    return counts


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", nargs="?", choices=("check", "load"), default="check")
    parser.add_argument("--data-dir", type=Path, default=Path(__file__).resolve().parent / "data")
    parser.add_argument("--env-file", type=Path, default=Path(__file__).resolve().parents[2] / ".env")
    parser.add_argument("--batch-size", type=int, default=5000)
    args = parser.parse_args(argv)
    if not 1 <= args.batch_size <= 50000:
        parser.error("--batch-size must be between 1 and 50000")
    try:
        profiles = profile_sources(args.data_dir)
        for table, profile in profiles.items():
            print(f"PASS CSV {table}: {profile['rows']:,} rows", flush=True)
            for relation in profile["foreign_keys"]:
                if relation["orphan_rows"]:
                    print(f"  Soft relation {relation['column']}: {relation['orphan_rows']} rows without translation", flush=True)
        print(f"PASS CSV total: {sum(item['rows'] for item in profiles.values()):,} rows", flush=True)
        if args.action == "load":
            counts = load(args.data_dir, args.env_file, profiles, args.batch_size)
            print(f"COMMIT successful: {len(counts)} tables, {sum(counts.values()):,} rows", flush=True)
        return 0
    except ModuleNotFoundError:
        print("ERROR: install Oracle loader dependencies: python -m pip install -r oracle/requirements.txt", file=sys.stderr)
        return 1
    except Exception as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
