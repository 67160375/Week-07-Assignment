"""
Python Data Pipeline Engineering - Lab Assignment
ETL Pipeline: Omnichannel Retail Sales -> Star Schema (SQLite)

Design goals covered:
  Task 1: PipelineConfig dataclass + Extract with logging, no mutation of source file
  Task 2: Safe type coercion, normalization, validation, dedup, quarantine split
  Task 3: Star schema (dim_customer, dim_product, dim_date, fact_sales) + quarantine table
  Task 4: Idempotent + incremental loading, pipeline_run_log / watermark
  Task 5: Orchestration (run_pipeline), per-row/per-batch error isolation, KPI summary

Run:
    python pipeline.py
Outputs (written to ./outputs/):
    retail_dw.db
    quarantine.csv
    pipeline_run_log.csv
"""

from __future__ import annotations

import logging
import sqlite3
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import pandas as pd

# --------------------------------------------------------------------------- #
# Logging setup
# --------------------------------------------------------------------------- #
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("pipeline")


# --------------------------------------------------------------------------- #
# Task 1 - Pipeline Configuration
# --------------------------------------------------------------------------- #
@dataclass
class PipelineConfig:
    """Configuration for a pipeline run.

    error_mode:
        "quarantine" -> invalid rows are routed to the quarantine table/file
                        and the pipeline keeps going (default, production-like).
        "strict"     -> any batch containing invalid rows raises an exception
                        (useful for debugging / CI gating).
    """
    input_path: Path
    output_db: Path
    batches: list[int] = field(default_factory=lambda: [1, 2, 3])
    error_mode: str = "quarantine"
    output_dir: Path = Path("outputs")

    def __post_init__(self) -> None:
        self.input_path = Path(self.input_path)
        self.output_db = Path(self.output_db)
        self.output_dir = Path(self.output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        if self.error_mode not in ("quarantine", "strict"):
            raise ValueError("error_mode must be 'quarantine' or 'strict'")


# --------------------------------------------------------------------------- #
# Reference / normalization tables (documented mapping, per data_dictionary)
# --------------------------------------------------------------------------- #
PAYMENT_METHOD_MAP = {
    "cash": "Cash",
    "credit card": "Credit Card",
    "promptpay": "PromptPay",
    "bank transfer": "Bank Transfer",
}

SALES_CHANNEL_MAP = {
    "store": "Store",
    "online": "Online",
    "e-commerce": "Online",  # data dictionary rule: map E-Commerce -> Online
    "marketplace": "Marketplace",
}

VALID_PAYMENT_METHODS = set(PAYMENT_METHOD_MAP.values())
VALID_SALES_CHANNELS = set(SALES_CHANNEL_MAP.values())


# --------------------------------------------------------------------------- #
# Task 1 - Extract
# --------------------------------------------------------------------------- #
def extract_sheet(config: PipelineConfig, sheet_name: str) -> pd.DataFrame:
    """Read a single sheet from the source workbook as raw strings/values.

    Reading everything as-is (no dtype coercion at extract time) so that
    dirty values (e.g. quantity stored as text) survive into Transform,
    where they are handled deliberately instead of silently by pandas.
    """
    start = datetime.now()
    try:
        df = pd.read_excel(config.input_path, sheet_name=sheet_name, dtype=str)
        elapsed = (datetime.now() - start).total_seconds()
        log.info(
            "EXTRACT ok   | sheet=%-16s rows=%-4d start=%s end=%s (%.2fs)",
            sheet_name, len(df), start.strftime("%H:%M:%S"),
            datetime.now().strftime("%H:%M:%S"), elapsed,
        )
        return df
    except Exception as exc:  # noqa: BLE001 - deliberately broad, this is I/O
        elapsed = (datetime.now() - start).total_seconds()
        log.error(
            "EXTRACT fail | sheet=%-16s error=%s (%.2fs)",
            sheet_name, exc, elapsed,
        )
        raise


def extract_dimensions(config: PipelineConfig) -> tuple[pd.DataFrame, pd.DataFrame]:
    customers = extract_sheet(config, "customers")
    products = extract_sheet(config, "products")
    return customers, products


def extract_batch(config: PipelineConfig, batch_no: int) -> pd.DataFrame:
    return extract_sheet(config, f"orders_batch_{batch_no}")


# --------------------------------------------------------------------------- #
# Task 2 - Transform + Data Quality
# --------------------------------------------------------------------------- #
def clean_dimensions(
    customers_raw: pd.DataFrame, products_raw: pd.DataFrame
) -> tuple[pd.DataFrame, pd.DataFrame]:
    customers = customers_raw.copy()
    customers["customer_id"] = customers["customer_id"].str.strip()
    customers["signup_date"] = pd.to_datetime(customers["signup_date"], errors="coerce")

    products = products_raw.copy()
    products["product_id"] = products["product_id"].str.strip()
    products["unit_price"] = pd.to_numeric(products["unit_price"], errors="coerce")
    products["active_flag"] = products["active_flag"].str.strip().str.upper()
    return customers, products


def transform_batch(
    orders_raw: pd.DataFrame,
    customers: pd.DataFrame,
    products: pd.DataFrame,
    batch_no: int,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Clean + validate one order batch.

    Returns (clean_df, quarantine_df). quarantine_df has a 'reason_code'
    column listing every rule the row failed (comma separated), plus
    'source_batch' for traceability.
    """
    df = orders_raw.copy()
    reasons = pd.Series([[] for _ in range(len(df))], index=df.index)

    def flag(mask: pd.Series, code: str) -> None:
        for idx in df.index[mask.fillna(False)]:
            reasons.at[idx].append(code)

    # --- safe type coercion -------------------------------------------------
    df["order_id"] = df["order_id"].str.strip()
    df["order_datetime_parsed"] = pd.to_datetime(df["order_datetime"], errors="coerce")
    df["updated_at_parsed"] = pd.to_datetime(df["updated_at"], errors="coerce")
    df["quantity_num"] = pd.to_numeric(df["quantity"], errors="coerce")
    df["unit_price_num"] = pd.to_numeric(df["unit_price"], errors="coerce")
    df["discount_pct_num"] = pd.to_numeric(df["discount_pct"], errors="coerce")

    # --- normalize categorical fields ---------------------------------------
    df["payment_method_norm"] = (
        df["payment_method"].str.strip().str.lower().map(PAYMENT_METHOD_MAP)
    )
    df["sales_channel_norm"] = (
        df["sales_channel"].str.strip().str.lower().map(SALES_CHANNEL_MAP)
    )

    # --- validation rules -----------------------------------------------------
    flag(df["order_id"].isna() | (df["order_id"] == ""), "MISSING_ORDER_ID")
    flag(df["order_datetime_parsed"].isna(), "INVALID_DATETIME")
    flag(df["updated_at_parsed"].isna(), "INVALID_UPDATED_AT")

    flag(df["quantity_num"].isna(), "INVALID_QUANTITY_TYPE")
    flag(df["quantity_num"].notna() & ~df["quantity_num"].between(1, 20), "QUANTITY_OUT_OF_RANGE")

    flag(df["unit_price_num"].isna(), "INVALID_UNIT_PRICE_TYPE")
    flag(df["unit_price_num"].notna() & (df["unit_price_num"] <= 0), "UNIT_PRICE_NOT_POSITIVE")

    flag(df["discount_pct_num"].isna(), "INVALID_DISCOUNT_TYPE")
    flag(
        df["discount_pct_num"].notna() & ~df["discount_pct_num"].between(0, 100),
        "DISCOUNT_OUT_OF_RANGE",
    )

    flag(df["payment_method_norm"].isna(), "UNKNOWN_PAYMENT_METHOD")
    flag(df["sales_channel_norm"].isna(), "UNKNOWN_SALES_CHANNEL")

    valid_customers = set(customers["customer_id"])
    valid_products = set(products.loc[products["active_flag"] == "Y", "product_id"])
    flag(~df["customer_id"].isin(valid_customers), "CUSTOMER_FK_NOT_FOUND")
    flag(~df["product_id"].isin(valid_products), "PRODUCT_FK_NOT_FOUND")

    df["reason_code"] = reasons.apply(lambda r: ";".join(r) if r else "")
    df["source_batch"] = batch_no

    is_bad = df["reason_code"] != ""
    quarantine = df[is_bad].copy()
    candidate = df[~is_bad].copy()

    # --- deduplicate by order_id, keep latest updated_at ---------------------
    before = len(candidate)
    candidate = candidate.sort_values("updated_at_parsed").drop_duplicates(
        subset="order_id", keep="last"
    )
    dup_dropped = before - len(candidate)

    # --- derived measures ------------------------------------------------------
    candidate["gross_amount"] = candidate["quantity_num"] * candidate["unit_price_num"]
    candidate["net_amount"] = candidate["gross_amount"] * (1 - candidate["discount_pct_num"] / 100)

    clean = pd.DataFrame(
        {
            "order_id": candidate["order_id"],
            "order_datetime": candidate["order_datetime_parsed"],
            "customer_id": candidate["customer_id"],
            "product_id": candidate["product_id"],
            "quantity": candidate["quantity_num"].astype(int),
            "unit_price": candidate["unit_price_num"],
            "discount_pct": candidate["discount_pct_num"],
            "payment_method": candidate["payment_method_norm"],
            "sales_channel": candidate["sales_channel_norm"],
            "updated_at": candidate["updated_at_parsed"],
            "gross_amount": candidate["gross_amount"],
            "net_amount": candidate["net_amount"],
            "source_batch": batch_no,
        }
    )

    quarantine_out = quarantine[
        ["order_id", "order_datetime", "customer_id", "product_id", "quantity",
         "unit_price", "discount_pct", "payment_method", "sales_channel",
         "updated_at", "reason_code", "source_batch"]
    ].copy()

    log.info(
        "TRANSFORM    | batch=%-2d read=%-4d clean(after dedup)=%-4d rejected=%-4d duplicated=%-3d "
        "[note: read = valid_pre_dedup(%d) + rejected(%d)]",
        batch_no, len(df), len(clean), len(quarantine_out), dup_dropped,
        len(df) - len(quarantine_out), len(quarantine_out),
    )
    return clean, quarantine_out


# --------------------------------------------------------------------------- #
# Task 3 - Star Schema + Load
# --------------------------------------------------------------------------- #
DDL = """
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_key INTEGER PRIMARY KEY AUTOINCREMENT,
    customer_id  TEXT NOT NULL UNIQUE,
    customer_name TEXT,
    province TEXT,
    segment TEXT
);

CREATE TABLE IF NOT EXISTS dim_product (
    product_key INTEGER PRIMARY KEY AUTOINCREMENT,
    product_id  TEXT NOT NULL UNIQUE,
    product_name TEXT,
    category TEXT
);

CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER PRIMARY KEY,   -- YYYYMMDD
    full_date TEXT NOT NULL UNIQUE,
    day INTEGER,
    month INTEGER,
    quarter INTEGER,
    year INTEGER
);

CREATE TABLE IF NOT EXISTS fact_sales (
    fact_key INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT NOT NULL UNIQUE,
    date_key INTEGER NOT NULL REFERENCES dim_date(date_key),
    customer_key INTEGER NOT NULL REFERENCES dim_customer(customer_key),
    product_key INTEGER NOT NULL REFERENCES dim_product(product_key),
    quantity INTEGER NOT NULL,
    unit_price REAL NOT NULL,
    discount_pct REAL NOT NULL,
    gross_amount REAL NOT NULL,
    net_amount REAL NOT NULL,
    payment_method TEXT,
    sales_channel TEXT,
    updated_at TEXT NOT NULL,
    source_batch INTEGER
);

CREATE TABLE IF NOT EXISTS quarantine (
    quarantine_key INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT,
    order_datetime TEXT,
    customer_id TEXT,
    product_id TEXT,
    quantity TEXT,
    unit_price TEXT,
    discount_pct TEXT,
    payment_method TEXT,
    sales_channel TEXT,
    updated_at TEXT,
    reason_code TEXT,
    source_batch INTEGER,
    loaded_at TEXT
);

CREATE TABLE IF NOT EXISTS pipeline_run_log (
    run_key INTEGER PRIMARY KEY AUTOINCREMENT,
    batch INTEGER,
    started_at TEXT,
    ended_at TEXT,
    rows_read INTEGER,
    rows_valid INTEGER,
    rows_rejected INTEGER,
    rows_duplicated INTEGER,
    rows_loaded INTEGER,
    status TEXT
);
"""


def get_connection(config: PipelineConfig) -> sqlite3.Connection:
    conn = sqlite3.connect(config.output_db)
    conn.execute("PRAGMA foreign_keys = ON;")
    conn.executescript(DDL)
    return conn


def load_dimensions(conn: sqlite3.Connection, customers: pd.DataFrame, products: pd.DataFrame) -> None:
    cur = conn.cursor()
    for _, r in customers.iterrows():
        cur.execute(
            """INSERT INTO dim_customer (customer_id, customer_name, province, segment)
               VALUES (?, ?, ?, ?)
               ON CONFLICT(customer_id) DO UPDATE SET
                 customer_name=excluded.customer_name,
                 province=excluded.province,
                 segment=excluded.segment""",
            (r["customer_id"], r["customer_name"], r["province"], r["segment"]),
        )
    for _, r in products.iterrows():
        cur.execute(
            """INSERT INTO dim_product (product_id, product_name, category)
               VALUES (?, ?, ?)
               ON CONFLICT(product_id) DO UPDATE SET
                 product_name=excluded.product_name,
                 category=excluded.category""",
            (r["product_id"], r["product_name"], r["category"]),
        )
    conn.commit()


def upsert_date(conn: sqlite3.Connection, ts: pd.Timestamp) -> int:
    date_key = int(ts.strftime("%Y%m%d"))
    conn.execute(
        """INSERT INTO dim_date (date_key, full_date, day, month, quarter, year)
           VALUES (?, ?, ?, ?, ?, ?)
           ON CONFLICT(date_key) DO NOTHING""",
        (date_key, ts.strftime("%Y-%m-%d"), ts.day, ts.month, (ts.month - 1) // 3 + 1, ts.year),
    )
    return date_key


def load_facts_and_quarantine(
    conn: sqlite3.Connection, clean: pd.DataFrame, quarantine: pd.DataFrame
) -> int:
    """Idempotent upsert of fact rows. Only inserts a new row, or updates an
    existing order_id when the incoming updated_at is newer (incremental
    loading rule). Returns number of rows actually written/changed.
    """
    cur = conn.cursor()
    cust_map = dict(cur.execute("SELECT customer_id, customer_key FROM dim_customer").fetchall())
    prod_map = dict(cur.execute("SELECT product_id, product_key FROM dim_product").fetchall())
    existing = dict(cur.execute("SELECT order_id, updated_at FROM fact_sales").fetchall())

    written = 0
    for _, r in clean.iterrows():
        new_updated_at = r["updated_at"].isoformat()
        prev_updated_at = existing.get(r["order_id"])
        if prev_updated_at is not None and prev_updated_at >= new_updated_at:
            continue  # already loaded and not stale -> skip (idempotent)

        date_key = upsert_date(conn, r["order_datetime"])
        cur.execute(
            """INSERT INTO fact_sales
                 (order_id, date_key, customer_key, product_key, quantity, unit_price,
                  discount_pct, gross_amount, net_amount, payment_method, sales_channel,
                  updated_at, source_batch)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(order_id) DO UPDATE SET
                 date_key=excluded.date_key,
                 customer_key=excluded.customer_key,
                 product_key=excluded.product_key,
                 quantity=excluded.quantity,
                 unit_price=excluded.unit_price,
                 discount_pct=excluded.discount_pct,
                 gross_amount=excluded.gross_amount,
                 net_amount=excluded.net_amount,
                 payment_method=excluded.payment_method,
                 sales_channel=excluded.sales_channel,
                 updated_at=excluded.updated_at,
                 source_batch=excluded.source_batch""",
            (
                r["order_id"], date_key, cust_map[r["customer_id"]], prod_map[r["product_id"]],
                int(r["quantity"]), float(r["unit_price"]), float(r["discount_pct"]),
                float(r["gross_amount"]), float(r["net_amount"]), r["payment_method"],
                r["sales_channel"], new_updated_at, int(r["source_batch"]),
            ),
        )
        written += 1

    loaded_at = datetime.now(timezone.utc).isoformat()
    for _, r in quarantine.iterrows():
        cur.execute(
            """INSERT INTO quarantine
                 (order_id, order_datetime, customer_id, product_id, quantity, unit_price,
                  discount_pct, payment_method, sales_channel, updated_at, reason_code,
                  source_batch, loaded_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                r["order_id"], str(r["order_datetime"]), r["customer_id"], r["product_id"],
                str(r["quantity"]), str(r["unit_price"]), str(r["discount_pct"]),
                r["payment_method"], r["sales_channel"], str(r["updated_at"]),
                r["reason_code"], int(r["source_batch"]), loaded_at,
            ),
        )
    conn.commit()
    return written


def log_run(conn: sqlite3.Connection, record: dict) -> None:
    conn.execute(
        """INSERT INTO pipeline_run_log
             (batch, started_at, ended_at, rows_read, rows_valid, rows_rejected,
              rows_duplicated, rows_loaded, status)
           VALUES (:batch, :started_at, :ended_at, :rows_read, :rows_valid, :rows_rejected,
                   :rows_duplicated, :rows_loaded, :status)""",
        record,
    )
    conn.commit()


# --------------------------------------------------------------------------- #
# Task 5 - Orchestration
# --------------------------------------------------------------------------- #
def run_pipeline(config: PipelineConfig) -> dict:
    """Extract -> Transform -> Validate -> Load for every batch in config.

    A failure in one batch is caught, logged as 'FAILED' in pipeline_run_log,
    and does NOT roll back or block previously loaded batches (Task 5 rule).
    Returns an aggregate KPI dict.
    """
    conn = get_connection(config)
    try:
        customers_raw, products_raw = extract_dimensions(config)
        customers, products = clean_dimensions(customers_raw, products_raw)
        load_dimensions(conn, customers, products)
    except Exception as exc:  # noqa: BLE001
        conn.close()
        log.error("Dimension load failed, aborting run: %s", exc)
        raise

    kpi = {"rows_read": 0, "rows_valid": 0, "rows_rejected": 0,
           "rows_duplicated": 0, "rows_loaded": 0, "net_sales": 0.0}

    for batch_no in config.batches:
        started_at = datetime.now(timezone.utc).isoformat()
        try:
            orders_raw = extract_batch(config, batch_no)
            clean, quarantine = transform_batch(orders_raw, customers, products, batch_no)

            rows_read = len(orders_raw)
            rows_rejected = len(quarantine)
            # rows_valid here = rows that passed validation, BEFORE dedup drop
            rows_valid = rows_read - rows_rejected
            rows_duplicated = rows_valid - len(clean)

            if config.error_mode == "strict" and rows_rejected > 0:
                raise ValueError(f"batch {batch_no} has {rows_rejected} invalid rows (strict mode)")

            rows_loaded = load_facts_and_quarantine(conn, clean, quarantine)
            status = "SUCCESS"
        except Exception as exc:  # noqa: BLE001 - one bad batch must not kill the run
            log.error("LOAD failed  | batch=%s error=%s", batch_no, exc)
            rows_read = rows_valid = rows_rejected = rows_duplicated = rows_loaded = 0
            status = f"FAILED: {exc}"
        finally:
            ended_at = datetime.now(timezone.utc).isoformat()
            log_run(conn, dict(
                batch=batch_no, started_at=started_at, ended_at=ended_at,
                rows_read=rows_read, rows_valid=rows_valid, rows_rejected=rows_rejected,
                rows_duplicated=rows_duplicated, rows_loaded=rows_loaded, status=status,
            ))
            log.info(
                "RUN LOG      | batch=%-2d read=%-4d valid=%-4d rejected=%-4d dup=%-3d loaded=%-4d status=%s",
                batch_no, rows_read, rows_valid, rows_rejected, rows_duplicated, rows_loaded, status,
            )

        kpi["rows_read"] += rows_read
        kpi["rows_valid"] += rows_valid
        kpi["rows_rejected"] += rows_rejected
        kpi["rows_duplicated"] += rows_duplicated
        kpi["rows_loaded"] += rows_loaded

    kpi["net_sales"] = conn.execute("SELECT COALESCE(SUM(net_amount), 0) FROM fact_sales").fetchone()[0]
    kpi["fact_row_count"] = conn.execute("SELECT COUNT(*) FROM fact_sales").fetchone()[0]
    conn.close()
    return kpi


# --------------------------------------------------------------------------- #
# Export helpers (CSV deliverables)
# --------------------------------------------------------------------------- #
def export_csv_outputs(config: PipelineConfig) -> None:
    conn = sqlite3.connect(config.output_db)
    q = pd.read_sql_query("SELECT * FROM quarantine", conn)
    q.to_csv(config.output_dir / "quarantine.csv", index=False)

    run_log = pd.read_sql_query("SELECT * FROM pipeline_run_log", conn)
    run_log.to_csv(config.output_dir / "pipeline_run_log.csv", index=False)
    conn.close()
    log.info("EXPORT       | quarantine.csv (%d rows), pipeline_run_log.csv (%d rows)",
              len(q), len(run_log))


# --------------------------------------------------------------------------- #
# Main - demonstrates Task 4 evidence: batch_1, batch_1 repeat, batch_2, batch_3
# --------------------------------------------------------------------------- #
def main() -> None:
    db_path = Path("outputs/retail_dw.db")
    if db_path.exists():
        db_path.unlink()  # fresh run for a clean demonstration

    base_config = dict(input_path=Path("dataset.xlsx"), output_db=db_path)

    log.info("========== RUN 1: batch_1 (first load) ==========")
    kpi1 = run_pipeline(PipelineConfig(**base_config, batches=[1]))

    log.info("========== RUN 2: batch_1 REPEATED (idempotency check) ==========")
    kpi2 = run_pipeline(PipelineConfig(**base_config, batches=[1]))
    assert kpi1["fact_row_count"] == kpi2["fact_row_count"], "Idempotency check FAILED"
    log.info("Idempotency check PASSED: fact_sales row count unchanged (%d)", kpi2["fact_row_count"])

    log.info("========== RUN 3: batch_2 (incremental) ==========")
    kpi3 = run_pipeline(PipelineConfig(**base_config, batches=[2]))

    log.info("========== RUN 4: batch_3 (incremental) ==========")
    kpi4 = run_pipeline(PipelineConfig(**base_config, batches=[3]))

    export_csv_outputs(PipelineConfig(**base_config))

    final = kpi4
    log.info("========== FINAL KPI SUMMARY ==========")
    log.info(
        "rows_read=%d valid=%d rejected=%d duplicated=%d loaded(last run)=%d "
        "fact_row_count=%d net_sales=%.2f",
        kpi1["rows_read"] + kpi3["rows_read"] + kpi4["rows_read"],
        kpi1["rows_valid"] + kpi3["rows_valid"] + kpi4["rows_valid"],
        kpi1["rows_rejected"] + kpi3["rows_rejected"] + kpi4["rows_rejected"],
        kpi1["rows_duplicated"] + kpi3["rows_duplicated"] + kpi4["rows_duplicated"],
        kpi4["rows_loaded"],
        final["fact_row_count"],
        final["net_sales"],
    )


if __name__ == "__main__":
    main()
