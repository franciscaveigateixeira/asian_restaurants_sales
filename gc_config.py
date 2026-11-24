"""
gc_config.py - shared configuration and helpers for the Group C project
(Asian Restaurant Sales - BigDataCompany consulting prototype).

Every notebook starts with `from gc_config import *` so that table names,
storage paths and small helpers are defined in ONE place (no copy-paste of
paths across notebooks).

Storage layout (Databricks Free Edition / Unity Catalog):
    workspace.grupo_c                     <- schema (database) with all tables
    /Volumes/workspace/grupo_c/raw        <- raw CSV files uploaded by the team
    /Volumes/workspace/grupo_c/stream     <- landing zone + checkpoints for streaming
"""
import os

# --------------------------------------------------------------------------
# Environment detection: Databricks vs. a local Spark installation
# --------------------------------------------------------------------------
IS_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ or os.path.isdir("/Workspace")

CATALOG = "workspace"   # default catalog in Databricks Free Edition
SCHEMA = "grupo_c"      # our project schema

if IS_DATABRICKS:
    DB = f"{CATALOG}.{SCHEMA}"
    VOLUME_ROOT = f"/Volumes/{CATALOG}/{SCHEMA}"
else:  # local fallback (used only to test the code outside Databricks)
    DB = SCHEMA
    VOLUME_ROOT = os.environ.get("GC_LOCAL_ROOT", "/tmp/grupo_c")

RAW_DIR = f"{VOLUME_ROOT}/raw"
STREAM_DIR = f"{VOLUME_ROOT}/stream"

RESTAURANT_CSV = f"{RAW_DIR}/asian_restaurant.csv"
AIR_ROUTES_CSV = f"{RAW_DIR}/europe_air_routes.csv"

# Medallion architecture table names --------------------------------------
BRONZE_SALES = "bronze_sales"            # raw invoice lines, as ingested
BRONZE_ROUTES = "bronze_air_routes"      # raw air routes, as ingested
SILVER_SALES = "silver_sales_lines"      # cleaned + enriched invoice lines
SILVER_ROUTES = "silver_air_routes"      # cleaned air routes
GOLD_INVOICES = "gold_invoices"          # one row per invoice (order)
GOLD_DAILY = "gold_daily_sales"          # one row per day x channel
GOLD_FAMILY_DAILY = "gold_family_daily"  # one row per day x product family
GOLD_CUSTOMERS = "gold_customer_rfm"     # one row per known (delivery) customer
GOLD_PRODUCTS = "gold_products"          # product dimension with KPIs


def tbl(name: str) -> str:
    """Fully-qualified table name, e.g. tbl('gold_invoices') -> workspace.grupo_c.gold_invoices"""
    return f"{DB}.{name}"


def setup_environment(spark):
    """Create the schema and the volumes used by the project (idempotent)."""
    if IS_DATABRICKS:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
        spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.raw")
        spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.stream")
    else:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {SCHEMA}")
        os.makedirs(RAW_DIR, exist_ok=True)
        os.makedirs(STREAM_DIR, exist_ok=True)
    print(f"Environment : {'Databricks' if IS_DATABRICKS else 'local Spark'}")
    print(f"Tables in   : {DB}")
    print(f"Raw files in: {RAW_DIR}")


def save_table(df, name: str, partition_by=None):
    """Write a DataFrame as a managed table (Delta by default on Databricks),
    overwriting previous runs so every notebook is re-runnable end-to-end."""
    writer = df.write.mode("overwrite").option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.saveAsTable(tbl(name))
    n = df.sparkSession.table(tbl(name)).count()
    print(f"Saved {tbl(name):45s} {n:>10,} rows")


# --------------------------------------------------------------------------
# Plot style shared by all notebooks (consistent colours for the deck)
# --------------------------------------------------------------------------
PALETTE = {
    "primary": "#B5482F",    # chilli red
    "secondary": "#2F6F73",  # jade
    "accent": "#D9A441",     # saffron
    "grey": "#8C8C8C",
}
CHANNEL_COLORS = {"Dine-in": PALETTE["secondary"], "Delivery": PALETTE["primary"]}


def style_axes(ax, title=None, xlabel=None, ylabel=None):
    """Light, presentation-ready axes (no top/right spines)."""
    if title:
        ax.set_title(title, loc="left", fontsize=12, fontweight="bold")
    if xlabel is not None:
        ax.set_xlabel(xlabel)
    if ylabel is not None:
        ax.set_ylabel(ylabel)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.grid(axis="y", alpha=0.3)
    return ax


def quiet_logs():
    """Hide harmless library warnings (Spark Connect, MLflow, pandas) so the notebook outputs show only results.
    Real errors are still raised and shown."""
    import logging
    import warnings
    for category in (UserWarning, FutureWarning, DeprecationWarning):
        warnings.filterwarnings("ignore", category=category)
    for logger in ("py4j", "pyspark", "pyspark.sql.connect.logging", "mlflow"):
        logging.getLogger(logger).setLevel(logging.ERROR)
    os.environ.setdefault("MLFLOW_ENABLE_ARTIFACTS_PROGRESS_BAR", "false")


quiet_logs()
