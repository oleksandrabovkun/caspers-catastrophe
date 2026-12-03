"""Enable Unity Catalog-managed Delta commits on tables created by Casper's stages.

See: https://docs.databricks.com/aws/en/tables/features/catalog-commits

Used by stages/catalog_commits.ipynb. Callers must pass the demo's own table
names — never scan a whole schema. ``delta.feature.catalogManaged`` is a Delta
protocol upgrade that is hard to undo and can break older readers of any
pre-existing customer table that happens to share the schema.

Catalog commits apply to managed/external Delta tables only — not views,
materialized views, streaming tables, or DLT materialization backing tables.
"""

from status import ok, reuse, warn

CATALOG_COMMITS_PROPERTY = "delta.feature.catalogManaged"
CATALOG_COMMITS_VALUE = "supported"

# Tables this demo creates (metadata / orders). Keep in sync with
# stages/catastrophe_command.ipynb and stages/catastrophe_history.ipynb.
DEMO_METADATA_TABLES = (
    "catastrophe_kitchens",
    "kitchen_inventory",
    "menu_availability",
    "demo_active_city",
)
DEMO_ORDERS_TABLES = (
    "bronze_hist_orders",
    "bronze_hist_refunds",
)


def _already_enabled(spark, table: str) -> bool:
    try:
        from uc_ident import uc
        detail = spark.sql(f"DESCRIBE DETAIL {uc(table)}").collect()[0]
    except Exception:
        return False
    features = detail.asDict().get("tableFeatures") or []
    return "catalogManaged" in features


def enable_catalog_commits(spark, *tables: str) -> None:
    """ALTER TABLE … SET TBLPROPERTIES for catalog commits (idempotent per table)."""
    for table in tables:
        if _already_enabled(spark, table):
            reuse(f"{table}: catalog commits already enabled")
            continue
        try:
            from uc_ident import uc
            spark.sql(
                f"ALTER TABLE {uc(table)} SET TBLPROPERTIES "
                f"('{CATALOG_COMMITS_PROPERTY}' = '{CATALOG_COMMITS_VALUE}')"
            )
            ok(f"{table}: catalog commits enabled")
        except Exception as exc:
            warn(f"{table}: could not enable catalog commits — {exc}")
