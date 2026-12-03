"""Create Unity Catalog schemas and track only ones deploy actually created.

Cleanup must not ``DROP SCHEMA … CASCADE`` a pre-existing customer schema that
``CREATE SCHEMA IF NOT EXISTS`` reused. Call ``ensure_schema`` at every deploy
create site; destroy drops only resource type ``schemas`` from uc_state.
"""

from __future__ import annotations

from typing import Any, Optional

from uc_ident import uc


def schema_exists(spark: Any, catalog: str, schema: str) -> bool:
    try:
        spark.sql(f"DESCRIBE SCHEMA {uc(catalog, schema)}")
        return True
    except Exception as e:
        msg = str(e).lower()
        if any(
            s in msg
            for s in (
                "not found",
                "not_found",
                "does not exist",
                "cannot find",
                "cannot be found",
                "unknown schema",
                "no such",
            )
        ):
            return False
        # Permissions / transient errors: do not treat as missing (would
        # incorrectly CREATE + track a customer's existing schema).
        raise


def ensure_schema(
    spark: Any,
    catalog: str,
    schema: str,
    *,
    track_catalog: Optional[str] = None,
    comment: Optional[str] = None,
) -> bool:
    """Create ``catalog.schema`` if missing.

    Returns True when this call created the schema. Newly created schemas are
    recorded in uc_state (resource type ``schemas``) under ``track_catalog``
    (defaults to ``catalog``) so cleanup drops only what deploy created.
    """
    if schema_exists(spark, catalog, schema):
        return False

    comment_sql = ""
    if comment:
        comment_sql = f" COMMENT '{comment.replace(chr(39), chr(39) + chr(39))}'"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {uc(catalog, schema)}{comment_sql}")

    state_catalog = track_catalog or catalog
    from uc_state import add

    add(
        state_catalog,
        "schemas",
        {
            "name": schema,
            "full_name": f"{catalog}.{schema}",
            "catalog": catalog,
        },
    )
    return True
