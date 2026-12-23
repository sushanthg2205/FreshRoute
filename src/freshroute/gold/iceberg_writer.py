"""Create and verify FreshRoute Gold analytics Iceberg tables."""

import hashlib
from typing import Any

import pandas as pd
import pyarrow as pa
from pyiceberg.catalog import Catalog

from freshroute.gold.aggregations import (
    calculate_business_kpis,
    calculate_customer_analytics,
    calculate_daily_sales,
    calculate_delivery_performance,
    calculate_inventory_health,
    calculate_partner_performance,
    calculate_payment_analytics,
    calculate_product_performance,
    calculate_store_performance,
)
from freshroute.iceberg.catalog import (
    DEFAULT_NAMESPACE,
    ensure_namespace,
    get_catalog,
)

GOLD_HASH_PROPERTY = "freshroute.gold.sha256"
GOLD_ROWS_PROPERTY = "freshroute.gold.rows"


class GoldIcebergError(Exception):
    """Raised when Gold Iceberg processing or verification fails."""


def load_silver_datasets(
    catalog: Catalog,
) -> dict[str, pd.DataFrame]:
    """Load required Silver Iceberg tables into DataFrames."""
    datasets = [
        "customers",
        "delivery_events",
        "delivery_partners",
        "inventory",
        "order_items",
        "orders",
        "payments",
        "products",
        "refunds",
        "stores",
    ]

    results: dict[str, pd.DataFrame] = {}

    for dataset in datasets:
        identifier = (DEFAULT_NAMESPACE, dataset)

        if not catalog.table_exists(identifier):
            raise GoldIcebergError(
                f"Silver table does not exist: {DEFAULT_NAMESPACE}.{dataset}"
            )

        table = catalog.load_table(identifier)
        results[dataset] = table.scan().to_arrow().to_pandas()

    return results


def build_gold_datasets(
    silver: dict[str, pd.DataFrame],
) -> dict[str, pd.DataFrame]:
    """Calculate all nine Gold analytics datasets."""
    delivery_performance = calculate_delivery_performance(
        silver["orders"],
        silver["delivery_events"],
    )

    return {
        "gold_business_kpis": calculate_business_kpis(
            silver["orders"],
            silver["payments"],
            silver["refunds"],
        ),
        "gold_daily_sales": calculate_daily_sales(
            silver["orders"],
        ),
        "gold_product_performance": calculate_product_performance(
            silver["orders"],
            silver["order_items"],
            silver["products"],
        ),
        "gold_store_performance": calculate_store_performance(
            silver["orders"],
            silver["stores"],
        ),
        "gold_customer_analytics": calculate_customer_analytics(
            silver["orders"],
            silver["customers"],
        ),
        "gold_delivery_performance": delivery_performance,
        "gold_partner_performance": calculate_partner_performance(
            delivery_performance,
            silver["delivery_partners"],
        ),
        "gold_payment_analytics": calculate_payment_analytics(
            silver["payments"],
        ),
        "gold_inventory_health": calculate_inventory_health(
            silver["inventory"],
            silver["products"],
            silver["stores"],
        ),
    }


def _to_arrow(dataframe: pd.DataFrame) -> pa.Table:
    """Convert a Gold DataFrame to an Iceberg-compatible Arrow table."""
    table = pa.Table.from_pandas(
        dataframe,
        preserve_index=False,
    )

    for index, field in enumerate(table.schema):
        if pa.types.is_timestamp(field.type):
            if field.type.unit == "ns":
                target_type = pa.timestamp(
                    "us",
                    tz=field.type.tz,
                )
                column = table.column(index).cast(
                    target_type,
                    safe=False,
                )
                table = table.set_column(
                    index,
                    field.with_type(target_type),
                    column,
                )

    return table.replace_schema_metadata(None)


def _table_hash(table: pa.Table) -> str:
    """Calculate a fingerprint of the generated Gold dataset."""
    sink = pa.BufferOutputStream()

    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table.combine_chunks())

    return hashlib.sha256(sink.getvalue().to_pybytes()).hexdigest()


def write_gold_table(
    catalog: Catalog,
    dataset: str,
    dataframe: pd.DataFrame,
) -> dict[str, Any]:
    """Create a Gold table or verify an existing unchanged table."""
    identifier = (DEFAULT_NAMESPACE, dataset)

    source = _to_arrow(dataframe)
    fingerprint = _table_hash(source)

    if catalog.table_exists(identifier):
        table = catalog.load_table(identifier)

        if table.properties.get(GOLD_HASH_PROPERTY) != fingerprint:
            raise GoldIcebergError(
                f"Gold dataset changed: {dataset}. Existing table was not overwritten."
            )

        if table.properties.get(GOLD_ROWS_PROPERTY) != str(source.num_rows):
            raise GoldIcebergError(f"Gold row metadata mismatch: {dataset}")

        actual_rows = table.scan().to_arrow().num_rows

        if actual_rows != source.num_rows:
            raise GoldIcebergError(
                f"Gold row-count mismatch for {dataset}: "
                f"expected={source.num_rows}, actual={actual_rows}"
            )

        status = "VERIFIED_EXISTING"

    else:
        try:
            table = catalog.create_table(
                identifier=identifier,
                schema=source.schema,
                properties={
                    "format-version": "2",
                    "write.parquet.compression-codec": "snappy",
                    GOLD_HASH_PROPERTY: fingerprint,
                    GOLD_ROWS_PROPERTY: str(source.num_rows),
                },
            )

            if source.num_rows:
                table.append(source)

            actual_rows = table.scan().to_arrow().num_rows

            if actual_rows != source.num_rows:
                raise GoldIcebergError(f"Post-write row-count mismatch: {dataset}")

        except Exception as exc:
            raise GoldIcebergError(
                f"Failed to create Gold table {dataset}: {exc}. "
                "Check for a partially created table before retrying."
            ) from exc

        status = "CREATED"

    return {
        "dataset": dataset,
        "table": f"{DEFAULT_NAMESPACE}.{dataset}",
        "rows": source.num_rows,
        "columns": source.num_columns,
        "status": status,
    }


def create_gold_iceberg_tables(
    catalog: Catalog | None = None,
) -> dict[str, Any]:
    """Build and persist all Gold analytics tables."""
    active_catalog = catalog or get_catalog()

    ensure_namespace(active_catalog)

    silver = load_silver_datasets(active_catalog)
    gold = build_gold_datasets(silver)

    results = []

    for dataset, dataframe in gold.items():
        result = write_gold_table(
            active_catalog,
            dataset,
            dataframe,
        )
        results.append(result)

    return {
        "namespace": DEFAULT_NAMESPACE,
        "datasets": len(results),
        "total_rows": sum(item["rows"] for item in results),
        "created": sum(item["status"] == "CREATED" for item in results),
        "verified_existing": sum(
            item["status"] == "VERIFIED_EXISTING" for item in results
        ),
        "results": results,
    }
