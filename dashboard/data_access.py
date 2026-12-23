"""Read FreshRoute Gold tables from the local Apache Iceberg catalog."""

import sys
from pathlib import Path

import pandas as pd
import streamlit as st

# Make the src directory importable when Streamlit runs from the project root.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
SOURCE_ROOT = PROJECT_ROOT / "src"

if str(SOURCE_ROOT) not in sys.path:
    sys.path.insert(0, str(SOURCE_ROOT))

from freshroute.iceberg.catalog import DEFAULT_NAMESPACE, get_catalog  # noqa: E402

GOLD_TABLES = {
    "Business KPIs": "gold_business_kpis",
    "Daily Sales": "gold_daily_sales",
    "Product Performance": "gold_product_performance",
    "Store Performance": "gold_store_performance",
    "Customer Analytics": "gold_customer_analytics",
    "Delivery Performance": "gold_delivery_performance",
    "Partner Performance": "gold_partner_performance",
    "Payment Analytics": "gold_payment_analytics",
    "Inventory Health": "gold_inventory_health",
}


@st.cache_resource
def get_iceberg_catalog():
    """Return a cached connection to the FreshRoute Iceberg catalog."""
    return get_catalog()


@st.cache_data(ttl=60, show_spinner=False)
def load_gold_table(table_name: str) -> pd.DataFrame:
    """Load one Gold Iceberg table into a pandas DataFrame."""
    if table_name not in GOLD_TABLES.values():
        raise ValueError(f"Unknown Gold table: {table_name}")

    catalog = get_iceberg_catalog()
    identifier = (DEFAULT_NAMESPACE, table_name)

    try:
        table = catalog.load_table(identifier)
        arrow_table = table.scan().to_arrow()
        return arrow_table.to_pandas()
    except Exception as exc:
        raise RuntimeError(
            f"Could not load Iceberg table '{table_name}'. "
            "Check that the Gold pipeline has completed successfully."
        ) from exc


def load_all_gold_tables() -> dict[str, pd.DataFrame]:
    """Load all available FreshRoute Gold tables."""
    datasets = {}

    for display_name, table_name in GOLD_TABLES.items():
        datasets[display_name] = load_gold_table(table_name)

    return datasets


def clear_dashboard_cache() -> None:
    """Clear cached Gold data and catalog resources."""
    load_gold_table.clear()
    get_iceberg_catalog.clear()
