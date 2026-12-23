"""Integration tests for FreshRoute dashboard data access."""

import pandas as pd
import pytest
from dashboard.data_access import (
    GOLD_TABLES,
    load_gold_table,
)

EXPECTED_ROW_COUNTS = {
    "gold_business_kpis": 1,
    "gold_daily_sales": 699,
    "gold_product_performance": 5000,
    "gold_store_performance": 100,
    "gold_customer_analytics": 9211,
    "gold_delivery_performance": 25159,
    "gold_partner_performance": 1000,
    "gold_payment_analytics": 15,
    "gold_inventory_health": 20000,
}


def test_dashboard_has_nine_gold_tables():
    """Verify that all nine Gold tables are registered."""
    assert len(GOLD_TABLES) == 9
    assert set(GOLD_TABLES.values()) == set(EXPECTED_ROW_COUNTS)


@pytest.mark.parametrize(
    ("table_name", "expected_rows"),
    EXPECTED_ROW_COUNTS.items(),
)
def test_gold_table_loads_with_expected_rows(
    table_name,
    expected_rows,
):
    """Verify that each Gold table loads with its expected row count."""
    dataframe = load_gold_table(table_name)

    assert isinstance(dataframe, pd.DataFrame)
    assert len(dataframe) == expected_rows
    assert len(dataframe.columns) > 0


def test_business_kpi_table_has_one_record():
    """Verify that the executive KPI table has exactly one record."""
    dataframe = load_gold_table("gold_business_kpis")

    assert len(dataframe) == 1

    required_columns = {
        "total_orders",
        "delivered_orders",
        "net_delivered_revenue",
        "average_order_value",
        "payment_success_rate_pct",
    }

    assert required_columns.issubset(dataframe.columns)


def test_inventory_table_has_low_stock_flag():
    """Verify that inventory data contains its low-stock indicator."""
    dataframe = load_gold_table("gold_inventory_health")

    assert "is_low_stock" in dataframe.columns
    assert dataframe["is_low_stock"].notna().any()


def test_delivery_table_has_duration_column():
    """Verify that delivery analytics contains delivery duration."""
    dataframe = load_gold_table("gold_delivery_performance")

    assert "delivery_duration_minutes" in dataframe.columns
    assert dataframe["delivery_duration_minutes"].notna().any()


def test_unknown_gold_table_is_rejected():
    """Verify that unknown table names cannot be loaded."""
    with pytest.raises(ValueError, match="Unknown Gold table"):
        load_gold_table("unknown_table")
