"""Unit tests for Gold business reconciliation."""

import pandas as pd
import pytest

from freshroute.gold.reconciliation import reconcile_gold


@pytest.fixture
def datasets():
    """Create small, internally consistent Silver and Gold datasets."""
    silver = {
        "orders": pd.DataFrame(
            {
                "order_id": [1, 2, 3],
                "order_status": ["DELIVERED", "DELIVERED", "CANCELLED"],
                "total_amount": [100.0, 200.0, 50.0],
                "partner_id": [10, 10, None],
            }
        ),
        "payments": pd.DataFrame(
            {
                "payment_status": ["SUCCESS", "SUCCESS", "FAILED"],
                "amount": [100.0, 200.0, 50.0],
            }
        ),
        "refunds": pd.DataFrame(
            {
                "order_id": [1, 3],
                "refund_status": ["PROCESSED", "PENDING"],
                "refund_amount": [20.0, 10.0],
            }
        ),
        "order_items": pd.DataFrame(
            {
                "order_id": [1, 2, 3],
                "quantity": [2, 4, 1],
                "line_total": [100.0, 200.0, 50.0],
            }
        ),
        "inventory": pd.DataFrame(
            {
                "available_quantity": [3, 10],
                "reorder_level": [5, 5],
            }
        ),
    }

    gold = {
        "gold_business_kpis": pd.DataFrame(
            [
                {
                    "total_orders": 3,
                    "delivered_orders": 2,
                    "cancelled_orders": 1,
                    "processing_orders": 0,
                    "out_for_delivery_orders": 0,
                    "gross_delivered_revenue": 300.0,
                    "average_order_value": 150.0,
                    "cancellation_rate_pct": 100 / 3,
                    "delivery_completion_rate_pct": 200 / 3,
                    "total_payments": 3,
                    "successful_payments": 2,
                    "payment_success_rate_pct": 200 / 3,
                    "processed_refund_count": 1,
                    "processed_refund_amount": 20.0,
                    "delivered_order_refund_amount": 20.0,
                    "net_delivered_revenue": 280.0,
                }
            ]
        ),
        "gold_daily_sales": pd.DataFrame(
            [
                {
                    "total_orders": 3,
                    "delivered_orders": 2,
                    "gross_delivered_revenue": 300.0,
                }
            ]
        ),
        "gold_store_performance": pd.DataFrame(
            [{"delivered_orders": 2, "gross_delivered_revenue": 300.0}]
        ),
        "gold_customer_analytics": pd.DataFrame(
            [{"delivered_orders": 2, "total_spend": 300.0}]
        ),
        "gold_product_performance": pd.DataFrame(
            [{"units_sold": 6, "product_revenue": 300.0}]
        ),
        "gold_delivery_performance": pd.DataFrame(
            {
                "order_id": [1, 2],
                "delivery_duration_minutes": [30.0, 45.0],
            }
        ),
        "gold_partner_performance": pd.DataFrame([{"completed_deliveries": 2}]),
        "gold_payment_analytics": pd.DataFrame(
            [{"payment_count": 3, "total_payment_amount": 350.0}]
        ),
        "gold_inventory_health": pd.DataFrame(
            {
                "is_low_stock": [True, False],
                "reorder_quantity": [2, 0],
            }
        ),
    }

    return silver, gold


def failed_checks(silver, gold):
    """Return the names of failed reconciliation checks."""
    return {
        result["check"]
        for result in reconcile_gold(silver, gold)
        if not result["passed"]
    }


def test_valid_datasets_pass_all_checks(datasets):
    silver, gold = datasets

    checks = reconcile_gold(silver, gold)

    assert len(checks) == 35
    assert all(result["passed"] for result in checks)


@pytest.mark.parametrize(
    ("column", "incorrect_value", "check_name"),
    [
        ("total_orders", 4, "Total orders"),
        ("delivered_orders", 1, "Orders: DELIVERED"),
        ("gross_delivered_revenue", 500.0, "Gross delivered revenue"),
        ("average_order_value", 200.0, "Average order value"),
        ("net_delivered_revenue", 300.0, "Net delivered revenue"),
        ("processed_refund_count", 2, "Processed refund count"),
        ("processed_refund_amount", 50.0, "Processed refund amount"),
        ("payment_success_rate_pct", 100.0, "Payment success rate"),
    ],
)
def test_incorrect_business_kpis_are_detected(
    datasets, column, incorrect_value, check_name
):
    silver, gold = datasets
    gold["gold_business_kpis"].loc[0, column] = incorrect_value

    assert check_name in failed_checks(silver, gold)


def test_missing_delivery_record_is_detected(datasets):
    silver, gold = datasets
    gold["gold_delivery_performance"] = (
        gold["gold_delivery_performance"].iloc[:1].copy()
    )

    failures = failed_checks(silver, gold)

    assert "Delivery records" in failures
    assert "Unique delivered order IDs" in failures
    assert "Delivered order ID overlap" in failures


def test_duplicate_delivery_order_id_is_detected(datasets):
    silver, gold = datasets
    gold["gold_delivery_performance"].loc[1, "order_id"] = 1

    failures = failed_checks(silver, gold)

    assert "Unique delivered order IDs" in failures


def test_unexpected_delivery_order_id_is_detected(datasets):
    silver, gold = datasets
    gold["gold_delivery_performance"].loc[1, "order_id"] = 999

    assert "Delivered order ID overlap" in failed_checks(silver, gold)


def test_negative_delivery_duration_is_detected(datasets):
    silver, gold = datasets
    gold["gold_delivery_performance"].loc[0, "delivery_duration_minutes"] = -5

    assert "Negative delivery durations" in failed_checks(silver, gold)


@pytest.mark.parametrize(
    ("table", "column", "incorrect_value", "check_name"),
    [
        ("gold_daily_sales", "total_orders", 2, "Daily total orders"),
        (
            "gold_store_performance",
            "gross_delivered_revenue",
            250.0,
            "Store gross revenue",
        ),
        (
            "gold_customer_analytics",
            "total_spend",
            250.0,
            "Customer total spend",
        ),
        (
            "gold_product_performance",
            "units_sold",
            5,
            "Product units sold",
        ),
        (
            "gold_product_performance",
            "product_revenue",
            250.0,
            "Product line revenue",
        ),
        (
            "gold_partner_performance",
            "completed_deliveries",
            1,
            "Partner completed deliveries",
        ),
        (
            "gold_payment_analytics",
            "payment_count",
            2,
            "Payment analytics count",
        ),
        (
            "gold_payment_analytics",
            "total_payment_amount",
            300.0,
            "Payment analytics amount",
        ),
        (
            "gold_inventory_health",
            "reorder_quantity",
            10,
            "Reorder quantity",
        ),
    ],
)
def test_incorrect_aggregate_values_are_detected(
    datasets, table, column, incorrect_value, check_name
):
    silver, gold = datasets
    gold[table].loc[0, column] = incorrect_value

    assert check_name in failed_checks(silver, gold)


def test_incorrect_low_stock_count_is_detected(datasets):
    silver, gold = datasets
    gold["gold_inventory_health"].loc[0, "is_low_stock"] = False

    assert "Low-stock records" in failed_checks(silver, gold)


def test_missing_inventory_record_is_detected(datasets):
    silver, gold = datasets
    gold["gold_inventory_health"] = gold["gold_inventory_health"].iloc[:1].copy()

    assert "Inventory records" in failed_checks(silver, gold)


@pytest.mark.parametrize("row_count", [0, 2])
def test_business_kpi_table_requires_exactly_one_row(datasets, row_count):

    silver, gold = datasets
    kpi = gold["gold_business_kpis"]

    if row_count == 0:
        gold["gold_business_kpis"] = kpi.iloc[:0].copy()
    else:
        gold["gold_business_kpis"] = pd.concat(
            [kpi] * row_count,
            ignore_index=True,
        )

    with pytest.raises(ValueError, match="exactly one row"):
        reconcile_gold(silver, gold)


def test_reconciliation_does_not_modify_inputs(datasets):
    silver, gold = datasets

    silver_before = {key: df.copy(deep=True) for key, df in silver.items()}
    gold_before = {key: df.copy(deep=True) for key, df in gold.items()}

    reconcile_gold(silver, gold)

    for key in silver:
        pd.testing.assert_frame_equal(silver[key], silver_before[key])

    for key in gold:
        pd.testing.assert_frame_equal(gold[key], gold_before[key])
