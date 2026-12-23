"""Read-only reconciliation of Silver and Gold analytics."""

from math import isclose

import pandas as pd


def reconcile_gold(
    silver: dict[str, pd.DataFrame],
    gold: dict[str, pd.DataFrame],
) -> list[dict]:
    """Compare persisted Gold metrics against Silver source records."""
    checks = []

    def check(name: str, expected: float, actual: float) -> None:
        passed = isclose(
            float(expected),
            float(actual),
            rel_tol=1e-9,
            abs_tol=0.01,
        )
        checks.append(
            {
                "check": name,
                "expected": expected,
                "actual": actual,
                "passed": passed,
            }
        )

    kpi_table = gold["gold_business_kpis"]

    if len(kpi_table) != 1:
        raise ValueError("Business KPI table must contain exactly one row.")

    kpi = kpi_table.iloc[0]
    orders = silver["orders"]
    payments = silver["payments"]
    refunds = silver["refunds"]

    delivered = orders.loc[orders["order_status"] == "DELIVERED"]
    processed = refunds.loc[refunds["refund_status"] == "PROCESSED"]

    gross = float(delivered["total_amount"].sum())
    delivered_refunds = float(
        processed.loc[
            processed["order_id"].isin(delivered["order_id"]),
            "refund_amount",
        ].sum()
    )

    def rate(numerator: float, denominator: int) -> float:
        return numerator / denominator if denominator else 0.0

    # Business KPIs
    check("Total orders", len(orders), kpi["total_orders"])

    for status, column in (
        ("DELIVERED", "delivered_orders"),
        ("CANCELLED", "cancelled_orders"),
        ("PROCESSING", "processing_orders"),
        ("OUT_FOR_DELIVERY", "out_for_delivery_orders"),
    ):
        count = int((orders["order_status"] == status).sum())
        check(f"Orders: {status}", count, kpi[column])

    check("Gross delivered revenue", gross, kpi["gross_delivered_revenue"])
    check(
        "Average order value",
        rate(gross, len(delivered)),
        kpi["average_order_value"],
    )
    check(
        "Cancellation rate",
        rate(int((orders["order_status"] == "CANCELLED").sum()) * 100, len(orders)),
        kpi["cancellation_rate_pct"],
    )
    check(
        "Delivery completion rate",
        rate(len(delivered) * 100, len(orders)),
        kpi["delivery_completion_rate_pct"],
    )

    # Payments and refunds
    successful = int((payments["payment_status"] == "SUCCESS").sum())

    check("Total payments", len(payments), kpi["total_payments"])
    check("Successful payments", successful, kpi["successful_payments"])
    check(
        "Payment success rate",
        rate(successful * 100, len(payments)),
        kpi["payment_success_rate_pct"],
    )
    check("Processed refund count", len(processed), kpi["processed_refund_count"])
    check(
        "Processed refund amount",
        processed["refund_amount"].sum(),
        kpi["processed_refund_amount"],
    )
    check(
        "Delivered order refunds",
        delivered_refunds,
        kpi["delivered_order_refund_amount"],
    )
    check(
        "Net delivered revenue",
        gross - delivered_refunds,
        kpi["net_delivered_revenue"],
    )

    # Daily, store and customer aggregates
    daily = gold["gold_daily_sales"]
    stores = gold["gold_store_performance"]
    customers = gold["gold_customer_analytics"]

    check("Daily total orders", len(orders), daily["total_orders"].sum())
    check("Daily delivered orders", len(delivered), daily["delivered_orders"].sum())
    check("Daily gross revenue", gross, daily["gross_delivered_revenue"].sum())

    check("Store delivered orders", len(delivered), stores["delivered_orders"].sum())
    check("Store gross revenue", gross, stores["gross_delivered_revenue"].sum())

    check(
        "Customer delivered orders",
        len(delivered),
        customers["delivered_orders"].sum(),
    )
    check("Customer total spend", gross, customers["total_spend"].sum())

    # Product performance
    items = silver["order_items"]
    delivered_items = items.loc[items["order_id"].isin(delivered["order_id"])]
    products = gold["gold_product_performance"]

    check(
        "Product units sold",
        delivered_items["quantity"].sum(),
        products["units_sold"].sum(),
    )
    check(
        "Product line revenue",
        delivered_items["line_total"].sum(),
        products["product_revenue"].sum(),
    )

    # Delivery and partner performance
    delivery = gold["gold_delivery_performance"]
    partners = gold["gold_partner_performance"]

    check("Delivery records", len(delivered), len(delivery))
    check(
        "Unique delivered order IDs",
        len(delivered),
        delivery["order_id"].nunique(),
    )
    check(
        "Delivered order ID overlap",
        len(delivered),
        delivery["order_id"].isin(delivered["order_id"]).sum(),
    )
    check(
        "Negative delivery durations",
        0,
        (delivery["delivery_duration_minutes"] < 0).sum(),
    )
    check(
        "Partner completed deliveries",
        delivered["partner_id"].notna().sum(),
        partners["completed_deliveries"].sum(),
    )

    # Payment analytics
    payment_gold = gold["gold_payment_analytics"]

    check("Payment analytics count", len(payments), payment_gold["payment_count"].sum())
    check(
        "Payment analytics amount",
        payments["amount"].sum(),
        payment_gold["total_payment_amount"].sum(),
    )

    # Inventory health
    inventory = silver["inventory"]
    inventory_gold = gold["gold_inventory_health"]

    expected_low_stock = inventory["available_quantity"] <= inventory["reorder_level"]
    expected_reorder = (
        inventory["reorder_level"] - inventory["available_quantity"]
    ).clip(lower=0)

    check("Inventory records", len(inventory), len(inventory_gold))
    check(
        "Low-stock records",
        expected_low_stock.sum(),
        inventory_gold["is_low_stock"].sum(),
    )
    check(
        "Reorder quantity",
        expected_reorder.sum(),
        inventory_gold["reorder_quantity"].sum(),
    )

    return checks
