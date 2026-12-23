"""Business aggregations for the FreshRoute Gold analytics layer."""

import pandas as pd


class GoldAggregationError(ValueError):
    """Raised when Gold aggregation inputs are invalid."""


def _require_columns(
    dataframe: pd.DataFrame,
    required_columns: list[str],
    dataset_name: str,
) -> None:
    """Validate that a DataFrame contains the required columns."""
    missing = sorted(set(required_columns) - set(dataframe.columns))

    if missing:
        raise GoldAggregationError(
            f"{dataset_name} is missing required columns: {missing}"
        )


def _safe_divide(numerator: float, denominator: float) -> float:
    """Divide safely, returning zero when the denominator is zero."""
    if denominator == 0:
        return 0.0

    return float(numerator / denominator)


def calculate_business_kpis(
    orders: pd.DataFrame,
    payments: pd.DataFrame,
    refunds: pd.DataFrame,
) -> pd.DataFrame:
    """Calculate overall business KPIs without multiplying joined rows."""
    _require_columns(
        orders,
        ["order_id", "order_status", "total_amount"],
        "orders",
    )
    _require_columns(
        payments,
        ["payment_id", "payment_status", "amount"],
        "payments",
    )
    _require_columns(
        refunds,
        ["refund_id", "order_id", "refund_status", "refund_amount"],
        "refunds",
    )

    if orders["order_id"].duplicated().any():
        raise GoldAggregationError("orders contains duplicate order IDs.")

    if payments["payment_id"].duplicated().any():
        raise GoldAggregationError("payments contains duplicate payment IDs.")

    if refunds["refund_id"].duplicated().any():
        raise GoldAggregationError("refunds contains duplicate refund IDs.")

    delivered = orders[orders["order_status"] == "DELIVERED"]
    cancelled = orders[orders["order_status"] == "CANCELLED"]

    processed_refunds = refunds[refunds["refund_status"] == "PROCESSED"]

    delivered_order_ids = set(delivered["order_id"])

    delivered_refund_amount = processed_refunds.loc[
        processed_refunds["order_id"].isin(delivered_order_ids),
        "refund_amount",
    ].sum()

    gross_revenue = float(delivered["total_amount"].sum())
    total_orders = len(orders)
    delivered_orders = len(delivered)

    successful_payments = payments[payments["payment_status"] == "SUCCESS"]

    kpis = {
        "total_orders": total_orders,
        "delivered_orders": delivered_orders,
        "cancelled_orders": len(cancelled),
        "processing_orders": int((orders["order_status"] == "PROCESSING").sum()),
        "out_for_delivery_orders": int(
            (orders["order_status"] == "OUT_FOR_DELIVERY").sum()
        ),
        "gross_delivered_revenue": gross_revenue,
        "average_order_value": _safe_divide(
            gross_revenue,
            delivered_orders,
        ),
        "cancellation_rate_pct": _safe_divide(
            len(cancelled) * 100,
            total_orders,
        ),
        "delivery_completion_rate_pct": _safe_divide(
            delivered_orders * 100,
            total_orders,
        ),
        "total_payments": len(payments),
        "successful_payments": len(successful_payments),
        "payment_success_rate_pct": _safe_divide(
            len(successful_payments) * 100,
            len(payments),
        ),
        "processed_refund_count": len(processed_refunds),
        "processed_refund_amount": float(processed_refunds["refund_amount"].sum()),
        "delivered_order_refund_amount": float(delivered_refund_amount),
        "net_delivered_revenue": (gross_revenue - float(delivered_refund_amount)),
    }

    return pd.DataFrame([kpis])


def calculate_daily_sales(orders: pd.DataFrame) -> pd.DataFrame:
    """Calculate daily order and revenue metrics."""
    _require_columns(
        orders,
        [
            "order_id",
            "order_timestamp",
            "order_status",
            "total_amount",
        ],
        "orders",
    )

    dataframe = orders.copy()

    dataframe["order_timestamp"] = pd.to_datetime(
        dataframe["order_timestamp"],
        utc=True,
        errors="coerce",
    )

    if dataframe["order_timestamp"].isna().any():
        raise GoldAggregationError("orders contains invalid order timestamps.")

    dataframe["order_date"] = dataframe["order_timestamp"].dt.date

    dataframe["delivered_revenue"] = dataframe["total_amount"].where(
        dataframe["order_status"] == "DELIVERED",
        0.0,
    )

    dataframe["delivered_flag"] = (dataframe["order_status"] == "DELIVERED").astype(
        "int64"
    )

    dataframe["cancelled_flag"] = (dataframe["order_status"] == "CANCELLED").astype(
        "int64"
    )

    result = dataframe.groupby("order_date", as_index=False).agg(
        total_orders=("order_id", "count"),
        delivered_orders=("delivered_flag", "sum"),
        cancelled_orders=("cancelled_flag", "sum"),
        gross_delivered_revenue=("delivered_revenue", "sum"),
    )

    result["average_order_value"] = (
        result["gross_delivered_revenue"]
        .div(result["delivered_orders"].where(result["delivered_orders"] != 0))
        .fillna(0.0)
    )

    result["cancellation_rate_pct"] = (
        result["cancelled_orders"]
        .div(result["total_orders"].where(result["total_orders"] != 0))
        .mul(100)
        .fillna(0.0)
    )

    return result.sort_values("order_date").reset_index(drop=True)


def calculate_product_performance(
    orders: pd.DataFrame,
    order_items: pd.DataFrame,
    products: pd.DataFrame,
) -> pd.DataFrame:
    """Calculate delivered product sales and category performance."""
    _require_columns(
        orders,
        ["order_id", "order_status"],
        "orders",
    )
    _require_columns(
        order_items,
        ["order_id", "product_id", "quantity", "line_total"],
        "order_items",
    )
    _require_columns(
        products,
        ["product_id", "product_name", "category", "brand"],
        "products",
    )

    if products["product_id"].duplicated().any():
        raise GoldAggregationError("products contains duplicate product IDs.")

    delivered_order_ids = orders.loc[
        orders["order_status"] == "DELIVERED",
        "order_id",
    ]

    delivered_items = order_items[order_items["order_id"].isin(delivered_order_ids)]

    result = delivered_items.merge(
        products[["product_id", "product_name", "category", "brand"]],
        on="product_id",
        how="left",
        validate="many_to_one",
    )

    if result["product_name"].isna().any():
        raise GoldAggregationError("Some order items reference unknown products.")

    result = result.groupby(
        ["product_id", "product_name", "category", "brand"],
        as_index=False,
    ).agg(
        units_sold=("quantity", "sum"),
        product_revenue=("line_total", "sum"),
        order_count=("order_id", "nunique"),
    )

    return result.sort_values(
        "product_revenue",
        ascending=False,
    ).reset_index(drop=True)


def calculate_store_performance(
    orders: pd.DataFrame,
    stores: pd.DataFrame,
) -> pd.DataFrame:
    """Calculate delivered sales performance by store."""
    _require_columns(
        orders,
        ["order_id", "store_id", "order_status", "total_amount"],
        "orders",
    )
    _require_columns(
        stores,
        ["store_id", "store_name", "city", "store_type"],
        "stores",
    )

    if stores["store_id"].duplicated().any():
        raise GoldAggregationError("stores contains duplicate store IDs.")

    delivered = orders[orders["order_status"] == "DELIVERED"]

    result = delivered.merge(
        stores[["store_id", "store_name", "city", "store_type"]],
        on="store_id",
        how="left",
        validate="many_to_one",
    )

    if result["store_name"].isna().any():
        raise GoldAggregationError("Some orders reference unknown stores.")

    result = result.groupby(
        ["store_id", "store_name", "city", "store_type"],
        as_index=False,
    ).agg(
        delivered_orders=("order_id", "nunique"),
        gross_delivered_revenue=("total_amount", "sum"),
    )

    result["average_order_value"] = (
        result["gross_delivered_revenue"] / result["delivered_orders"].replace(0, pd.NA)
    ).fillna(0.0)

    return result.sort_values(
        "gross_delivered_revenue",
        ascending=False,
    ).reset_index(drop=True)


def calculate_customer_analytics(
    orders: pd.DataFrame,
    customers: pd.DataFrame,
) -> pd.DataFrame:
    """Calculate customer-level delivered order and spending metrics."""
    _require_columns(
        orders,
        ["order_id", "customer_id", "order_status", "total_amount"],
        "orders",
    )
    _require_columns(
        customers,
        ["customer_id", "customer_name", "customer_segment", "city"],
        "customers",
    )

    if customers["customer_id"].duplicated().any():
        raise GoldAggregationError("customers contains duplicate customer IDs.")

    delivered = orders[orders["order_status"] == "DELIVERED"]

    result = delivered.merge(
        customers[["customer_id", "customer_name", "customer_segment", "city"]],
        on="customer_id",
        how="left",
        validate="many_to_one",
    )

    if result["customer_name"].isna().any():
        raise GoldAggregationError("Some orders reference unknown customers.")

    result = result.groupby(
        [
            "customer_id",
            "customer_name",
            "customer_segment",
            "city",
        ],
        as_index=False,
    ).agg(
        delivered_orders=("order_id", "nunique"),
        total_spend=("total_amount", "sum"),
    )

    result["average_order_value"] = result["total_spend"] / result["delivered_orders"]

    return result.sort_values(
        "total_spend",
        ascending=False,
    ).reset_index(drop=True)


def calculate_delivery_performance(
    orders: pd.DataFrame,
    delivery_events: pd.DataFrame,
) -> pd.DataFrame:
    """Calculate completed delivery duration for each delivered order."""
    _require_columns(
        orders,
        ["order_id", "order_status", "partner_id"],
        "orders",
    )
    _require_columns(
        delivery_events,
        ["order_id", "event_type", "event_timestamp"],
        "delivery_events",
    )

    delivered_orders = orders[orders["order_status"] == "DELIVERED"][
        ["order_id", "partner_id"]
    ].copy()

    if delivered_orders["order_id"].duplicated().any():
        raise GoldAggregationError("Delivered orders contains duplicate order IDs.")

    events = delivery_events.copy()
    events["event_timestamp"] = pd.to_datetime(
        events["event_timestamp"],
        utc=True,
        errors="coerce",
    )

    if events["event_timestamp"].isna().any():
        raise GoldAggregationError("Delivery events contains invalid timestamps.")

    placed = (
        events[events["event_type"] == "ORDER_PLACED"]
        .groupby("order_id")["event_timestamp"]
        .min()
        .rename("order_placed_at")
    )

    delivered = (
        events[events["event_type"] == "DELIVERED"]
        .groupby("order_id")["event_timestamp"]
        .min()
        .rename("delivered_at")
    )

    result = delivered_orders.merge(
        placed,
        on="order_id",
        how="left",
        validate="one_to_one",
    )

    result = result.merge(
        delivered,
        on="order_id",
        how="left",
        validate="one_to_one",
    )

    if result[["order_placed_at", "delivered_at"]].isna().any().any():
        raise GoldAggregationError(
            "A delivered order is missing its placement or delivery event."
        )

    result["delivery_duration_minutes"] = (
        result["delivered_at"] - result["order_placed_at"]
    ).dt.total_seconds() / 60

    if (result["delivery_duration_minutes"] < 0).any():
        raise GoldAggregationError("Delivery timestamps produce a negative duration.")

    result["delivery_date"] = result["delivered_at"].dt.date

    return result.sort_values("delivered_at").reset_index(drop=True)


def calculate_partner_performance(
    delivery_performance: pd.DataFrame,
    partners: pd.DataFrame,
) -> pd.DataFrame:
    """Calculate delivery volume and duration by delivery partner."""
    _require_columns(
        delivery_performance,
        [
            "order_id",
            "partner_id",
            "delivery_duration_minutes",
        ],
        "delivery_performance",
    )
    _require_columns(
        partners,
        [
            "partner_id",
            "partner_name",
            "vehicle_type",
            "employment_type",
        ],
        "delivery_partners",
    )

    if partners["partner_id"].duplicated().any():
        raise GoldAggregationError("delivery_partners contains duplicate partner IDs.")

    assigned = delivery_performance.dropna(subset=["partner_id"])

    result = assigned.merge(
        partners[
            [
                "partner_id",
                "partner_name",
                "vehicle_type",
                "employment_type",
            ]
        ],
        on="partner_id",
        how="left",
        validate="many_to_one",
    )

    if result["partner_name"].isna().any():
        raise GoldAggregationError("Some delivery records reference unknown partners.")

    result = result.groupby(
        [
            "partner_id",
            "partner_name",
            "vehicle_type",
            "employment_type",
        ],
        as_index=False,
    ).agg(
        completed_deliveries=("order_id", "nunique"),
        average_delivery_duration_minutes=(
            "delivery_duration_minutes",
            "mean",
        ),
    )

    return result.sort_values(
        "completed_deliveries",
        ascending=False,
    ).reset_index(drop=True)


def calculate_payment_analytics(
    payments: pd.DataFrame,
) -> pd.DataFrame:
    """Summarize payment volume and amounts by status and method."""
    _require_columns(
        payments,
        [
            "payment_id",
            "payment_status",
            "payment_method",
            "currency",
            "amount",
        ],
        "payments",
    )

    if payments["payment_id"].duplicated().any():
        raise GoldAggregationError("payments contains duplicate payment IDs.")

    result = payments.groupby(
        ["payment_status", "payment_method", "currency"],
        as_index=False,
        dropna=False,
    ).agg(
        payment_count=("payment_id", "nunique"),
        total_payment_amount=("amount", "sum"),
        average_payment_amount=("amount", "mean"),
    )

    return result.sort_values(["payment_status", "payment_method"]).reset_index(
        drop=True
    )


def calculate_inventory_health(
    inventory: pd.DataFrame,
    products: pd.DataFrame,
    stores: pd.DataFrame,
) -> pd.DataFrame:
    """Identify inventory levels and products requiring replenishment."""
    _require_columns(
        inventory,
        [
            "inventory_id",
            "store_id",
            "product_id",
            "available_quantity",
            "reserved_quantity",
            "reorder_level",
        ],
        "inventory",
    )
    _require_columns(
        products,
        ["product_id", "product_name", "category", "brand"],
        "products",
    )
    _require_columns(
        stores,
        ["store_id", "store_name", "city"],
        "stores",
    )

    if inventory["inventory_id"].duplicated().any():
        raise GoldAggregationError("inventory contains duplicate inventory IDs.")

    if products["product_id"].duplicated().any():
        raise GoldAggregationError("products contains duplicate product IDs.")

    if stores["store_id"].duplicated().any():
        raise GoldAggregationError("stores contains duplicate store IDs.")

    result = inventory.merge(
        products[["product_id", "product_name", "category", "brand"]],
        on="product_id",
        how="left",
        validate="many_to_one",
    )

    result = result.merge(
        stores[["store_id", "store_name", "city"]],
        on="store_id",
        how="left",
        validate="many_to_one",
    )

    if result[["product_name", "store_name"]].isna().any().any():
        raise GoldAggregationError(
            "Inventory contains unknown product or store references."
        )

    result["is_low_stock"] = result["available_quantity"] <= result["reorder_level"]

    result["reorder_quantity"] = (
        result["reorder_level"] - result["available_quantity"]
    ).clip(lower=0)

    return result.sort_values(
        ["is_low_stock", "reorder_quantity"],
        ascending=[False, False],
    ).reset_index(drop=True)
