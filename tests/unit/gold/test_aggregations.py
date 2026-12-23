import pandas as pd
import pytest

from freshroute.gold.aggregations import (
    GoldAggregationError,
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


@pytest.fixture
def orders():
    return pd.DataFrame(
        [
            {
                "order_id": "O1",
                "customer_id": "C1",
                "store_id": "S1",
                "partner_id": "P1",
                "order_timestamp": "2026-01-01T10:00:00Z",
                "order_status": "DELIVERED",
                "total_amount": 120.0,
                "currency": "INR",
            },
            {
                "order_id": "O2",
                "customer_id": "C2",
                "store_id": "S1",
                "partner_id": "P1",
                "order_timestamp": "2026-01-01T11:00:00Z",
                "order_status": "DELIVERED",
                "total_amount": 180.0,
                "currency": "INR",
            },
            {
                "order_id": "O3",
                "customer_id": "C1",
                "store_id": "S2",
                "partner_id": None,
                "order_timestamp": "2026-01-02T10:00:00Z",
                "order_status": "CANCELLED",
                "total_amount": 50.0,
                "currency": "INR",
            },
            {
                "order_id": "O4",
                "customer_id": "C2",
                "store_id": "S2",
                "partner_id": "P2",
                "order_timestamp": "2026-01-02T12:00:00Z",
                "order_status": "PROCESSING",
                "total_amount": 90.0,
                "currency": "INR",
            },
        ]
    )


@pytest.fixture
def payments():
    return pd.DataFrame(
        [
            {
                "payment_id": "PAY1",
                "order_id": "O1",
                "payment_status": "SUCCESS",
                "payment_method": "UPI",
                "amount": 120.0,
                "currency": "INR",
                "payment_timestamp": "2026-01-01T10:01:00Z",
            },
            {
                "payment_id": "PAY2",
                "order_id": "O2",
                "payment_status": "SUCCESS",
                "payment_method": "CARD",
                "amount": 180.0,
                "currency": "INR",
                "payment_timestamp": "2026-01-01T11:01:00Z",
            },
            {
                "payment_id": "PAY3",
                "order_id": "O3",
                "payment_status": "FAILED",
                "payment_method": "UPI",
                "amount": 50.0,
                "currency": "INR",
                "payment_timestamp": "2026-01-02T10:01:00Z",
            },
        ]
    )


@pytest.fixture
def refunds():
    return pd.DataFrame(
        [
            {
                "refund_id": "R1",
                "order_id": "O1",
                "refund_amount": 20.0,
                "refund_status": "PROCESSED",
            },
            {
                "refund_id": "R2",
                "order_id": "O3",
                "refund_amount": 10.0,
                "refund_status": "PROCESSED",
            },
            {
                "refund_id": "R3",
                "order_id": "O2",
                "refund_amount": 15.0,
                "refund_status": "PENDING",
            },
        ]
    )


def test_daily_sales(orders):
    result = calculate_daily_sales(orders)

    assert len(result) == 2
    first_day = result.iloc[0]

    assert first_day["total_orders"] == 2
    assert first_day["delivered_orders"] == 2
    assert first_day["gross_delivered_revenue"] == pytest.approx(300.0)


def test_product_performance(orders):
    order_items = pd.DataFrame(
        [
            {
                "order_item_id": "I1",
                "order_id": "O1",
                "product_id": "PR1",
                "quantity": 2,
                "line_total": 80.0,
            },
            {
                "order_item_id": "I2",
                "order_id": "O2",
                "product_id": "PR1",
                "quantity": 1,
                "line_total": 40.0,
            },
            {
                "order_item_id": "I3",
                "order_id": "O3",
                "product_id": "PR2",
                "quantity": 5,
                "line_total": 50.0,
            },
        ]
    )

    products = pd.DataFrame(
        [
            {
                "product_id": "PR1",
                "product_name": "Milk",
                "category": "Dairy",
                "brand": "DailyFarm",
            },
            {
                "product_id": "PR2",
                "product_name": "Rice",
                "category": "Staples",
                "brand": "ValueMart",
            },
        ]
    )

    result = calculate_product_performance(orders, order_items, products)

    assert len(result) == 1
    assert result.iloc[0]["product_id"] == "PR1"
    assert result.iloc[0]["units_sold"] == 3
    assert result.iloc[0]["product_revenue"] == pytest.approx(120.0)


def test_store_performance(orders):
    stores = pd.DataFrame(
        [
            {
                "store_id": "S1",
                "store_name": "Store One",
                "city": "Hyderabad",
                "store_type": "Dark Store",
            },
            {
                "store_id": "S2",
                "store_name": "Store Two",
                "city": "Mumbai",
                "store_type": "Retail Store",
            },
        ]
    )

    result = calculate_store_performance(orders, stores)

    assert len(result) == 1
    assert result.iloc[0]["store_id"] == "S1"
    assert result.iloc[0]["delivered_orders"] == 2
    assert result.iloc[0]["gross_delivered_revenue"] == pytest.approx(300.0)


def test_customer_analytics(orders):
    customers = pd.DataFrame(
        [
            {
                "customer_id": "C1",
                "customer_name": "Customer One",
                "customer_segment": "Regular",
                "city": "Hyderabad",
            },
            {
                "customer_id": "C2",
                "customer_name": "Customer Two",
                "customer_segment": "Premium",
                "city": "Mumbai",
            },
        ]
    )

    result = calculate_customer_analytics(orders, customers)

    assert len(result) == 2
    customer_one = result.loc[result["customer_id"] == "C1"].iloc[0]

    assert customer_one["delivered_orders"] == 1
    assert customer_one["total_spend"] == pytest.approx(120.0)


def test_delivery_performance(orders):
    events = pd.DataFrame(
        [
            {
                "event_id": "E1",
                "order_id": "O1",
                "event_type": "ORDER_PLACED",
                "event_timestamp": "2026-01-01T10:00:00Z",
            },
            {
                "event_id": "E2",
                "order_id": "O1",
                "event_type": "DELIVERED",
                "event_timestamp": "2026-01-01T10:30:00Z",
            },
            {
                "event_id": "E3",
                "order_id": "O2",
                "event_type": "ORDER_PLACED",
                "event_timestamp": "2026-01-01T11:00:00Z",
            },
            {
                "event_id": "E4",
                "order_id": "O2",
                "event_type": "DELIVERED",
                "event_timestamp": "2026-01-01T12:00:00Z",
            },
        ]
    )

    result = calculate_delivery_performance(orders, events)

    assert len(result) == 2
    first_delivery = result.loc[result["order_id"] == "O1"].iloc[0]

    assert first_delivery["delivery_duration_minutes"] == pytest.approx(30.0)


def test_partner_performance():
    deliveries = pd.DataFrame(
        [
            {
                "order_id": "O1",
                "partner_id": "P1",
                "delivery_duration_minutes": 30.0,
            },
            {
                "order_id": "O2",
                "partner_id": "P1",
                "delivery_duration_minutes": 60.0,
            },
            {
                "order_id": "O3",
                "partner_id": None,
                "delivery_duration_minutes": 45.0,
            },
        ]
    )

    partners = pd.DataFrame(
        [
            {
                "partner_id": "P1",
                "partner_name": "Partner One",
                "vehicle_type": "Bike",
                "employment_type": "Full Time",
            }
        ]
    )

    result = calculate_partner_performance(deliveries, partners)

    assert len(result) == 1
    assert result.iloc[0]["partner_id"] == "P1"
    assert result.iloc[0]["completed_deliveries"] == 2
    assert result.iloc[0]["average_delivery_duration_minutes"] == pytest.approx(45.0)


def test_payment_analytics(payments):
    result = calculate_payment_analytics(payments)

    assert len(result) == 3
    assert result["payment_count"].sum() == 3
    assert result["total_payment_amount"].sum() == pytest.approx(350.0)


def test_inventory_health():
    inventory = pd.DataFrame(
        [
            {
                "inventory_id": "INV1",
                "store_id": "S1",
                "product_id": "PR1",
                "available_quantity": 5,
                "reserved_quantity": 1,
                "reorder_level": 10,
            },
            {
                "inventory_id": "INV2",
                "store_id": "S1",
                "product_id": "PR2",
                "available_quantity": 25,
                "reserved_quantity": 2,
                "reorder_level": 10,
            },
        ]
    )

    products = pd.DataFrame(
        [
            {
                "product_id": "PR1",
                "product_name": "Milk",
                "category": "Dairy",
                "brand": "DailyFarm",
            },
            {
                "product_id": "PR2",
                "product_name": "Rice",
                "category": "Staples",
                "brand": "ValueMart",
            },
        ]
    )

    stores = pd.DataFrame(
        [
            {
                "store_id": "S1",
                "store_name": "Hyderabad Store",
                "city": "Hyderabad",
            }
        ]
    )

    result = calculate_inventory_health(inventory, products, stores)

    low_stock = result.loc[result["inventory_id"] == "INV1"].iloc[0]

    assert low_stock["is_low_stock"]
    assert low_stock["reorder_quantity"] == 5

    normal_stock = result.loc[result["inventory_id"] == "INV2"].iloc[0]

    assert not normal_stock["is_low_stock"]
    assert normal_stock["reorder_quantity"] == 0


def test_business_kpis_reject_duplicate_order_ids(orders, payments, refunds):
    duplicate_orders = pd.concat(
        [orders, orders.iloc[[0]]],
        ignore_index=True,
    )

    with pytest.raises(GoldAggregationError):
        calculate_business_kpis(duplicate_orders, payments, refunds)


def test_business_kpis(orders, payments, refunds):
    result = calculate_business_kpis(orders, payments, refunds)

    assert len(result) == 1

    kpis = result.iloc[0]

    assert kpis["total_orders"] == 4
    assert kpis["delivered_orders"] == 2
    assert kpis["cancelled_orders"] == 1
    assert kpis["gross_delivered_revenue"] == pytest.approx(300.0)
    assert kpis["average_order_value"] == pytest.approx(150.0)
    assert kpis["processed_refund_count"] == 2
    assert kpis["processed_refund_amount"] == pytest.approx(30.0)
    assert kpis["delivered_order_refund_amount"] == pytest.approx(20.0)
    assert kpis["net_delivered_revenue"] == pytest.approx(280.0)
