"""Generate deterministic, relational FreshRoute grocery delivery data."""

import json
import random
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.settings import (  # noqa: E402
    CUSTOMER_COUNT,
    DELIVERY_PARTNER_COUNT,
    ORDER_COUNT,
    PRODUCT_COUNT,
    RANDOM_SEED,
    RAW_DATA_DIR,
    STORE_COUNT,
)

rng = random.Random(RANDOM_SEED)

CITIES = [
    "Hyderabad",
    "Bengaluru",
    "Chennai",
    "Mumbai",
    "Pune",
    "Delhi",
    "Kolkata",
    "Ahmedabad",
    "Jaipur",
    "Kochi",
]

CATEGORIES = [
    "Fruits",
    "Vegetables",
    "Dairy",
    "Bakery",
    "Beverages",
    "Snacks",
    "Staples",
    "Personal Care",
    "Household",
    "Frozen Foods",
]

PRODUCT_NAMES = [
    "Organic Apples",
    "Fresh Bananas",
    "Tomatoes",
    "Potatoes",
    "Onions",
    "Full Cream Milk",
    "Whole Wheat Bread",
    "Brown Eggs",
    "Basmati Rice",
    "Cooking Oil",
    "Orange Juice",
    "Potato Chips",
    "Toor Dal",
    "Bath Soap",
    "Dishwashing Liquid",
    "Frozen Peas",
    "Greek Yogurt",
    "Cheddar Cheese",
    "Breakfast Cereal",
    "Almonds",
]

START_DATE = datetime(2025, 1, 1)
END_DATE = datetime(2026, 12, 1)


def random_timestamp(start=START_DATE, end=END_DATE):
    """Return a deterministic random timestamp between two dates."""
    seconds = int((end - start).total_seconds())
    return start + timedelta(seconds=rng.randint(0, seconds))


def write_csv(name, records):
    """Write records to the raw source directory."""
    path = RAW_DATA_DIR / f"{name}.csv"
    frame = pd.DataFrame(records)
    frame.to_csv(path, index=False, encoding="utf-8")
    print(f"{name:20s} {len(frame):>10,} rows -> {path}")
    return len(frame)


def generate_customers():
    records = []

    for number in range(1, CUSTOMER_COUNT + 1):
        city = rng.choice(CITIES)
        created_at = random_timestamp()

        records.append(
            {
                "customer_id": f"CUST{number:06d}",
                "customer_name": f"Customer {number:06d}",
                "email": f"customer{number:06d}@example.com",
                "phone": f"9{rng.randint(100000000, 999999999)}",
                "city": city,
                "state": "India",
                "postal_code": str(rng.randint(100000, 999999)),
                "customer_segment": rng.choice(["Regular", "Premium", "New"]),
                "created_at": created_at.isoformat(),
                "updated_at": created_at.isoformat(),
                "is_active": rng.choice([True, True, True, False]),
            }
        )

    return records


def generate_stores():
    records = []

    for number in range(1, STORE_COUNT + 1):
        city = CITIES[(number - 1) % len(CITIES)]

        records.append(
            {
                "store_id": f"STORE{number:04d}",
                "store_name": f"FreshRoute Store {number:04d}",
                "city": city,
                "state": "India",
                "postal_code": str(rng.randint(100000, 999999)),
                "store_type": rng.choice(
                    ["Dark Store", "Retail Store", "Fulfillment Center"]
                ),
                "opened_at": random_timestamp().isoformat(),
                "is_active": True,
            }
        )

    return records


def generate_products():
    records = []

    for number in range(1, PRODUCT_COUNT + 1):
        category = rng.choice(CATEGORIES)
        name = rng.choice(PRODUCT_NAMES)

        records.append(
            {
                "product_id": f"PROD{number:06d}",
                "product_name": f"{name} {number:04d}",
                "category": category,
                "brand": rng.choice(
                    ["FreshRoute", "DailyFarm", "NatureBest", "ValueMart"]
                ),
                "unit": rng.choice(["piece", "kg", "litre", "pack"]),
                "unit_price": round(rng.uniform(10, 1500), 2),
                "is_active": rng.choice([True, True, True, False]),
                "created_at": random_timestamp().isoformat(),
            }
        )

    return records


def generate_delivery_partners():
    records = []

    for number in range(1, DELIVERY_PARTNER_COUNT + 1):
        records.append(
            {
                "partner_id": f"PARTNER{number:05d}",
                "partner_name": f"Delivery Partner {number:05d}",
                "city": rng.choice(CITIES),
                "vehicle_type": rng.choice(["Bike", "Scooter", "Electric Bike"]),
                "employment_type": rng.choice(["Full Time", "Part Time", "Contract"]),
                "is_active": rng.choice([True, True, True, False]),
                "joined_at": random_timestamp().isoformat(),
            }
        )

    return records


def generate_orders(customers, stores, partners, products):
    customer_ids = [item["customer_id"] for item in customers]
    store_ids = [item["store_id"] for item in stores]
    partner_ids = [item["partner_id"] for item in partners]
    product_ids = [item["product_id"] for item in products]

    product_prices = {item["product_id"]: item["unit_price"] for item in products}

    orders = []
    items = []
    payments = []
    events = []
    delivered_order_ids = []

    statuses = [
        "DELIVERED",
        "DELIVERED",
        "DELIVERED",
        "CANCELLED",
        "PROCESSING",
        "OUT_FOR_DELIVERY",
    ]

    for number in range(1, ORDER_COUNT + 1):
        order_id = f"ORD{number:07d}"
        customer_id = rng.choice(customer_ids)
        store_id = rng.choice(store_ids)
        order_status = rng.choice(statuses)
        order_time = random_timestamp()

        item_count = rng.randint(1, 3)
        selected_products = rng.sample(
            product_ids,
            k=item_count,
        )

        subtotal = 0.0

        for line_number, product_id in enumerate(
            selected_products,
            start=1,
        ):
            quantity = rng.randint(1, 5)
            unit_price = product_prices[product_id]
            line_total = round(quantity * unit_price, 2)
            subtotal += line_total

            items.append(
                {
                    "order_item_id": f"ITEM{number:07d}{line_number:02d}",
                    "order_id": order_id,
                    "product_id": product_id,
                    "quantity": quantity,
                    "unit_price": unit_price,
                    "line_total": line_total,
                }
            )

        delivery_fee = round(rng.choice([0, 20, 30, 40, 50]), 2)
        discount = round(
            min(subtotal, rng.choice([0, 0, 10, 20, 50, 100])),
            2,
        )
        total_amount = round(subtotal + delivery_fee - discount, 2)

        partner_id = None if order_status == "CANCELLED" else rng.choice(partner_ids)

        updated_at = order_time + timedelta(minutes=rng.randint(5, 240))

        orders.append(
            {
                "order_id": order_id,
                "customer_id": customer_id,
                "store_id": store_id,
                "partner_id": partner_id,
                "order_timestamp": order_time.isoformat(),
                "order_status": order_status,
                "subtotal": round(subtotal, 2),
                "delivery_fee": delivery_fee,
                "discount_amount": discount,
                "total_amount": total_amount,
                "currency": "INR",
                "updated_at": updated_at.isoformat(),
            }
        )

        payment_status = (
            "SUCCESS"
            if order_status in ["DELIVERED", "OUT_FOR_DELIVERY"]
            else rng.choice(["PENDING", "FAILED"])
        )

        payments.append(
            {
                "payment_id": f"PAY{number:07d}",
                "order_id": order_id,
                "payment_method": rng.choice(
                    ["UPI", "CARD", "COD", "WALLET", "NET_BANKING"]
                ),
                "payment_status": payment_status,
                "amount": total_amount,
                "currency": "INR",
                "payment_timestamp": (
                    order_time + timedelta(minutes=rng.randint(1, 15))
                ).isoformat(),
                "transaction_reference": f"TXN{number:010d}",
            }
        )

        event_sequence = [
            ("ORDER_PLACED", 0),
            ("ORDER_CONFIRMED", 5),
        ]

        if order_status == "CANCELLED":
            event_sequence.append(("ORDER_CANCELLED", 15))
        else:
            event_sequence.extend(
                [
                    ("ORDER_PACKED", 20),
                    ("OUT_FOR_DELIVERY", 45),
                ]
            )

            if order_status == "DELIVERED":
                event_sequence.append(("DELIVERED", 90))

        for event_number, (event_type, minute_offset) in enumerate(
            event_sequence,
            start=1,
        ):
            events.append(
                {
                    "event_id": f"EVT{number:07d}{event_number:02d}",
                    "order_id": order_id,
                    "partner_id": partner_id,
                    "event_type": event_type,
                    "event_timestamp": (
                        order_time + timedelta(minutes=minute_offset)
                    ).isoformat(),
                    "event_city": rng.choice(CITIES),
                    "event_source": rng.choice(
                        ["MOBILE_APP", "STORE_SYSTEM", "DELIVERY_APP"]
                    ),
                }
            )

        if order_status == "DELIVERED":
            delivered_order_ids.append(
                {
                    "order_id": order_id,
                    "total_amount": total_amount,
                    "order_time": order_time,
                }
            )

    return orders, items, payments, events, delivered_order_ids


def generate_inventory(stores, products, inventory_count=20000):
    """Generate unique store-product inventory combinations."""
    combinations = len(stores) * len(products)
    selected = rng.sample(
        range(combinations),
        k=min(inventory_count, combinations),
    )

    records = []

    for number, combination in enumerate(selected, start=1):
        store_index = combination // len(products)
        product_index = combination % len(products)

        records.append(
            {
                "inventory_id": f"INV{number:07d}",
                "store_id": stores[store_index]["store_id"],
                "product_id": products[product_index]["product_id"],
                "available_quantity": rng.randint(0, 500),
                "reserved_quantity": rng.randint(0, 30),
                "reorder_level": rng.randint(10, 50),
                "last_updated": random_timestamp().isoformat(),
            }
        )

    return records


def generate_refunds(delivered_orders):
    records = []

    eligible_orders = [
        order
        for order in delivered_orders
        if round(float(order["total_amount"]), 2) > 0
    ]

    refund_candidates = rng.sample(
        eligible_orders,
        k=min(2500, len(eligible_orders)),
    )

    for number, order in enumerate(refund_candidates, start=1):
        refund_amount = min(
            round(
                order["total_amount"] * rng.uniform(0.1, 1.0),
                2,
            ),
            round(order["total_amount"], 2),
        )

        records.append(
            {
                "refund_id": f"REF{number:06d}",
                "order_id": order["order_id"],
                "refund_amount": refund_amount,
                "refund_reason": rng.choice(
                    [
                        "Damaged Item",
                        "Missing Item",
                        "Wrong Item",
                        "Quality Issue",
                        "Customer Cancellation",
                    ]
                ),
                "refund_status": rng.choice(["APPROVED", "PROCESSED", "PENDING"]),
                "requested_at": (order["order_time"] + timedelta(days=1)).isoformat(),
                "currency": "INR",
            }
        )

    return records


def main():
    print("\nFreshRoute source data generation")
    print("=" * 55)

    customers = generate_customers()
    stores = generate_stores()
    products = generate_products()
    partners = generate_delivery_partners()

    print("\nGenerating transactional datasets...")

    orders, items, payments, events, delivered_orders = generate_orders(
        customers,
        stores,
        partners,
        products,
    )

    inventory = generate_inventory(stores, products)
    refunds = generate_refunds(delivered_orders)

    print("\nWriting CSV source files...")
    counts = {
        "customers": write_csv("customers", customers),
        "stores": write_csv("stores", stores),
        "products": write_csv("products", products),
        "delivery_partners": write_csv("delivery_partners", partners),
        "orders": write_csv("orders", orders),
        "order_items": write_csv("order_items", items),
        "payments": write_csv("payments", payments),
        "inventory": write_csv("inventory", inventory),
        "delivery_events": write_csv("delivery_events", events),
        "refunds": write_csv("refunds", refunds),
    }

    summary = {
        "project": "FreshRoute",
        "random_seed": RANDOM_SEED,
        "generated_at": datetime.now().isoformat(),
        "source_type": "synthetic_clean_source_data",
        "total_rows": sum(counts.values()),
        "datasets": counts,
        "currency": "INR",
        "date_range": {
            "start": START_DATE.isoformat(),
            "end": END_DATE.isoformat(),
        },
    }

    summary_path = RAW_DATA_DIR / "generation_summary.json"
    summary_path.write_text(
        json.dumps(summary, indent=4),
        encoding="utf-8",
    )

    print("\nGeneration completed.")
    print(f"Total rows: {sum(counts.values()):,}")
    print(f"Summary: {summary_path}")


if __name__ == "__main__":
    main()
