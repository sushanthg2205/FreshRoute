"""Centralized validation rules for the FreshRoute Silver layer."""

PRIMARY_KEYS = {
    "customers": "customer_id",
    "stores": "store_id",
    "products": "product_id",
    "delivery_partners": "partner_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "payments": "payment_id",
    "inventory": "inventory_id",
    "delivery_events": "event_id",
    "refunds": "refund_id",
}

FOREIGN_KEYS = {
    "orders": [
        ("customer_id", "customers", "customer_id", False),
        ("store_id", "stores", "store_id", False),
        ("partner_id", "delivery_partners", "partner_id", True),
    ],
    "order_items": [
        ("order_id", "orders", "order_id", False),
        ("product_id", "products", "product_id", False),
    ],
    "payments": [
        ("order_id", "orders", "order_id", False),
    ],
    "inventory": [
        ("store_id", "stores", "store_id", False),
        ("product_id", "products", "product_id", False),
    ],
    "delivery_events": [
        ("order_id", "orders", "order_id", False),
        ("partner_id", "delivery_partners", "partner_id", True),
    ],
    "refunds": [
        ("order_id", "orders", "order_id", False),
    ],
}

ALLOWED_VALUES = {
    "customers": {
        "customer_segment": {"New", "Premium", "Regular"},
    },
    "stores": {
        "store_type": {
            "Dark Store",
            "Fulfillment Center",
            "Retail Store",
        },
    },
    "products": {
        "category": {
            "Bakery",
            "Beverages",
            "Dairy",
            "Frozen Foods",
            "Fruits",
            "Household",
            "Personal Care",
            "Snacks",
            "Staples",
            "Vegetables",
        },
        "unit": {"kg", "litre", "pack", "piece"},
    },
    "delivery_partners": {
        "vehicle_type": {"Bike", "Electric Bike", "Scooter"},
        "employment_type": {"Contract", "Full Time", "Part Time"},
    },
    "orders": {
        "order_status": {
            "CANCELLED",
            "DELIVERED",
            "OUT_FOR_DELIVERY",
            "PROCESSING",
        },
        "currency": {"INR"},
    },
    "payments": {
        "payment_method": {
            "CARD",
            "COD",
            "NET_BANKING",
            "UPI",
            "WALLET",
        },
        "payment_status": {"FAILED", "PENDING", "SUCCESS"},
        "currency": {"INR"},
    },
    "refunds": {
        "refund_reason": {
            "Customer Cancellation",
            "Damaged Item",
            "Missing Item",
            "Quality Issue",
            "Wrong Item",
        },
        "refund_status": {"APPROVED", "PENDING", "PROCESSED"},
        "currency": {"INR"},
    },
    "delivery_events": {
        "event_type": {
            "DELIVERED",
            "ORDER_CANCELLED",
            "ORDER_CONFIRMED",
            "ORDER_PACKED",
            "ORDER_PLACED",
            "OUT_FOR_DELIVERY",
        },
        "event_source": {
            "DELIVERY_APP",
            "MOBILE_APP",
            "STORE_SYSTEM",
        },
    },
}

REQUIRED_COLUMNS = {
    "customers": {
        "customer_id",
        "customer_name",
        "email",
        "phone",
        "city",
        "state",
        "postal_code",
        "customer_segment",
        "created_at",
        "updated_at",
        "is_active",
    },
    "stores": {
        "store_id",
        "store_name",
        "city",
        "state",
        "postal_code",
        "store_type",
        "opened_at",
        "is_active",
    },
    "products": {
        "product_id",
        "product_name",
        "category",
        "brand",
        "unit",
        "unit_price",
        "is_active",
        "created_at",
    },
    "delivery_partners": {
        "partner_id",
        "partner_name",
        "city",
        "vehicle_type",
        "employment_type",
        "is_active",
        "joined_at",
    },
    "orders": {
        "order_id",
        "customer_id",
        "store_id",
        "partner_id",
        "order_timestamp",
        "order_status",
        "subtotal",
        "delivery_fee",
        "discount_amount",
        "total_amount",
        "currency",
        "updated_at",
    },
    "order_items": {
        "order_item_id",
        "order_id",
        "product_id",
        "quantity",
        "unit_price",
        "line_total",
    },
    "payments": {
        "payment_id",
        "order_id",
        "payment_method",
        "payment_status",
        "amount",
        "currency",
        "payment_timestamp",
        "transaction_reference",
    },
    "inventory": {
        "inventory_id",
        "store_id",
        "product_id",
        "available_quantity",
        "reserved_quantity",
        "reorder_level",
        "last_updated",
    },
    "delivery_events": {
        "event_id",
        "order_id",
        "partner_id",
        "event_type",
        "event_timestamp",
        "event_city",
        "event_source",
    },
    "refunds": {
        "refund_id",
        "order_id",
        "refund_amount",
        "refund_reason",
        "refund_status",
        "requested_at",
        "currency",
    },
}

TIMESTAMP_COLUMNS = {
    "customers": ["created_at", "updated_at"],
    "stores": ["opened_at"],
    "products": ["created_at"],
    "delivery_partners": ["joined_at"],
    "orders": ["order_timestamp", "updated_at"],
    "payments": ["payment_timestamp"],
    "inventory": ["last_updated"],
    "delivery_events": ["event_timestamp"],
    "refunds": ["requested_at"],
}

POSITIVE_NUMERIC_COLUMNS = {
    "products": ["unit_price"],
    "order_items": ["quantity", "unit_price", "line_total"],
    "refunds": ["refund_amount"],
}

NON_NEGATIVE_NUMERIC_COLUMNS = {
    "orders": [
        "subtotal",
        "delivery_fee",
        "discount_amount",
        "total_amount",
    ],
    "payments": ["amount"],
    "inventory": [
        "available_quantity",
        "reserved_quantity",
        "reorder_level",
    ],
}

PROCESSING_ORDER = [
    "customers",
    "stores",
    "products",
    "delivery_partners",
    "orders",
    "order_items",
    "payments",
    "inventory",
    "refunds",
    "delivery_events",
]

LINEAGE_COLUMNS = {
    "_source_file",
    "_source_sha256",
    "_ingestion_run_id",
    "_ingested_at_utc",
    "_record_source",
}

# Columns that must exist but may contain null values.
NULLABLE_COLUMNS = {
    "orders": {"partner_id"},
    "delivery_events": {"partner_id"},
}
