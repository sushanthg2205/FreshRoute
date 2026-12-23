"""Automated tests for the FreshRoute Silver transformation and persistence."""

import json
from pathlib import Path

import pandas as pd
import pytest

from freshroute.ingestion.batch_ingestor import calculate_sha256
from freshroute.silver.batch_processor import (
    SilverBatchError,
    process_silver_batch,
)
from freshroute.silver.relationship_validator import validate_relationships
from freshroute.silver.transformer import (
    SilverTransformationError,
    clean_and_validate_frame,
)

LINEAGE = {
    "_source_file": "synthetic.csv",
    "_source_sha256": "a" * 64,
    "_ingestion_run_id": "test-run",
    "_ingested_at_utc": "2026-12-23T00:00:00+00:00",
    "_record_source": "batch",
}


def add_lineage(rows):
    """Add Bronze lineage columns to synthetic records."""
    return [{**row, **LINEAGE} for row in rows]


def make_frames():
    """Build a small, internally consistent FreshRoute dataset collection."""
    return {
        "customers": pd.DataFrame(
            add_lineage(
                [
                    {
                        "customer_id": "C1",
                        "customer_name": "Test Customer",
                        "email": "customer@example.com",
                        "phone": "9876543210",
                        "city": "Hyderabad",
                        "state": "Telangana",
                        "postal_code": "500001",
                        "customer_segment": "Regular",
                        "created_at": "2026-01-01T10:00:00",
                        "updated_at": "2026-01-02T10:00:00",
                        "is_active": True,
                    }
                ]
            )
        ),
        "stores": pd.DataFrame(
            add_lineage(
                [
                    {
                        "store_id": "S1",
                        "store_name": "Test Store",
                        "city": "Hyderabad",
                        "state": "Telangana",
                        "postal_code": "500002",
                        "store_type": "Retail Store",
                        "opened_at": "2025-01-01T10:00:00",
                        "is_active": True,
                    }
                ]
            )
        ),
        "products": pd.DataFrame(
            add_lineage(
                [
                    {
                        "product_id": "P1",
                        "product_name": "Bread",
                        "category": "Bakery",
                        "brand": "Fresh",
                        "unit": "piece",
                        "unit_price": 10.0,
                        "is_active": True,
                        "created_at": "2026-01-01T10:00:00",
                    },
                    {
                        "product_id": "P2",
                        "product_name": "Invalid Product",
                        "category": "Bakery",
                        "brand": "Fresh",
                        "unit": "piece",
                        "unit_price": 20.0,
                        "is_active": True,
                        "created_at": "2026-01-01T10:00:00",
                    },
                ]
            )
        ),
        "delivery_partners": pd.DataFrame(
            add_lineage(
                [
                    {
                        "partner_id": "DP1",
                        "partner_name": "Test Partner",
                        "city": "Hyderabad",
                        "vehicle_type": "Bike",
                        "employment_type": "Full Time",
                        "is_active": True,
                        "joined_at": "2025-01-01T10:00:00",
                    }
                ]
            )
        ),
        "orders": pd.DataFrame(
            add_lineage(
                [
                    {
                        "order_id": "O1",
                        "customer_id": "C1",
                        "store_id": "S1",
                        "partner_id": "DP1",
                        "order_timestamp": "2026-01-05T10:00:00",
                        "order_status": "DELIVERED",
                        "subtotal": 10.0,
                        "delivery_fee": 2.0,
                        "discount_amount": 1.0,
                        "total_amount": 11.0,
                        "currency": "INR",
                        "updated_at": "2026-01-05T11:00:00",
                    }
                ]
            )
        ),
        "order_items": pd.DataFrame(
            add_lineage(
                [
                    {
                        "order_item_id": "OI1",
                        "order_id": "O1",
                        "product_id": "P1",
                        "quantity": 1,
                        "unit_price": 10.0,
                        "line_total": 10.0,
                    }
                ]
            )
        ),
        "payments": pd.DataFrame(
            add_lineage(
                [
                    {
                        "payment_id": "PAY1",
                        "order_id": "O1",
                        "payment_method": "UPI",
                        "payment_status": "SUCCESS",
                        "amount": 11.0,
                        "currency": "INR",
                        "payment_timestamp": "2026-01-05T10:05:00",
                        "transaction_reference": "TXN1",
                    }
                ]
            )
        ),
        "inventory": pd.DataFrame(
            add_lineage(
                [
                    {
                        "inventory_id": "INV1",
                        "store_id": "S1",
                        "product_id": "P1",
                        "available_quantity": 20,
                        "reserved_quantity": 2,
                        "reorder_level": 5,
                        "last_updated": "2026-01-05T10:00:00",
                    },
                    {
                        "inventory_id": "INV2",
                        "store_id": "S1",
                        "product_id": "P1",
                        "available_quantity": 15,
                        "reserved_quantity": 1,
                        "reorder_level": 5,
                        "last_updated": "2026-01-05T11:00:00",
                    },
                ]
            )
        ),
        "refunds": pd.DataFrame(
            add_lineage(
                [
                    {
                        "refund_id": "R1",
                        "order_id": "O1",
                        "refund_amount": 5.0,
                        "refund_reason": "Damaged Item",
                        "refund_status": "APPROVED",
                        "requested_at": "2026-01-06T10:00:00",
                        "currency": "INR",
                    }
                ]
            )
        ),
        "delivery_events": pd.DataFrame(
            add_lineage(
                [
                    {
                        "event_id": "EV1",
                        "order_id": "O1",
                        "partner_id": "DP1",
                        "event_type": "DELIVERED",
                        "event_timestamp": "2026-01-05T12:00:00",
                        "event_city": "Hyderabad",
                        "event_source": "DELIVERY_APP",
                    }
                ]
            )
        ),
    }


def write_bronze_fixture(tmp_path):
    """Write synthetic Bronze Parquet datasets and a matching manifest."""
    bronze_root = tmp_path / "bronze"
    bronze_root.mkdir()

    records = []

    for dataset, frame in make_frames().items():
        if dataset == "products":
            frame.loc[1, "category"] = "INVALID_CATEGORY"

        relative_path = Path("batch") / dataset / f"{dataset}.parquet"
        parquet_path = bronze_root / relative_path
        parquet_path.parent.mkdir(parents=True, exist_ok=True)
        frame.to_parquet(parquet_path, index=False, engine="pyarrow")

        records.append(
            {
                "dataset": dataset,
                "source_file": f"{dataset}.csv",
                "source_sha256": (dataset.encode().hex() + "0" * 64)[:64],
                "parquet_file": relative_path.as_posix(),
                "row_count": len(frame),
                "parquet_sha256": calculate_sha256(parquet_path),
            }
        )

    manifest_path = tmp_path / "bronze_manifest.json"
    manifest_path.write_text(
        json.dumps({"version": 1, "records": records}, indent=2),
        encoding="utf-8",
    )

    return manifest_path, bronze_root


def run_pipeline(tmp_path):
    """Run the complete Silver pipeline using isolated temporary paths."""
    manifest_path, bronze_root = write_bronze_fixture(tmp_path)

    silver_root = tmp_path / "silver"
    quarantine_root = tmp_path / "quarantine"
    output_manifest = tmp_path / "silver_manifest.json"

    result = process_silver_batch(
        bronze_manifest_path=manifest_path,
        bronze_root=bronze_root,
        silver_root=silver_root,
        quarantine_root=quarantine_root,
        output_manifest_path=output_manifest,
    )

    return (
        result,
        silver_root,
        quarantine_root,
        output_manifest,
        (
            manifest_path,
            bronze_root,
        ),
    )


def test_product_category_is_quarantined():
    """Reject an invalid category while retaining valid product records."""
    frame = make_frames()["products"]
    frame.loc[0, "category"] = "INVALID_CATEGORY"

    valid, rejected = clean_and_validate_frame("products", frame)

    assert len(valid) == 1
    assert len(rejected) == 1
    assert "invalid_category:category" in rejected.iloc[0]["_rejection_reasons"]


def test_duplicate_primary_keys_are_quarantined():
    """Reject every record sharing a duplicate primary key."""
    frame = make_frames()["products"]
    frame.loc[1, "product_id"] = frame.loc[0, "product_id"]

    valid, rejected = clean_and_validate_frame("products", frame)

    assert valid.empty
    assert len(rejected) == 2
    assert (
        rejected["_rejection_reasons"]
        .str.contains("duplicate_primary_key:product_id")
        .all()
    )


def test_invalid_timestamp_is_quarantined():
    """Reject records with timestamps that cannot be parsed."""
    frame = make_frames()["products"]
    frame.loc[0, "created_at"] = "not-a-timestamp"

    valid, rejected = clean_and_validate_frame("products", frame)

    assert len(valid) == 1
    assert len(rejected) == 1
    assert "invalid_timestamp:created_at" in rejected.iloc[0]["_rejection_reasons"]


def test_missing_required_column_raises_error():
    """Fail fast when a required source column is absent."""
    frame = make_frames()["products"].drop(columns=["product_name"])

    with pytest.raises(
        SilverTransformationError,
        match="missing required columns",
    ):
        clean_and_validate_frame("products", frame)


def test_timestamp_is_normalized_to_utc():
    """Normalize valid timestamps to timezone-aware UTC."""
    frame = make_frames()["products"]

    valid, rejected = clean_and_validate_frame("products", frame)

    assert rejected.empty
    assert str(valid["created_at"].dtype).startswith("datetime64[ns, UTC]")


def test_relationship_validation_quarantines_duplicate_inventory():
    """Reject all records with a duplicate store-product combination."""
    frames = make_frames()

    clean_frames = {}
    for dataset, frame in frames.items():
        valid, rejected = clean_and_validate_frame(dataset, frame)
        assert rejected.empty
        clean_frames[dataset] = valid

    accepted, quarantined = validate_relationships(clean_frames)

    rejected_inventory = quarantined["inventory"]

    assert len(rejected_inventory) == 2
    assert (
        rejected_inventory["_rejection_reasons"]
        .str.contains("duplicate_store_product_inventory")
        .all()
    )
    assert len(accepted["inventory"]) == 0


def test_relationship_validation_rejects_invalid_foreign_key():
    """Reject child records referencing a nonexistent parent."""
    frames = make_frames()
    frames["orders"].loc[0, "customer_id"] = "UNKNOWN_CUSTOMER"

    clean_frames = {}
    for dataset, frame in frames.items():
        valid, rejected = clean_and_validate_frame(dataset, frame)
        assert rejected.empty
        clean_frames[dataset] = valid

    accepted, quarantined = validate_relationships(clean_frames)

    assert len(accepted["orders"]) == 0
    assert len(quarantined["orders"]) == 1
    assert (
        "invalid_foreign_key:customer_id->customers.customer_id"
        in (quarantined["orders"].iloc[0]["_rejection_reasons"])
    )


def test_silver_pipeline_persists_quarantine_and_manifest(tmp_path):
    """Persist invalid records and verify their manifest checksums."""
    result, silver_root, quarantine_root, manifest_path, _ = run_pipeline(tmp_path)

    assert result["datasets_found"] == 10
    assert result["processed"] == 10
    assert result["skipped"] == 0
    assert result["total_input_rows"] == 12
    assert result["total_valid_rows"] == 9
    assert result["total_quarantine_rows"] == 3

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    entries = {entry["dataset"]: entry for entry in manifest["records"]}

    product_entry = entries["products"]
    inventory_entry = entries["inventory"]

    assert product_entry["valid_rows"] == 1
    assert product_entry["quarantine_rows"] == 1
    assert product_entry["quarantine_file"] is not None

    assert inventory_entry["valid_rows"] == 0
    assert inventory_entry["quarantine_rows"] == 2
    assert inventory_entry["quarantine_file"] is not None

    for dataset in ("products", "inventory"):
        entry = entries[dataset]
        quarantine_path = quarantine_root / entry["quarantine_file"]

        assert quarantine_path.is_file()
        assert calculate_sha256(quarantine_path) == entry["quarantine_sha256"]

        rejected = pd.read_parquet(quarantine_path)

        assert len(rejected) == entry["quarantine_rows"]
        assert "_rejection_reasons" in rejected.columns
        assert "_quarantined_at_utc" in rejected.columns

    for entry in manifest["records"]:
        silver_path = silver_root / entry["silver_file"]

        assert silver_path.is_file()
        assert calculate_sha256(silver_path) == entry["silver_sha256"]


def test_silver_pipeline_is_idempotent(tmp_path):
    """Skip previously processed datasets after verifying their outputs."""
    first, silver_root, quarantine_root, manifest_path, paths = run_pipeline(tmp_path)

    second = process_silver_batch(
        bronze_manifest_path=paths[0],
        bronze_root=paths[1],
        silver_root=silver_root,
        quarantine_root=quarantine_root,
        output_manifest_path=manifest_path,
    )

    assert first["processed"] == 10
    assert second["processed"] == 0
    assert second["skipped"] == 10
    assert second["total_input_rows"] == 12
    assert second["total_quarantine_rows"] == 3


def test_silver_pipeline_detects_corrupted_output(tmp_path):
    """Fail instead of skipping a dataset whose Silver file was modified."""
    _, silver_root, quarantine_root, manifest_path, paths = run_pipeline(tmp_path)

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    silver_path = silver_root / manifest["records"][0]["silver_file"]

    silver_path.write_bytes(silver_path.read_bytes() + b"corruption")

    with pytest.raises(SilverBatchError, match="Silver output checksum mismatch"):
        process_silver_batch(
            bronze_manifest_path=paths[0],
            bronze_root=paths[1],
            silver_root=silver_root,
            quarantine_root=quarantine_root,
            output_manifest_path=manifest_path,
        )


def test_silver_pipeline_detects_missing_quarantine_output(tmp_path):
    """Fail when a previously recorded quarantine file is missing."""
    _, silver_root, quarantine_root, manifest_path, paths = run_pipeline(tmp_path)

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    product_entry = next(
        entry for entry in manifest["records"] if entry["dataset"] == "products"
    )
    quarantine_path = quarantine_root / product_entry["quarantine_file"]
    quarantine_path.unlink()

    with pytest.raises(SilverBatchError, match="Previously processed quarantine"):
        process_silver_batch(
            bronze_manifest_path=paths[0],
            bronze_root=paths[1],
            silver_root=silver_root,
            quarantine_root=quarantine_root,
            output_manifest_path=manifest_path,
        )
