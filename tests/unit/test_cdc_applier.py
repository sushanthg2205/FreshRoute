"""Unit tests for the FreshRoute CDC applier."""

from datetime import UTC, datetime

import pandas as pd
import pytest

from freshroute.cdc.cdc_applier import (
    CDCApplierError,
    _apply_event,
)
from freshroute.cdc.cdc_event import CDCEvent

SOURCE_CHECKSUM = "a" * 64
EVENT_TIMESTAMP = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)


@pytest.fixture
def customer_datasets():
    """Create a small isolated customers dataset."""
    customers = pd.DataFrame(
        [
            {
                "customer_id": "CUST000001",
                "customer_name": "Original Customer",
                "email": "original@example.com",
                "created_at": pd.Timestamp("2025-01-01T00:00:00Z"),
                "_source_file": "customers.parquet",
                "_source_sha256": "b" * 64,
                "_ingestion_run_id": "original-run",
                "_ingested_at_utc": pd.Timestamp("2025-01-02T00:00:00Z"),
                "_record_source": "batch",
            },
            {
                "customer_id": "CUST000002",
                "customer_name": "Second Customer",
                "email": "second@example.com",
                "created_at": pd.Timestamp("2025-02-01T00:00:00Z"),
                "_source_file": "customers.parquet",
                "_source_sha256": "b" * 64,
                "_ingestion_run_id": "original-run",
                "_ingested_at_utc": pd.Timestamp("2025-02-02T00:00:00Z"),
                "_record_source": "batch",
            },
        ]
    )

    return {"customers": customers}


def make_event(
    operation,
    entity_id,
    payload,
    event_id="TEST-EVENT-001",
):
    """Build a valid CDC event for customers."""
    return CDCEvent(
        event_id=event_id,
        operation=operation,
        entity_type="customers",
        entity_id=entity_id,
        event_timestamp=EVENT_TIMESTAMP,
        source="freshroute_cdc_unit_test",
        payload=payload,
    )


def customer_business_record(
    customer_id="CUST000003",
    customer_name="New Customer",
    email="new@example.com",
    created_at="2025-03-01T00:00:00+00:00",
):
    """Return a complete customer business record."""
    return {
        "customer_id": customer_id,
        "customer_name": customer_name,
        "email": email,
        "created_at": created_at,
    }


def test_insert_adds_customer_and_cdc_metadata(customer_datasets):
    """INSERT should add a new row with CDC lineage metadata."""
    event = make_event(
        "INSERT",
        "CUST000003",
        {
            "before": None,
            "after": customer_business_record(),
        },
    )

    _apply_event(event, customer_datasets, SOURCE_CHECKSUM)

    customers = customer_datasets["customers"]

    inserted = customers.loc[customers["customer_id"] == "CUST000003"].iloc[0]

    assert len(customers) == 3
    assert inserted["customer_name"] == "New Customer"
    assert inserted["email"] == "new@example.com"
    assert inserted["_source_file"] == "cdc_events.jsonl"
    assert inserted["_source_sha256"] == SOURCE_CHECKSUM
    assert inserted["_ingestion_run_id"] == event.event_id
    assert inserted["_record_source"] == "cdc"


def test_insert_rejects_existing_primary_key(customer_datasets):
    """INSERT must not create a duplicate primary key."""
    event = make_event(
        "INSERT",
        "CUST000001",
        {
            "before": None,
            "after": customer_business_record(
                customer_id="CUST000001",
                email="another@example.com",
            ),
        },
    )

    with pytest.raises(CDCApplierError, match="primary key already exists"):
        _apply_event(event, customer_datasets, SOURCE_CHECKSUM)


def test_insert_rejects_duplicate_email(customer_datasets):
    """INSERT must preserve customer email uniqueness."""
    event = make_event(
        "INSERT",
        "CUST000003",
        {
            "before": None,
            "after": customer_business_record(
                email="original@example.com",
            ),
        },
    )

    with pytest.raises(CDCApplierError, match="duplicate values in email"):
        _apply_event(event, customer_datasets, SOURCE_CHECKSUM)


def test_insert_rejects_incorrect_payload_schema(customer_datasets):
    """INSERT must contain exactly the business columns."""
    event = make_event(
        "INSERT",
        "CUST000003",
        {
            "before": None,
            "after": {
                **customer_business_record(),
                "unexpected_column": "not allowed",
            },
        },
    )

    with pytest.raises(CDCApplierError, match="payload schema mismatch"):
        _apply_event(event, customer_datasets, SOURCE_CHECKSUM)


def test_update_changes_existing_customer(customer_datasets):
    """UPDATE should change business fields without changing the key."""
    before = {
        "customer_id": "CUST000001",
        "customer_name": "Original Customer",
        "email": "original@example.com",
        "created_at": "2025-01-01T00:00:00+00:00",
    }

    after = {
        **before,
        "customer_name": "Updated Customer",
        "email": "updated@example.com",
    }

    event = make_event(
        "UPDATE",
        "CUST000001",
        {
            "before": before,
            "after": after,
        },
    )

    _apply_event(event, customer_datasets, SOURCE_CHECKSUM)

    customers = customer_datasets["customers"]
    updated = customers.loc[customers["customer_id"] == "CUST000001"].iloc[0]

    assert len(customers) == 2
    assert updated["customer_name"] == "Updated Customer"
    assert updated["email"] == "updated@example.com"


def test_update_rejects_incorrect_before_image(customer_datasets):
    """UPDATE must reject a stale or incorrect before image."""
    before = {
        "customer_id": "CUST000001",
        "customer_name": "Incorrect Previous Name",
        "email": "original@example.com",
        "created_at": "2025-01-01T00:00:00+00:00",
    }

    after = {
        **before,
        "customer_name": "Updated Customer",
    }

    event = make_event(
        "UPDATE",
        "CUST000001",
        {
            "before": before,
            "after": after,
        },
    )

    with pytest.raises(CDCApplierError, match="before image does not match"):
        _apply_event(event, customer_datasets, SOURCE_CHECKSUM)


def test_update_rejects_missing_customer(customer_datasets):
    """UPDATE must fail when its target does not exist."""
    before = customer_business_record(
        customer_id="CUST999999",
    )

    event = make_event(
        "UPDATE",
        "CUST999999",
        {
            "before": before,
            "after": {
                **before,
                "customer_name": "Updated Customer",
            },
        },
    )

    with pytest.raises(CDCApplierError, match="UPDATE target does not exist"):
        _apply_event(event, customer_datasets, SOURCE_CHECKSUM)


def test_update_rejects_primary_key_change(customer_datasets):
    """UPDATE must not change the primary key."""
    before = {
        "customer_id": "CUST000001",
        "customer_name": "Original Customer",
        "email": "original@example.com",
        "created_at": "2025-01-01T00:00:00+00:00",
    }

    after = {
        **before,
        "customer_id": "CUST000099",
    }

    event = make_event(
        "UPDATE",
        "CUST000001",
        {
            "before": before,
            "after": after,
        },
    )

    with pytest.raises(CDCApplierError, match="cannot change its primary key"):
        _apply_event(event, customer_datasets, SOURCE_CHECKSUM)


def test_delete_removes_existing_customer(customer_datasets):
    """DELETE should remove the matching customer."""
    before = {
        "customer_id": "CUST000001",
        "customer_name": "Original Customer",
        "email": "original@example.com",
        "created_at": "2025-01-01T00:00:00+00:00",
    }

    event = make_event(
        "DELETE",
        "CUST000001",
        {
            "before": before,
            "after": None,
        },
    )

    _apply_event(event, customer_datasets, SOURCE_CHECKSUM)

    customers = customer_datasets["customers"]

    assert len(customers) == 1
    assert "CUST000001" not in customers["customer_id"].values
    assert "CUST000002" in customers["customer_id"].values


def test_delete_rejects_missing_customer(customer_datasets):
    """DELETE must fail when its target does not exist."""
    before = customer_business_record(
        customer_id="CUST999999",
    )

    event = make_event(
        "DELETE",
        "CUST999999",
        {
            "before": before,
            "after": None,
        },
    )

    with pytest.raises(CDCApplierError, match="DELETE target does not exist"):
        _apply_event(event, customer_datasets, SOURCE_CHECKSUM)


def test_delete_rejects_incorrect_before_image(customer_datasets):
    """DELETE must reject an incorrect before image."""
    before = {
        "customer_id": "CUST000001",
        "customer_name": "Wrong Customer Name",
        "email": "original@example.com",
        "created_at": "2025-01-01T00:00:00+00:00",
    }

    event = make_event(
        "DELETE",
        "CUST000001",
        {
            "before": before,
            "after": None,
        },
    )

    with pytest.raises(CDCApplierError, match="before image does not match"):
        _apply_event(event, customer_datasets, SOURCE_CHECKSUM)


def test_update_rejects_duplicate_email(customer_datasets):
    """UPDATE must not introduce a duplicate email."""
    before = {
        "customer_id": "CUST000001",
        "customer_name": "Original Customer",
        "email": "original@example.com",
        "created_at": "2025-01-01T00:00:00+00:00",
    }

    after = {
        **before,
        "email": "second@example.com",
    }

    event = make_event(
        "UPDATE",
        "CUST000001",
        {
            "before": before,
            "after": after,
        },
    )

    with pytest.raises(CDCApplierError, match="duplicate values in email"):
        _apply_event(event, customer_datasets, SOURCE_CHECKSUM)


def test_event_rejects_missing_before_image(customer_datasets):
    """UPDATE and DELETE events must provide a before image."""
    event = make_event(
        "UPDATE",
        "CUST000001",
        {
            "before": None,
            "after": customer_business_record(
                customer_id="CUST000001",
            ),
        },
    )

    with pytest.raises(CDCApplierError, match="must contain a before image"):
        _apply_event(event, customer_datasets, SOURCE_CHECKSUM)
