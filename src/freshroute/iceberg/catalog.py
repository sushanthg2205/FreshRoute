"""Configure the local Apache Iceberg catalog."""

from pathlib import Path

from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError

PROJECT_ROOT = Path(__file__).resolve().parents[3]
ICEBERG_ROOT = PROJECT_ROOT / "data" / "iceberg"

CATALOG_PATH = ICEBERG_ROOT / "catalog.db"
WAREHOUSE_PATH = ICEBERG_ROOT / "warehouse"

CATALOG_NAME = "freshroute"
DEFAULT_NAMESPACE = "freshroute"


def get_catalog() -> Catalog:
    """Create and return the local SQLite-backed Iceberg catalog."""
    ICEBERG_ROOT.mkdir(parents=True, exist_ok=True)
    WAREHOUSE_PATH.mkdir(parents=True, exist_ok=True)

    catalog_uri = f"sqlite:///{CATALOG_PATH.as_posix()}"

    # Keep Windows drive letters in file://C:/... format.
    # Path.as_uri() produces file:///C:/..., which can be misread
    # as /C:/... by some PyIceberg/PyArrow versions on Windows.
    warehouse_uri = f"file://{WAREHOUSE_PATH.resolve().as_posix()}"

    return load_catalog(
        CATALOG_NAME,
        **{
            "type": "sql",
            "uri": catalog_uri,
            "warehouse": warehouse_uri,
        },
    )


def ensure_namespace(
    catalog: Catalog,
    namespace: str = DEFAULT_NAMESPACE,
) -> None:
    """Create the namespace if it does not already exist."""
    try:
        catalog.create_namespace(namespace)
    except NamespaceAlreadyExistsError:
        pass
