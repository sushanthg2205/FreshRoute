# FreshRoute — Incremental Grocery Delivery Analytics Lakehouse



FreshRoute is an end-to-end data engineering project that transforms grocery delivery operational data into reliable, analytics-ready datasets using a **Bronze–Silver–Gold lakehouse architecture**.



The project demonstrates batch ingestion, data validation, quarantine handling, incremental processing, Change Data Capture (CDC), local event streaming, Apache Iceberg table management, business reconciliation, and interactive analytics.



It is designed to run locally on Windows without requiring an AWS account or cloud infrastructure.



## Project Overview



Grocery delivery platforms generate data across customers, stores, products, orders, payments, inventory, delivery partners, and refunds.



This data is often distributed across operational systems and requires significant processing before it can support business decisions.



FreshRoute addresses this problem by building a data pipeline that:



- Ingests multiple operational datasets.

- Organizes data into Bronze, Silver, and Gold layers.

- Validates records and isolates invalid data.

- Processes new and changed records incrementally.

- Demonstrates CDC insert, update, and delete operations.

- Supports event-based delivery data ingestion.

- Stores analytics tables using Apache Iceberg.

- Reconciles business metrics across processing layers.

- Exposes business insights through an interactive dashboard.



## Architecture



```mermaid

flowchart TD

    A["Operational Source Data<br/>Customers, Stores, Products,<br/>Orders, Payments, Inventory"]

    B["Batch Ingestion"]

    C["Bronze Layer<br/>Raw and Parquet Data"]

    D["Silver Layer<br/>Validation, Transformation<br/>and Quarantine"]

    E["Incremental Processing<br/>Watermarks and Lookback"]

    F["CDC Processing<br/>Insert, Update, Delete"]

    G["Gold Analytics<br/>Business Aggregations"]

    H["Apache Iceberg<br/>SQLite Catalog"]

    I["Streamlit Dashboard<br/>Plotly Visualizations"]



    A --> B --> C --> D

    D --> E

    D --> F

    D --> G

    G --> H --> I



    J["Delivery Event Stream<br/>JSONL Producer"]

    K["Stream Consumer<br/>SQLite Checkpoints"]

    J --> K

```



*The incremental, CDC, and streaming components are also independently executable demonstrations. The diagram represents the project's processing capabilities, not a claim that all branches are automatically orchestrated in one run.*



## Technology Stack



| Area | Technologies |

|---|---|

| Programming | Python 3.11+ |

| Data processing | Pandas, DuckDB |

| Columnar storage | Apache Parquet, PyArrow |

| Lakehouse tables | Apache Iceberg, PyIceberg |

| Catalog | SQLite, SQLAlchemy |

| Data validation | Python, Pandas |

| Incremental processing | Watermarks, lookback processing |

| Change Data Capture | Python-based CDC events |

| Streaming | JSONL, SQLite checkpoints |

| Dashboard | Streamlit, Plotly |

| Testing | Pytest, pytest-cov |

| Code quality | Ruff |



## Data Lakehouse Layers



### 1. Bronze Layer



The Bronze layer stores ingested source data and prepares datasets in Parquet format.



Capabilities:

- Multi-dataset batch ingestion.

- Ingestion manifests.

- Idempotent batch processing.

- Dataset-level processing status.

- Parquet-based storage.



### 2. Silver Layer



The Silver layer contains validated and transformed datasets.



Capabilities:

- Data type and schema handling.

- Data quality validation.

- Missing and invalid record handling.

- Duplicate detection.

- Quarantine storage.

- Silver processing manifests.



### 3. Gold Layer



The Gold layer contains business-ready analytics datasets.



Nine Gold tables are maintained:



| Gold table | Records |

|---|---:|

| `gold_business_kpis` | 1 |

| `gold_daily_sales` | 699 |

| `gold_product_performance` | 5,000 |

| `gold_store_performance` | 100 |

| `gold_customer_analytics` | 9,211 |

| `gold_delivery_performance` | 25,159 |

| `gold_partner_performance` | 1,000 |

| `gold_payment_analytics` | 15 |

| `gold_inventory_health` | 20,000 |

| **Total** | **61,185** |



## Key Engineering Features



### Batch Ingestion

- Ingests multiple CSV source datasets.

- Tracks ingestion using manifests.

- Skips previously ingested data when appropriate.



### Data Quality and Quarantine

- Validates source and transformed records.

- Separates invalid records into quarantine.

- Tracks valid and quarantined record counts.



### Incremental Processing

- Uses dataset watermarks.

- Identifies new and changed records.

- Supports lookback processing for late-arriving data.

- Maintains incremental processing checkpoints.



### Change Data Capture

- Generates CDC events from validated Silver datasets.

- Supports insert, update, and delete operations.

- Applies events to produce updated datasets.



### Streaming

- Converts delivery events into JSONL records.

- Processes events in configurable batches.

- Stores processed events and checkpoints in SQLite.

- Supports consumer status inspection.



### Apache Iceberg

- Uses a local SQLite-backed catalog.

- Stores persistent lakehouse tables.

- Supports table inspection and snapshot demonstrations.



### Business Reconciliation

- Compares business metrics between Silver and Gold datasets.

- Validates important aggregation results.

- Reports passed and failed reconciliation checks.



## Business Analytics



The project generates analytics for:



- Overall grocery delivery business performance.

- Daily sales and revenue trends.

- Product and store performance.

- Customer purchasing behavior.

- Delivery performance and duration.

- Delivery partner performance.

- Payment success and refunds.

- Inventory health and low-stock indicators.



### Verified Business Metrics



| Metric | Result |

|---|---:|

| Total orders | 50,000 |

| Delivered orders | 25,159 |

| Cancelled orders | 8,387 |

| Processing orders | 8,312 |

| Out for delivery | 8,142 |

| Gross delivered revenue | ₹114,170,389.19 |

| Net delivered revenue | ₹112,000,799.89 |

| Delivered refunds | ₹2,169,589.30 |

| Average order value | ₹4,537.95 |

| Successful payments | 33,301 |

| Payment success rate | 66.60% |



*These figures describe the generated project dataset and its current verified analytics output, not real-world business transactions.*



## Interactive Dashboard



FreshRoute includes a Streamlit dashboard with nine analytical pages.



| Page | Purpose |

|---|---|

| Executive Overview | Overall business KPIs |

| Sales Analytics | Revenue and sales trends |

| Product Analytics | Product performance |

| Store Analytics | Store-level performance |

| Delivery Analytics | Delivery operations |

| Payments & Refunds | Payment and refund analysis |

| Inventory Intelligence | Inventory and low-stock analysis |

| Customer Analytics | Customer behavior |

| Data Explorer | Explore Gold datasets |



Dashboard features include KPI cards, interactive charts, filters, CSV downloads, searchable data tables, pagination, and schema inspection.



## Project Structure



```text

FreshRoute/

│

├── config/

│   └── settings.py

│

├── dashboard/

│   ├── app.py

│   └── data_access.py

│

├── data/

│   ├── raw/

│   ├── bronze/

│   ├── silver/

│   ├── gold/

│   ├── quarantine/

│   ├── checkpoints/

│   ├── incremental/

│   ├── cdc/

│   ├── stream/

│   └── iceberg/

│

├── scripts/

│   ├── generate_source_data.py

│   ├── validate_source_data.py

│   ├── run_batch_ingestion.py

│   ├── run_bronze_batch.py

│   ├── run_silver_batch.py

│   ├── run_incremental_batch.py

│   ├── run_cdc_generator.py

│   ├── run_cdc_applier.py

│   ├── run_stream_producer.py

│   ├── run_stream_consumer.py

│   ├── run_iceberg_tables.py

│   ├── run_gold_iceberg.py

│   └── run_gold_reconciliation.py

│

├── src/

│   └── freshroute/

│       ├── analytics/

│       ├── bronze/

│       ├── cdc/

│       ├── common/

│       ├── gold/

│       ├── governance/

│       ├── iceberg/

│       ├── incremental/

│       ├── ingestion/

│       ├── monitoring/

│       ├── orchestration/

│       ├── quality/

│       ├── recovery/

│       └── silver/

│

├── tests/

│   ├── unit/

│   ├── integration/

│   └── dashboard/

│

├── pyproject.toml

├── requirements.txt

└── README.md

```



## Installation



### Prerequisites



- Windows 10 or Windows 11.

- Python 3.11 or later.

- PowerShell.

- Git (for cloning the repository).



### 1. Clone the repository



```powershell

git clone https://github.com/YOUR_USERNAME/FreshRoute.git

cd FreshRoute

```



Replace `YOUR_USERNAME` with your GitHub username after publishing the repository.



### 2. Create a virtual environment



```powershell

python -m venv .venv

```



### 3. Activate the environment



```powershell

.venv\Scripts\\Activate.ps1

```



### 4. Upgrade pip



```powershell

python -m pip install --upgrade pip

```



### 5. Install the project and development dependencies



```powershell

python -m pip install -e ".[dev]"

```



## Running the Pipeline



Run these commands from the project root with the virtual environment activated.



### Step 1. Generate source datasets



```powershell

python scripts/generate_source_data.py

```



Generates synthetic source CSV datasets for customers, stores, products, delivery partners, orders, order items, payments, inventory, delivery events, and refunds.



### Step 2. Validate source datasets



```powershell

python scripts/validate_source_data.py

```



### Step 3. Run batch ingestion



```powershell

python scripts/run_batch_ingestion.py

```



### Step 4. Process Bronze data



```powershell

python scripts/run_bronze_batch.py

```



### Step 5. Process Silver data



```powershell

python scripts/run_silver_batch.py

```



### Step 6. Create Silver Iceberg tables



```powershell

python scripts/run_iceberg_tables.py

```



### Step 7. Build Gold analytics tables



```powershell

python scripts/run_gold_iceberg.py

```



### Step 8. Run business reconciliation



```powershell

python scripts/run_gold_reconciliation.py

```



The reconciliation script checks business metrics and exits with a failure status if any check fails.



## Running Incremental Processing



After the initial Bronze processing:



```powershell

python scripts/run_incremental_batch.py

```



This executes the incremental batch processor and updates its watermark and manifest files.



## Running CDC



Generate CDC events from validated Silver datasets:



```powershell

python scripts/run_cdc_generator.py

```



Apply the generated events:



```powershell

python scripts/run_cdc_applier.py

```



## Running the Streaming Pipeline



Generate delivery event records:



```powershell

python scripts/run_stream_producer.py

```



Consume the generated event stream:



```powershell

python scripts/run_stream_consumer.py

```



Inspect the consumer checkpoint:



```powershell

python scripts/run_stream_consumer.py --status

```



Optional producer and consumer arguments can be inspected with:



```powershell

python scripts/run_stream_producer.py --help

python scripts/run_stream_consumer.py --help

```



## Launching the Dashboard



Start the Streamlit application:



```powershell

python -m streamlit run dashboard/app.py

```



Open the local URL:



```text

http://localhost:8501

```



The dashboard reads the Gold analytics tables from the local Apache Iceberg catalog.



## Testing and Code Quality



### Run all automated tests



```powershell

python -m pytest

```



### Run tests with coverage



```powershell

python -m pytest --cov=src/freshroute --cov-report=term-missing

```



### Check code quality



```powershell

ruff check src config scripts tests dashboard

```



### Verify formatting



```powershell

ruff format --check src config scripts tests dashboard

```



### Compile Python modules



```powershell

python -m compileall -q src config scripts tests dashboard

```



### Check installed dependencies



```powershell

python -m pip check

```



## Current Validation Results



The current development version has achieved:



- **197 automated tests passing.**

- **35 business reconciliation checks passing.**

- Nine Gold Iceberg analytics tables.

- 61,185 Gold analytics records.

- Nine dashboard pages.

- Clean Ruff lint checks.

- Successful Python compilation.

- No broken installed dependencies.



These are development results from the current local environment and should be rerun after future changes.



## Local Development Design



FreshRoute currently uses local storage and processing components:



- Local filesystem for data layers.

- Parquet for columnar datasets.

- SQLite-backed catalog for Apache Iceberg.

- SQLite for streaming consumer checkpoints.

- Python for ingestion, transformation, and CDC.

- Streamlit for analytics visualization.



**No AWS account, cloud credentials, or deployed cloud infrastructure are required to run the current implementation.**



## Future Enhancements



Potential future improvements include:



- Apache Airflow DAG-based orchestration.

- Automated pipeline scheduling and monitoring.

- Cloud object storage integration.

- Cloud-based catalog and query services.

- CI/CD using GitHub Actions.

- Dashboard deployment.

- Production-grade data observability.



These are planned enhancements, not claims about the current implementation.



## Author



**Sushanth Gundati**



Aspiring AI Data Engineer | Python | SQL | Data Engineering | Lakehouse Architecture



- GitHub: https://github.com/sushanthg2205

- LinkedIn: https://www.linkedin.com/in/sushanth-reddy114703276/



---



*FreshRoute — Turning grocery delivery operational data into reliable business intelligence.*
