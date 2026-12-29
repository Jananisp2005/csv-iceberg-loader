# CSV to Iceberg Loader

A schema-driven CSV ingestion pipeline built using Python, PySpark, Apache Iceberg, Apache Polaris, RustFS, Apicurio Registry, and Trino.

## 1. What It Does

CSV to Iceberg Loader ingests CSV files from S3-compatible object storage and loads validated records into Apache Iceberg tables.

- Retrieves pipeline configuration and Avro schemas from Pipeline Registry and Apicurio Registry.
- Converts Avro schemas into Spark schemas and validates incoming CSV data.
- Separates valid records from rejected records and loads valid records into Iceberg.
- Prevents duplicate ingestion and records every execution in an Iceberg load-history table.

### Architecture

```mermaid
flowchart TD
    A["Source CSV Files"] --> B["RustFS - raw-zone"]
    B --> C["Python Loader"]
    C --> D["Pipeline Registry API"]
    C --> E["Apicurio Schema Registry"]
    E --> F["Avro to Spark Schema"]
    F --> G["PySpark CSV Validation"]
    G --> H["Valid Records"]
    G --> I["Rejected Records"]
    H --> J["Apache Iceberg"]
    I --> B
    K["Apache Polaris Catalog"] <--> J
    C --> L["Load Run History"]
    L --> J
    M["Trino"] --> K
    M --> J
```

### Architecture Components

| Component | Responsibility |
|---|---|
| Python / FastAPI | Pipeline configuration and ingestion orchestration |
| Pipeline Registry API | Stores pipeline configuration and status |
| Apicurio Registry | Stores and provides Avro schemas |
| PySpark | Reads CSV files and performs schema validation |
| RustFS | Stores raw CSV files and rejected records |
| Apache Polaris | Manages Iceberg catalog metadata and access |
| Apache Iceberg | Stores validated records and table metadata |
| Trino | Queries Iceberg tables and load history |
| PostgreSQL | Stores Pipeline Registry application data |

## 2. How to Run

### Prerequisites

- Python 3.12+
- uv
- Docker and Docker Compose
- Java 17
- Apache Spark 3.5.x
- RustFS
- Apache Polaris
- Apicurio Registry
- PostgreSQL
- Trino

### Step 1: Clone the Project

```bash
git clone <your-github-repository-url>
cd csv-iceberg-loader
```

### Step 2: Install Dependencies

```bash
uv sync
```

### Step 3: Configure Environment Variables

Create a `.env` file in the project root.

Configure the storage connection:

```env
RAW_S3_ENDPOINT=http://localhost:9000
RAW_S3_ACCESS_KEY=<your-access-key>
RAW_S3_SECRET_KEY=<your-secret-key>
RAW_BUCKET=raw-zone
```

Also configure the Pipeline Registry, Apicurio Registry, Polaris, and other application settings according to the project's settings configuration.

Never commit `.env` or expose credentials in GitHub.

### Step 4: Start the Infrastructure

Start the required services:

- PostgreSQL
- Apicurio Registry
- Pipeline Registry API
- RustFS
- Apache Polaris
- Trino

Ensure that the services are healthy and accessible before running the loader.

### Step 5: Upload a CSV File

Upload the source CSV into the RustFS `raw-zone` bucket.

Example object path:

```text
s3://raw-zone/orders/2026-12-25/orders_2026-12-25.csv
```

The loader accepts the S3A URI when executing the ingestion command.

Example:

```text
s3a://raw-zone/orders/2026-12-25/orders_2026-12-25.csv
```

### Step 6: Register the Pipeline

Create the pipeline using the Pipeline Registry API.

Example configuration:

| Field | Value |
|---|---|
| name | shopkart-orders |
| group_id | shopkart |
| artifact_id | shopkart-order |
| schema_version | latest |
| target_table | orders_loaded |
| status | active |

The referenced Avro schema must exist in Apicurio Registry.

### Step 7: Run the Loader

From the project root:

```bash
uv run python -m loader run \
  --pipeline shopkart-orders \
  --file s3a://raw-zone/orders/2026-12-25/orders_2026-12-25.csv
```

The loader performs the following operations:

1. Retrieves pipeline configuration.
2. Checks whether the pipeline is active.
3. Retrieves the Avro schema.
4. Converts the Avro schema into a Spark schema.
5. Checks whether the source file was already loaded.
6. Reads and validates the CSV.
7. Separates valid and rejected records.
8. Appends valid records to the Iceberg target table.
9. Records the execution result in the load-history table.

### Step 8: Query the Iceberg Table

Connect to Trino:

```bash
docker compose exec trino trino
```

Check the total number of loaded records:

```sql
SELECT
    COUNT(*) AS total_orders,
    MAX(order_id) AS max_order_id
FROM polaris.shop.orders_loaded;
```

Check city-wise sales:

```sql
SELECT
    city,
    COUNT(*) AS total_orders,
    ROUND(SUM(amount), 2) AS total_sales
FROM polaris.shop.orders_loaded
GROUP BY city
ORDER BY total_sales DESC;
```

Check ingestion history:

```sql
SELECT
    pipeline,
    source_file,
    rows_read,
    rows_loaded,
    rows_rejected,
    snapshot_id,
    status
FROM polaris.shop.load_runs
ORDER BY started_at DESC;
```

Check Iceberg snapshots:

```sql
SELECT
    snapshot_id,
    committed_at,
    operation,
    summary['source-file'] AS source_file
FROM "polaris"."shop"."orders_loaded$snapshots"
ORDER BY committed_at;
```

## 3. Important Design Decisions

### 3.1 Why Are CSV Columns Initially Read as Strings?

CSV files do not contain reliable type information. Automatically inferring types can produce inconsistent results across files or incorrectly interpret values.

Therefore, columns are initially read as strings. The loader validates and converts them using the expected Spark schema generated from the registered Avro schema.

This makes the registered schema the source of truth for data types.

### 3.2 Why Does Idempotency Use Iceberg Snapshot Properties?

A source file is identified using its source-file path, which is stored as a property in the Iceberg snapshot summary.

Before appending records, the loader checks existing snapshots for that source-file property.

If the same file has already been loaded, the loader skips it instead of inserting duplicate records.

This provides a persistent ingestion record tied to the Iceberg commit.

### 3.3 Why Are Raw Files Never Changed?

Raw CSV files are treated as immutable source data.

The loader reads the original files without modifying or overwriting them. Rejected records are stored separately so the original input remains available for auditing, debugging, and reprocessing.

This preserves data lineage and makes ingestion failures easier to investigate.

### 3.4 Why Does the Runner Receive Clients as Parameters?

The runner receives its dependencies, such as registry and storage clients, through parameters instead of creating them internally.

This follows dependency injection and keeps orchestration separate from connection management.

It also makes testing easier because real clients can be replaced with mocks, allowing individual failure scenarios to be tested without depending on external services.

## 4. What I'd Add Next

### 4.1 Workflow Scheduling with Apache Airflow

Integrate Airflow to schedule ingestion jobs, monitor execution, retry failed jobs, and manage dependencies between pipelines.

### 4.2 Run on a Spark Cluster

Move from local Spark execution to a distributed Spark cluster to support larger CSV files and higher ingestion workloads.

### 4.3 Data Quality Metrics

Add data quality measurements such as:

- Null-value counts
- Invalid data-type counts
- Duplicate business records
- Accepted and rejected row percentages
- Column-level validation metrics

### 4.4 Schema Evolution

Support new Avro schema versions and handle changes such as adding columns, changing compatible data types, and updating Iceberg table schemas.

### 4.5 Monitoring and Alerting

Introduce structured logging, pipeline execution metrics, and alerts for failed ingestion jobs.

## 5. Key Features

- Schema-driven CSV ingestion
- Avro-to-Spark schema conversion
- CSV validation and rejected-record separation
- Idempotent ingestion
- Apache Iceberg snapshot tracking
- Pipeline status validation
- Ingestion execution history
- SQL analytics through Trino

## 6. Technology Stack

| Category | Technology |
|---|---|
| Language | Python |
| API | FastAPI |
| Processing | Apache Spark / PySpark |
| Table Format | Apache Iceberg |
| Catalog | Apache Polaris |
| Schema Registry | Apicurio Registry |
| Object Storage | RustFS |
| Application Database | PostgreSQL |
| Query Engine | Trino |
| Dependency Management | uv |
| Infrastructure | Docker Compose |

---

**Project:** CSV to Iceberg Loader  
**Focus:** Schema-driven data ingestion, validation, idempotency, and Iceberg-based storage.
