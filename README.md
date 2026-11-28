<div align="center">

# Olist E-Commerce Data Engineering Pipeline

### An end-to-end batch ETL pipeline and dimensional data warehouse for e-commerce analytics

[![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-3.1.5-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![Apache Spark](https://img.shields.io/badge/PySpark-4.0.0-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/docs/latest/api/python/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)
[![Power BI](https://img.shields.io/badge/Power%20BI-Analytics-F2C811?logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)

**Turning nine raw Olist CSV datasets into a validated PostgreSQL data warehouse and an analytical Power BI dashboard.**

</div>

<p align="center">
  <img src="docs/images/hero-banner.png" alt="Olist e-commerce data engineering pipeline visual" width="100%">
</p>

---

## Overview

This project implements a reproducible **batch data engineering pipeline** for the Brazilian E-Commerce Public Dataset by Olist. It takes multiple related CSV files through data profiling, quality checks, transformation, loading, dimensional modeling, and analytical view creation.

The workflow is orchestrated with **Apache Airflow**, processed with **PySpark**, stored in **PostgreSQL**, and visualized in **Power BI**. Docker Compose provides the local runtime environment for the pipeline services and the data warehouse.

The goal is to create a structured and traceable analytical foundation that makes historical e-commerce activity easier to explore, including sales trends, product categories, payment methods, customer reviews, and delivery performance.

> **Pipeline type:** Batch ETL. The current DAG is manually triggered in Airflow (`schedule=None`). It is not a real-time streaming pipeline.

## Project Highlights

- Processes **9 related CSV datasets** containing **1,550,922 rows** in total.
- Uses PySpark for distributed-style data profiling, data quality checks, type casting, cleaning, and Parquet generation.
- Loads curated data into PostgreSQL staging tables through JDBC.
- Builds a dimensional warehouse with **6 dimension tables** and **4 fact tables**.
- Publishes **6 analytical SQL views** for reporting and downstream analysis.
- Orchestrates the end-to-end workflow through a **12-task Apache Airflow DAG**.
- Runs automated final checks covering **19 staging, dimension, and fact tables**, six non-empty analytics views, reconciliation, delivery coverage, and the load report.
- Connects the analytics layer to a Power BI Executive Overview dashboard.

## Architecture

![End-to-end batch ETL architecture](docs/images/architecture-overview.png)

```mermaid
flowchart TD
    A[Olist raw CSV files\n9 datasets] --> B[Apache Airflow\n12-task orchestration]
    B --> C[PySpark profiling]
    C --> D[Data quality checks]
    D --> E[PySpark transformation]
    E --> F[Curated Parquet files]
    F --> G[PostgreSQL staging schema]
    G --> H[Dimensional warehouse\n6 dimensions + 4 facts]
    H --> I[Analytics SQL views\n6 views]
    I --> J[Power BI\nExecutive Overview]
    J --> K[Sales and operational insights]
    B --> L[Final validation report]
```

### Data flow

1. **Ingestion and profiling:** Airflow starts the workflow and PySpark reads the nine source CSV files.
2. **Quality assessment:** the pipeline checks key completeness, duplicate keys, and foreign-key relationships. The review CSV is read with multiline support to correctly handle quoted text containing line breaks.
3. **Transformation:** column names are standardized, whitespace and empty values are normalized, data types are cast, and curated Parquet datasets are produced.
4. **Staging load:** PySpark JDBC writes the curated datasets into PostgreSQL staging tables.
5. **Dimensional modeling:** SQL scripts populate the dimensions and fact tables in the `dw` schema.
6. **Analytics layer:** SQL views organize the warehouse data for reporting and analysis.
7. **Validation:** the final Airflow task checks table counts, view availability, delivery coverage, reconciliation row counts, and the ETL load summary.
8. **Visualization:** Power BI imports the analytical views to build the Executive Overview.

## Airflow Orchestration

The DAG executes the following 12 tasks in sequence.

![Airflow task flow](docs/images/airflow-task-flow.png)

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Pipeline utilities and task execution |
| Apache Airflow 3.1.5 | Workflow orchestration and task monitoring |
| Apache Spark / PySpark 4.0.0 | Data profiling, quality checks, transformation, and JDBC loading |
| Java 17 | Runtime required by Spark |
| PostgreSQL 16 | Staging database and dimensional data warehouse |
| Docker Compose | Local orchestration of Airflow, PostgreSQL, and supporting services |
| Power BI Desktop | Business intelligence and interactive reporting |

## Dataset

The project uses the **[Brazilian E-Commerce Public Dataset by Olist on Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)**. It contains anonymized historical marketplace data from Brazil, covering orders and related customer, product, seller, payment, review, and geolocation information from 2016 to 2018.

The source dataset is distributed under the **Creative Commons Attribution-NonCommercial-ShareAlike 4.0 International (CC BY-NC-SA 4.0)** license. Please review the license and provide attribution when using or redistributing the data. The raw dataset is intentionally excluded from this repository; download it from Kaggle and place the CSV files in the expected directory before running the pipeline.

### Source files and processed row counts

The following counts are from the dataset profile and successful pipeline validation in this project. They represent the rows processed by this implementation.

| Source dataset | Rows |
|---|---:|
| `olist_customers_dataset.csv` | 99,441 |
| `olist_geolocation_dataset.csv` | 1,000,163 |
| `olist_order_items_dataset.csv` | 112,650 |
| `olist_order_payments_dataset.csv` | 103,886 |
| `olist_order_reviews_dataset.csv` | 99,224 |
| `olist_orders_dataset.csv` | 99,441 |
| `olist_products_dataset.csv` | 32,951 |
| `olist_sellers_dataset.csv` | 3,095 |
| `product_category_name_translation.csv` | 71 |
| **Total rows across all nine files** | **1,550,922** |

The geolocation dataset contains multiple coordinate records for a postal-code prefix, so it is not treated as a table with a unique postal-code primary key.

![Olist source dataset row counts](docs/images/dataset-row-counts.png)

### Expected local dataset layout

After downloading and extracting the Kaggle files, place the nine CSV files here:

```text
data/
└── raw/
    └── olist/
        ├── olist_customers_dataset.csv
        ├── olist_geolocation_dataset.csv
        ├── olist_order_items_dataset.csv
        ├── olist_order_payments_dataset.csv
        ├── olist_order_reviews_dataset.csv
        ├── olist_orders_dataset.csv
        ├── olist_products_dataset.csv
        ├── olist_sellers_dataset.csv
        └── product_category_name_translation.csv
```

The `data/raw/` and `data/processed/` directories are ignored by Git to keep the repository focused on source code and configuration rather than large source and generated data files.

## Data Warehouse Design

The PostgreSQL database is named **`ecommerce_dw`** and is organized into three application schemas. PostgreSQL is the database management system; `ecommerce_dw` is the warehouse database.

| Schema | Role | Objects |
|---|---|---|
| `staging` | Holds source-shaped tables after the ETL load | 9 tables |
| `dw` | Stores the dimensional model for analytical queries | 6 dimensions and 4 facts |
| `analytics` | Exposes reporting-ready queries | 6 SQL views |

### Dimension tables

- `dim_customer`
- `dim_product`
- `dim_seller`
- `dim_date`
- `dim_order_status`
- `dim_payment_method`

### Fact tables

- `fact_orders`
- `fact_order_items`
- `fact_payments`
- `fact_reviews`

The fact tables reference dimension keys to support analysis across customers, products, sellers, dates, order statuses, and payment methods. Surrogate keys are used in the dimensional model where appropriate.

### Analytics views

| View | Analytical purpose |
|---|---|
| `vw_monthly_sales` | Monthly order and sales summaries |
| `vw_category_sales` | Sales by product category |
| `vw_payment_method_analysis` | Payment method and payment value analysis |
| `vw_delivery_performance` | Delivery duration and delivery performance |
| `vw_monthly_reviews` | Monthly review score summaries |
| `vw_order_payment_reconciliation` | Comparison of order item values and payment values |

![PostgreSQL warehouse schemas](docs/images/data-warehouse-schemas.png)

## Pipeline Validation Results

The final validation task completed successfully in the latest documented run. The generated report is stored at `data/processed/pipeline_validation.txt` on the local machine; it is not committed because the processed-data directory is excluded from Git.

### Table validation

| Layer | Validated objects | Result |
|---|---:|---|
| Staging | 9 tables | All populated; source-load counts matched the ETL load summary |
| Dimensions | 6 tables | All populated; the three source-mapped dimensions matched their staging row counts |
| Facts | 4 tables | All fact row counts matched their corresponding staging tables |
| **Total** | **19 tables** | **Validation passed** |

### Additional checks

| Check | Observed result | Status |
|---|---:|---|
| Analytics views | 6 of 6 non-empty | Passed |
| Orders in `fact_orders` | 99,441 | Passed |
| Rows in `vw_order_payment_reconciliation` | 99,441 | Passed |
| Delivered orders | 96,478 | Passed |
| Rows in `vw_delivery_performance` | 96,478 | Passed |
| Datasets in ETL load summary | 9 | Passed |

The validation compares row counts and verifies that reporting views are populated and cover the expected order populations. It does **not** claim that every individual business value has been reconciled or that the source dataset is free of all business-level inconsistencies. Payment-to-item differences are retained for analysis rather than being silently adjusted.

![Pipeline validation summary](docs/images/validation-summary.png)

## Power BI Dashboard

The Power BI report contains a single-page **E-Commerce Sales Analytics – Executive Overview** with:

- Delivered order count
- Merchandise sales
- Freight value
- Average customer rating
- Monthly merchandise sales trend
- Delivered sales by product category

The current Power BI model uses **Import mode**. After a successful Airflow run updates PostgreSQL, refresh the Power BI model in Power BI Desktop (**Home → Refresh**) to load the latest warehouse data. An automated Power BI Service refresh integration is not part of the current implementation.

## Implementation Screenshots

The following screenshots are from the local implementation. They complement the generated architecture diagrams above.

### Docker Compose Runtime

![Docker Compose containers](docs/images/docker-compose-runtime.png)

### Apache Airflow Successful Run

![Airflow successful DAG run](docs/images/airflow-success-dag.png)

### PostgreSQL Data Warehouse

| Staging tables | Dimension and fact tables | Analytics views |
|---|---|---|
| ![Staging tables](docs/images/postgresql-staging-tables.png) | ![Dimension and fact tables](docs/images/postgresql-dimension-fact-tables.png) | ![Analytics views](docs/images/postgresql-analytics-views.png) |

### Power BI Executive Overview

![Power BI dashboard](docs/images/powerbi-executive-overview.png)

### Final Validation Evidence

![Airflow final validation task](docs/images/airflow-final-validation-log.png)

![Pipeline validation report](docs/images/pipeline-validation-report.png)

## Repository Structure

```text
.
├── airflow/
│   └── Dockerfile                 # Custom Airflow image and dependencies
├── dags/
│   └── ecommerce_etl_dag.py      # 12-task ETL orchestration DAG
├── src/
│   ├── profile_data.py           # Source data profiling
│   ├── quality_checks.py         # Key and relationship quality checks
│   ├── transform.py               # Cleaning, casting, and Parquet output
│   └── load.py                    # Parquet-to-PostgreSQL staging load
├── sql/
│   ├── 01_create_schemas.sql
│   ├── 02_create_staging_tables.sql
│   ├── 03_create_dimensions.sql
│   ├── 04_load_dimensions.sql
│   ├── 05_create_facts.sql
│   ├── 06_load_facts.sql
│   ├── 07_reconcile_sales_payments.sql
│   ├── 08_reconciliation_detailed.sql
│   ├── 09_reconciliation_followup.sql
│   ├── 10_analyze_payment_mismatches.sql
│   ├── 11_create_analytics_views.sql
│   └── 12_fix_delivery_view.sql
├── data/
│   ├── raw/                       # Local source CSV files (not tracked)
│   └── processed/                 # Local Parquet and reports (not tracked)
├── docs/                          # Project documentation and supporting material
├── .env.example                   # Environment-variable template
├── .gitignore
├── docker-compose.yaml
└── README.md
```

## Getting Started

### Prerequisites

- Windows 10/11 or another Docker-compatible operating system
- Docker Desktop with Docker Compose
- Git
- Power BI Desktop (optional, for dashboard exploration)
- Kaggle access to download the source dataset

The project runs Python, Airflow, Spark, and PostgreSQL inside Docker containers. A separate local Python/Spark installation is not required for the containerized workflow.

### 1. Clone the repository

```powershell
git clone <YOUR_GITHUB_REPOSITORY_URL>
cd <YOUR_REPOSITORY_FOLDER>
```

Replace the placeholders with the repository URL and folder name after publishing the project.

### 2. Configure environment variables

Create a local `.env` file from the example:

```powershell
Copy-Item .env.example .env
```

Open `.env` and set the required values for your local environment, including a strong `WAREHOUSE_DB_PASSWORD`. Do not commit `.env` or share its secrets. Keep `.env.example` free of real passwords, tokens, and private connection details.

### 3. Add the Olist CSV files

Download the dataset from [Kaggle – Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce), extract it, and place all nine required CSV files in `data/raw/olist/` using the filenames shown above.

Create the directory in PowerShell if it does not exist:

```powershell
New-Item -ItemType Directory -Force .\data\raw\olist | Out-Null
```

### 4. Build and start the services

Start Docker Desktop, then run:

```powershell
docker compose up -d --build
```

Check the service status:

```powershell
docker compose ps
```

The Airflow interface is available at:

- Airflow UI: [http://localhost:8080](http://localhost:8080)

The warehouse PostgreSQL port is exposed to the host at `127.0.0.1:5433`. From another container on the same Docker network, the warehouse is addressed by service hostname `warehouse-db` and port `5432`.

### 5. Run the ETL pipeline

1. Open the Airflow UI at `http://localhost:8080`.
2. Locate the DAG named `ecommerce_etl_pipeline`.
3. Trigger the DAG manually.
4. Monitor the task graph until all tasks complete successfully.
5. Open `data/processed/pipeline_validation.txt` to review the final validation report.

The current DAG is configured for manual execution. Scheduling, event-based triggering, and automatic Power BI Service refresh can be added as future extensions.

### 6. Connect Power BI (optional)

In Power BI Desktop, connect to PostgreSQL and use the following host settings:

| Setting | Value |
|---|---|
| Server | `127.0.0.1` |
| Port | `5433` |
| Database | `ecommerce_dw` |
| Schema | `analytics` |

Use the database credentials configured in the local `.env` file. Import the six analytics views for the Executive Overview report. After each successful ETL run, refresh the Power BI model to retrieve the updated data.

## Operational Notes and Limitations

- This implementation is a **batch ETL pipeline**, not a streaming or real-time ingestion system.
- The source data is historical (2016–2018); a successful rerun processes the local CSV files available in `data/raw/olist/`.
- The DAG is manually triggered in the current configuration.
- Power BI uses Import mode and therefore needs a model refresh after the warehouse is updated.
- The final validation emphasizes row counts, table population, load-summary parity, and selected analytical-view coverage. It is not a substitute for full business-rule testing or record-level reconciliation.
- The staging load uses a full refresh. Dimension loading uses upsert behavior, while fact tables are reloaded as part of the workflow. Changes that remove records from source extracts should be reviewed against the dimension-loading strategy.
- The raw dataset is not included in the repository. Users must obtain it from Kaggle and comply with its license.

## Contributors

- **Ihza Ananda Rachman**

## Data Attribution

Olist. *Brazilian E-Commerce Public Dataset by Olist*. Available on Kaggle: <https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce>. Dataset license: **CC BY-NC-SA 4.0**.

---

<div align="center">

**Built to demonstrate a practical, reproducible data engineering workflow — from raw transactions to analytical insights.**

</div>
