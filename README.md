# FMCG Data Engineering & Analytics Project

An end-to-end data engineering project built with **Azure Databricks / Apache Spark (PySpark) and Delta Lake** to process FMCG sales data from a parent company and a child company, maintain analytical dimension and fact tables, and prepare an enriched dataset for business reporting.

The project demonstrates batch ingestion, data cleansing, dimensional modelling, full and incremental fact processing, Delta Lake `MERGE` operations, and consolidation of child-company sales into the parent company's monthly sales model.

## Project Overview

The solution processes customer, product, gross-price, and order data through a Medallion-style architecture:

- **Bronze:** Raw source data loaded into Delta tables with ingestion metadata.
- **Silver:** Cleaned, standardized, deduplicated, and joined data.
- **Gold:** Business-ready dimension and fact tables, including child-company outputs and consolidated parent-company data.

The parent company provides reference and historical data at a monthly sales grain. The child company provides daily order data. The child data is transformed and aggregated to monthly grain before it is merged into the parent company's Gold fact table.

## Architecture

```mermaid
flowchart TD
    A[Parent Company Data] --> B[Parent Full / Incremental Loads]
    C[Child Company CSV Data] --> D[Landing and Incremental Files]
    B --> E[Databricks and PySpark]
    D --> E
    E --> F[Bronze Delta Tables]
    F --> G[Silver Data Cleaning and Standardization]
    G --> H[Gold Dimension and Fact Tables]
    H --> I[Child-to-Parent Consolidation]
    I --> J[Enriched Gold View]
    J --> K[Business Dashboard]
```

## Technology Stack

| Technology | Purpose |
|---|---|
| **Databricks** | Workspace and execution environment for data engineering notebooks |
| **Apache Spark** | Distributed data processing |
| **PySpark** | Data ingestion, transformation, cleansing, and aggregation |
| **Delta Lake** | Reliable table storage and transactional upserts |
| **Spark SQL** | Table creation, querying, and enriched view generation |
| **AWS S3** | File storage location referenced by the notebooks |
| **CSV** | Source data format |
| **Databricks SQL / Dashboards** | Business reporting and visualization |

## Repository Structure

```text
project-de-fmcg-atlikon/
│
├── 0_data/
│   ├── 1_parent_company/
│   │   ├── full_load/
│   │   │   ├── dim_customers.csv
│   │   │   ├── dim_gross_price.csv
│   │   │   ├── dim_products.csv
│   │   │   └── fact_orders.csv
│   │   └── incremental_load/
│   │       ├── fact_orders.csv
│   │       └── incremental_data_parent_company_query.txt
│   │
│   └── 2_child_company/
│       ├── full_load/
│       │   ├── customers/
│       │   ├── gross_price/
│       │   ├── orders/landing/
│       │   └── products/
│       └── incremental_load/
│           └── orders/
│
├── 1_codes/
│   ├── 1_setup/
│   │   ├── dim_date_table_creation.ipynb
│   │   ├── setup_catalog.ipynb
│   │   └── utilities.ipynb
│   ├── 2_dimension_data_processing/
│   │   ├── 1_customers_data_processing.ipynb
│   │   ├── 2_products_data_processing.ipynb
│   │   └── 3_pricing_data_processing.ipynb
│   └── 3_fact_data_processing/
│       ├── 1_full_load_fact.ipynb
│       └── 2_incremental_load_fact.ipynb
│
├── 2_dashboarding/
│   ├── denormalise_table_query_fmcg.txt
│   └── fmcg_dashboard.pdf
│
├── resources/
│   ├── databricks_project.excalidraw
│   └── project_architecture.png
│
└── README.md
```

## Data Sources

The repository includes sample CSV files for two business entities.

### Parent company

The parent-company full-load folder contains:

- `dim_customers.csv` – customer dimension data.
- `dim_products.csv` – product dimension data.
- `dim_gross_price.csv` – product pricing by year.
- `fact_orders.csv` – historical order fact data.

The parent incremental-load folder contains additional order data and a SQL `COPY INTO` example for loading the incremental fact file into the parent Gold fact table.

### Child company

The child-company data is organized into customer, product, gross-price, and order datasets. Order files are separated into landing and incremental-load locations. The full-load order files represent daily order data, which is later aggregated to monthly grain for consolidation with the parent company.

## Data Engineering Workflow

### 1. Environment and catalog setup

The setup notebooks create the `fmcg` catalog and its Bronze, Silver, and Gold schemas. The utilities notebook defines the schema names used by the processing notebooks:

- `bronze`
- `silver`
- `gold`

The date-dimension notebook generates month-start dates from January 2024 through December 2025 and derives date key, year, month, and quarter attributes.

### 2. Dimension processing

Customer, product, and gross-price datasets are processed into the Medallion layers.

**Customer processing** includes:

- Loading source CSV data and recording ingestion metadata.
- Removing duplicate customer records.
- Trimming customer-name whitespace and standardizing name casing.
- Correcting known city spelling variations.
- Applying confirmed city values for specified customer records where city data is missing.
- Standardizing customer attributes to align with the parent-company model, including customer, market, platform, and channel fields.
- Writing the resulting dimension data to Delta tables and preparing the Gold customer dimension.

**Product processing** includes:

- Removing duplicate product records.
- Standardizing category casing and correcting the `Protien` spelling to `Protein`.
- Deriving product division and variant attributes.
- Generating a deterministic product code from the product name.
- Standardizing product identifiers and product naming.
- Writing the cleaned product dimension to the child Gold layer and merging it into the parent Gold product dimension.

**Gross-price processing** is implemented in the pricing data-processing notebook. It is intended to prepare the pricing dimension for the Gold model.

### 3. Full-load order processing

The full-load fact notebook processes child-company order files through the following steps:

1. Read CSV files from the order landing directory.
2. Add ingestion timestamp and source-file metadata.
3. Append the ingested records to the Bronze order table.
4. Move processed source files from the landing directory to the processed directory.
5. Clean order records in Silver, including missing quantity filtering, customer identifier standardization, date parsing, and duplicate removal.
6. Join orders with the Silver product dimension to obtain the product code.
7. Create or update the Silver order table using Delta Lake `MERGE` logic.
8. Build the child Gold fact table with standardized fields such as date, customer code, product code, and sold quantity.
9. Aggregate daily child-company sales to month-start, product, and customer grain.
10. Merge the monthly aggregates into the parent company's Gold fact table.

### 4. Incremental order processing

The incremental fact notebook follows a similar Bronze-to-Silver-to-Gold process for newly arrived order files. It uses Delta Lake merge operations to insert new records and update matching records, and stages the newly processed data for downstream aggregation.

For parent-company consolidation, the notebook identifies the months affected by the incremental child records, recalculates the monthly product/customer totals for those months, and merges the recalculated results into the parent Gold fact table. This allows affected monthly totals to be refreshed rather than treating each daily incremental record as a separate monthly fact.

The repository also contains a parent-company incremental-load SQL example using `COPY INTO`.

### 5. Enriched analytical view

The SQL in `2_dashboarding/denormalise_table_query_fmcg.txt` creates the view:

`fmcg.gold.vw_fact_orders_enriched`

The view combines the Gold fact table with the date, customer, product, and gross-price dimensions. It exposes descriptive attributes and calculates:

```sql
total_amount_inr = sold_quantity * price_inr
```

This denormalized view is designed to support reporting and dashboard analysis without requiring dashboard queries to repeat the dimension joins.

## Gold Data Model

The main Gold model contains the following analytical tables:

| Table | Description |
|---|---|
| `fmcg.gold.dim_date` | Monthly date dimension with year, month, and quarter attributes |
| `fmcg.gold.dim_customers` | Standardized customer dimension |
| `fmcg.gold.dim_products` | Standardized product dimension |
| `fmcg.gold.dim_gross_price` | Product gross-price dimension by year |
| `fmcg.gold.fact_orders` | Consolidated monthly sales fact table |
| `fmcg.gold.vw_fact_orders_enriched` | Enriched reporting view joining fact and dimension data |

The child-company processing also creates child-specific Gold outputs, including `sb_dim_*` dimension tables and `sb_fact_orders`, before merging the relevant data into the parent-company model.

## Dashboard

The `2_dashboarding/fmcg_dashboard.pdf` file contains an exported Databricks dashboard named **FMCG Dashboard**. The included dashboard presents business performance metrics and visualizations such as:

- Total revenue.
- Total quantity sold.
- Unique customers.
- Average selling price.
- Top products by revenue.
- Revenue share by channel.
- Monthly revenue trend.
- Customer revenue analysis.
- Top variants by revenue.

The dashboard uses the enriched sales data prepared by the Gold layer.

## Setup and Execution

This project is implemented as Databricks notebooks and is intended to run in a Databricks environment with access to the required source storage.

### Prerequisites

- A Databricks workspace with a cluster or compute environment that supports Apache Spark and Delta Lake.
- Permission to create and use the `fmcg` catalog and its schemas.
- Access to the source CSV files in the configured storage location.
- Appropriate permissions for reading and moving files in the source storage location.

### Configure source paths

The processing notebooks contain storage paths that refer to the project environment, including:

```python
s3://sportsbar-final/
```

Before running the notebooks, update these paths to the location where the project data is stored and ensure the Databricks compute has the required access. The order notebooks also use landing and processed subdirectories.

### Import notebooks into Databricks

1. Extract or clone this repository.
2. Import the notebooks under `1_codes/` into your Databricks workspace, preserving their logical folder organization.
3. Update the `%run` reference to the location of `utilities` in your workspace. The notebooks currently reference `/Workspace/consolidated_pipeline/1_setup/utilities`.
4. Update source storage paths and any environment-specific table references where necessary.

### Recommended execution order

1. `1_codes/1_setup/setup_catalog.ipynb`
2. `1_codes/1_setup/utilities.ipynb`
3. `1_codes/1_setup/dim_date_table_creation.ipynb`
4. `1_codes/2_dimension_data_processing/1_customers_data_processing.ipynb`
5. `1_codes/2_dimension_data_processing/2_products_data_processing.ipynb`
6. `1_codes/2_dimension_data_processing/3_pricing_data_processing.ipynb`
7. `1_codes/3_fact_data_processing/1_full_load_fact.ipynb`
8. `1_codes/3_fact_data_processing/2_incremental_load_fact.ipynb` when incremental data is available
9. Run the SQL in `2_dashboarding/denormalise_table_query_fmcg.txt` to create or refresh the enriched view.

Run the full-load pipeline before the incremental pipeline so that the base dimension and fact tables exist. The incremental notebook expects the relevant Gold and Silver tables to have been created by the earlier processing steps.

## Key Engineering Concepts Demonstrated

- Medallion architecture using Bronze, Silver, and Gold layers.
- Batch ingestion of CSV files into Delta Lake.
- Ingestion metadata using timestamps and source-file metadata.
- Data quality transformations and standardization with PySpark.
- Dimensional modelling with fact and dimension tables.
- Delta Lake Change Data Feed table options.
- Delta Lake `MERGE` for upserts and incremental processing.
- Full-load and incremental-load processing patterns.
- Daily-to-monthly aggregation for cross-company data consolidation.
- SQL-based denormalization for analytics and reporting.

## Notes

- The notebooks contain environment-specific workspace paths, catalog/table references, and an S3 source path. These must be configured for the environment in which the project is executed.
- The repository includes a dashboard PDF export and its supporting SQL query; it does not include a separate dashboard deployment configuration.
- The project uses the `fmcg` catalog name in several notebook and SQL references. Keep the catalog configuration consistent when adapting the project.

---

**Project:** FMCG Data Engineering & Analytics Project  
**Primary focus:** Parent and child company data integration, incremental sales processing, and analytics-ready data modelling.
