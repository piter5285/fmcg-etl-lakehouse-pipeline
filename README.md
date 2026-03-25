# ETL Pipeline for FMCG Data Consolidation using Databricks & Lakehouse Architecture

A production-grade data engineering pipeline that consolidates FMCG order data from two separate companies — a parent company and a child company (Sports Bar) — into a unified Delta Lake warehouse on Databricks. The pipeline implements the **Medallion Architecture (Bronze → Silver → Gold)** and produces a single denormalized reporting view ready for dashboarding and analytics.

---

## Architecture Overview

![Project Architecture](project_architecture.png)

---

## Repository Structure

```
v1_project-de-fmcg-atlikon/
├── 0_data/
│   ├── 1_parent_company/
│   │   ├── full_load/               # Initial dimension + fact CSVs
│   │   └── incremental_load/        # Incremental order updates
│   └── 2_child_company/
│       ├── full_load/               # Customers, products, pricing + daily orders (Jul–Nov 2025)
│       └── incremental_load/        # Daily orders (Dec 2025)
├── 1_codes/
│   ├── 1_setup/                     # Catalog, schema, date dimension setup
│   ├── 2_dimension_data_processing/ # Customers, products, pricing notebooks
│   └── 3_fact_data_processing/      # Full load & incremental fact notebooks
├── 2_dashboarding/
│   ├── denormalise_table_query_fmcg.txt
│   └── fmcg_dashboard.pdf
├── resources/
│   └── databricks_project.excalidraw
└── project_architecture.png
```

---

## Data Sources

### Parent Company
| File | Description | Grain |
|---|---|---|
| `dim_customers.csv` | Customer master (market, platform, channel) | Static |
| `dim_products.csv` | Product master (division, category, variant) | Static |
| `dim_gross_price.csv` | Monthly product pricing | Monthly |
| `fact_orders.csv` | Aggregated order quantities | Monthly |

### Child Company — Sports Bar
| File | Description | Grain |
|---|---|---|
| `customers.csv` | Retail chain customer list | Static |
| `products.csv` | Sports nutrition product catalog | Static |
| `gross_price.csv` | Product pricing history | Monthly |
| `orders_YYYY_MM_DD.csv` | Daily transaction files (186 files total) | Daily |

---

## How Data Is Processed

The pipeline runs in three ordered phases:

### Phase 1 — Setup

| Notebook | What it does |
|---|---|
| `setup_catalog.ipynb` | Creates the `fmcg` catalog and `bronze`, `silver`, `gold` schemas in Databricks |
| `utilities.ipynb` | Defines shared schema constants used across all notebooks |
| `dim_date_table_creation.ipynb` | Generates a monthly date dimension table (Jan 2024 – Dec 2025) with year, quarter, and month attributes |

---

### Phase 2 — Dimension Data Processing

Each notebook follows the same Bronze → Silver → Gold → Merge pattern:

#### Customers (`1_customers_data_processing.ipynb`)

**Bronze** — Raw CSV ingested from S3 with metadata (timestamp, file name, size).

**Silver** — Data quality transformations applied:
- Deduplicate on `customer_id` (39 → 35 records)
- Fix city typos: `Bengalore` → `Bengaluru`, `Hyderbad` → `Hyderabad`, `NewDelhi` → `New Delhi`
- Apply correct title-casing to customer names
- Fill missing cities using a business-confirmed lookup table
- Enrich with derived fields: `customer` = `"name-city"`, `market` = `"India"`, `platform` = `"Sports Bar"`, `channel` = `"Acquisition"`

**Gold → Merge** — Saved as `gold.sb_dim_customers`, then Delta MERGE'd into the parent `dim_customers` table.

---

#### Products (`2_products_data_processing.ipynb`)

**Bronze** — Raw CSV ingested with metadata.

**Silver** — Data quality transformations applied:
- Deduplicate on `product_id` (20 → 18 records)
- Title-case category names: `"energy bars"` → `"Energy Bars"`
- Fix spelling: `"Protien"` → `"Protein"`
- Extract `variant` from product name using regex (e.g., `"(45g)"` → `"45g"`)
- Assign `division` via category mapping (e.g., `"Protein Bars"` → `"Nutrition"`)
- Generate deterministic `product_code` using SHA256 hash of product name
- Replace invalid `product_id` values with fallback `"999999"`

**Gold → Merge** — Saved as `gold.sb_dim_products`, then Delta MERGE'd into the parent `dim_products` table.

---

#### Pricing (`3_pricing_data_processing.ipynb`)

**Bronze** — Raw CSV ingested with metadata.

**Silver** — Data quality transformations applied:
- Normalize `month` field from 4 different date formats to `YYYY-MM-DD`
- Convert negative prices to positive using `abs()`
- Replace non-numeric price values (e.g., `"unknown"`) with `0`
- Enrich with `product_code` via join to the products silver table

**Gold → Merge** — Aggregate to one price per `product_code` per year using a window function (latest non-zero price). Saved as `gold.sb_dim_gross_price`, then Delta MERGE'd into the parent `dim_gross_price` table.

---

### Phase 3 — Fact Data Processing

#### Full Load (`1_full_load_fact.ipynb`)

**Bronze** — Appends all 155 daily CSV files (Jul–Nov 2025) from the S3 landing zone into `bronze.orders` (51,810 rows). Processed files are moved to an S3 archive directory.

**Silver** — Data quality transformations applied:
- Filter out rows with NULL `order_qty`
- Replace non-numeric `customer_id` values (e.g., `"INVALID"`) with `"999999"`
- Strip weekday prefixes from dates (e.g., `"Tuesday, July 01, 2025"` → `"2025-07-01"`) using 4-format date parsing
- Deduplicate on `(order_id, date, customer_id, product_id, order_qty)`
- Enrich with `product_code` via join to the products silver table

**Gold → Merge** — Aggregate daily records to monthly grain:
- `TRUNC(date, "MM")` + `GROUP BY product_code, customer_code` + `SUM(sold_quantity)`
- 51,810 daily rows → 3,060 monthly rows
- Delta MERGE'd into the parent `gold.fact_orders` table

---

#### Incremental Load (`2_incremental_load_fact.ipynb`)

Same processing stages as full load, applied to 31 daily files for December 2025 (8,834 new rows → 6,947 after silver cleaning → 612 monthly records after aggregation).

**Smart merge strategy for incremental updates:**
1. Identifies all months present in the incoming data (Dec 2025)
2. Re-fetches *all* child records for those affected months from `gold.sb_fact_orders`
3. Re-aggregates to monthly grain from scratch for those months
4. Delta MERGE's the re-computed monthly rows into the parent fact table

This ensures late-arriving or corrected records are fully reflected without double-counting.

---

## Final Outputs

### Gold Layer — Dimension Tables

| Table | Primary Key | Description |
|---|---|---|
| `dim_date` | `date_key` (int YYYYMM) | Monthly calendar with year, quarter, month name |
| `dim_customers` | `customer_code` | Merged customers from parent + Sports Bar |
| `dim_products` | `product_code` | Merged products from parent + Sports Bar |
| `dim_gross_price` | `product_code`, `year` | Latest valid price per product per year |

### Gold Layer — Fact Table

| Table | Grain | Description |
|---|---|---|
| `fact_orders` | Monthly | Consolidated order quantities from both companies |

Columns: `date`, `product_code`, `customer_code`, `sold_quantity`

---

### Reporting View — `vw_fact_orders_enriched`

A fully denormalized view joining all dimension and fact tables, ready for BI dashboards:

```sql
SELECT
    fo.date,
    dd.date_key, dd.year, dd.month_name, dd.month_short_name, dd.quarter, dd.year_quarter,
    dc.customer, dc.market, dc.platform, dc.channel,
    dp.division, dp.category, dp.product, dp.variant,
    fo.sold_quantity,
    gp.price_inr,
    (fo.sold_quantity * gp.price_inr) AS total_amount_inr
FROM fact_orders fo
LEFT JOIN dim_date         dd ON fo.date         = dd.month_start_date
LEFT JOIN dim_customers    dc ON fo.customer_code = dc.customer_code
LEFT JOIN dim_products     dp ON fo.product_code  = dp.product_code
LEFT JOIN dim_gross_price  gp ON fo.product_code  = gp.product_code
                              AND YEAR(fo.date)   = gp.year
```

**Key metric produced:** `total_amount_inr = sold_quantity × price_inr` — revenue in Indian Rupees per order line, enabling revenue analysis by product, customer, market, platform, channel, and time period.

---

## Technologies

| Technology | Purpose |
|---|---|
| **Databricks** | Unified analytics platform — notebooks, compute, catalog |
| **Apache Spark / PySpark** | Distributed data transformation |
| **Delta Lake** | ACID-compliant storage with Change Data Feed and time-travel |
| **AWS S3** | Raw data landing zone and processed file archive |
| **SQL** | Analytics queries and view definitions |
| **Python** | Orchestration logic, data quality functions |

---

## Key Design Decisions

- **Medallion Architecture**: Bronze (raw) → Silver (clean) → Gold (business-ready) enforces a clear separation of concerns and makes reprocessing safe.
- **Idempotent incremental loads**: Re-aggregating affected months on every incremental run prevents double-counting when data arrives late or is corrected.
- **Deterministic product codes**: SHA256 hash of product name ensures child company products get stable, reproducible codes across all load runs.
- **Delta MERGE for upserts**: All Gold-layer writes use MERGE semantics (WHEN MATCHED UPDATE / WHEN NOT MATCHED INSERT) to guarantee consistency without manual delete-insert logic.
- **Time grain bridging**: Child company delivers daily order data; the parent schema expects monthly aggregates. The pipeline aggregates at merge time to bridge the mismatch transparently.
