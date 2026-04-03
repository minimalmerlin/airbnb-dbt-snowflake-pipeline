# Airbnb Analytics Pipeline — dbt + Snowflake

A production-style **data engineering portfolio project** implementing a multi-layer medallion architecture for Airbnb booking data. Built with dbt (data build tool) and Snowflake as the cloud data warehouse.

---

## Overview

This project ingests raw Airbnb data (bookings, listings, hosts) from a staging schema and transforms it through three structured layers into analytics-ready tables. It demonstrates advanced dbt patterns including incremental loading, slowly changing dimensions (SCD Type 2), metadata-driven pipelines, and reusable Jinja2 macros.

---

## Architecture

```
┌──────────────────────────────────────────────────────────┐
│                    Snowflake (AIRBNB DB)                  │
│                                                          │
│  [staging]          [bronze]          [silver]           │
│  Raw source  ──►  Incremental  ──►   Cleaned &           │
│  tables           ingestion         business logic       │
│                                          │               │
│                                     [gold]               │
│                                  OBT / Fact table        │
│                                  + SCD2 Snapshots        │
└──────────────────────────────────────────────────────────┘
```

### Layer Details

| Layer | Schema | Materialization | Purpose |
|-------|--------|-----------------|---------|
| **Bronze** | `AIRBNB.bronze` | Incremental Table | Raw ingestion from staging — timestamp-based delta loads |
| **Silver** | `AIRBNB.silver` | Incremental Table | Cleaning, type casting, business logic (calculated fields, categorizations) |
| **Gold** | `AIRBNB.gold` | Table + Ephemeral | Analytics-ready: One Big Table, fact table, SCD2 dimension snapshots |

---

## Tech Stack

| Component | Technology |
|-----------|-----------|
| Data Warehouse | Snowflake |
| Transformation | dbt-core >= 1.11 |
| Snowflake Adapter | dbt-snowflake >= 1.11 |
| SQL Formatter | sqlfmt |
| Python | >= 3.13 |
| Package Manager | uv |

---

## Project Structure

```
aws_dbt_snowflake_project/
├── models/
│   ├── bronze/            # Raw incremental ingestion
│   │   ├── bronze_bookings.sql
│   │   ├── bronze_listings.sql
│   │   └── bronze_hosts.sql
│   ├── silver/            # Cleaned & enriched layer
│   │   ├── silver_bookings.sql   # TOTAL_AMOUNT via multiply() macro
│   │   ├── silver_listings.sql   # PRICE_PER_NIGHT_TAG via tag() macro
│   │   └── silver_hosts.sql      # RESPONSE_RATE_QUALITY categorization
│   ├── gold/
│   │   ├── obt.sql               # One Big Table: 3-way join (booking/listing/host)
│   │   ├── fact.sql              # Fact table joining OBT + SCD2 dimensions
│   │   └── ephemeral/            # Non-materialized CTEs for gold layer
│   │       ├── bookings.sql
│   │       ├── hosts.sql
│   │       └── listings.sql
│   └── source/
│       └── sources.yml           # Source declarations + lineage tracking
├── macros/
│   ├── multiply.sql              # round(x * y, precision)
│   ├── tag.sql                   # Low / Medium / High tier categorization
│   ├── generate_schema_name.sql  # Custom schema naming override
│   └── trimmer.sql               # String utility
├── snapshots/                    # SCD Type 2 dimension tracking
│   ├── dim_bookings.yml
│   ├── dim_hosts.yml
│   └── dim_listings.yml
├── analyses/                     # Ad-hoc Jinja2 demonstrations
│   ├── explore.sql
│   ├── if_else.sql               # Conditional logic in dbt
│   └── loop.sql                  # Dynamic column generation via Jinja loop
├── tests/
│   └── source_tests.sql          # Data quality test (warn on bookings < $200)
├── dbt_project.yml
└── profiles.yml.example          # Connection config template (no credentials)
```

---

## Key dbt Features Demonstrated

### 1. Medallion Architecture (Bronze / Silver / Gold)
Three clearly separated transformation layers following industry best practices — each with its own schema, materialization strategy, and responsibility.

### 2. Incremental Loading
Bronze and Silver tables use timestamp-based incremental models to only process new records, reducing warehouse compute costs.

```sql
-- Example: bronze_bookings.sql
{{
    config(
        materialized='incremental',
        unique_key='BOOKING_ID'
    )
}}
SELECT * FROM {{ source('staging', 'bookings') }}
{% if is_incremental() %}
WHERE CREATED_AT > (SELECT MAX(CREATED_AT) FROM {{ this }})
{% endif %}
```

### 3. Reusable Jinja2 Macros

**`multiply(col1, col2, precision)`** — calculates a decimal product:
```sql
{{ multiply('NIGHTS_BOOKED', 'BOOKING_AMOUNT', 2) }} AS TOTAL_AMOUNT
```

**`tag(col)`** — tier categorization:
```sql
{{ tag('cast(PRICE_PER_NIGHT as int)') }} AS PRICE_PER_NIGHT_TAG
-- Output: 'Low' (<$100), 'Medium' (<$200), 'High' (≥$200)
```

### 4. Metadata-Driven Pipelines (Gold Layer)
The `obt.sql` and `fact.sql` models use Jinja2 configuration arrays and loops to dynamically generate multi-table joins — a pattern that scales cleanly as more dimensions are added without modifying join logic directly.

### 5. Slowly Changing Dimensions (SCD Type 2)
All three dimension tables (`dim_bookings`, `dim_listings`, `dim_hosts`) are implemented as dbt snapshots using timestamp strategy. This tracks full historical changes with `dbt_valid_from` / `dbt_valid_to` columns and a 9999-12-31 sentinel for current records — enabling point-in-time analysis.

### 6. Ephemeral Models
Intermediate CTEs in the gold layer (`bookings.sql`, `hosts.sql`, `listings.sql`) are materialized as ephemeral — they exist only in query compilation, keeping the Snowflake schema clean while reusing logic.

### 7. Source Declarations & Lineage
`sources.yml` declares upstream tables with schema, database, and table metadata. This enables dbt's data lineage graph (DAG visualization) and `source()` references across the project.

### 8. Data Quality Tests
A custom singular test warns when booking amounts fall below $200, catching potential data quality issues at the source boundary without failing the pipeline.

---

## Data Model

### Source Tables (AIRBNB.staging)

| Table | Key Fields |
|-------|-----------|
| `bookings` | BOOKING_ID, LISTING_ID, NIGHTS_BOOKED, BOOKING_AMOUNT, CREATED_AT |
| `listings` | LISTING_ID, HOST_ID, PROPERTY_TYPE, ROOM_TYPE, CITY, PRICE_PER_NIGHT |
| `hosts` | HOST_ID, HOST_NAME, IS_SUPERHOST, RESPONSE_RATE, HOST_SINCE |

### Derived Fields (Silver Layer)

| Field | Model | Logic |
|-------|-------|-------|
| `TOTAL_AMOUNT` | silver_bookings | `NIGHTS_BOOKED * BOOKING_AMOUNT` (2 decimals) |
| `PRICE_PER_NIGHT_TAG` | silver_listings | `Low` / `Medium` / `High` based on price tier |
| `RESPONSE_RATE_QUALITY` | silver_hosts | `POOR` / `FAIR` / `GOOD` / `VERY GOOD` |
| `HOST_NAME` | silver_hosts | Spaces replaced with underscores |

### Gold Layer

| Table | Type | Description |
|-------|------|-------------|
| `obt` | Table | One Big Table — denormalized join of all three silver tables |
| `fact` | Table | Fact table joining OBT with SCD2 dimension snapshots |
| `dim_bookings` | Snapshot | SCD2 booking dimension with full change history |
| `dim_listings` | Snapshot | SCD2 listing dimension |
| `dim_hosts` | Snapshot | SCD2 host dimension |

---

## Setup

### Prerequisites
- Snowflake account with `ACCOUNTADMIN` role (or equivalent)
- Python >= 3.13
- [uv](https://github.com/astral-sh/uv) package manager

### Installation

```bash
# Clone repository
git clone <repo-url>
cd AWS_DBT_Snowflake

# Install Python dependencies
uv sync

# Configure Snowflake connection
cp aws_dbt_snowflake_project/profiles.yml.example aws_dbt_snowflake_project/profiles.yml
# Edit profiles.yml with your Snowflake credentials

# Verify connection
cd aws_dbt_snowflake_project
dbt debug
```

### Snowflake Setup
Create the staging schema and seed it with Airbnb data before running dbt:

```sql
CREATE DATABASE IF NOT EXISTS AIRBNB;
CREATE SCHEMA IF NOT EXISTS AIRBNB.staging;
-- Load bookings, listings, and hosts tables into AIRBNB.staging
```

### Running the Pipeline

```bash
# Full run (all layers)
dbt run

# Run specific layer
dbt run --select bronze
dbt run --select silver
dbt run --select gold

# Run snapshots (SCD2 dimensions)
dbt snapshot

# Data quality tests
dbt test

# Generate + view lineage documentation
dbt docs generate
dbt docs serve
```

---

## Security

**Never commit `profiles.yml` to version control.** It is excluded via `.gitignore`.  
Use the provided `profiles.yml.example` as a template and populate credentials via environment variables or a secrets manager in production.

---

## Skills Demonstrated

- Modern data engineering with the **dbt framework**
- **Medallion architecture** (Bronze/Silver/Gold) design and implementation
- **Incremental loading** strategies for efficient Snowflake compute usage
- **Slowly Changing Dimensions** (SCD Type 2) via dbt snapshots
- **Jinja2 templating** for dynamic, metadata-driven SQL generation
- Custom **macro development** for reusable business logic
- **Source declarations** and data lineage tracking
- **Data quality testing** at pipeline boundaries
- **Snowflake** schema design and warehouse configuration
