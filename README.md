# Databricks E-Commerce Lakehouse

E-commerce analytics on Databricks: raw transactional data cleaned and modelled through medallion layers into gold tables that support machine-learning features and Tableau dashboards. One platform, one governed path from raw events to decisions.

**Stack:** Databricks · PySpark · SQL · Python · Tableau
**Pattern:** Medallion — Bronze (raw) → Silver (cleaned, conformed) → Gold (analytics + ML ready)

```mermaid
flowchart LR
    A[E-commerce transactions] --> B[(Bronze<br/>landed as-is)]
    B -->|PySpark cleaning<br/>dedupe + conform| C[(Silver)]
    C -->|model + aggregate| D[(Gold<br/>reporting + ML features)]
    D --> E[ML models]
    D --> F[Tableau dashboards]
```

## What this covers

- **Data cleaning and transformation with PySpark** on Databricks — deduplication, type conformance, and standardisation between bronze and silver.
- **Medallion separation of concerns** — raw data is preserved untouched; every cleaning decision is explicit and repeatable in the silver layer; gold holds only analytics-ready tables.
- **Exploratory analysis and ML modelling** in notebooks on top of the curated layer, so features and dashboards read the same governed tables.
- **Tableau dashboards** built on gold, keeping metric definitions in the lakehouse rather than in the BI tool.

## Repository contents

- `Ecomm_big_data.ipynb` — the Databricks notebook: ingestion, medallion transformations, EDA, and ML modelling.
- `ecommerce_dataset.csv` — the source transactional dataset.
- `big_data - Databricks.pdf` — project report and findings.

## Status

Portfolio project. Planned hardening: move pipeline code out of notebooks into versioned modules, add automated data-quality tests, and run CI on every change — the same standards I apply to production platforms.
