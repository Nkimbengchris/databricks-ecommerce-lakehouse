# Databricks E-Commerce Lakehouse

E-commerce analytics project built on Databricks, using a medallion (bronze / silver / gold) approach to clean transactional data, model it for analysis, and support machine-learning and dashboarding use cases.

## Architecture

- **Bronze** — raw e-commerce data landed as-is
- **Silver** — cleaned, deduplicated, and conformed records
- **Gold** — analytics-ready tables for reporting and ML features

## What this project covers

- Data cleaning and transformation with PySpark on Databricks
- Medallion architecture for separating raw, cleaned, and curated data
- Exploratory analysis and machine-learning modelling in notebooks
- Tableau dashboards built on the curated layer

## Tech stack

Databricks · PySpark · SQL · Python · Tableau

## Status

Portfolio project. Planned improvements: reproducible pipeline code outside notebooks, automated data-quality tests, and CI.
