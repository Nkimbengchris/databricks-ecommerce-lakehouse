# E-commerce catalog health on Spark

[![Run checks](https://github.com/Nkimbengchris/databricks-ecommerce-lakehouse/actions/workflows/catalog.yml/badge.svg)](https://github.com/Nkimbengchris/databricks-ecommerce-lakehouse/actions/workflows/catalog.yml)

**Should a retailer use this export to forecast sales?** The file contains prices and stock observations, with no order IDs, quantities sold or event dates. It can show where zero stock appears in the sample. Estimating demand would require a dated order history and a reliable product key.

[PySpark pipeline](catalog.py) · [Databricks notebook](Ecomm_big_data.ipynb) · [Input CSV](ecommerce_dataset.csv)

## How the catalog check works

```mermaid
flowchart TD
  A["PySpark reads CSV and casts column types"] --> B{"Valid identifiers and numeric ranges?"}
  B -->|Yes| C["Keep valid rows including zero stock"]
  B -->|No| D["Separate rejected observations"]
  C --> E["Count observations and zeroes by category"]
  E --> F["Check group totals and input counts"]
  D -->|Reject count| F
```

The [local PySpark job](catalog.py) checks that valid and rejected rows account for the input and that category totals match the valid rows. The [Databricks notebook](Ecomm_big_data.ipynb) can also write Delta tables when explicitly enabled.

## What changed when zero stock was kept?

The original positive-stock filter removed all 199 observations that matter for this question. The revised rule accepts zero, rejects negative stock and reconciles the category report to its input.

| Category | Observations | Zero stock | Share |
|---|---:|---:|---:|
| Electronics | 19,963 | 48 | 0.240% |
| Books | 20,129 | 46 | 0.229% |
| Apparel | 20,067 | 37 | 0.184% |
| Footwear | 20,103 | 36 | 0.179% |
| Home Appliances | 19,737 | 32 | 0.162% |
| **Total** | **99,999** | **199** | **0.199%** |

The CSV has 9,000 distinct product IDs. IDs repeat across categories. A row represents one observation, and the percentages describe this file only. They cannot establish stockout duration or lost sales.

## Would I use these models?

I would keep the baseline. A product-ID hash split placed 79,598 rows in training and 20,401 in evaluation. No identifier appears on both sides. Price, discount and tax rate were the only inputs.

| Task | Baseline | Model | What I would do |
|---|---:|---:|---|
| Stock level, RMSE in units | Mean 145.066 | Linear regression 145.060 | Collect historical inventory movements before retraining. |
| Popularity index ≥ 50, accuracy | Majority 49.80% | Logistic regression 50.18% | Check label quality and collect behavior data. |

Both gains are small on this single split. There is no time axis for a forward test. The location clustering exercise is exploratory and uses only 15 aggregates.

## Reproduce locally

With Python 3.12 and Java 17, run from the repository root.

```bash
python -m pip install -r requirements.txt
python catalog.py           # category report and reconciliation
python catalog.py --models  # also run the baselines and clustering
```

## Databricks and Tableau

Open the notebook alongside the Python module in a Git folder, point the source at your volume and select a sandbox schema. The default run reads only. Set `publish_delta` to true to create four new Delta tables. For Tableau, connect to `catalog_category_health` using your own workspace. The connection template needs your host and compute path. The original PDF is an archival export and uses superseded metric labels.
