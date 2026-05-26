# 📊 Retail Product Performance Dashboard

![Python](https://img.shields.io/badge/Python-3.10-3776AB?style=flat&logo=python&logoColor=white)
![Spark](https://img.shields.io/badge/Spark-3.4-E25A1C?style=flat&logo=apachespark&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=flat&logo=databricks&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-FF694B?style=flat&logo=dbt&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-29B5E8?style=flat&logo=snowflake&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-4285F4?style=flat&logo=googlebigquery&logoColor=white)
![Power BI](https://img.shields.io/badge/Power_BI-F2C811?style=flat&logo=powerbi&logoColor=black)
![Airflow](https://img.shields.io/badge/Airflow-2.7-017CEE?style=flat&logo=apacheairflow&logoColor=white)

> **"Without data, you're just another person with an opinion." – W. Edwards Deming**
> and without a proper pipeline, your data is just expensive storage 😅

---

## 💡 Why I Built This

The business team kept asking the same question every Monday morning: *"Which products are actually making us money?"*

The answer lived across 3 different source systems — a transactional database, a product catalog API, and a flat-file inventory export. Nobody had connected them properly. Reports were being built manually in Excel. Every week.

So I built this pipeline to do it properly — ingest from all three sources, clean and model the data in Databricks using Spark and dbt, load it into Snowflake and BigQuery, and wire it up to a Power BI dashboard that updates automatically. No more Monday morning Excel files.

---

## 📐 How It Works

```
Source Systems (DB + API + CSV)
        │
        ▼
  Databricks Ingestion        ← pull everything into one place first
        │
        ▼
  Spark Transformations       ← clean, join, standardize
  (Bronze → Silver)
        │
        ▼
  dbt Transformation Logic    ← business logic lives here, not in the BI tool
  (Silver → Gold)
        │
        ▼
  Data Quality Checks         ← trust nothing, verify everything
        │
        ▼
  Snowflake + BigQuery        ← dual warehouse — Snowflake for ops, BQ for analytics
        │
        ▼
  Power BI Dashboard          ← finally, answers on Monday morning
```

---

## 🗂️ Project Structure

```
retail-product-performance-dashboard/
│
├── pipeline/
│   ├── ingest.py            # pulls from DB, API, and CSV sources
│   ├── transform.py         # Spark transformations (Bronze → Silver)
│   └── quality_checks.py   # because someone will always send bad data
│
├── dbt/
│   ├── models/
│   │   ├── staging/
│   │   │   └── stg_orders.sql       # clean and standardize raw orders
│   │   └── marts/
│   │       └── revenue_kpis.sql     # revenue KPIs for Power BI
│   └── schema.yml                   # column descriptions + dbt tests
│
├── airflow/
│   └── retail_dag.py        # runs the whole thing on a schedule
│
├── config/
│   └── settings.py          # all config in one place
│
├── requirements.txt
└── README.md
```

---

## ⚙️ Tech Stack

| Layer | Technology |
|---|---|
| Ingestion | Python, REST APIs, SQL, CSV |
| Processing | Apache Spark, Databricks |
| Transformation | dbt (staging + marts models) |
| Orchestration | Apache Airflow |
| Warehousing | Snowflake (operational), GCP BigQuery (analytics) |
| Visualization | Power BI (semantic models + KPI dashboards) |
| Quality Checks | Custom Python validation framework |

---

## 🚀 Getting Started

> You'll need Databricks, Snowflake, and GCP credentials. If you're missing any of these, the pipeline will run and fail gracefully — at least the error messages are descriptive 😄

### Prerequisites
- Python 3.10+
- Databricks workspace + cluster
- Snowflake account
- GCP service account JSON key
- Apache Airflow 2.7+
- dbt-snowflake + dbt-bigquery adapters

### Installation

```bash
git clone https://github.com/KiranParitala95/retail-product-performance-dashboard.git
cd retail-product-performance-dashboard
pip install -r requirements.txt
```

### Configuration

Update `config/settings.py` with your credentials:

```python
SNOWFLAKE_ACCOUNT   = "your-snowflake-account"
SNOWFLAKE_DATABASE  = "RETAIL_DB"
GCP_PROJECT_ID      = "your-gcp-project"
DATABRICKS_HOST     = "your-databricks-host"
```

### Run the Pipeline

```bash
# Step 1 — ingest from all source systems
python pipeline/ingest.py

# Step 2 — Spark transformations Bronze → Silver
python pipeline/transform.py

# Step 3 — dbt models Silver → Gold
cd dbt && dbt run && dbt test

# Step 4 — validate everything looks right
python pipeline/quality_checks.py
```

### Or just let Airflow handle it

```bash
cp airflow/retail_dag.py $AIRFLOW_HOME/dags/
airflow dags trigger retail_performance_pipeline
```

---

## 📊 KPIs Tracked in the Dashboard

| Metric | Description | Refresh |
|---|---|---|
| Revenue by Product | Total revenue per SKU | Daily |
| Revenue by Category | Aggregated by product category | Daily |
| Month-over-Month Growth | % change vs previous month | Daily |
| Top 10 Products | Ranked by revenue contribution | Daily |
| Margin by Product | Revenue minus cost of goods | Daily |
| Units Sold | Volume tracking per product | Daily |

---

## 🔔 Alerting

Pipeline writes anomaly flags to a dedicated `data_alerts` table in Snowflake. Power BI picks these up and highlights them in the dashboard — so the business team sees data quality issues before they act on bad numbers.

---

## 🐛 Known Issues / Things I'd Fix With More Time

- dbt incremental models aren't implemented yet — full refresh runs on every execution which gets slow as the table grows. Incremental models are on the TODO list
- Power BI semantic model is manually refreshed — would hook it into a scheduled dataset refresh via Power BI REST API
- No unit tests for dbt models yet — dbt's built-in tests cover basics but custom singular tests would add more confidence
- Snowflake clustering keys aren't tuned — query performance on large date ranges could be improved

---

## 📬 Questions? Let's Talk

**Kiran Paritala** — Data Engineer
[LinkedIn](https://www.linkedin.com/in/kiran-chowdary95) · [GitHub](https://github.com/KiranParitala95) · [Email](mailto:kiranparitala95@gmail.com)

---

```python
if you_found_this_useful:
    star_the_repo()   # takes 2 seconds, means a lot 🙂
```
