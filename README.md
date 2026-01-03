# PySpark ETL Pipeline – Customer Order Analytics

## 📌 Project Overview
This project demonstrates an end-to-end **ETL pipeline using PySpark**, designed to reflect real-world data engineering workflows.

The pipeline processes customer and order data to produce a clean, aggregated dataset that can be used for analytics and reporting.

This project focuses on **transformation logic and Spark fundamentals**, not infrastructure setup.

---

## 🛠️ Tech Stack
- PySpark
- Databricks (Community Edition for development)
- SQL-style DataFrame transformations

---

## 📊 Business Problem
Given customer and order data:
- Clean and standardize the schema
- Filter valid (completed) transactions
- Handle missing values
- Aggregate total order amount per customer
- Enrich results with customer details

---

## 🔄 ETL Pipeline Steps

### 1️⃣ Extract
- Input customer and order data loaded into Spark DataFrames

### 2️⃣ Transform
- Standardize column names
- Filter completed orders
- Replace null order amounts with zero
- Aggregate total order amount per customer
- Join aggregated data with customer dimension

### 3️⃣ Load
- Final DataFrame prepared for downstream analytics
- In production, this would be written to:
  - Google BigQuery
  - Cloud storage (GCS)
  - Delta tables

---

## 🧩 Key Spark Concepts Used
- SparkSession
- DataFrame transformations
- `filter`, `groupBy`, `agg`, `join`, `select`
- Lazy execution model

---

## ☁️ Production Mapping

| Practice Setup | Production Equivalent |
|---------------|-----------------------|
| Sample DataFrames | GCS / Cloud Storage |
| Databricks Notebook | Dataproc Spark Jobs |
| `show()` | Write to BigQuery / Data Lake |

---

## 🎤 Interview Talking Points
- Spark follows a lazy execution model
- Transformations are declarative and SQL-like
- Same PySpark logic works across Databricks, Dataproc, EMR
- Focus on schema design, data quality, and aggregation logic

---

## ✅ Outcome
A clean, aggregated dataset containing:
- Customer ID
- Customer Name
- City
- Total Order Amount

This project demonstrates **core PySpark ETL skills** expected from a Data Engineer with 3+ years of experience.
