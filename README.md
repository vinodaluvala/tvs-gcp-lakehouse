# End-to-End Data Engineering Platform on Google Cloud (GCP)

## Overview
This repository contains a **production-style, end-to-end data engineering project** built on **Google Cloud Platform (GCP)**, simulating a real-world **TVS Motors–like sales analytics use case**.

The project demonstrates how to design, orchestrate, govern, and operate a **modern analytics platform** using **event-driven ingestion**, **Medallion architecture**, **SQL-first transformations**, and **enterprise-grade metadata governance**.

---

## Key Objectives
- Build a scalable **Bronze–Silver–Gold** data architecture
- Enable **event-driven orchestration** using GCS file uploads
- Implement **fact–dimension modeling with SCD Type 2**
- Enforce **data quality, freshness, and uniqueness**
- Capture **column-level lineage and sensitivity metadata**
- Produce **analytics-ready views and materialized views**

---

## Tech Stack
**Cloud Platform**
- Google Cloud Platform (GCP)

**Storage & Ingestion**
- Google Cloud Storage (GCS)

**Orchestration**
- Cloud Composer (Apache Airflow)
- Eventarc (GCS → Cloud Run trigger)
- Cloud Run (Airflow API trigger service)

**Data Warehouse**
- BigQuery

**Transformations**
- Dataform (SQL-first transformations & assertions)

**Governance & Metadata**
- Dataplex Universal Catalog
- Column-level lineage
- Data sensitivity tagging

**Analytics**
- BigQuery Views
- BigQuery Materialized Views

---

## Data Architecture (Medallion Model)

### 🥉 Bronze Layer
- Raw CSV files ingested from GCS
- Schema-on-read
- No transformations applied

### 🥈 Silver Layer
- Cleaned and standardized datasets
- Type casting, null handling
- Business-ready entities

### 🥇 Gold Layer
- Dimensional model
- Fact and Dimension tables
- **SCD Type 2** implementation for dimensions
- Surrogate key strategy
- Analytics-optimized schemas

---

## Orchestration Flow
1. CSV file uploaded to **GCS**
2. **Eventarc** detects `object.finalize`
3. Event triggers **Cloud Run**
4. Cloud Run securely calls **Airflow REST API**
5. **Cloud Composer DAG** executes:
   - Bronze ingestion
   - Silver transformations
   - Gold dimensions & facts
   - Data quality checks

---

## Data Modeling
- **Dimensions**
  - Customers (SCD Type 2)
  - Products
  - Dealers
  - Employees
- **Fact**
  - Sales fact table
- **Surrogate keys** generated using deterministic logic
- Hash-based change detection for SCD processing

---

## Data Quality & Assertions
Implemented using **Dataform assertions**:
- NOT NULL checks
- Uniqueness checks
- Freshness checks on fact tables
- Fail-fast design to prevent bad data propagation

---

## Governance & Metadata
Using **Dataplex Universal Catalog**:
- Automatic dataset and table discovery
- Column-level lineage (Silver → Gold → Views)
- Data sensitivity classification (PII tagging)
- Centralized metadata search and exploration

---

## Analytics Layer
- Logical views for reporting
- Materialized views for performance optimization
- Designed for BI tools and ad-hoc analysis

---

## Key Learnings
- Designing **event-driven data pipelines**
- Handling **SCD Type 2** in a cloud-native warehouse
- Bridging **batch ingestion with API-based orchestration**
- Applying **SQL-first transformations at scale**
- Implementing **enterprise data governance** on GCP
- Understanding **BigQuery lineage and materialized view constraints**

---

## Repository Structure

