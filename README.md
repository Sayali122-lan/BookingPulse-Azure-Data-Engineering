# BookingPulse Azure – Hotel Data Engineering & Analytics Platform

An end-to-end hotel booking data engineering and analytics project demonstrating data ingestion, data quality validation, PySpark transformations, Delta Lake, dimensional modelling, Azure Data Factory orchestration, GitHub Actions CI validation, and Power BI reporting.

---

## 1. Project Overview

**BookingPulse Azure** is a hotel booking data platform built to transform raw hotel booking records into reliable, analytics-ready datasets.

The project processes 100,000 hotel booking records using PySpark and Delta Lake, applies data quality checks, separates invalid records, builds analytical data models, and presents business insights through Power BI dashboards.

The project also demonstrates Azure-based data ingestion using Azure Data Factory (ADF) and Azure Data Lake Storage Gen2 (ADLS Gen2).

### Project Objectives

- Build a structured data engineering workflow.
- Implement Medallion Architecture (Bronze, Silver, Gold).
- Apply data quality validation and quarantine handling.
- Develop dimensional models and analytical aggregations.
- Demonstrate batch ingestion using Azure Data Factory.
- Explore file-based Structured Streaming using PySpark.
- Implement SQL analytics and performance optimization.
- Develop interactive Power BI dashboards.
- Maintain source code and validation workflows using GitHub.

---

## 2. Solution Architecture

### Logical Data Flow

```text
                 HOTEL BOOKING CSV
                  100,000 RECORDS
                         |
                         v
              AZURE DATA FACTORY
              Manual Pipeline Execution
                         |
                         v
              AZURE DATA LAKE STORAGE
                    GEN2
                 Landing / Bronze
                         |
                         v
              DATABRICKS FREE EDITION
                  PYSPARK / DELTA
                         |
             +-----------+-----------+
             |                       |
             v                       v
        BRONZE LAYER             RAW DATA
        Raw Delta Data          Validation
                                     |
                                     v
                              SILVER LAYER
                         Cleaned and Enriched Data
                                     |
                          +----------+----------+
                          |                     |
                          v                     v
                    VALID RECORDS           QUARANTINE
                          |                 Invalid Records
                          v
                     GOLD LAYER
               Fact and Dimension Tables
               Analytical Aggregations
                          |
                          v
                    POWER BI
              Interactive Dashboards

        GITHUB ACTIONS – CODE VALIDATION
        GITHUB – SOURCE CONTROL & EVIDENCE
```

### Important Environment Note

Azure Data Factory and ADLS Gen2 are provisioned in Azure.

The transformation notebooks currently run in **Databricks Free Edition**, which is a separate environment from Azure Databricks. The existing ADF pipeline does not directly execute these Free Edition notebooks.

The project therefore demonstrates Azure batch ingestion and Databricks-based transformation as separate, documented workflow components rather than claiming a fully automated ADF-to-Databricks execution chain.

---

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Microsoft Azure | Cloud platform |
| Azure Data Factory | Batch data ingestion and pipeline orchestration |
| Azure Data Lake Storage Gen2 | Cloud data storage |
| Azure Databricks Free Edition | Spark-based data engineering environment |
| Apache PySpark | Data ingestion and transformation |
| Delta Lake | Transactional data storage |
| Databricks Unity Catalog Volumes | Notebook data and layer storage |
| Python | Data engineering logic |
| Spark SQL | Analytical SQL queries |
| Power BI Desktop | Interactive dashboards |
| GitHub | Source control and project documentation |
| GitHub Actions | Automated code validation |

---

## 4. Azure Infrastructure

The project uses the following Azure resources:

| Resource | Configuration |
|---|---|
| Resource Group | `rg-bookingpulse-dev` |
| Azure Region | Central India |
| Storage Account | `stbookingpulsedev26` |
| Storage Type | StorageV2 |
| Storage Namespace | Hierarchical Namespace enabled |
| Data Factory | `adf-bookingpulse-dev-26` |
| ADLS Container | `bookingpulse` |

### ADLS Gen2 Folder Structure

```text
bookingpulse/
|
|-- landing/
|-- bronze/
|-- bronze_adf/
|-- silver/
|-- gold/
|-- audit/
|-- checkpoints/
|-- quarantine/
```

The folders provide logical separation for ingestion, processing, analytics, audit evidence and streaming checkpoints.

### Azure Data Factory Pipeline

**Pipeline:** `PL_BookingPulse_Bronze_Ingestion`

Implemented activities:

- `Get_Bronze_File_Metadata` – checks whether the source file exists.
- `Validate_Bronze_File_Exists` – validates the file availability.
- `Copy_BookingPulse_CSV` – copies the CSV from Landing to Bronze.
- Success and failure branches – set pipeline status and handle failures.

Pipeline parameters:

- `p_sourceFileName`
- `p_destinationFileName`

Default file:

`bookingpulse_hotel_bookings_100k_INR.csv`

The pipeline is manually executed. No scheduled trigger is configured.

### ADF Monitoring

ADF Monitor provides pipeline execution history and activity-level monitoring.

A controlled negative test was also performed using a missing source file to validate the failure-handling path.

The ADF audit folder is provisioned, but a persistent automated audit-log writer is not yet implemented.

---

## 5. Dataset

The project uses a hotel booking dataset containing:

- 100,000 booking records
- Customer information
- Hotel information
- Room and booking details
- Check-in and checkout dates
- Revenue and booking status information

**Dataset file:**

`bookingpulse_hotel_bookings_100k_INR.csv`

**Currency:** INR

---

## 6. Medallion Architecture

### 6.1 Bronze Layer – Raw Data Ingestion

The Bronze layer stores the raw booking data in Delta format.

Implementation:

- Read the source CSV using PySpark.
- Load 100,000 records.
- Validate record counts.
- Write the raw dataset in Delta format.
- Verify the saved Bronze data.

**Execution result:** 100,000 records successfully ingested.

### 6.2 Silver Layer – Data Quality and Transformation

The Silver layer applies data validation, cleaning and business transformations.

Data quality checks:

- Null value analysis.
- Duplicate booking ID validation.
- Missing customer ID identification.
- Invalid checkout date identification.
- Record-level quarantine handling.
- Bronze-to-Silver reconciliation.

#### Data Quality Results

| Metric | Records |
|---|---:|
| Bronze Records | 100,000 |
| Valid Silver Records | 99,760 |
| Quarantined Records | 240 |
| Missing Customer ID | 200 |
| Invalid Checkout Date | 40 |
| Duplicate Booking IDs in Silver | 0 |

#### Reconciliation

```text
Bronze Records       = 100,000
Silver Records      = 99,760
Quarantine Records  =     240
                     ---------
Total Accounted     = 100,000

Difference           = 0
Validation Status    = PASSED
```

#### Business Transformations

The Silver layer includes derived columns:

- `stay_nights`
- `guest_count`
- `booking_lead_days`
- `booking_year`
- `booking_month`

Valid and invalid records are maintained separately for downstream processing and data quality control.

### 6.3 Gold Layer – Dimensional Modelling

The Gold layer provides analytical-ready data structures.

#### Dimension Tables

- `dim_date`
- `dim_date_original`
- `dim_hotel`
- `dim_customer`
- `dim_room`

#### Fact Table

- `fact_bookings`

#### Analytical Aggregations

- `agg_booking_status`
- `agg_hotel_performance`
- `agg_monthly_bookings`
- `agg_revenue_by_country`

These datasets support hotel performance, booking trends, revenue analysis and cancellation reporting.

---

## 7. Advanced SQL Analytics

The `BookingPulse_Advanced_SQL` notebook demonstrates analytical SQL techniques.

Topics covered:

- Common Table Expressions (CTEs).
- Inner and left joins.
- Window functions.
- `ROW_NUMBER()`, `RANK()` and `DENSE_RANK()`.
- `LAG()` and `LEAD()`.
- Cumulative revenue analysis.
- Customer segmentation.
- Latest booking per customer.
- Hotel performance ranking.
- Booking status and cancellation analysis.
- Top-N analytical queries.
- Conditional aggregation.
- End-to-end analytical capstone exercise.

---

## 8. Streaming Ingestion

The `BookingPulse_Streaming_Ingestion` notebook demonstrates file-based Structured Streaming using PySpark.

Implementation:

- Generate sample JSON booking events.
- Read incoming files using `readStream`.
- Process files using `maxFilesPerTrigger`.
- Apply event validation.
- Write results to a Delta sink.
- Maintain a streaming checkpoint.
- Execute using `availableNow=True`.
- Validate processed event counts and distinct event IDs.

#### Streaming Validation Results

| Metric | Result |
|---|---:|
| Sample Events Processed | 5 |
| Distinct Event IDs | 5 |
| Duplicate Events | 0 |
| Checkpoint Verification | Passed |

**Scope:** This is a simulated file-based micro-batch streaming implementation. It is not a live Kafka or Azure Event Hubs integration.

---

## 9. Performance Optimization

The project explores Spark and Delta Lake optimization techniques.

Topics demonstrated:

- Broadcast joins.
- Partitioning strategies.
- Predicate pushdown.
- Column pruning.
- Spark logical and physical execution plans.
- Explain plan analysis.
- Delta table optimization.
- Z-Ordering.
- Delta table history.
- VACUUM DRY RUN and retention analysis.

These techniques help demonstrate performance-aware data engineering practices.

---

## 10. Power BI Dashboard

The Power BI report provides interactive hotel booking and revenue analytics using the Gold analytical datasets.

### Page 1 – Booking Dashboard

Key metrics:

- Total Bookings: 100K
- Total Revenue: ₹4.81 billion
- Cancellation Rate: 21.80%

Visualizations:

- Revenue by Country.
- Monthly Booking Trends.
- KPI cards.

![BookingPulse Booking Dashboard](screenshots/powerbi_booking_dashboard.png)

### Page 2 – Hotel Analysis

Visualizations:

- Top 10 Hotels by Bookings.
- Top 10 Hotels by Revenue.
- Country filter.
- City filter.
- Interactive visual filtering.

![BookingPulse Hotel Analysis](screenshots/powerbi_hotel_analysis.png)

The Power BI report was developed in Power BI Desktop and saved as a `.pbix` file.

---

## 11. GitHub Actions – CI Validation

GitHub Actions is configured through:

`.github/workflows/ci.yml`

The workflow runs on pushes and pull requests to the `main` branch.

Validation includes:

- Python notebook syntax compilation.
- YAML workflow validation.
- Automated CI execution.

**Latest validation result:** Successful.

This workflow validates source code and workflow configuration. Automated deployment to Azure or Databricks is not currently configured.

---

## 12. Repository Structure

```text
BookingPulse-Azure-Data-Engineering/
|
|-- .github/
|   |-- workflows/
|       |-- ci.yml
|
|-- notebooks/
|   |-- BookingPulse_Bronze_Ingestion.py
|   |-- BookingPulse_Silver_Transformation.py
|   |-- BookingPulse_Gold_Analytics.py
|   |-- BookingPulse_Advanced_SQL.py
|   |-- BookingPulse_Streaming_Ingestion.py
|
|-- screenshots/
|   |-- README.md
|   |-- powerbi_booking_dashboard.png
|   |-- powerbi_hotel_analysis.png
|   |-- adf_orchestration_workflow.png
|   |-- adf_pipeline_run_history.png
|   |-- adf_failed_pipeline_run.png
|   |-- adf_copy_activity_error.png
|   |-- reconciliation_validation.png
|   |-- bronze_ingestion_success.png
|   |-- data_quality_validation.png
|   |-- silver_quarantine_results.png
|   |-- silver_business_transformations.png
|   |-- silver_delta_verification.png
|   |-- streaming_ingestion_success.png
|   |-- streaming_data_validation.png
|   |-- streaming_checkpoint_verification.png
|
|-- .gitignore
|-- LICENSE
|-- README.md
```

---

## 13. Business Use Cases

BookingPulse supports the following business analysis scenarios:

- Hotel booking performance monitoring.
- Revenue analysis by country.
- Monthly booking trend analysis.
- Top-performing hotel identification.
- Hotel booking volume comparisons.
- Cancellation rate analysis.
- Customer booking behaviour analysis.
- Data quality and reconciliation monitoring.

---

## 14. Project Implementation Status

| Component | Status |
|---|---|
| Bronze ingestion | Completed |
| Bronze Delta storage | Completed |
| Silver data quality validation | Completed |
| Quarantine handling | Completed |
| Silver business transformations | Completed |
| Bronze-Silver-Quarantine reconciliation | Completed |
| Gold dimensional modelling | Completed |
| Gold analytical aggregations | Completed |
| Advanced SQL analytics | Completed |
| File-based Structured Streaming | Completed |
| Spark performance optimization exercises | Completed |
| Azure Data Lake Gen2 setup | Completed |
| Azure Data Factory Bronze ingestion pipeline | Completed |
| ADF manual execution and monitoring | Completed |
| Power BI dashboards | Completed |
| GitHub Actions CI validation | Completed |
| Direct ADF-to-Databricks Free Edition orchestration | Not implemented |
| Persistent automated audit-log writer | Pending |
| Automated CI/CD deployment | Pending |
| Live Kafka/Event Hubs streaming | Not implemented |

---

## 15. Future Enhancements

Potential future improvements include:

- Integrate Azure Data Factory with a supported Azure Databricks workspace for direct notebook orchestration.
- Implement persistent centralized audit logging.
- Extend GitHub Actions with deployment automation.
- Introduce incremental ingestion and watermark-based processing.
- Integrate live streaming through Azure Event Hubs or Kafka.
- Publish and refresh Power BI reports through an appropriate Power BI service environment.

---

## 16. Author

Developed as an independent portfolio project to demonstrate practical data engineering capabilities using Azure, PySpark, Delta Lake, SQL, Power BI and GitHub.

**GitHub Repository:**

https://github.com/Sayali122-lan/BookingPulse-Azure-Data-Engineering

**Project:** BookingPulse Azure – Hotel Data Engineering & Analytics Platform

**Primary Focus:** Data Engineering | Azure | PySpark | Delta Lake | SQL | Data Quality | Power BI
