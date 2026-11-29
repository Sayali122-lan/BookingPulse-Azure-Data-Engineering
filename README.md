# BookingPulse Azure – Hotel Data Engineering Platform

An end-to-end hotel booking data engineering project demonstrating batch and streaming ingestion, data quality engineering, PySpark transformations, Delta Lake, advanced SQL analytics, dimensional modelling, Azure Data Factory orchestration and GitHub Actions CI validation.

---

## 1. Project Overview

**BookingPulse Azure** is a portfolio-grade data engineering project designed to process hotel booking information and transform raw booking records into reliable, analytics-ready datasets.

The project demonstrates a Medallion Architecture consisting of Bronze, Silver and Gold layers. It includes Azure Data Factory for batch ingestion, Databricks Free Edition for distributed data processing, Structured Streaming for simulated event ingestion, and advanced SQL analytics for hotel booking insights.

### Project Information

| Attribute | Details |
|---|---|
| Project Name | BookingPulse Azure |
| Domain | Hotel Booking and Hospitality |
| Dataset | 100,000 hotel booking records |
| Currency | INR |
| Azure Region | Central India |
| Data Processing | PySpark and SQL |
| Storage Format | Delta Lake and CSV |
| Version Control | GitHub |
| CI | GitHub Actions |

## 2. Architecture

The project currently consists of independent Azure Data Factory and Databricks workflows.

### 2.1 Azure Data Factory – Batch Ingestion

```text
             Hotel Booking CSV
                     |
                     v
              ADLS Gen2
                Landing
                     |
                     v
          Azure Data Factory
                     |
                     v
              Copy Data
                Activity
                     |
                     v
            Get Metadata
                Activity
                     |
                     v
           File Validation
                     |
              +------+------+
              |             |
              v             v
          Success         Failure
              |             |
              v             v
          ADLS Gen2      Fail Activity
          bronze_adf
```

### 2.2 Databricks – Batch Data Processing

```text
             Hotel Booking CSV
                     |
                     v
           Databricks Free Edition
                     |
                     v
                BRONZE
               Raw Delta
                     |
                     v
             DATA QUALITY
               VALIDATION
                     |
              +------+------+
              |             |
              v             v
             SILVER      QUARANTINE
          Valid Records  Rejected Records
              |
              v
              GOLD
       +------+-------+
       |              |
       v              v
   Dimensions      Fact Tables
       |              |
       +------+-------+
              |
              v
        Aggregations
              |
              v
         CSV EXPORTS
              |
              v
       Manual upload to
          ADLS Gen2
```

### 2.3 Structured Streaming Architecture

```text
       Booking Event Records
           JSON Files
               |
               v
      Databricks Structured
           Streaming
               |
               v
       Streaming Validation
               |
               v
        Valid Event Records
               |
               v
          Delta Output
               |
               v
        Checkpoint Storage
               |
               v
       Event Reconciliation
```

**Architecture limitation:** Databricks Free Edition uses Unity Catalog Managed Volumes. The ADF and Databricks workflows are separate. Transformed Databricks exports are manually uploaded to ADLS Gen2. Direct ADF-to-Databricks orchestration and automated deployment are not implemented.

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Microsoft Azure | Cloud platform |
| Azure Data Factory | Batch ingestion and pipeline execution |
| ADLS Gen2 | Cloud data storage |
| Azure Databricks Free Edition | Data processing environment |
| PySpark | Distributed data transformations |
| Structured Streaming | Simulated streaming ingestion |
| Delta Lake | Transactional data storage |
| Unity Catalog Volumes | Managed notebook data storage |
| Python | Data engineering logic |
| SQL | Advanced analytics and transformations |
| GitHub | Source control and documentation |
| GitHub Actions | Automated CI validation |
| Power BI | Potential future reporting layer |

## 4. Azure Resources

| Resource | Name |
|---|---|
| Resource Group | `rg-bookingpulse-dev` |
| Storage Account | `stbookingpulsedev26` |
| Data Factory | `adf-bookingpulse-dev-26` |
| Azure Region | Central India |
| ADLS Gen2 Container | `bookingpulse` |

### ADLS Gen2 Folder Structure

```text
bookingpulse/
|
|-- landing/
|-- bronze/
|-- bronze_adf/
|-- silver/
|-- quarantine/
|-- gold/
|-- audit/
|-- checkpoints/
```

The `audit` and `checkpoints` folders are reserved in ADLS. Databricks streaming checkpoints are maintained separately in the Databricks managed volume.

## 5. Project Implementation

### 5.1 Bronze Layer – Data Ingestion

Implemented raw hotel booking data ingestion using PySpark.

**Implementation:**

- Ingested 100,000 hotel booking records.
- Validated source record counts.
- Applied the Bronze ingestion process.
- Stored raw data in Delta format.
- Verified Bronze Delta storage.

**Execution results:**

| Metric | Result |
|---|---:|
| Source records | 100,000 |
| Bronze records | 100,000 |
| Validation | PASSED |

### 5.2 Azure Data Factory – Batch Ingestion

Created the Azure Data Factory pipeline:

`PL_BookingPulse_Bronze_Ingestion`

**Pipeline components:**

| Component | Name |
|---|---|
| Linked Service | `LS_ADLS_BookingPulse` |
| Source Dataset | `DS_BookingPulse_Landing_CSV` |
| Destination Dataset | `DS_BookingPulse_Bronze_CSV` |
| Copy Activity | `Copy_BookingPulse_CSV` |
| Metadata Activity | `Get_Bronze_File_Metadata` |
| Validation Activity | `Validate_Bronze_File_Exists` |

**Pipeline capabilities:**

- Parameterized source and destination filenames.
- Copy Data activity for CSV ingestion.
- Metadata validation using file existence.
- Success and failure handling using variable activities.
- Fail activity for unsuccessful ingestion.
- Retry configuration and activity timeout settings.
- Manual pipeline execution and monitoring.

**Execution evidence:**

- Multiple successful manual pipeline runs.
- Successful CSV copy to ADLS Gen2 `bronze_adf`.
- File existence validation completed successfully.
- Failure handling tested using a missing source file.
- Copy activity error details captured through Azure Monitor.

**Monitoring note:** Azure Data Factory Monitor provides pipeline run and activity-level execution information. A persistent custom audit-log file writer has not yet been implemented.

### 5.3 Silver Layer – Data Quality and Transformation

Implemented data quality checks and business transformations using PySpark.

**Data quality checks:**

- Null value analysis.
- Duplicate booking ID validation.
- Missing customer ID identification.
- Invalid checkout date identification.
- Rejected record classification.
- Record count reconciliation.

**Quarantine rules:**

| Validation rule | Rejected records |
|---|---:|
| Missing customer ID | 200 |
| Invalid checkout date | 40 |
| Total quarantined | 240 |

Invalid records are separated from valid records and stored independently for data quality management.

**Silver execution results:**

| Metric | Records |
|---|---:|
| Bronze records | 100,000 |
| Silver valid records | 99,760 |
| Quarantined records | 240 |
| Duplicate booking IDs in Silver | 0 |

**Record reconciliation:**

```text
Bronze Records      = 100,000
Silver Records      =  99,760
Quarantine Records  =     240
--------------------------------
Processed Records   = 100,000

Difference           =       0
Status               = PASSED
```

**Business transformations:**

Created additional business columns:

- `stay_nights`
- `guest_count`
- `booking_lead_days`
- `booking_year`
- `booking_month`

Saved the enriched Silver dataset and quarantined records in Delta format.

### 5.4 Gold Layer – Dimensional Modelling

Implemented the Gold layer using Delta Lake.

**Dimension tables:**

- `dim_hotel`
- `dim_customer`
- `dim_date`
- `dim_date_original`

**Fact table:**

- `fact_bookings`

**Business aggregation tables:**

- `agg_booking_status`
- `agg_hotel_performance`
- `agg_monthly_bookings`
- `agg_revenue_by_country`

The date dimensions support booking-date, check-in-date and check-out-date analysis.

### 5.5 Performance Optimization

Implemented and demonstrated Spark and Delta Lake optimization techniques.

**Optimization topics:**

- Broadcast joins.
- Partitioning strategy analysis.
- Predicate pushdown.
- Column pruning.
- Logical and physical execution plan comparison.
- Delta Lake OPTIMIZE.
- Z-Ordering.
- Delta transaction history inspection.
- VACUUM DRY RUN and file-retention validation.

These exercises demonstrate practical approaches to query performance improvement and Delta Lake data management.

### 5.6 Data Export

Exported Silver, Quarantine and Gold datasets from Databricks as CSV files.

**Exported datasets:**

- Silver valid records.
- Quarantine records.
- Gold dimensions.
- Gold fact table.
- Gold business aggregations.

The exported files were manually uploaded to corresponding ADLS Gen2 folders.

This provides cloud-storage copies of the transformed datasets but is not an automated Databricks-to-ADLS integration.

### 5.7 Streaming Ingestion – Structured Streaming

Implemented a simulated booking event ingestion workflow using PySpark Structured Streaming in Databricks Free Edition.

**Implementation features:**

- JSON-based booking event source.
- Structured Streaming file source.
- Micro-batch processing using the `availableNow` trigger.
- Streaming data quality validation.
- Valid and invalid event classification.
- Delta Lake streaming output.
- Checkpoint-based processing.
- Event ID duplicate validation.
- Streaming output reconciliation.

**Execution results:**

| Metric | Result |
|---|---:|
| Input booking events | 5 |
| Validated output records | 5 |
| Distinct event IDs | 5 |
| Duplicate event IDs | 0 |
| Checkpoint verification | PASSED |

**Important:** This is a simulated file-based streaming demonstration. It is not a live Kafka, Event Hubs or production event-broker integration.

### 5.8 Advanced SQL Analytics

Implemented dedicated advanced SQL exercises using hotel booking data.

**SQL concepts demonstrated:**

- Common Table Expressions (CTEs).
- Window functions.
- `ROW_NUMBER()`.
- `RANK()`.
- `DENSE_RANK()`.
- `LAG()` and `LEAD()`.
- Running and cumulative revenue.
- Hotel revenue ranking.
- Customer segmentation.
- Conditional aggregation.
- Booking status analysis.
- Hotel performance analysis.
- Hotel performance capstone.

These queries demonstrate analytical SQL capabilities for hotel booking, revenue and customer behaviour analysis.

### 5.9 CI/CD – GitHub Actions

Implemented a GitHub Actions Continuous Integration workflow.

**Workflow location:**

`.github/workflows/ci.yml`

**Automated validation:**

- Python notebook syntax validation.
- GitHub Actions YAML validation.
- Workflow execution on repository pushes.

**Execution evidence:**

- GitHub Actions workflow created successfully.
- Workflow triggered following repository updates.
- CI validation completed successfully.
- Successful workflow execution visible in GitHub Actions.

**Deployment limitation:** Automated deployment to Azure Data Factory and Databricks is not configured. The current workflow performs code validation rather than infrastructure or notebook deployment.

## 6. Execution Evidence and Screenshots

Execution screenshots are maintained in the `screenshots/` directory.

### Bronze and Silver

- [Bronze ingestion success](screenshots/bronze_ingestion_success.png)
- [Data quality validation](screenshots/data_quality_validation.png)
- [Silver quarantine results](screenshots/silver_quarantine_results.png)
- [Silver business transformations](screenshots/silver_business_transformations.png)
- [Silver Delta verification](screenshots/silver_delta_verification.png)

### Gold Layer

- [Gold dimension tables](screenshots/gold_dimension_tables.png)
- [Gold fact table validation](screenshots/gold_fact_table_validation.png)
- [Gold business aggregations](screenshots/gold_business_aggregations.png)
- [Gold aggregation reconciliation](screenshots/gold_aggregation_reconciliation.png)
- [Gold date dimension comparison](screenshots/gold_date_dimension_comparison.png)

### Performance Optimization

- [Broadcast join optimization](screenshots/gold_broadcast_join.png)
- [Join execution comparison](screenshots/gold_join_execution_comparison.png)
- [Partitioning analysis](screenshots/gold_partitioning_analysis.png)
- [Delta OPTIMIZE](screenshots/gold_delta_optimize.png)
- [Delta Z-Ordering](screenshots/gold_delta_zordering.png)
- [Delta table history](screenshots/gold_delta_table_history.png)

### Advanced SQL

- [Advanced SQL CTE hotel revenue](screenshots/advanced_sql_cte_hotel_revenue.png)
- [Advanced SQL window functions](screenshots/advanced_sql_window_functions.png)
- [Advanced SQL hotel ranking](screenshots/advanced_sql_hotel_ranking.png)
- [Window functions exercise](screenshots/advanced_sql_exercise_09_window_functions.png)
- [CTE customer segmentation](screenshots/advanced_sql_exercise_10_cte_customer_segmentation.png)
- [Conditional aggregation](screenshots/advanced_sql_exercise_11_conditional_aggregation.png)
- [Hotel performance capstone](screenshots/advanced_sql_exercise_12_hotel_performance_capstone.png)

### Azure Data Factory

- [ADF orchestration workflow](screenshots/adf_orchestration_workflow.png)
- [ADF pipeline run history](screenshots/adf_pipeline_run_history.png)
- [ADF failed pipeline run](screenshots/adf_failed_pipeline_run.png)
- [ADF Copy activity error details](screenshots/adf_copy_activity_error.png)
- [Data reconciliation](screenshots/data_reconciliation.png)

Additional streaming and CI execution evidence can be added to this section when their screenshot filenames are finalized.

## 7. Repository Structure

```text
BookingPulse-Azure-Data-Engineering/
|
|-- notebooks/
|   |-- BookingPulse_Bronze_Ingestion.py
|   |-- BookingPulse_Silver_Transformation.py
|   |-- BookingPulse_Gold_Analytics.py
|   |-- BookingPulse_Streaming_Ingestion.py
|   |-- BookingPulse_Advanced_SQL.py
|
|-- .github/
|   |-- workflows/
|       |-- ci.yml
|
|-- screenshots/
|   |-- README.md
|   |-- bronze_ingestion_success.png
|   |-- data_quality_validation.png
|   |-- silver_quarantine_results.png
|   |-- silver_business_transformations.png
|   |-- silver_delta_verification.png
|   |-- gold_dimension_tables.png
|   |-- gold_fact_table_validation.png
|   |-- gold_business_aggregations.png
|   |-- gold_aggregation_reconciliation.png
|   |-- gold_broadcast_join.png
|   |-- gold_delta_optimize.png
|   |-- gold_delta_zordering.png
|   |-- gold_delta_table_history.png
|   |-- advanced_sql_*.png
|   |-- adf_*.png
|
|-- README.md
|-- LICENSE
|-- .gitignore
```

## 8. Client Requirement Coverage – 12 Evaluation Areas

| # | Client requirement | BookingPulse implementation | Status |
|---|---|---|---|
| 1 | Data ingestion and extraction – Batch and Streaming | ADF CSV batch ingestion and simulated PySpark Structured Streaming | Implemented with simulation limitation |
| 2 | ETL/ELT pipeline development | ADF batch copy and separate PySpark Bronze, Silver and Gold transformations | Partial – workflows are separate |
| 3 | Data cleaning and validation | Null checks, invalid dates, quarantine, duplicate checks and reconciliation | Implemented |
| 4 | SQL and advanced database concepts | CTEs, window functions, ranking, aggregation and analytical SQL | Implemented |
| 5 | Python-based data processing | Python and PySpark transformations | Implemented |
| 6 | Data warehousing and data modelling | Fact, dimension and business aggregation tables | Implemented |
| 7 | Cloud-based data engineering architecture | Azure Data Factory, ADLS Gen2 and Databricks Free Edition | Partial – separate environments |
| 8 | Workflow orchestration and scheduling | ADF ingestion workflow, validation and manual execution | Partial |
| 9 | Data quality monitoring and error handling | Quarantine, reconciliation, ADF failure handling and Monitor evidence | Partial |
| 10 | Pipeline performance optimization and scalability | Broadcast joins, partitioning, pruning, OPTIMIZE and Z-Ordering | Implemented |
| 11 | CI/CD, automation and deployment | GitHub Actions CI validation | Partial – deployment pending |
| 12 | Documentation and end-to-end architecture design | README, architecture, implementation details and screenshots | Implemented for current scope |

## 9. Business Use Cases

The BookingPulse platform supports analytical use cases such as:

- Hotel booking performance analysis.
- Revenue analysis.
- Monthly booking trends.
- Hotel and country-level comparisons.
- Booking cancellation analysis.
- Customer booking behaviour.
- Hotel performance reporting.
- Customer segmentation.
- Booking status analysis.

## 10. Future Enhancements

The following enhancements can extend the current implementation:

1. Integrate ADF with a supported Azure Databricks environment.
2. Automate Databricks-to-ADLS data movement.
3. Implement centralized persistent audit logging.
4. Add production event ingestion through Azure Event Hubs or Kafka.
5. Extend GitHub Actions to deployment pipelines.
6. Implement automated environment configuration and infrastructure deployment.
7. Develop Power BI dashboards using Gold datasets.

## 11. Project Completion Status

| Component | Status |
|---|---|
| Azure Resource Group and Storage | Completed |
| ADLS Gen2 folder structure | Completed |
| ADF Linked Service | Completed |
| ADF Bronze ingestion pipeline | Completed |
| ADF metadata validation | Completed |
| ADF failure handling | Completed |
| Databricks Bronze ingestion | Completed |
| Silver transformations | Completed |
| Quarantine handling | Completed |
| Gold dimensional modelling | Completed |
| Gold business aggregations | Completed |
| Delta Lake optimization | Completed |
| Silver, Quarantine and Gold exports | Completed |
| Structured Streaming demonstration | Completed |
| Advanced SQL exercises | Completed |
| GitHub Actions CI validation | Completed |
| Automated ADF-to-Databricks integration | Pending |
| Persistent centralized audit logging | Pending |
| Automated CI/CD deployment | Pending |
| Power BI dashboard | Planned |

## 12. Author

Developed as an independent portfolio project to demonstrate practical data engineering capabilities across Microsoft Azure, Azure Data Factory, ADLS Gen2, Databricks, PySpark, Structured Streaming, Delta Lake, advanced SQL, data quality engineering and GitHub Actions.

---

**Project repository:** [BookingPulse Azure – GitHub](https://github.com/Sayali122-lan/BookingPulse-Azure-Data-Engineering)

*This project documents the implemented workflows and their current integration boundaries. Simulated streaming and manual data transfers are explicitly identified to distinguish demonstrated capabilities from production integrations.*
