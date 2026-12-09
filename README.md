# BookingPulse Azure
## Hotel Inventory, Dynamic Pricing & Analytics Platform

An end-to-end data engineering portfolio project that transforms hotel booking records into validated, analytics-ready datasets using Azure Data Lake Storage Gen2, Azure Databricks, PySpark, Delta Lake, advanced SQL, Azure Data Factory and Power BI.

**Repository:** https://github.com/Sayali122-lan/BookingPulse-Azure-Data-Engineering

## 1. Project overview

BookingPulse demonstrates a cloud-based hotel booking data platform built around a Bronze, Silver and Gold Medallion architecture. The solution lands booking data, applies data quality rules, creates curated Silver data, builds a dimensional Gold model and analytical aggregates, and presents results through Power BI.

### Business objectives
- Consolidate raw hotel booking data into a consistent analytical foundation.
- Improve data trust through cleansing, quarantine and reconciliation.
- Create reusable dimensions, a booking fact table and business aggregates.
- Support analysis of booking status, hotel performance, booking trends and revenue by country.
- Demonstrate processing, orchestration, monitoring, optimization and deployment practices.

## 2. Technology stack

| Area | Technology |
|---|---|
| Cloud | Microsoft Azure |
| Data lake | Azure Data Lake Storage Gen2 |
| Processing | Azure Databricks, Python, PySpark, Spark SQL |
| Storage format | Delta Lake |
| Orchestration | Azure Data Factory |
| API integration | Databricks Jobs REST API |
| Reporting | Power BI |
| Source control | GitHub |
| CI/CD | GitHub Actions, Azure OIDC, ARM templates |

## 3. High-level architecture

```mermaid
flowchart TD
    A[Hotel booking CSV source] --> B[ADLS Gen2 - Bronze]
    B --> C[Azure Databricks - PySpark]
    C --> D[Silver: cleansing and validation]
    D --> E[Quarantine: rejected records]
    D --> F[Gold: dimensions and fact table]
    F --> G[Gold analytical aggregates]
    G --> H[Power BI reports]
    I[Azure Data Factory] -->|REST API: trigger and poll| C
    I -->|Audit records| J[ADLS Gen2 audit folder]
    K[GitHub] --> L[GitHub Actions CI]
    K --> M[ADF ARM deployment workflow]
    M --> I
```

### Data flow
1. A 100,000-row hotel booking CSV dataset, denominated in INR, is placed in the Bronze data lake location.
2. Databricks reads the raw data and applies Silver-layer cleaning and business transformations.
3. Records that fail defined quality checks are separated into quarantine output.
4. Curated Silver data feeds the Gold dimensional model and business aggregates.
5. Power BI uses curated analytical outputs for booking and hotel analysis.
6. Azure Data Factory invokes Databricks jobs through REST API activities, checks execution state and writes audit records.

**Ingestion scope:** The initial CSV source was uploaded manually through the Azure Portal. The streaming demonstration uses Spark Structured Streaming with a file source and checkpointing. It is a development demonstration, not a production Kafka or Azure Event Hubs integration.

## 4. Medallion architecture

### Bronze layer
- Raw source landing location: `bookingpulse/bronze/bookingpulse_hotel_bookings_100k_INR.csv`
- Dataset size: 100,000 records.
- Dataset currency: INR.
- Ingestion and execution evidence: `screenshots/01_Bronze_Streaming_Ingestion/`.

### Silver layer
Silver processing applies data cleaning, standardization, business transformations and validation.

Documented derived attributes:
- `stay_nights`
- `guest_count`
- `booking_lead_days`
- `booking_year`
- `booking_month`

Recorded validation outcome:

| Measure | Result |
|---|---:|
| Input records | 100,000 |
| Valid Silver records | 99,760 |
| Quarantined records | 240 |
| Missing Customer ID | 200 |
| Invalid Checkout Date | 40 |
| Reconciliation difference | 0 |

The reconciliation is 100,000 input records = 99,760 valid + 240 quarantined.

### Gold layer
Documented Gold outputs:
- `dim_customer`
- `dim_date`
- `dim_date_original`
- `dim_hotel`
- `dim_room`
- `fact_bookings`
- `agg_booking_status`
- `agg_hotel_performance`
- `agg_monthly_bookings`
- `agg_revenue_by_country`

These outputs support booking status, hotel performance, monthly trends and revenue-by-country analysis.

## 5. Streaming demonstration

The repository includes a PySpark Structured Streaming development exercise using a file source and Delta output. It demonstrates source creation, checkpoint configuration, incremental processing with `availableNow` mode, Delta output and validation assertions.

This is a file-source streaming demonstration. It does not represent a continuously running production event service, and no Kafka/Event Hubs broker integration is claimed.

Evidence: `screenshots/01_Bronze_Streaming_Ingestion/`.

## 6. SQL and Python processing

Python and PySpark notebooks implement ingestion, transformation and analytics. Advanced SQL exercises include:
- Common Table Expressions (CTEs).
- Window functions and ranking.
- Customer segmentation.
- Conditional aggregation.
- Hotel revenue and performance analysis.
- Hotel performance capstone analysis.

Evidence: `screenshots/05_Advanced_SQL/`.

## 7. Data quality, reconciliation and error handling

Data quality is addressed through validation rules, quarantine handling and reconciliation checks:
- Missing Customer ID detection.
- Invalid Checkout Date detection.
- Bronze-to-Silver record reconciliation.
- Gold aggregation and fact/dimension validation.
- Pipeline audit logging and failure evidence.

Evidence:
- `screenshots/02_Silver_Transformation/`
- `screenshots/03_Data_Quality_Validation/`
- `screenshots/06_ADF_Orchestration_Monitoring/`

## 8. Orchestration and monitoring

Azure Data Factory orchestrates Databricks job execution through REST API activities. The implemented pattern includes:
1. Retrieve an access token.
2. Trigger a Databricks job using the Jobs REST API.
3. Poll the Databricks run status.
4. Track the Databricks lifecycle state.
5. Write an audit record to ADLS Gen2.

Project history includes successful Bronze, Silver and Gold processing/orchestration evidence, the Advanced SQL job-trigger proof of concept and Master Orchestration audit work.

**Scheduling note:** A successful triggered execution is not, by itself, proof of a recurring production schedule. Review the deployed ADF trigger configuration before describing a recurring schedule as active.

Evidence: `screenshots/06_ADF_Orchestration_Monitoring/`.

## 9. Performance and Delta Lake practices

Gold notebooks and screenshot evidence cover:
- Partitioning strategy analysis.
- Predicate and column pruning.
- Broadcast join optimization.
- Logical and physical execution-plan comparison.
- Delta `OPTIMIZE`.
- Z-Ordering.
- Delta transaction history.
- `VACUUM` dry-run validation.

Performance gains should be quantified only where captured before/after measurements exist.

Evidence: `screenshots/04_Gold_Data_Modeling/`.

## 10. CI/CD and deployment

GitHub Actions workflows provide:
- Python syntax validation.
- Ruff code checks.
- Workflow YAML validation.
- Repository structure checks.
- Azure Data Factory ARM template deployment.

The ADF deployment workflow uses GitHub OIDC authentication and deploys the generated ARM template from the `adf_publish` branch to the Azure resource group.

Previously verified project evidence includes successful CI validation, successful Azure OIDC login, successful ARM deployment, successful ADLS linked-service connection testing and successful ADF validation.

The `main` branch contains project source and documentation. The `adf_publish` branch contains ADF-generated deployment artifacts.

## 11. Power BI analytics

The repository contains evidence screenshots for the BookingPulse booking dashboard and hotel analysis report.

Evidence: `screenshots/07_PowerBI_Analytics/`.

## 12. Repository structure

```text
BookingPulse-Azure-Data-Engineering/
├── .github/
│   └── workflows/
├── adf/
│   └── arm-template/
├── notebooks/
├── screenshots/
│   ├── 01_Bronze_Streaming_Ingestion/
│   ├── 02_Silver_Transformation/
│   ├── 03_Data_Quality_Validation/
│   ├── 04_Gold_Data_Modeling/
│   ├── 05_Advanced_SQL/
│   ├── 06_ADF_Orchestration_Monitoring/
│   └── 07_PowerBI_Analytics/
├── factory/
├── .gitignore
├── LICENSE
└── README.md
```

The `adf_publish` branch contains the ADF-generated factory deployment export, including ARM templates and generated linked-template assets.

## 13. Evidence index

| Evaluation area | Evidence location |
|---|---|
| Batch and streaming ingestion | `screenshots/01_Bronze_Streaming_Ingestion/` |
| ETL/ELT and Silver transformations | `screenshots/02_Silver_Transformation/` |
| Data quality and validation | `screenshots/03_Data_Quality_Validation/` |
| Data modelling and Gold analytics | `screenshots/04_Gold_Data_Modeling/` |
| Advanced SQL | `screenshots/05_Advanced_SQL/` |
| Orchestration, monitoring and errors | `screenshots/06_ADF_Orchestration_Monitoring/` |
| Power BI analytics | `screenshots/07_PowerBI_Analytics/` |
| Source code | `notebooks/` |
| CI/CD workflows | `.github/workflows/` |
| ADF deployment export | `adf_publish` branch |

## 14. Mapping to the 12 evaluation areas

| # | Evaluation area | Project implementation |
|---:|---|---|
| 1 | Data ingestion and extraction (Batch and Streaming) | Batch CSV ingestion and Structured Streaming file-source demonstration. |
| 2 | ETL/ELT pipeline development | Bronze, Silver and Gold processing notebooks and ADF orchestration. |
| 3 | Data cleaning, transformation and validation | Silver cleansing, business columns, quarantine and reconciliation. |
| 4 | SQL and advanced database concepts | CTEs, window functions, ranking, conditional aggregation and analytical queries. |
| 5 | Python-based data processing | Python and PySpark notebooks. |
| 6 | Data warehousing and data modelling | Gold dimensions, fact table and analytical aggregates. |
| 7 | Cloud-based data engineering architecture | ADLS Gen2, Databricks, ADF and Power BI on Azure. |
| 8 | Workflow orchestration and scheduling | ADF REST API job trigger, polling and audit; verify active schedule triggers separately. |
| 9 | Data quality monitoring and error handling | Quarantine, reconciliation, audit logs and pipeline failure evidence. |
| 10 | Pipeline performance optimization and scalability | Partitioning, pruning, broadcast joins, execution plans and Delta optimization exercises. |
| 11 | CI/CD, automation and deployment | GitHub Actions CI, OIDC authentication and ADF ARM deployment. |
| 12 | Documentation and end-to-end architecture design | README, architecture diagram, notebooks and categorized execution evidence. |

## 15. Suggested end-to-end demonstration

1. Explain the business problem and architecture.
2. Show the Bronze source dataset and ingestion evidence.
3. Explain Silver processing and the 99,760 valid / 240 quarantined outcome.
4. Demonstrate quarantine and reconciliation checks.
5. Review Gold dimensions, fact table and analytical aggregates.
6. Run selected advanced SQL examples.
7. Show the Structured Streaming file-source demonstration and checkpoint evidence.
8. Show ADF orchestration, Databricks job execution, polling and audit output.
9. Review performance optimization evidence.
10. Present Power BI dashboard screenshots.
11. Show GitHub CI validation and successful ADF ARM deployment evidence.

## 16. Scope and implementation notes

- Initial Bronze CSV upload is manual; do not describe source landing as fully automated.
- Streaming is demonstrated with Spark Structured Streaming file input; do not describe it as production Kafka/Event Hubs streaming.
- Confirm ADF trigger configuration before claiming recurring scheduling is active.
- Successful CI and ARM deployment runs verify those executions; do not imply every future repository change is automatically deployed unless the workflow configuration supports it.
- Use captured before/after measurements when making quantified performance claims.

## 17. Conclusion

BookingPulse brings together cloud data storage, distributed processing, data quality, dimensional modelling, analytical SQL, orchestration, Delta Lake optimization, CI/CD and reporting in one portfolio project. It provides source notebooks, categorized execution evidence and an end-to-end architecture narrative aligned to the 12 requested data engineering evaluation areas.
