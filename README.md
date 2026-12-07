# BookingPulse Azure
## Hotel Inventory, Dynamic Pricing & Analytics Platform

**An End-to-End Azure Data Engineering Project**

![Azure](https://img.shields.io/badge/Azure-Cloud%20Platform-0078D4?logo=microsoftazure)
![Databricks](https://img.shields.io/badge/Azure-Databricks-FF3621?logo=databricks)
![Python](https://img.shields.io/badge/Python-3.x-3776AB?logo=python)
![PySpark](https://img.shields.io/badge/PySpark-Data%20Processing-E25A1C)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Storage-00ADD8)
![ADF](https://img.shields.io/badge/Azure-Data%20Factory-0078D4)
![Power BI](https://img.shields.io/badge/Power%20BI-Analytics-F2C811?logo=powerbi)
![License](https://img.shields.io/badge/License-MIT-green)

---

## 1. Project Overview

BookingPulse Azure is an end-to-end hotel booking data engineering and analytics platform designed to transform raw hotel booking records into structured, reliable and analytics-ready datasets.

The project demonstrates how modern cloud data engineering technologies can be used to build a scalable data processing solution using Azure Data Factory, Azure Data Lake Storage Gen2, Azure Databricks, PySpark, SQL and Delta Lake.

The platform follows the **Medallion Architecture (Bronze, Silver and Gold)** to process hotel booking data, validate data quality, perform business transformations, develop dimensional models and generate business-level aggregations.

Azure Data Factory orchestrates Databricks processing through REST API integration, monitors job lifecycle status and writes execution audit records to Azure Data Lake Storage Gen2.

### Project Highlights

- 100,000 hotel booking source records.
- Medallion Architecture implementation.
- Bronze, Silver and Gold data processing.
- PySpark and advanced SQL transformations.
- Data quality validation and quarantine management.
- Delta Lake tables and transaction history.
- Dimensional data modelling.
- Hotel revenue and booking analytics.
- Azure Data Factory REST API orchestration.
- Databricks job status polling.
- Layer-wise JSON audit logging.
- GitHub-based source control and CI validation.
- Power BI dashboard and analytical reports.

---

## 2. Business Problem

Hotel booking organizations generate large volumes of transactional data from different booking channels, hotels, customers and room categories.

Raw booking data may contain missing customer information, invalid dates, inconsistent records and unstructured business information.

Without a structured data engineering platform, it becomes difficult to:

- Maintain reliable hotel booking datasets.
- Identify invalid or incomplete booking records.
- Analyze hotel revenue and performance.
- Understand booking trends across countries.
- Track monthly booking performance.
- Build reliable reporting datasets.
- Monitor data pipeline execution.

### Business Objective

Build a cloud-based data engineering platform that converts raw hotel booking data into trusted analytical datasets and supports hotel performance, revenue and booking trend analysis.

---

## 3. Solution Architecture

The platform uses Azure Data Factory for orchestration, Azure Data Lake Storage Gen2 for data storage and Azure Databricks for distributed data processing.

### 3.1 End-to-End Architecture

```mermaid
flowchart TD
    A["Hotel Booking CSV<br/>100,000 Records"]
    B["ADLS Gen2<br/>Bronze Storage"]
    C["Azure Data Factory<br/>Pipeline Orchestration"]
    D["Databricks<br/>Bronze Processing"]
    E["Databricks<br/>Silver Transformation"]
    F["Databricks<br/>Gold Analytics"]
    G["Delta Lake<br/>Analytical Tables"]
    H["ADLS Gen2<br/>JSON Audit Logs"]
    I["Power BI<br/>Business Reporting"]

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    F --> G
    C --> H
    D --> H
    E --> H
    F --> H
    G --> I
```

### 3.2 Architecture Components

| Component | Technology | Responsibility |
|---|---|---|
| Source data | CSV | Hotel booking records |
| Cloud storage | ADLS Gen2 | Data lake storage |
| Orchestration | Azure Data Factory | Pipeline execution |
| Processing | Azure Databricks | Distributed processing |
| Transformation | PySpark | Data cleansing and business logic |
| Query processing | SQL | Advanced analytical queries |
| Storage format | Delta Lake | Reliable analytical storage |
| Reporting | Power BI | Business dashboards |
| Source control | GitHub | Code and documentation |
| CI validation | GitHub Actions | Python and YAML validation |

---

## 4. Technology Stack

### Cloud Platform
- Microsoft Azure
- Azure Data Factory
- Azure Data Lake Storage Gen2
- Azure Databricks

### Data Engineering
- Python
- PySpark
- SQL
- Delta Lake
- Medallion Architecture
- Data Quality Validation
- ETL/ELT

### Orchestration and Integration
- Azure Data Factory Web Activities
- Databricks Jobs REST API
- REST API authentication
- Until activities
- Wait activities
- JSON audit logging

### Analytics and DevOps
- Power BI
- GitHub
- GitHub Actions
- YAML validation

---

## 5. Source Dataset

The project uses a hotel booking dataset containing 100,000 records.

| Attribute | Details |
|---|---|
| Dataset | Hotel Booking Dataset |
| Total records | 100,000 |
| Source format | CSV |
| Currency | INR |
| Storage | Azure Data Lake Storage Gen2 |
| Initial ingestion | Manual upload |
| Processing engine | Azure Databricks |

### Bronze Source Location

```text
bookingpulse/
└── bronze/
    └── bookingpulse_hotel_bookings_100k_INR.csv
```

The source CSV is uploaded manually through the Azure Portal in the current implementation.

---

## 6. Medallion Architecture Implementation

The platform processes data through three logical layers.

### 6.1 Bronze Layer – Raw Data Ingestion

**Objective:** Preserve and ingest the original source data.

Implementation:

- Read the hotel booking CSV.
- Validate the source structure.
- Load the 100,000 source records.
- Maintain raw data in the Bronze layer.
- Prepare the dataset for Silver transformations.

**Notebook:** `BookingPulse_Bronze_Ingestion.py`

### 6.2 Silver Layer – Cleansing and Validation

**Objective:** Convert raw booking records into clean and validated datasets.

Implemented transformations include:

- Customer ID validation.
- Checkout date validation.
- Missing-value identification.
- Invalid-record separation.
- Business transformation.
- Data quality reconciliation.

Business columns created include:

- `stay_nights`
- `guest_count`
- `booking_lead_days`
- `booking_year`
- `booking_month`

#### Silver Data Quality Results

| Metric | Records |
|---|---:|
| Source records | 100,000 |
| Cleaned records | 99,760 |
| Quarantined records | 240 |
| Missing Customer ID | 200 |
| Invalid Checkout Date | 40 |

**Reconciliation:**

```text
Source Records = Cleaned Records + Quarantined Records

100,000 = 99,760 + 240

Difference = 0
```

All source records are accounted for in the reconciliation.

**Notebook:** `BookingPulse_Silver_Transformation.py`

### 6.3 Gold Layer – Analytics and Data Modelling

**Objective:** Create business-ready analytical datasets.

The Gold layer implements dimensional modelling using fact and dimension tables.

#### Dimension Tables

| Table | Purpose |
|---|---|
| dim_customer | Customer information |
| dim_date | Date dimension |
| dim_date_original | Original date dimension version |
| dim_hotel | Hotel information |
| dim_room | Room information |

#### Fact Table

| Table | Purpose |
|---|---|
| fact_bookings | Booking-level transactional fact data |

#### Aggregation Tables

| Table | Business purpose |
|---|---|
| agg_booking_status | Booking status analysis |
| agg_hotel_performance | Hotel performance analysis |
| agg_monthly_bookings | Monthly booking trends |
| agg_revenue_by_country | Country-wise revenue analysis |

**Notebook:** `BookingPulse_Gold_Analytics.py`

---

## 7. Advanced SQL and Analytical Processing

Advanced SQL exercises are implemented to demonstrate practical SQL skills for data engineering and analytics.

Topics include:

- Common Table Expressions (CTEs).
- Window functions.
- Ranking functions.
- Revenue analysis.
- Hotel ranking.
- Customer segmentation.
- Conditional aggregation.
- Booking status analysis.
- Hotel performance analysis.
- Country-wise revenue aggregation.

**Notebook:** `BookingPulse_Advanced_SQL.py`

---

## 8. Azure Data Factory Orchestration

Azure Data Factory integrates with Azure Databricks using REST API-based job orchestration.

The implementation triggers Databricks jobs, retrieves their execution status, polls job lifecycle states and writes audit records.

### 8.1 Orchestration Workflow

```mermaid
flowchart TD
    A["Retrieve Databricks Token"]
    B["Trigger Bronze Job"]
    C["Poll Bronze Run Status"]
    D["Write Bronze Audit"]
    E["Trigger Silver Job"]
    F["Poll Silver Run Status"]
    G["Write Silver Audit"]
    H["Trigger Gold Job"]
    I["Poll Gold Run Status"]
    J["Write Gold Audit"]

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    F --> G
    G --> H
    H --> I
    I --> J
```

### 8.2 REST API Integration

The Databricks Jobs API is used to trigger processing jobs.

**Job trigger endpoint:**

```text
POST /api/2.2/jobs/run-now
```

**Job status endpoint:**

```text
GET /api/2.2/jobs/runs/get?run_id={run_id}
```

The orchestration uses:

- Web activities for REST API calls.
- Authentication token retrieval.
- Job run ID capture.
- Until activities for lifecycle polling.
- Set Variable activities for lifecycle status.
- Wait activities for polling intervals.
- Web activities for writing audit records.

### 8.3 Databricks Job Details

Gold job:

| Attribute | Value |
|---|---|
| Job name | JOB_BookingPulse_Gold_Analytics |
| Job ID | 332427529892647 |
| Execution platform | Databricks Free Edition |
| Result verification | Databricks Jobs interface |

The Bronze, Silver and Gold orchestration paths have been executed and their ADF activity runs were successful.

---

## 9. Audit Logging and Monitoring

Layer-specific audit records are written to Azure Data Lake Storage Gen2.

**Audit storage location:**

```text
bookingpulse/
└── audit/
    ├── bookingpulse_audit_<run-id>.json
    ├── bookingpulse_silver_<run-id>.json
    └── bookingpulse_gold_<run-id>.json
```

### Audit JSON Structure

Example Gold audit record:

```json
{
  "pipeline_name": "PL_BookingPulse_Databricks_API_Test",
  "pipeline_run_id": "857c81f4-0219-4d0f-9739-036f7513ca72",
  "layer": "GOLD",
  "databricks_run_id": "38905096505623",
  "status": "TERMINATED",
  "logged_at_utc": "2026-12-03T18:11:38.1068522Z"
}
```

### Audit Fields

| Field | Description |
|---|---|
| pipeline_name | ADF pipeline name |
| pipeline_run_id | Unique ADF pipeline execution ID |
| layer | Bronze, Silver or Gold |
| databricks_run_id | Databricks execution run ID |
| status | Databricks lifecycle status |
| logged_at_utc | Audit timestamp |

**Note:** `TERMINATED` represents a terminal lifecycle state. Successful completion is independently verified using the Databricks job result state.

---

## 10. Performance Optimization

The Gold layer includes practical Spark and Delta Lake optimization exercises.

The repository contains execution evidence for:

- Partitioning strategy analysis.
- Predicate and column pruning.
- Broadcast joins.
- Join execution comparison.
- Spark logical and physical execution plans.
- Delta Lake OPTIMIZE.
- Delta transaction history.
- Z-Ordering.
- VACUUM dry-run validation.

These exercises demonstrate how Spark execution and Delta Lake storage can be optimized for analytical workloads.

---

## 11. Streaming Data Processing

The project also contains a streaming ingestion notebook and supporting execution evidence.

Implemented exploration includes:

- Streaming source creation.
- Streaming ingestion.
- Checkpoint verification.
- Streaming data validation.
- Streaming execution evidence.

**Notebook:** `BookingPulse_Streaming_Ingestion.py`

The current implementation is a development-level streaming exercise, not a production Event Hubs or Kafka integration.

---

## 12. Power BI Reporting

Power BI is used for hotel booking analysis and reporting.

The repository contains dashboard and hotel analysis screenshots.

Reporting objectives include:

- Hotel performance analysis.
- Booking trends.
- Revenue analysis.
- Business-level insights.

Power BI reporting is an analytical extension of the Gold data model.

---

## 13. GitHub Repository Structure

```text
BookingPulse-Azure-Data-Engineering/
│
├── .github/
│   └── workflows/
│       └── ci.yml
│
├── notebooks/
│   ├── BookingPulse_Bronze_Ingestion.py
│   ├── BookingPulse_Silver_Transformation.py
│   ├── BookingPulse_Gold_Analytics.py
│   ├── BookingPulse_Advanced_SQL.py
│   └── BookingPulse_Streaming_Ingestion.py
│
├── screenshots/
│   ├── ADF execution evidence
│   ├── Bronze ingestion evidence
│   ├── Silver transformation evidence
│   ├── Gold analytics evidence
│   ├── Advanced SQL evidence
│   ├── Streaming evidence
│   └── Power BI evidence
│
├── .gitignore
├── LICENSE
└── README.md
```

---

## 14. Azure Environment

The development environment uses the following Azure resources:

| Resource | Configuration |
|---|---|
| Resource Group | rg-bookingpulse-dev |
| Azure Data Factory | adf-bookingpulse-dev-26 |
| Storage Account | stbookingpulsedev26 |
| Storage Container | bookingpulse |
| Databricks Workspace | BookingPulse development workspace |
| Subscription | Free Trial |

The Databricks environment uses Free Edition for development and execution.

---

## 15. Implementation and Execution Methodology

The project was developed in the following stages:

1. Create Azure resource group and cloud resources.
2. Configure ADLS Gen2 storage.
3. Upload the source hotel booking CSV.
4. Develop Bronze ingestion notebook.
5. Implement Silver cleansing and validation.
6. Build Gold dimensions, facts and aggregations.
7. Develop advanced SQL exercises.
8. Configure Databricks jobs.
9. Integrate ADF with Databricks REST APIs.
10. Implement lifecycle polling.
11. Implement layer-wise JSON audit logging.
12. Verify execution and data quality.
13. Capture screenshots and maintain GitHub documentation.
14. Implement GitHub Actions CI validation.

---

## 16. Current Project Completion Status

| Evaluation Area | Status |
|---|---|
| Batch data ingestion | Implemented |
| ETL/ELT development | Implemented |
| Data cleaning and validation | Implemented |
| Advanced SQL | Implemented |
| Python-based processing | Implemented |
| Data warehousing and modelling | Implemented |
| Azure cloud architecture | Implemented |
| ADF orchestration | Implemented and tested |
| Layer-wise audit logging | Implemented and tested |
| Performance optimization exercises | Implemented with evidence |
| Streaming ingestion | Development implementation |
| GitHub CI validation | Workflow configured |
| Production CI/CD deployment | Future enhancement |
| End-to-end documentation | In progress |

### Known Implementation Boundaries

- Initial source data ingestion uses manual upload.
- Databricks-to-ADLS export transfer is manual.
- Databricks Free Edition is used for development.
- Streaming is not integrated with a production event broker.
- Production scheduling, alerting and deployment automation remain future enhancements.

---

## 17. Future Enhancements

The following enhancements can extend the current implementation into a more production-oriented platform:

- Automated source ingestion using Azure Data Factory.
- Azure Event Hubs or Kafka integration for streaming.
- Automated Databricks-to-ADLS data movement.
- Production-grade monitoring and alerting.
- Enhanced data quality reporting.
- GitHub Actions deployment automation.
- Environment-specific deployment configurations.
- Power BI refresh automation.
- Production-grade identity and secret management.

---

## 18. Execution Evidence

Execution screenshots and validation evidence are maintained in the `screenshots/` directory.

Evidence includes:

- Bronze ingestion success.
- Silver business transformations.
- Silver quarantine results.
- Data quality reconciliation.
- Gold dimension and fact table validation.
- Gold aggregation reconciliation.
- Delta Lake optimization.
- Advanced SQL execution.
- Streaming ingestion and checkpoint validation.
- Power BI dashboard and hotel analysis.
- ADF orchestration workflow.
- Databricks job execution.
- Pipeline execution history.
- Bronze, Silver and Gold audit records.

---

## 19. Skills Demonstrated

This project demonstrates practical experience in:

- Azure Cloud Data Engineering.
- Azure Data Factory.
- Azure Data Lake Storage Gen2.
- Azure Databricks.
- Python and PySpark.
- Advanced SQL.
- Delta Lake.
- Medallion Architecture.
- ETL/ELT pipeline development.
- Data quality and reconciliation.
- Dimensional modelling.
- REST API integration.
- Workflow orchestration.
- Audit logging and monitoring.
- Spark performance optimization.
- GitHub and CI validation.
- Power BI analytics.

---

## 20. Project Repository

**GitHub:**  
https://github.com/Sayali122-lan/BookingPulse-Azure-Data-Engineering

The repository contains the Python notebooks, SQL exercises, CI workflow, execution screenshots and project documentation.

---

## 21. License

This project is licensed under the MIT License. See the `LICENSE` file for details.

---

**BookingPulse Azure – Turning Hotel Booking Data into Business Insights Through Cloud Data Engineering.**
