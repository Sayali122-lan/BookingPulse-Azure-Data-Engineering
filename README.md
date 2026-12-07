# BookingPulse Azure

## Hotel Inventory, Dynamic Pricing & Analytics Platform

An end-to-end Azure data engineering portfolio project that transforms
hotel booking records into trusted analytical datasets using Azure Data
Lake Storage Gen2, Azure Databricks, PySpark, Delta Lake, advanced SQL,
Azure Data Factory and Power BI.

[![Azure](https://img.shields.io/badge/Cloud-Microsoft%20Azure-0078D4)](https://azure.microsoft.com/)
[![Databricks](https://img.shields.io/badge/Processing-Azure%20Databricks-FF3621)](https://www.databricks.com/)
[![Python](https://img.shields.io/badge/Language-Python%203.x-3776AB)](https://www.python.org/)
[![Delta
Lake](https://img.shields.io/badge/Storage-Delta%20Lake-00ADD8)](https://delta.io/)
[![Power
BI](https://img.shields.io/badge/Analytics-Power%20BI-F2C811)](https://powerbi.microsoft.com/)
[![License](https://img.shields.io/badge/License-MIT-green)](LICENSE)

------------------------------------------------------------------------

## 1. Project overview

BookingPulse Azure is a hotel booking data platform designed to
demonstrate how raw transactional data can be ingested, validated,
transformed, modelled and exposed for business analytics.

The implementation uses the Medallion Architecture:

-   **Bronze:** preserve and ingest source booking data.
-   **Silver:** cleanse, validate and separate invalid records.
-   **Gold:** create dimensional, fact and business aggregation tables.

Azure Data Factory coordinates Databricks jobs through the Databricks
Jobs REST API. It triggers processing, polls job lifecycle status and
writes layer-specific JSON audit records to ADLS Gen2. Power BI is used
to explore the resulting business datasets.

### Project highlights

-   100,000 source hotel booking records, with INR as the dataset
    currency.
-   Bronze, Silver and Gold processing using PySpark and Delta Lake.
-   Data quality checks and quarantine handling.
-   Advanced SQL exercises using CTEs, window functions and
    aggregations.
-   Fact and dimension modelling, plus business aggregation tables.
-   ADF-to-Databricks REST API orchestration and lifecycle polling.
-   Layer-wise JSON audit logging in ADLS Gen2.
-   Spark and Delta Lake optimization exercises.
-   Streaming ingestion development exercise.
-   Power BI dashboard/report evidence.
-   GitHub Actions workflow for repository validation.

## 2. Business problem and objectives

Hotel booking data can contain incomplete customer details, invalid
dates and records that are unsuitable for reporting. Business teams also
need consistent ways to analyze revenue, booking trends, hotel
performance and country-level results.

This project addresses those needs by building a repeatable data
processing flow that:

1.  Retains the original source records.
2.  Identifies invalid or incomplete records.
3.  Produces a validated Silver dataset and a separate quarantine set.
4.  Creates reusable Gold fact, dimension and aggregation tables.
5.  Demonstrates analytical SQL and Spark optimization techniques.
6.  Orchestrates Databricks processing and records execution audit
    information.
7.  Supplies curated data for Power BI analysis.

## 3. End-to-end architecture

``` mermaid
flowchart TD
    A[Hotel Booking CSV<br/>100,000 records] --> B[ADLS Gen2<br/>Bronze source]
    B --> C[Azure Data Factory]
    C --> D[Databricks Bronze processing]
    D --> E[Databricks Silver transformation]
    E --> F[Databricks Gold analytics]
    F --> G[Delta Lake analytical tables]
    G --> H[Power BI reports]
    C --> I[Databricks Jobs REST API]
    I --> D
    I --> E
    I --> F
    C --> J[ADLS Gen2 audit folder]
    D --> J
    E --> J
    F --> J
```

### Architecture components

  -----------------------------------------------------------------------
  Component               Technology              Responsibility
  ----------------------- ----------------------- -----------------------
  Source                  CSV                     Hotel booking records

  Data lake               Azure Data Lake Storage Source, processing and
                          Gen2                    audit storage

  Orchestration           Azure Data Factory      Pipeline execution and
                                                  coordination

  Processing              Azure Databricks        Distributed data
                                                  processing

  Transformation          Python / PySpark        Cleansing and business
                                                  logic

  Querying                SQL                     Analytical queries

  Table format            Delta Lake              Reliable analytical
                                                  tables and history

  Reporting               Power BI                Business reporting

  Source control          GitHub                  Version control and
                                                  documentation

  CI validation           GitHub Actions          Repository validation
                                                  workflow
  -----------------------------------------------------------------------

## 4. Technology stack

**Cloud and orchestration:** Microsoft Azure, Azure Data Factory, Azure
Data Lake Storage Gen2, Azure Databricks and Databricks Jobs REST API.

**Data engineering:** Python, PySpark, SQL, Delta Lake, Medallion
Architecture, ETL/ELT and data quality validation.

**Analytics and engineering practices:** Dimensional modelling, Spark
execution plan analysis, partitioning, pruning, broadcast joins, Delta
OPTIMIZE, Z-Ordering, transaction history, VACUUM dry-run, Power BI,
GitHub and GitHub Actions.

## 5. Source dataset

  Attribute           Value
  ------------------- ------------------------------------
  Dataset             Hotel booking dataset
  Record count        100,000
  Format              CSV
  Currency            INR
  Storage             Azure Data Lake Storage Gen2
  Initial upload      Manual upload through Azure Portal
  Processing engine   Azure Databricks

Source file:

``` text
bookingpulse/
└── bronze/
    └── bookingpulse_hotel_bookings_100k_INR.csv
```

> **Implementation note:** The initial source file is uploaded manually
> to ADLS Gen2 in this version. The project does not claim a fully
> automated source-to-lake ingestion process.

## 6. Build the environment from scratch

The following sequence describes how to reproduce the development
environment. Azure resource names below reflect the development
environment used for this project. If a name is unavailable in your
subscription, choose a globally unique alternative and update the
relevant configuration.

### Step 1 --- Prerequisites

Prepare an Azure subscription, permissions to create Azure resources, an
Azure Databricks workspace, a GitHub account, the hotel booking CSV
dataset and Power BI Desktop if you want to explore the reporting layer.

Do not commit access tokens, passwords, connection strings, service
principal secrets or other credentials to GitHub.

### Step 2 --- Create the Azure resource group

In the Azure Portal, open **Resource groups**, select **Create**, choose
your subscription and create the development resource group.

``` text
rg-bookingpulse-dev
```

### Step 3 --- Create an ADLS Gen2 storage account

1.  Open **Storage accounts** and select **Create**.
2.  Select the resource group and provide a globally unique storage
    account name.
3.  In advanced settings, enable **Hierarchical namespace**.
4.  Complete deployment.
5.  Create a container named `bookingpulse`.

Development storage account:

``` text
stbookingpulsedev26
```

Logical folders:

``` text
bookingpulse/
├── bronze/
├── silver/
├── gold/
└── audit/
```

Create the folders required by the notebooks and pipeline. Folder names
and output paths must match the paths configured in the code.

### Step 4 --- Upload the source CSV

1.  Open the `bookingpulse` container.
2.  Create or open the `bronze` folder.
3.  Upload `bookingpulse_hotel_bookings_100k_INR.csv`.
4.  Confirm that the file is visible in the container.

This initial upload is manual in the current implementation.

### Step 5 --- Create and configure Azure Databricks

1.  Create or open an Azure Databricks workspace.
2.  Launch the workspace.
3.  Import or open the project notebooks from the repository.
4.  Configure the storage paths and access method used by your
    workspace.
5.  Confirm that the notebook can read the source data before running
    the transformation stages.

The development implementation used Databricks Free Edition. Workspace
capabilities and storage access options can differ by edition and
account configuration.

### Step 6 --- Configure storage access securely

Databricks notebooks need access to source and output data. Configure an
access method supported by your workspace and Azure environment.

For ADF audit writes, the implementation uses the Data Factory managed
identity with Azure Storage authentication. Assign the required storage
data-plane role, such as **Storage Blob Data Contributor**, at the
appropriate scope.

Keep credentials out of notebooks and source control. Use managed
identity or an approved secret-management mechanism wherever supported.

### Step 7 --- Create and configure Azure Data Factory

1.  Create an Azure Data Factory instance in the development resource
    group.
2.  Open **Author**.
3.  Create or import the orchestration pipeline activities.
4.  Configure the Databricks Jobs REST API Web activities.
5.  Configure token retrieval using a secure approach suitable for the
    environment.
6.  Configure job status polling and audit-write activities.
7.  Validate the pipeline and run a test execution.

Development Data Factory:

``` text
adf-bookingpulse-dev-26
```

The orchestration pattern is described in Section 10.

### Step 8 --- Clone the GitHub repository

``` bash
git clone https://github.com/Sayali122-lan/BookingPulse-Azure-Data-Engineering.git
cd BookingPulse-Azure-Data-Engineering
```

Review the notebooks, workflow and screenshots before changing
environment-specific paths.

## 7. Medallion implementation

### 7.1 Bronze --- raw data ingestion

**Notebook:** `notebooks/BookingPulse_Bronze_Ingestion.py`

Purpose: read and preserve the source booking data in the Bronze layer.

Implemented work:

-   Read the hotel booking CSV.
-   Validate the source structure.
-   Load the 100,000 source records.
-   Retain the raw data for downstream processing.
-   Prepare the data for Silver transformations.

### 7.2 Silver --- cleansing and validation

**Notebook:** `notebooks/BookingPulse_Silver_Transformation.py`

Purpose: convert raw booking records into clean, validated data and
separate invalid records.

Implemented checks and transformations:

-   Customer ID validation.
-   Checkout date validation.
-   Missing-value identification.
-   Invalid-record separation and quarantine.
-   Business transformations.
-   Data quality reconciliation.

Business columns include `stay_nights`, `guest_count`,
`booking_lead_days`, `booking_year` and `booking_month`.

#### Silver data quality results

  Metric                    Records
  ----------------------- ---------
  Source records            100,000
  Cleaned records            99,760
  Quarantined records           240
  Missing Customer ID           200
  Invalid Checkout Date          40

``` text
Source records = Cleaned records + Quarantined records

100,000 = 99,760 + 240

Difference = 0
```

All source records are accounted for in this reconciliation.

### 7.3 Gold --- analytics and data modelling

**Notebook:** `notebooks/BookingPulse_Gold_Analytics.py`

Purpose: produce business-ready datasets using dimensional modelling and
aggregations.

**Dimension tables**

  Table                 Purpose
  --------------------- -------------------------------------------
  `dim_customer`        Customer information
  `dim_date`            Date dimension
  `dim_date_original`   Preserved original date dimension version
  `dim_hotel`           Hotel information
  `dim_room`            Room information

**Fact table**

  Table             Purpose
  ----------------- ---------------------------------------
  `fact_bookings`   Booking-level transactional fact data

**Aggregation tables**

  Table                      Business purpose
  -------------------------- -------------------------------
  `agg_booking_status`       Booking status analysis
  `agg_hotel_performance`    Hotel performance analysis
  `agg_monthly_bookings`     Monthly booking trends
  `agg_revenue_by_country`   Country-wise revenue analysis

## 8. Advanced SQL

**Notebook:** `notebooks/BookingPulse_Advanced_SQL.py`

The SQL exercises demonstrate analytical query patterns used in data
engineering and reporting:

-   Common Table Expressions (CTEs).
-   Window functions and ranking functions.
-   Hotel revenue analysis and ranking.
-   Customer segmentation.
-   Conditional aggregation.
-   Booking status analysis.
-   Hotel performance analysis.
-   Country-wise revenue aggregation.

## 9. Delta Lake and Spark optimization

The Gold layer includes optimization and investigation exercises. The
repository contains screenshots documenting these activities.

  -----------------------------------------------------------------------
  Topic                               Purpose
  ----------------------------------- -----------------------------------
  Partitioning analysis               Examine data organization
                                      strategies

  Predicate and column pruning        Reduce unnecessary data scanning

  Broadcast joins                     Evaluate join strategy for suitable
                                      smaller datasets

  Join execution comparison           Compare Spark execution behaviour

  Logical and physical plans          Inspect query execution plans

  Delta `OPTIMIZE`                    Compact Delta data files

  Delta transaction history           Inspect table operations and
                                      versions

  Z-Ordering                          Demonstrate data layout
                                      optimization

  `VACUUM` dry run                    Review candidate file cleanup
                                      without deleting files
  -----------------------------------------------------------------------

Actual performance gains depend on data volume, file layout, compute and
query workload.

## 10. Azure Data Factory orchestration

Azure Data Factory integrates with Databricks using the Databricks Jobs
REST API.

### Orchestration sequence

``` mermaid
flowchart TD
    A[Retrieve Databricks token] --> B[Trigger Bronze job]
    B --> C[Poll Bronze run status]
    C --> D[Write Bronze audit]
    D --> E[Trigger Silver job]
    E --> F[Poll Silver run status]
    F --> G[Write Silver audit]
    G --> H[Trigger Gold job]
    H --> I[Poll Gold run status]
    I --> J[Write Gold audit]
```

### REST API operations

Trigger a Databricks job:

``` http
POST /api/2.2/jobs/run-now
Content-Type: application/json
```

Example request body:

``` json
{
  "job_id": 332427529892647
}
```

Retrieve a job run:

``` http
GET /api/2.2/jobs/runs/get?run_id={run_id}
```

The job ID above is the Gold job ID in the development environment. Use
the relevant job ID for each layer.

### Polling pattern

1.  A Web activity triggers a Databricks job.
2.  Capture the returned Databricks `run_id`.
3.  An Until activity polls the run status.
4.  A Web activity inside the loop retrieves run details.
5.  A Set Variable activity stores the lifecycle state.
6.  A Wait activity pauses between polling attempts.
7.  A final Web activity writes the layer audit record to ADLS Gen2.

The polling loop checks terminal lifecycle states. A lifecycle state
such as `TERMINATED` indicates that the run has ended; it does **not**,
by itself, prove that the task succeeded. Check the Databricks run
result state separately when validating success.

### Databricks Gold job

  Attribute            Value
  -------------------- -----------------------------------
  Job name             `JOB_BookingPulse_Gold_Analytics`
  Job ID               `332427529892647`
  Execution platform   Databricks Free Edition
  Verification         Databricks Jobs interface

The repository documents successful Bronze, Silver and Gold
orchestration activity runs and Databricks execution evidence.

## 11. Audit logging and monitoring

The pipeline writes layer-specific JSON audit records to the ADLS Gen2
`audit` folder.

``` text
bookingpulse/
└── audit/
    ├── bookingpulse_audit_<run-id>.json
    ├── bookingpulse_silver_<run-id>.json
    └── bookingpulse_gold_<run-id>.json
```

Example audit record:

``` json
{
  "pipeline_name": "PL_BookingPulse_Databricks_API_Test",
  "pipeline_run_id": "<adf-pipeline-run-id>",
  "layer": "GOLD",
  "databricks_run_id": "<databricks-run-id>",
  "status": "TERMINATED",
  "logged_at_utc": "<utc-timestamp>"
}
```

  Field                 Description
  --------------------- ----------------------------------
  `pipeline_name`       ADF pipeline name
  `pipeline_run_id`     Unique ADF pipeline execution ID
  `layer`               Processing layer
  `databricks_run_id`   Databricks execution run ID
  `status`              Databricks lifecycle status
  `logged_at_utc`       Audit timestamp in UTC

**Important:** The audit `status` field records the lifecycle state used
by this implementation. Verify the Databricks result state in the Jobs
interface to distinguish successful completion from a failed task.

## 12. Streaming ingestion exercise

**Notebook:** `notebooks/BookingPulse_Streaming_Ingestion.py`

The repository includes a development-level streaming exercise with
evidence for:

-   Streaming source creation.
-   Streaming ingestion.
-   Checkpoint verification.
-   Streaming data validation.
-   Streaming execution.

This is not a production integration with Azure Event Hubs or Apache
Kafka. A production event broker and end-to-end streaming orchestration
are future enhancements.

## 13. Power BI reporting

Power BI is used as the reporting and visualization layer for the
curated booking data.

The repository includes dashboard and hotel analysis screenshots.
Reporting focus includes hotel performance, booking trends, revenue
analysis and business-level insights.

The Power BI layer consumes analytical outputs from the Gold model.
Review the repository screenshots for the actual report pages and
visuals.

## 14. Repository structure

``` text
BookingPulse-Azure-Data-Engineering/
│
├── .github/
│   └── workflows/
│       └── ci.yml
│
├── notebooks/
│   ├── BookingPulse_Advanced_SQL.py
│   ├── BookingPulse_Bronze_Ingestion.py
│   ├── BookingPulse_Gold_Analytics.py
│   ├── BookingPulse_Silver_Transformation.py
│   └── BookingPulse_Streaming_Ingestion.py
│
├── screenshots/
│   ├── ADF orchestration and execution evidence
│   ├── Bronze ingestion evidence
│   ├── Silver transformation and quarantine evidence
│   ├── Gold modelling and aggregation evidence
│   ├── Spark and Delta optimization evidence
│   ├── Advanced SQL evidence
│   ├── Streaming evidence
│   └── Power BI evidence
│
├── .gitignore
├── LICENSE
└── README.md
```

For exact screenshot filenames, open the [`screenshots/`](screenshots/)
folder in the repository.

## 15. GitHub Actions validation

The repository contains a GitHub Actions workflow at
`.github/workflows/ci.yml`.

The workflow is configured for Python and YAML validation. It supports
repository quality checks when changes are pushed to GitHub.

This workflow is a CI validation step. It does not currently represent
automated deployment of Azure resources, ADF pipelines or Databricks
jobs.

## 16. Azure development environment

  Resource               Development configuration
  ---------------------- ------------------------------------
  Resource group         `rg-bookingpulse-dev`
  Azure Data Factory     `adf-bookingpulse-dev-26`
  Storage account        `stbookingpulsedev26`
  Storage container      `bookingpulse`
  Databricks workspace   BookingPulse development workspace
  Subscription           Azure Free Trial
  Databricks edition     Free Edition

Resource names, regions and workspace capabilities may need to be
adapted when reproducing the project in another Azure subscription.

## 17. Execution order --- from source data to reporting

Use this order when demonstrating the project:

1.  Confirm that the source CSV is present in the ADLS Gen2 Bronze
    folder.
2.  Run the Bronze ingestion notebook and verify the source record
    count.
3.  Run the Silver transformation notebook.
4.  Review cleaned and quarantined records and confirm the
    reconciliation.
5.  Run the Gold analytics notebook.
6.  Validate the dimension, fact and aggregation tables.
7.  Run the Advanced SQL notebook and review analytical query outputs.
8.  Review the Databricks job configurations and execution results.
9.  Run the ADF orchestration and inspect activity execution details.
10. Confirm that the layer audit JSON records are written to ADLS Gen2.
11. Review the streaming development notebook and its
    checkpoint/validation evidence.
12. Open the Power BI report and explain the business insights.

The current source upload and some Databricks-to-ADLS export steps are
manual. Follow the notebook's configured paths and the actual
environment setup when executing each stage.

## 18. Execution evidence

Screenshots are maintained in the `screenshots/` folder. The repository
includes evidence for:

-   Bronze ingestion success.
-   Silver business transformations.
-   Silver quarantine results.
-   Data quality reconciliation.
-   Gold dimension and fact table validation.
-   Gold aggregation reconciliation.
-   Broadcast join and join execution comparison.
-   Partitioning and predicate/column pruning.
-   Delta optimization, transaction history, Z-Ordering and VACUUM dry
    run.
-   Advanced SQL exercises.
-   Streaming source, ingestion, checkpoint and validation.
-   ADF orchestration workflow, job execution and pipeline run history.
-   Power BI dashboard and hotel analysis.

Use the screenshots alongside the notebooks; screenshots are supporting
evidence, while the notebooks contain the implementation.

## 19. Current implementation scope and limitations

  -----------------------------------------------------------------------
  Area                                Current implementation
  ----------------------------------- -----------------------------------
  Batch source data                   100,000-record CSV

  Initial source ingestion            Manual upload to ADLS Gen2

  Bronze processing                   Implemented

  Silver cleansing and validation     Implemented

  Quarantine and reconciliation       Implemented

  Gold dimensional model and          Implemented
  aggregations                        

  Advanced SQL                        Implemented

  ADF Databricks REST API             Implemented and tested
  orchestration                       

  Layer-wise audit logging            Implemented

  Spark and Delta optimization        Implemented with repository
  exercises                           evidence

  Streaming                           Development-level exercise

  Power BI                            Dashboard/report evidence included

  GitHub Actions                      CI validation workflow configured

  Azure infrastructure deployment     Not implemented
  through CI/CD                       

  Production event broker integration Not implemented

  Production scheduling and alerting  Future enhancement
  -----------------------------------------------------------------------

## 20. Future enhancements

-   Automate source ingestion using ADF or an event-driven ingestion
    pattern.
-   Automate Databricks output delivery to ADLS Gen2.
-   Integrate Azure Event Hubs or Kafka for production streaming.
-   Add production-grade monitoring, alerting and operational
    dashboards.
-   Add richer data quality metrics and failure notifications.
-   Implement environment-specific infrastructure and pipeline
    deployment.
-   Extend GitHub Actions from validation to controlled deployment.
-   Automate Power BI dataset refresh.
-   Strengthen identity, secret management and access governance.

## 21. Skills demonstrated

Azure cloud data engineering, Azure Data Factory, ADLS Gen2, Azure
Databricks, Databricks Jobs REST API, Python, PySpark, advanced SQL,
Delta Lake, Medallion Architecture, ETL/ELT, data quality validation,
quarantine and reconciliation, dimensional modelling, REST API
integration, workflow orchestration, JSON audit logging, Spark
optimization, Power BI, GitHub, GitHub Actions CI validation and
end-to-end technical documentation.

## 22. Project repository

**GitHub:**
https://github.com/Sayali122-lan/BookingPulse-Azure-Data-Engineering

The repository contains the project notebooks, CI workflow, execution
screenshots and this documentation.

## 23. License

This project is licensed under the MIT License. See [LICENSE](LICENSE)
for details.

------------------------------------------------------------------------

**BookingPulse Azure --- Turning Hotel Booking Data into Business
Insights Through Cloud Data Engineering.**
