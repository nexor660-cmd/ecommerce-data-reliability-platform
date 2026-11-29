# Business Requirements Document

## 1. Project Name

E-commerce Data Reliability & Order Intelligence Platform

## 2. Business Problem

E-commerce businesses process data from multiple systems, including orders, customers, products, payments and deliveries.

These datasets may contain duplicate records, missing values, incorrect references, payment mismatches and incomplete delivery information.

If these problems are not detected and handled correctly, business teams may receive inaccurate sales reports, incorrect payment reconciliation results and unreliable delivery performance metrics.

This project aims to build a data processing platform that identifies these issues and produces reliable datasets for business reporting.

## 3. Project Objectives

The platform must:

1. Ingest order, order-item, payment, customer and product data.
2. Preserve original source data for future investigation and reprocessing.
3. identify duplicate and invalid records.
4. Validate relationships between orders, customers, products and payments.
5. Identify payment reconciliation differences.
6. Separate invalid records from valid records.
7. Produce clean datasets for business reporting.
8. Record pipeline execution status and processing details.
9. Support safe pipeline reruns without creating duplicate output records.

## 4. Data Sources

The project will initially use the Olist Brazilian E-commerce public dataset.

Source files:

- `olist_orders_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_order_payments_dataset.csv`
- `olist_customers_dataset.csv`
- `olist_products_dataset.csv`

Dataset source: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

## 5. Expected Outputs

The platform will produce:

- Clean order dataset
- Validated order-item dataset
- Validated payment dataset
- Clean customer dataset
- Clean product dataset
- Daily sales summary
- Payment reconciliation report
- Delivery performance report
- Data quality exception report
- Pipeline execution report

## 6. Functional Requirements

| ID | Requirement |
|---|---|
| FR01 | The system must read the required source files. |
| FR02 | The system must validate source file availability and structure. |
| FR03 | The system must preserve original source records. |
| FR04 | The system must detect duplicate records. |
| FR05 | The system must validate required fields and relationships. |
| FR06 | The system must identify invalid records. |
| FR07 | The system must store invalid records separately for investigation. |
| FR08 | The system must create clean analytical datasets. |
| FR09 | The system must generate payment reconciliation results. |
| FR10 | The system must record pipeline execution details. |
| FR11 | The system must support safe reruns. |

## 7. Non-Functional Requirements

- Reliability: Processing should produce consistent results for the same input.
- Data integrity: Original source data must remain unchanged.
- Traceability: Each processing batch must be identifiable.
- Recoverability: Failed processing should be restartable without corrupting existing results.
- Testability: Important transformations and validation rules must have automated tests.
- Cost control: Cloud resources must be used only when required and monitored for cost.

## 8. Technology Stack

| Area | Technology |
|---|---|
| Programming | Python |
| Data processing | PySpark |
| Querying and transformations | SQL |
| Local database | PostgreSQL |
| Cloud storage | Azure Data Lake Storage Gen2 |
| Orchestration | Azure Data Factory |
| Cloud processing | Azure Databricks |
| Automated testing | pytest |
| Version control | Git and GitHub |
| Reporting | Power BI |

## 9. Project Scope

### Included

- Batch data ingestion
- Raw data preservation
- Data validation and cleaning
- Duplicate detection
- Payment reconciliation
- Analytical data preparation
- Pipeline monitoring
- Failure handling and recovery
- Automated testing

### Not Included in the Initial Version

- Real-time streaming
- Machine learning-based fraud detection
- Predictive analytics
- Live integration with an actual e-commerce application

## 10. Success Criteria

The project will be considered successful when:

1. All required source files can be processed.
2. Source records are preserved.
3. Duplicate and invalid records are identified according to documented rules.
4. Valid and rejected records can be accounted for.
5. Payment reconciliation results can be reproduced.
6. Pipeline execution details are recorded.
7. Rerunning the same batch does not create duplicate business records.
8. Gold datasets pass their defined validation tests.

## 11. Important Data Handling Rules

- Do not assume every missing value is invalid.
- Missing delivery timestamps must be evaluated against order status.
- Payments and order items can contain multiple records per order.
- Do not directly join these two datasets without aggregating them appropriately.
- Preserve the original payment currency (BRL) unless a documented conversion is required.
- Every validation rule must have a clear reason and expected outcome.

## 12. Current Development Approach

Development will begin locally using Python, SQL and PostgreSQL.

Azure services will be introduced only after the local processing workflow has been implemented and tested. Cloud resource creation will require prior cost checks.