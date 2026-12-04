# E-commerce Data Reliability & Order Intelligence Platform

## Azure target architecture --- 10 TB scale-ready design

**Document status:** Architecture baseline for EDR-4\
**Project:** E-commerce Data Reliability Platform\
**Source dataset:** Olist Brazilian E-Commerce Dataset\
**Primary workload:** Batch ingestion and analytics\
**Target cloud region:** Azure East US (illustrative; confirm regional
availability and pricing before deployment)

------------------------------------------------------------------------

## 1. Purpose and design decision

This document defines the Azure target architecture for the project. It
is designed around the actual project use case: ingesting e-commerce
order, item, payment, customer and product data; preserving source data;
validating records and relationships; quarantining invalid records;
reconciling payments; and publishing reliable analytical tables.

The initial portfolio implementation will use the Olist CSV dataset and
run locally first. The architecture is designed so the processing
pattern can scale to a much larger dataset, including a **10 TB batch**,
without requiring the project to provision 10 TB of cloud infrastructure
during development.

### Recommended Azure architecture

-   **Azure Data Factory (ADF):** scheduled ingestion, copy activity and
    workflow orchestration.
-   **Azure Data Lake Storage Gen2 (ADLS Gen2):** immutable landing area
    and Bronze, Silver, Gold, quarantine and audit storage.
-   **Azure Databricks Jobs:** distributed PySpark processing using job
    compute, autoscaling and Photon where supported.
-   **Delta Lake:** reliable table storage and controlled updates across
    Bronze, Silver and Gold.
-   **Databricks SQL Serverless:** SQL access to Gold tables for
    analysis and Power BI.
-   **Microsoft Entra ID and managed identities:** identity-based
    access.
-   **Azure Key Vault:** secrets that cannot be replaced by managed
    identity.
-   **Azure Monitor and Log Analytics:** infrastructure and pipeline
    monitoring.

**Design principle:** keep storage separate from compute. Store data in
ADLS Gen2, start processing compute only when a batch needs to run, and
stop job compute after completion.

------------------------------------------------------------------------

## 2. Project-specific scope and assumptions

### Business problem

E-commerce datasets can contain: - duplicate orders or source records; -
missing or invalid customer, product, payment or delivery references; -
multiple item rows and multiple payment rows for the same order; -
payment totals that do not reconcile with order or item totals; -
missing delivery timestamps that may be valid for cancelled orders; -
schema changes, missing files or incomplete source batches.

The pipeline must preserve original inputs, make data issues visible,
prevent invalid records from silently entering trusted outputs, and
support safe reruns.

### Project source datasets

The initial implementation uses these five Olist source files:

  ------------------------------------------------------------------------------------
  Source file                          Main key / relationship Main use
  ------------------------------------ ----------------------- -----------------------
  `olist_orders_dataset.csv`           `order_id`; references  Order status and
                                       `customer_id`           lifecycle dates

  `olist_order_items_dataset.csv`      `order_id`,             Items, quantities,
                                       `order_item_id`;        prices and freight
                                       references `product_id` 

  `olist_order_payments_dataset.csv`   `order_id`,             Payment method,
                                       `payment_sequential`    installments and
                                                               payment value

  `olist_customers_dataset.csv`        `customer_id`; includes Customer attributes and
                                       `customer_unique_id`    location

  `olist_products_dataset.csv`         `product_id`            Product attributes and
                                                               category
  ------------------------------------------------------------------------------------

The complete Olist dataset contains additional files. They can be added
after the initial five-file pipeline is working and the source data
dictionary has been reviewed.

### Important relationship rules

1.  `orders` is the order-level parent dataset.
2.  `order_items` can contain multiple rows per order.
3.  `order_payments` can also contain multiple rows per order.
4.  **Do not directly join raw order items to raw payments and then sum
    values.** That can multiply rows and inflate sales or payment
    totals.
5.  Aggregate item and payment data to the required order grain
    separately before joining them to order-level data.
6.  A missing delivery timestamp is not automatically an error for a
    cancelled order. Validation must consider `order_status`.
7.  Keep monetary values in the source currency (BRL) unless a
    documented conversion requirement is introduced.

### Scale assumptions

  -----------------------------------------------------------------------
  Area                                Baseline assumption
  ----------------------------------- -----------------------------------
  Initial project data                Olist CSV files; actual size is
                                      much smaller than 10 TB

  Scale target                        Architecture should be able to
                                      scale to a 10 TB batch after
                                      performance testing

  Cadence                             Batch, initially manually triggered
                                      or scheduled

  Input format                        CSV initially; Parquet/Delta for
                                      processed data

  Processing                          Deduplication, validation, joins,
                                      aggregations and reconciliation

  Output                              Three Gold datasets plus quality
                                      and execution reports

  Latency                             Hours are acceptable for the 10 TB
                                      reference design; no seconds-level
                                      SLA

  Region                              East US for illustrative cloud
                                      design only

  Development approach                Local-first; Azure deployment only
                                      after local tests pass

  Budget constraint                   Keep learning and development
                                      within the user's low monthly cloud
                                      budget; do not create cloud
                                      resources without a cost review and
                                      explicit approval
  -----------------------------------------------------------------------

**Important:** the 10 TB design is a scale-out target, not a claim that
the current Olist portfolio dataset is 10 TB or that the project needs
10 TB of cloud resources today.

------------------------------------------------------------------------

## 3. End-to-end Azure architecture

``` mermaid
flowchart TD
    A["Olist CSV source files<br/>orders, items, payments, customers, products"] --> B["Azure Data Factory<br/>Pipeline and schedule"]
    B --> C["Azure Integration Runtime<br/>Parallel copy"]
    C --> D["ADLS Gen2 - Landing<br/>Original files, batch_id, source metadata"]

    D --> E["Azure Databricks Job<br/>PySpark + autoscaling + Photon"]
    E --> F["Bronze Delta<br/>Source-aligned ingested data"]
    F --> G["Silver Delta<br/>Cleaned, typed and validated data"]
    G --> Q["Quarantine<br/>Rejected rows + rule/reason"]
    G --> H["Gold Delta tables"]

    H --> H1["daily_sales"]
    H --> H2["payment_reconciliation"]
    H --> H3["delivery_performance"]

    H1 --> I["Databricks SQL Serverless"]
    H2 --> I
    H3 --> I
    I --> J["Power BI / SQL consumers"]

    B --> M["ADF run history"]
    E --> N["Azure Monitor + Log Analytics"]
    E --> O["Audit and data-quality Delta tables"]
    G --> O
    Q --> O

    ID["Microsoft Entra ID<br/>Managed identities / RBAC / ACLs"] -.-> B
    ID -.-> D
    ID -.-> E
    KV["Azure Key Vault<br/>Only for required secrets"] -.-> B
    KV -.-> E
```

### Data flow

1.  ADF starts a batch and assigns or receives a unique `batch_id`.
2.  ADF copies source files into the ADLS Gen2 Landing area. Original
    files are retained and not overwritten.
3.  A Databricks job reads only the files for that batch.
4.  PySpark validates file structure and writes source-aligned data to
    Bronze Delta.
5.  Silver transformations apply type casting, standardisation,
    deterministic deduplication and relationship checks.
6.  Invalid records are written to Quarantine with the rule ID and
    reason. Pipeline-level failures are logged separately.
7.  Gold transformations build the three project outputs.
8.  Gold outputs are published only after required validation checks
    pass.
9.  Databricks SQL Serverless exposes Gold tables to Power BI and SQL
    users.
10. ADF run history, Databricks job metrics, audit tables and Azure
    Monitor provide operational visibility.

------------------------------------------------------------------------

## 4. Azure service responsibilities

  -----------------------------------------------------------------------
  Stage             Service           Project           Why it is
                                      responsibility    selected
  ----------------- ----------------- ----------------- -----------------
  Orchestration     Azure Data        Schedule and      Managed
                    Factory           coordinate        orchestration; no
                                      ingestion and     always-on
                                      Databricks jobs   orchestration
                                                        cluster

  Copy              Azure Integration Move source data  Managed parallel
                    Runtime           into the lake     data movement

  Landing/storage   ADLS Gen2         Store original    Separates durable
                                      inputs and all    storage from
                                      data layers       compute

  Processing        Azure Databricks  Run PySpark       Distributed Spark
                    Jobs              validation and    processing for
                                      transformations   large joins and
                                                        aggregations

  Table format      Delta Lake        Store Bronze,     Supports
                                      Silver and Gold   transactional
                                      tables            writes and
                                                        controlled
                                                        updates

  Serving           Databricks SQL    Query Gold tables Avoids managing a
                    Serverless                          permanently
                                                        running SQL
                                                        cluster

  Reporting         Power BI          Report on daily   Familiar
                                      sales,            analytical
                                      reconciliation    consumption layer
                                      and delivery      

  Identity          Microsoft Entra   User and service  Central identity
                    ID                identity          and access
                                                        control

  Secret storage    Azure Key Vault   Store unavoidable Avoids secrets in
                                      credentials and   source code and
                                      secrets           configuration
                                                        files

  Monitoring        Azure Monitor /   Alert on failures Central
                    Log Analytics     and               operational
                                      infrastructure    monitoring
                                      issues            
  -----------------------------------------------------------------------

**Do not use ADF Mapping Data Flows as the main 10 TB transformation
engine in this design.** Use ADF to orchestrate and copy; use Databricks
for the heavy PySpark transformations.

------------------------------------------------------------------------

## 5. Lake storage layout

Use a single ADLS Gen2 storage account initially, with separate
containers or controlled top-level paths. Separate accounts can be
introduced later if security, lifecycle or throughput requirements
justify them.

``` text
ecommerce-data-lake/
├── landing/
│   └── olist/
│       └── batch_id=<batch_id>/
│           ├── orders/
│           ├── order_items/
│           ├── order_payments/
│           ├── customers/
│           └── products/
├── bronze/
│   ├── orders/
│   ├── order_items/
│   ├── order_payments/
│   ├── customers/
│   └── products/
├── silver/
│   ├── orders/
│   ├── order_items/
│   ├── order_payments/
│   ├── customers/
│   └── products/
├── gold/
│   ├── daily_sales/
│   ├── payment_reconciliation/
│   └── delivery_performance/
├── quarantine/
│   └── dataset_name=<dataset_name>/
├── audit/
│   ├── pipeline_execution/
│   └── data_quality/
└── checkpoints/
```

### Layer rules

**Landing** - Keep the received source files unchanged. - Record source
filename, file size, checksum, arrival time and batch ID. - Do not
overwrite a previous batch's source files.

**Bronze** - Preserve source-level records in a queryable format such as
Delta. - Add ingestion metadata: `batch_id`, `source_file`,
`ingested_at`, `schema_version`. - Do not apply business transformations
that destroy source meaning.

**Silver** - Apply data types, standard formats and agreed business
rules. - Deduplicate using a documented deterministic rule. - Validate
required fields and parent-child relationships. - Keep rejected rows and
rejection reasons in Quarantine.

**Gold** - Publish only trusted, business-ready tables. - Define and
document the grain and calculation rules for every table. - Do not
expose partially written batch results as the latest successful output.

**Quarantine** - Store invalid rows with `batch_id`, dataset, rule ID,
reason and detection time. - Keep enough source information to
investigate and reprocess.

------------------------------------------------------------------------

## 6. Project transformations and Gold outputs

### Silver transformations

  -----------------------------------------------------------------------
  Dataset                             Example checks and transformations
  ----------------------------------- -----------------------------------
  Orders                              Validate `order_id`; standardise
                                      status and timestamps; detect
                                      duplicate order keys; check
                                      lifecycle date consistency

  Order items                         Validate order and product
                                      references; check quantity and
                                      monetary fields; detect duplicate
                                      item keys

  Payments                            Validate order references, payment
                                      values and sequential payment
                                      identifiers; retain multiple valid
                                      payments per order

  Customers                           Validate `customer_id`; standardise
                                      location fields; check duplicate
                                      customer keys

  Products                            Validate `product_id`; standardise
                                      category and product attributes
  -----------------------------------------------------------------------

The exact deduplication key and conflict-resolution rule must be
confirmed during source profiling. Do not arbitrarily keep the first row
if duplicate records contain conflicting values.

### Gold outputs

  ----------------------------------------------------------------------------
  Gold table                 Grain                   Purpose
  -------------------------- ----------------------- -------------------------
  `daily_sales`              One row per agreed      Daily order and sales
                             sales date and          reporting
                             reporting dimensions    

  `payment_reconciliation`   One row per order, with Identify matched,
                             separately aggregated   underpaid, overpaid or
                             item and payment        unmatched orders
                             amounts                 

  `delivery_performance`     One row per eligible    Measure delivery duration
                             order, with delivery    and
                             lifecycle measures      estimated-versus-actual
                                                     performance
  ----------------------------------------------------------------------------

### Financial correctness rule

For payment reconciliation:

1.  Aggregate item values and freight at the order grain from
    `order_items`.
2.  Aggregate payment values at the order grain from `order_payments`.
3.  Join those two order-level aggregates to `orders`.
4.  Apply a documented tolerance and reconciliation status.
5.  Preserve the original component amounts so differences can be
    explained.

Do not assume item totals, freight totals and payment totals are
interchangeable. Define exactly which amount is compared and how
cancellations, refunds and partial payments are handled.

### Delivery correctness rule

-   Define the eligible order statuses for delivery analysis.
-   Do not classify cancelled orders as late merely because delivery
    timestamps are null.
-   Validate that delivery timestamps are logically consistent with
    purchase, approval, carrier and estimated delivery dates.
-   Document timezone assumptions before calculating durations.

------------------------------------------------------------------------

## 7. Processing strategy for a 10 TB batch

### Recommended execution model

Use an ADF pipeline to: 1. check that required source files are present;
2. copy each source in parallel where the connector and source support
it; 3. pass `batch_id` and source locations to a Databricks job; 4. wait
for the job result; 5. publish success or failure status and notify
operators.

Use a Databricks job cluster that is created for the run, autoscaled
within configured limits, and terminated after completion.

### Initial benchmark configuration

This is a starting point for controlled performance tests, not a
guaranteed production size:

  -----------------------------------------------------------------------
  Setting                             Initial benchmark
  ----------------------------------- -----------------------------------
  Driver                              1 appropriately sized driver

  Workers                             Start with 4--8 workers

  Autoscaling                         Set a tested maximum, for example
                                      12--16 workers

  Engine                              Spark; enable Photon where
                                      supported and cost-effective

  Execution                           Databricks job compute, not an
                                      always-on interactive cluster

  Timeout                             Set a maximum runtime and failure
                                      notification

  Concurrency                         Limit simultaneous large batches to
                                      protect capacity and budget
  -----------------------------------------------------------------------

Choose VM families and memory after profiling. A memory-heavy join may
need different nodes from a scan-and-aggregate workload.

### Parallelism and partitioning

-   Parallelise ingestion across independent source files or source
    partitions.
-   For large database sources, use a partition column with a balanced
    distribution.
-   For file sources, avoid one very large unsplittable file and avoid
    thousands of tiny files.
-   Partition large Delta tables using a useful
    low-to-medium-cardinality column, often a business date or ingestion
    date.
-   Do not partition by individual `order_id`, `customer_id` or
    similarly high-cardinality keys.
-   Repartition before expensive joins only when metrics show it is
    needed.
-   Broadcast only small lookup tables that fit safely in executor
    memory.
-   Inspect Spark UI for skew, spill, shuffle and long-running tasks.
-   Compact small files when appropriate; a practical file-size target
    often falls around 256 MB to 1 GB, but benchmark with the actual
    workload.

### Avoiding bottlenecks

1.  Filter unnecessary columns and rows early.
2.  Aggregate `order_items` and `order_payments` separately before
    joining.
3.  Avoid repeated full scans by tracking processed batches and source
    changes.
4.  Use Parquet/Delta for repeated analytical reads; retain original
    CSVs in Landing.
5.  Tune worker count based on measured CPU, memory, disk, shuffle and
    storage throughput.
6.  Limit concurrent heavy jobs if they compete for the same storage or
    compute capacity.
7.  Use incremental processing for later batches instead of rebuilding
    all Gold tables every time.

------------------------------------------------------------------------

## 8. Runtime and latency expectations

No fixed 10 TB runtime can be responsibly promised before measuring
source throughput, file layout, transformations, network transfer, VM
selection and Spark execution behaviour.

A useful network-only illustration: transferring 10 TB over a
continuously available 1 Gbps link has a theoretical minimum of roughly
22 hours, before protocol overhead, interruptions and source
limitations. At 5 Gbps, the theoretical minimum is roughly 4.4 hours.
This is not a pipeline runtime estimate.

For this project: - First profile the actual Olist dataset locally. -
Validate the transformations on the complete available dataset. - For
scale testing, use representative larger test data only when it can be
generated or obtained safely and legally. - Benchmark at multiple sizes,
such as 100 GB, 500 GB and 1 TB, before extrapolating to 10 TB. - Record
copy throughput, cluster startup time, Spark stage duration, shuffle
read/write, spill, output size, failed tasks and total cost.

Define output latency as the time from batch arrival until validated
Gold tables are available. Include ingestion, queueing, cluster startup,
processing, data-quality checks and publishing.

------------------------------------------------------------------------

## 9. Cost-conscious deployment plan

### Cost design

The actual Olist portfolio project should not require a 10 TB Azure
deployment. Build and test locally first. The 10 TB architecture is a
scale target to demonstrate design readiness, not a reason to provision
large clusters now.

  -----------------------------------------------------------------------
  Component                           Cost approach
  ----------------------------------- -----------------------------------
  ADLS Gen2                           Store only required project data;
                                      avoid unnecessary duplicate copies;
                                      use lifecycle rules after retention
                                      requirements are known

  ADF                                 Use scheduled runs and efficient
                                      Copy activities; avoid frequent
                                      polling and unnecessary activity
                                      loops

  Databricks                          Use job compute, autoscaling
                                      limits, auto-termination, job
                                      timeouts and controlled concurrency

  Photon                              Benchmark performance improvement
                                      against its incremental cost for
                                      the selected configuration

  Databricks SQL Serverless           Start only when queries are needed;
                                      configure appropriate warehouse
                                      size and auto-stop behaviour

  Azure Monitor                       Send operational metrics and
                                      failures; avoid excessive verbose
                                      log ingestion

  Networking                          Keep related resources in the same
                                      region; add private endpoints when
                                      the security requirement justifies
                                      their cost
  -----------------------------------------------------------------------

### Cost estimate policy

Do not treat a single estimate as a guaranteed Azure bill. Pricing
changes with region, redundancy, storage tier, transactions, data
movement, VM family, Databricks tier and DBU consumption.

Before creating any Azure resource: 1. Select the exact East US service
and configuration in the Azure Pricing Calculator. 2. Estimate storage
in GB-months, not only initial upload size. 3. Estimate ADF DIU-hours
and activity runs. 4. Estimate Databricks VM-hours and DBU-hours
separately. 5. Include SQL warehouse usage, monitoring ingestion,
networking, disks and private endpoints where applicable. 6. Set an
Azure budget and cost alerts. 7. Confirm the expected monthly and
one-time cost before deployment.

**No Azure resource should be created for this project until the cost
has been reviewed and explicitly approved.**

------------------------------------------------------------------------

## 10. Security design

  -----------------------------------------------------------------------
  Area                                Recommendation
  ----------------------------------- -----------------------------------
  Identity                            Microsoft Entra ID for users and
                                      supported service identities

  Service access                      Prefer managed identities; avoid
                                      storage account keys in code

  Storage permissions                 Least-privilege Azure RBAC and ADLS
                                      Gen2 ACLs

  Secrets                             Azure Key Vault only for
                                      credentials that cannot use
                                      identity-based authentication

  Encryption                          Use platform encryption at rest and
                                      TLS for data in transit

  Network                             Restrict storage access; use
                                      private endpoints where required by
                                      the security model

  Databricks governance               Use Unity Catalog for data
                                      permissions and lineage where
                                      available

  Environments                        Separate development and production
                                      access; limit raw-data access

  Audit                               Retain access, administrative and
                                      pipeline audit records
  -----------------------------------------------------------------------

For a portfolio deployment, implement the smallest secure configuration
that meets the learning objective. Private networking and enterprise
governance features can add fixed costs and setup effort; introduce them
when they are required, not merely to make the diagram look more
complex.

------------------------------------------------------------------------

## 11. Monitoring, data quality and recovery

### Operational metadata

Maintain a pipeline execution record with fields such as:

-   `run_id`
-   `batch_id`
-   `pipeline_name`
-   `dataset_name`
-   `source_file`
-   `started_at`
-   `completed_at`
-   `status`
-   `records_received`
-   `records_written`
-   `records_rejected`
-   `error_message`
-   `code_version`

Maintain a separate data-quality record with:

-   `batch_id`
-   `dataset_name`
-   `rule_id`
-   `records_checked`
-   `records_passed`
-   `records_failed`
-   `checked_at`

For the local implementation, PostgreSQL can store operational metadata
as already planned. In the Azure target, the first cost-conscious option
is audit Delta tables in ADLS/Databricks. Add a managed PostgreSQL
service only if an application or operational requirement genuinely
needs a relational metadata database in Azure.

### Required checks

-   Required source files exist and are readable.
-   File structure and expected columns match the accepted schema.
-   Required keys are not null.
-   Primary-key duplicates follow a documented rule.
-   Foreign-key references are valid.
-   Numeric amounts are valid and within agreed ranges.
-   Order, payment and delivery dates follow valid business rules.
-   Payment reconciliation differences are reported.
-   Row counts and rejected-record counts are recorded.
-   Gold table totals are compared with independently calculated control
    totals.

Where the processing design allows it, reconcile record accounting:

`records_received = records_accepted + records_rejected`

Document exceptions such as intentionally filtered records or duplicate
handling so the equation is not misleading.

### Failure and recovery rules

  -----------------------------------------------------------------------
  Failure                             Required behaviour
  ----------------------------------- -----------------------------------
  Required source file missing        Stop the batch, record the missing
                                      file and alert

  Unexpected schema                   Reject or pause that dataset; do
                                      not silently drop unknown columns

  Invalid individual record           Quarantine with rule ID and reason

  Transient copy or service error     Retry a limited number of times
                                      with backoff

  Permission or configuration error   Fail clearly; do not repeatedly
                                      retry

  Databricks task failure             Capture run details; retry only
                                      when safe

  Payment mismatch                    Publish an exception status; do not
                                      silently alter source amounts

  Gold validation failure             Do not replace the last successful
                                      Gold output

  Same batch rerun                    Use idempotent writes so records
                                      are not duplicated
  -----------------------------------------------------------------------

Use a batch ID and deterministic processing rules to make reruns safe.
Keep the last successful Gold output available until the new batch
passes validation. Retain source files so failed batches can be
reprocessed.

### Alerts

Create alerts for: - ADF pipeline failure; - Databricks job failure or
timeout; - unusually long batch duration; - high quarantine or
data-quality failure rate; - missing expected source files; - abnormal
storage growth; - cost budget thresholds.

------------------------------------------------------------------------

## 12. What changes if the workload is 10 TB every day or streaming?

### If 10 TB arrives every day

Keep ADLS Gen2, ADF and Databricks, but make incremental processing and
capacity planning central design requirements.

-   10 TB/day is approximately 116 MB/s average incoming throughput,
    before peak variation and processing overhead.
-   Use source watermarks, change tracking or partition-based ingestion
    where the source supports them.
-   Process only new or changed data.
-   Set an explicit daily completion SLA.
-   Benchmark peak throughput, not just daily average throughput.
-   Plan concurrency, worker limits, storage throughput and cost for
    repeated daily runs.
-   Consider separate job stages or workload-specific clusters if
    ingestion and transformation compete for resources.

The cost model must be based on repeated daily data movement and
compute, not a one-time 10 TB load.

### If the workload is continuous streaming

Add: - **Azure Event Hubs** for event ingestion; - **Databricks
Structured Streaming** for continuous processing; - Delta checkpoints
and replay-aware processing for recovery.

The flow becomes:

`Producers → Event Hubs → Databricks Structured Streaming → Bronze Delta → Silver Delta → Gold Delta → SQL/Power BI`

Streaming needs event-rate, peak-rate, partition-count, retention,
ordering and latency requirements. It is not simply a scheduled batch
pipeline running more frequently.

------------------------------------------------------------------------

## 13. Risks and practical optimisations

  -----------------------------------------------------------------------
  Risk                                Mitigation
  ----------------------------------- -----------------------------------
  Source upload is slower than        Measure network throughput early;
  processing                          parallelise transfers; consider
                                      offline bulk transfer for very
                                      large initial loads

  Small files slow Spark              Compact files and use sensible
                                      ingestion batch sizes

  Skewed order or customer keys       Inspect key distribution and Spark
                                      task duration; handle skewed keys
                                      separately where necessary

  Join fan-out inflates financial     Aggregate item and payment data
  totals                              independently to order grain before
                                      joining

  Full reloads become expensive       Track batch IDs and process changed
                                      partitions incrementally

  Over-sized clusters waste money     Benchmark several sizes and cap
                                      autoscaling

  Failed run publishes incomplete     Stage, validate and publish only
  results                             after success

  Monitoring costs grow unexpectedly  Use structured summaries and
                                      targeted diagnostic logging

  Cloud resources exceed learning     Use local-first development,
  budget                              budgets, alerts and explicit
                                      approval before provisioning
  -----------------------------------------------------------------------

------------------------------------------------------------------------

## 14. Essential services and optional additions

### Essential for the proposed Azure batch architecture

-   Azure Data Factory
-   Azure Data Lake Storage Gen2
-   Azure Databricks Jobs
-   Delta Lake
-   Microsoft Entra ID
-   Azure Monitor

### Required for this serving path

-   Databricks SQL Serverless
-   Power BI

### Security services for production use

-   Azure Key Vault
-   Storage firewall and private endpoints where required
-   Unity Catalog

### Optional; do not add in the first implementation without a requirement

-   Azure Event Hubs: only if the project adds streaming ingestion.
-   Microsoft Purview: if broader enterprise data cataloguing and
    governance are required.
-   Azure Functions: for small event-driven tasks, not the main 10 TB
    transformation engine.
-   Separate Azure SQL or Synapse warehouse: only if measured serving
    requirements justify another storage/compute layer.

------------------------------------------------------------------------

## 15. Decisions that would most change this design

Before production deployment, confirm:

1.  Is 10 TB a one-time batch, a daily batch or a continuous stream?
2.  Where do the source files live, and how quickly can they be
    transferred?
3.  What is the required time from batch arrival to Gold-table
    availability?
4.  Are transformations mostly scans and aggregations, or complex joins
    and history tracking?
5.  How long must raw data be retained, and what recovery time is
    required?
6.  Are private-only networking, customer-managed keys or strict data
    residency mandatory?
7.  How many concurrent Power BI users and SQL queries must the serving
    layer support?

------------------------------------------------------------------------

## 16. Implementation sequence for this project

The project should be delivered in this order. Do not start by
provisioning the full Azure architecture.

  ------------------------------------------------------------------------------
  Step                    Work                    Completion evidence
  ----------------------- ----------------------- ------------------------------
  1                       Inspect the five Olist  File inventory, row counts,
                          source files            columns, data types and key
                                                  observations

  2                       Complete source data    Documented columns, keys,
                          dictionary              relationships and business
                                                  meaning

  3                       Finalise architecture   Reviewed
                          and data-quality rules  `docs/architecture.md` and
                                                  `docs/data-quality-rules.md`

  4                       Build Python batch      Repeatable ingestion with
                          ingestion locally       batch ID and source-file
                                                  checks

  5                       Implement Bronze        Original inputs preserved and
                          storage locally         ingestion metadata recorded

  6                       Build PySpark Silver    Typed, cleaned data and
                          transformations         quarantine outputs

  7                       Build Gold outputs      `daily_sales`,
                                                  `payment_reconciliation`,
                                                  `delivery_performance`

  8                       Add tests and           Automated tests and recorded
                          reconciliation checks   validation results

  9                       Add execution metadata  Safe rerun demonstration and
                          and recovery            failure logs

  10                      Validate local          Timings, row counts,
                          performance             data-quality results and
                                                  resource observations

  11                      Estimate and approve    Saved calculator assumptions
                          Azure cost              and explicit approval

  12                      Deploy a small Azure    One controlled batch run in
                          proof of concept        East US

  13                      Benchmark and tune      Measured throughput, runtime,
                                                  compute usage and cost

  14                      Scale only when         Documented evidence for larger
                          justified               worker limits or additional
                                                  services
  ------------------------------------------------------------------------------

### Local-to-Azure mapping

  -----------------------------------------------------------------------
  Local project implementation        Azure target
  ----------------------------------- -----------------------------------
  Local `data/raw/`                   ADLS Gen2 Landing

  Local Bronze/Silver/Gold folders    ADLS Gen2 with Delta tables

  Local PySpark                       Azure Databricks Jobs

  Manual Python execution / local     Azure Data Factory
  scheduler                           

  PostgreSQL execution metadata       PostgreSQL locally; audit Delta
                                      tables in the initial Azure design

  Local reports / SQL queries         Databricks SQL Serverless and Power
                                      BI

  Local logs and test reports         Azure Monitor plus retained audit
                                      tables
  -----------------------------------------------------------------------

------------------------------------------------------------------------

## 17. EDR-4 acceptance criteria

EDR-4 can be considered complete when:

-   [ ] `docs/architecture.md` contains this project-specific
    architecture.
-   [ ] The Mermaid diagram renders correctly in the repository.
-   [ ] The five Olist source datasets and their relationships are
    documented.
-   [ ] The Bronze, Silver, Gold, Landing and Quarantine
    responsibilities are clear.
-   [ ] The order-item/payment join fan-out risk is explicitly
    addressed.
-   [ ] The three Gold outputs and their grains are defined.
-   [ ] Local-first implementation is separated from the future Azure
    deployment.
-   [ ] The 10 TB batch assumptions and daily/streaming changes are
    documented.
-   [ ] Security, monitoring, failure recovery and cost controls are
    included.
-   [ ] No Azure resources are provisioned before cost review and
    approval.

**Architecture decision:** implement and verify the complete pipeline
locally first. Deploy the smallest Azure proof of concept only after the
local workflow is reliable and the expected cloud cost has been
reviewed.
