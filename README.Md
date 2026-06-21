# Formula 1 Data Engineering Project on Azure Databricks

## Project Overview

This project is an end-to-end Data Engineering solution built on Azure Databricks using Formula 1 datasets. The objective of the project is to learn and implement modern Data Engineering concepts such as Medallion Architecture, Delta Lake, incremental data processing, orchestration, and data governance.

The pipeline processes Formula 1 data including races, drivers, constructors, circuits, results, and sprint results stored in CSV and JSON formats.

This project was built as part of my learning journey in Azure Data Engineering and helped me gain hands-on experience with Azure Databricks and Spark-based data processing.

---

## Technologies Used

* Azure Databricks
* Azure Data Lake Storage Gen2 (ADLS)
* Apache Spark (PySpark)
* Delta Lake
* Databricks Workflows
* Unity Catalog
* SQL
* Python

---

## Architecture

The project follows the Medallion Architecture pattern:

```text
Landing Layer
      ↓
Bronze Layer
      ↓
Silver Layer
      ↓
Gold Layer
```

Each layer serves a specific purpose in transforming raw data into business-ready datasets.

<h2>Architecture</h2>

<img src="images/architecture.png" width="900">
---

## Dataset

The project uses Formula 1 datasets containing:

* Drivers
* Constructors
* Circuits
* Races
* Results
* Sprint Results

Data is available in:

* CSV format
* JSON format

---

## Incremental Load Framework

Instead of processing all historical data during every execution, the pipeline uses a batch-based incremental loading approach.

### Features

* Batch ID extracted from landing folder structure
* Databricks widgets used to pass batch context
* Control table used to track processed batches
* Only new batches are processed
* Failed batches can be reprocessed independently
* Prevents duplicate processing

### Benefits

* Faster execution
* Reduced processing cost
* Idempotent pipeline execution
* Easy recovery from failures

---

## Landing Layer

Raw source files are stored in Azure Data Lake Storage exactly as received.

Purpose:

* Preserve original data
* Support auditing
* Enable reprocessing when required

Each folder represents a separate batch of data.

Example:

```text
landing/
 ├── batch_001/
 ├── batch_002/
 └── batch_003/
```

---

## Bronze Layer

The Bronze layer stores raw data in Delta format.

### Processing Performed

* Read source files from Landing Layer
* Apply predefined schema
* Convert data to Delta format
* Add ingestion metadata

### Metadata Columns

* ingestion_timestamp
* file_path
* batch_id

### Partitioning Strategy

Data is partitioned using:

```text
batch_id
```

This improves query performance and supports efficient incremental processing.

---

## Silver Layer

The Silver layer contains cleaned and standardized data.

### Transformations

* Remove duplicate records
* Handle null values
* Standardize column names
* Validate data types
* Remove unnecessary columns

### Schema Evolution

Delta Lake schema evolution is enabled using:

```python
.option("mergeSchema", "true")
```

This allows new columns to be added without breaking existing pipelines.

---

## Gold Layer

The Gold layer contains business-ready datasets optimized for reporting and analytics.

### Fact Tables

* Race Results Fact Table

### Dimension Tables

* Driver Dimension
* Constructor Dimension
* Circuit Dimension

### Analytics Use Cases

* Driver performance analysis
* Constructor standings
* Race result reporting
* Circuit analysis

---

## Orchestration

Databricks Workflows is used to orchestrate the pipeline.

### Execution Flow

```text
Detect New Batch
        ↓
Insert Control Record
        ↓
Bronze Processing
        ↓
Silver Processing
        ↓
Gold Processing
        ↓
Update Status to Completed
```

### Control Table Status

* In Progress
* Completed
* Failed

This helps track execution and supports batch-level recovery.

---

## Governance

Unity Catalog is used for:

* Data governance
* Access control
* Metadata management

---

## Key Learnings

Through this project, I gained practical experience in:

* Azure Databricks
* PySpark Data Processing
* Delta Lake
* Medallion Architecture
* Incremental Loading
* Workflow Orchestration
* Data Modeling
* Data Governance

---

## Acknowledgements

This project was completed as part of my learning journey using the Formula 1 Data Engineering project created by Ramesh Retnaswamy. It helped me understand and implement core Data Engineering concepts on Azure Databricks.

---

## Author

Shakti Chauhan

Aspiring Data Engineer | Azure Databricks | PySpark | SQL
