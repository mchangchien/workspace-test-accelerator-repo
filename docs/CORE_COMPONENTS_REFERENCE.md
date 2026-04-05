# Core Components Reference

> Last updated: 2026-03-29

Use this file when the question is about what pipelines, notebooks, or stored procedures exist and what they do.

This guide covers data pipelines, notebooks (including the NB_Batch_Processing deep-dive), and metadata warehouse stored procedures.

---

## Table of Contents

- [Data Pipelines for Data Movement](#data-pipelines-for-data-movement)
- [Other Utility Data Pipelines](#other-utility-data-pipelines)
- [Setting Up Triggers for Data Movement](#setting-up-triggers-for-data-movement)
- [Notebooks for Data Movement](#notebooks-for-data-movement)
- [Batch Ingestion Notebook: NB_Batch_Processing](#batch-ingestion-notebook-nb_batch_processing)
- [Other Utility Notebooks](#other-utility-notebooks)
- [Metadata Warehouse Stored Procedures](#metadata-warehouse-stored-procedures)

---

# Core Components

## Data Pipelines for Data Movement

**Keywords:** PL_01a, PL_01b, PL_02, PL_03, pipeline orchestration, For_Each_Trigger_Step, For_Each_Entity, Get_External_Data, Execute_Non_Framework_Method, copy activity, data movement, ETL, ELT, processing method, pipeline_stage_and_batch, batch, pipeline_stage_only

The data pipelines utilized for moving and transforming data between the layers of the medallion architecture. These pipelines form the backbone of the ingestion and processing framework, orchestrating tasks such as data extraction, transformation, and loading (ETL/ELT) in an efficient and scalable manner.

The following picture shows the data pipelines as they appear in the Fabric workspace:

![Data pipelines in Fabric workspace](images/ws-pipelines.png)

The following list describes the function of each data pipeline:

- **PL_01a_For_Each_Trigger_Step**: Entry point for orchestration of all data movement. Loops through each Order of Operations step of the Trigger. Optionally runs exploratory data analysis after all steps complete (controlled by the `run_exploratory_analysis` pipeline parameter).
- **PL_01b_For_Each_Entity**: Loops through all metadata table records within the order of operations step. Routes each entity by `Processing_Method`:
	- `pipeline_stage_only` → PL_02 (stage data only)
	- `pipeline_stage_and_batch` → PL_02 (stage then process via NB_Batch_Processing)
	- `batch` → NB_Batch_Processing **directly** (bypasses PL_03; notebook fetches its own metadata and handles logging)
	- All other methods (warehouse SP, custom notebook, dataflow) → PL_03
- **PL_02_Get_External_Data**: 
	- Confirms there is no other concurrent ingestion for the metadata table record. If yes, wait until other ingestion finishes
	- Logs start
	- Grab watermark value from source system if one is used for dataset
	- Extract source table DDL (Get Source Metadata) for database sources
	- If full reload, archive existing data within Bronze files
	- Output data to Bronze files (Copy Activity). Optional source partition option if data source is a database
	- For `pipeline_stage_and_batch`: invokes `NB_Batch_Processing` directly to write staged data to the target Delta table (bypasses PL_03)
	- Logs end (success or failure)
- **PL_02_Get_External_Data_Copy**: For each copy activity source type, ingest data without any source partitioning
- **PL_02_Get_External_Data_Watermark**: For each copy activity source type, get the latest watermark value for the dataset
- **PL_02_Get_External_Data_Metadata**: Extracts column metadata/DDL from source databases (Oracle, Azure SQL, SQL Server, PostgreSQL, MySQL, DB2) via Lookup activities. Used to get schema information about source tables for downstream DDL creation.
- **PL_03_Execute_Non_Framework_Method** (non-batch methods only — batch bypasses PL_03 via direct notebook invocation)
	- Get all existing schemas for Table ID (dataset)
	- Route by processing method: warehouse stored procedure, custom notebook, or Dataflow Gen2
	- Log success or failure
	- If new schema detected, log schema changes

## Other Utility Data Pipelines
- **PL_Exploratory_Data_Analysis**: Runs data profiling on landed data in Silver and Gold for use by data consumers

> **Alerting:** For pipeline failure alerts, configure [built-in scheduled job failure notifications](https://blog.fabric.microsoft.com/en-us/blog/get-notified-when-scheduled-jobs-fail-in-fabric-generally-available) — open the item → **Schedule** → **Failure notifications** → add recipients. For content-aware alerts (e.g., data quality issues or specific error patterns), use [Fabric Data Activator alert rules on Warehouse SQL queries](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/data-activator/set-alerts-warehouse-sql-query) against `dbo.Data_Pipeline_Logs` or `dbo.Data_Quality_Notifications`.

## Setting Up Triggers for Data Movement

> 📖 **Canonical reference:** See [Trigger Design and Dependency Management](Trigger_Design_and_Dependency_Management.md) for the full guide on trigger design patterns, parallelism trade-offs, Order of Operations, wrapper pipelines, and external scheduler integration.

**Quick-start steps:**

1.  **Create a new pipeline** containing one activity: an "Invoke pipeline" activity calling `PL_01a_For_Each_Trigger_Step`. Use the "Invoke pipeline (legacy)" activity for CI/CD compatibility.
2.  **Pass the `Trigger Name`** (from Orchestration metadata) as a parameter to the invoked pipeline.
3.  **Set the schedule** (hourly, daily, etc.) on the new pipeline based on the data product's refresh needs.
4.  **Notify DevOps** about new triggers to ensure proper setup in test and prod environments.

## Execute a Notebook, Dataflow Gen2, or Pipeline as a Standalone Activity

**Keywords:** standalone notebook, standalone dataflow, standalone pipeline, execute_fabric_notebook, execute_fabric_dataflow, execute_fabric_pipeline, Tier 3, legacy notebook, existing pipeline, external execution

### Overview
Execute any Fabric notebook, dataflow, or pipeline as part of your orchestrated data pipeline. This allows integration of existing Fabric items into the metadata-driven framework while maintaining centralized logging and error handling.

### Use Cases
- **Legacy pipelines**: Integrate existing pipelines without refactoring
- **External notebooks**: Run specialized notebooks (e.g., ML training, external API calls)
- **Dataflow Gen2**: Orchestrate Power Query-based transformations
- **Cross-workspace execution**: Trigger items in different workspaces
- **Centralized monitoring**: Track all data activities in one logging table

### Benefits
- ✅ **Centralized logging**: Success/failure tracked in framework logging table
- ✅ **Orchestration integration**: Execute items in sequence with other pipeline steps
- ✅ **Error handling**: Automatic retry and failure alerting
- ✅ **Cross-workspace support**: Execute items in different workspaces

### Limitations
- ❌ **No schema tracking**: Framework doesn't track schema changes from executed item
- ❌ **No data quality checks**: Framework's built-in quality checks don't apply
- ❌ **No cleansing**: Automated cleansing features not available
- ❌ **No watermarking**: Incremental logic must be implemented in the item itself

### Configuration Steps
1.  Update/Enter the appropriate values in the SQL statements below
2.  Execute the SQL in the Metadata Warehouse
3.  Execute the PL_01a_For_Each_Trigger_Step pipeline with the inputted `Trigger_Name` value

### Example: Execute Notebook
```sql
-- Orchestration Table
INSERT INTO dbo.Data_Pipeline_Metadata_Orchestration ([Trigger_Name],[Order_Of_Operations],[Table_ID],[Target_Datastore],[Target_Entity],[Processing_Method],[Ingestion_Active])
VALUES 
    ('ExecuteItem', '1', '42', 'gold', 'dbo.ml_predictions', 'execute_fabric_notebook','1');

--Primary Config Table
INSERT INTO dbo.Data_Pipeline_Metadata_Primary_Configuration (Table_ID, Configuration_Category, Configuration_Name, Configuration_Value)
VALUES
    -- Reference the notebook by its Datastore_Configuration name (CI/CD safe — GUIDs live in datastore config per environment)
    ('42', 'source_details', 'datastore_name', 'ml_predictions_notebook')
```

> **Datastore Configuration:** Register the notebook in your `datastore_<ENV>.Notebook/notebook-content.sql`:
> ```sql
> ('ml_predictions_notebook', 'Notebook', '<item-guid>', '<workspace-guid>', '<workspace-name>', NULL, NULL, NULL)
> ```

### Example: Execute Dataflow Gen2
```sql
-- Orchestration Table
INSERT INTO dbo.Data_Pipeline_Metadata_Orchestration ([Trigger_Name],[Order_Of_Operations],[Table_ID],[Target_Datastore],[Target_Entity],[Processing_Method],[Ingestion_Active])
VALUES 
    ('ExecuteItem', 2, 43, 'silver', 'dbo.cleansed_data', 'execute_fabric_dataflow', 1);

--Primary Config Table
INSERT INTO dbo.Data_Pipeline_Metadata_Primary_Configuration (Table_ID, Configuration_Category, Configuration_Name, Configuration_Value)
VALUES
    (43, 'source_details', 'datastore_name', 'cleansed_data_dataflow')
```

### Cross-Workspace Execution

To execute items in a different workspace than the orchestration pipeline, simply register that item's GUIDs in the Datastore_Configuration table with the correct workspace:

```sql
-- Orchestration Table (use execute_fabric_notebook or execute_fabric_dataflow)
INSERT INTO dbo.Data_Pipeline_Metadata_Orchestration ([Trigger_Name],[Order_Of_Operations],[Table_ID],[Target_Datastore],[Target_Entity],[Processing_Method],[Ingestion_Active])
VALUES 
    ('ExecuteItem', '1', '42', 'gold', 'dbo.ml_predictions', 'execute_fabric_notebook','1');

-- Primary Config Table
INSERT INTO dbo.Data_Pipeline_Metadata_Primary_Configuration (Table_ID, Configuration_Category, Configuration_Name, Configuration_Value)
VALUES
    (42, 'source_details', 'datastore_name', 'ml_predictions_notebook')
```

> The `workspace_id` and `item_id` are resolved at runtime from the Datastore_Configuration entry for `'ml_predictions_notebook'`. Each environment's `datastore_<ENV>.Notebook` contains the correct GUIDs.

**How to find item_id and workspace_id for your datastore config:**
1. Navigate to the item in Fabric
2. Look at the URL: `https://app.fabric.microsoft.com/groups/{workspace_id}/.../{item_id}`
3. Add the GUIDs to your `datastore_<ENV>.Notebook/notebook-content.sql`

### Orchestration Patterns

**Sequential Execution:**
```sql
-- Execute items in order using Order_Of_Operations
INSERT INTO dbo.Data_Pipeline_Metadata_Orchestration ([Trigger_Name],[Order_Of_Operations],[Table_ID],[Target_Datastore],[Target_Entity],[Processing_Method],[Ingestion_Active])
VALUES 
    ('DataPipeline', 1, 42, 'bronze', 'raw_data', 'execute_fabric_dataflow', 1),
    ('DataPipeline', 2, 43, 'silver', 'cleansed_data', 'execute_fabric_notebook', 1),
    ('DataPipeline', 3, 44, 'gold', 'aggregated_data', 'execute_fabric_notebook', 1)

-- Each execute_fabric_* Table_ID needs a datastore_name in Primary Config
INSERT INTO dbo.Data_Pipeline_Metadata_Primary_Configuration (Table_ID, Configuration_Category, Configuration_Name, Configuration_Value)
VALUES
    (42, 'source_details', 'datastore_name', 'raw_data_dataflow'),
    (43, 'source_details', 'datastore_name', 'cleansed_data_notebook'),
    (44, 'source_details', 'datastore_name', 'aggregated_data_notebook')
```

**Mixed with Framework Ingestion:**
```sql
-- Combine execute_fabric_notebook/dataflow with standard framework processing
INSERT INTO dbo.Data_Pipeline_Metadata_Orchestration ([Trigger_Name],[Order_Of_Operations],[Table_ID],[Target_Datastore],[Target_Entity],[Primary_Keys],[Processing_Method],[Ingestion_Active])
VALUES 
    -- Standard framework ingestion
    ('DataPipeline', 1, 10, 'bronze', 'dbo.sales', 'id', 'pipeline_stage_and_batch', 1),
    -- Execute custom notebook for ML scoring
    ('DataPipeline', 2, 42, 'silver', 'dbo.sales_scored', NULL, 'execute_fabric_notebook', 1),
    -- Standard framework transformation
    ('DataPipeline', 3, 20, 'gold', 'dbo.sales_aggregated', 'date', 'batch', 1)
```

### Monitoring and Logging

All executed items are logged through the framework's logging tables and notebook log surfaces with:
- **Start/End timestamps**
- **Success/Failure status**
- **Error messages** (if failed)
- **Execution duration**
- **Item name and type**

> **Note:** For batch processing entities, `NB_Batch_Processing` handles logging internally via pyodbc connections to the logging warehouse. It writes high-level `Started` / `Processed` / `Failed` rows to `Data_Pipeline_Logs`, persists structured step-by-step messages to `Activity_Run_Logs`, and records schema changes to `Schema_Logs`. Non-batch processing methods (warehouse stored procedures, custom notebooks, dataflows) are still logged by `PL_03_Execute_Non_Framework_Method` pipeline activities. Pipelines can also write to `Activity_Run_Logs` directly (e.g., logging failure messages when a downstream activity fails to start).

### Best Practices
1. **Use for integration**: Best for incorporating existing Fabric items that don't need framework features
2. **Implement error handling**: Ensure executed items have their own error handling
3. **Monitor performance**: Track execution times to identify bottlenecks
4. **Document dependencies**: Clearly document what each executed item does
5. **Consider refactoring**: For complex items, consider migrating to full framework patterns to leverage quality checks and cleansing

## Notebooks for Data Movement
This section provides a detailed overview of the PySpark notebooks that orchestrate data movement and transformations between the layers of the medallion architecture (Bronze, Silver, and Gold). Each notebook is designed to implement specific tasks, ensuring seamless data flow, transformation, and enrichment across the architecture while leveraging the distributed computing capabilities of PySpark.

The following picture shows the notebooks as they appear in the Fabric workspace:

![Notebooks in Fabric workspace](images/ws-notebooks.png)

## Batch Ingestion Notebook: NB_Batch_Processing

**Keywords:** NB_Batch_Processing, batch notebook, core engine, notebook parameters, metadata warehouse endpoint, table processing, helper functions, read data, write data, schema detection, notebook logging, Activity_Run_Logs

### Overview
The NB_Batch_Processing notebook is the core engine for batch data ingestion and transformation across all medallion layers (Bronze, Silver, Gold). It is invoked directly by `PL_01b_For_Each_Entity` for `batch` processing and by `PL_02_Get_External_Data` for `pipeline_stage_and_batch` processing (both bypass `PL_03`). The notebook **fetches its own metadata** from the metadata warehouse, writes high-level run status to `Data_Pipeline_Logs`, flushes structured step-level messages to `Activity_Run_Logs`, records schema changes in `Schema_Logs`, and manages its own warehouse connections.

> **Architecture change:** In prior versions, the pipeline passed pre-built JSON configuration objects to the notebook and handled logging via pipeline Script activities. Now the notebook receives lightweight identifiers (table ID, warehouse endpoints) and fetches everything it needs directly. This makes the notebook self-contained and reduces pipeline complexity.

### Parameters

The following parameters are set by the calling pipeline (`PL_01b_For_Each_Entity` for `batch`, or `PL_02_Get_External_Data` for `pipeline_stage_and_batch`) when invoking the notebook:

**Warehouse Connection Parameters** (from Variable Library via pipeline):
- **metadata_warehouse_endpoint**: SQL endpoint for the metadata warehouse
- **metadata_warehouse_name**: Display name of the metadata warehouse
- **logging_warehouse_endpoint**: SQL endpoint for the logging warehouse

**Table and Trigger Context** (from pipeline orchestration):
- **table_id**: Table ID from orchestration metadata (cast to int at runtime)
- **trigger_name**: Trigger name for orchestration lookup
- **trigger_step**: Order of operations step number
- **trigger_execution_id**: Trigger execution ID
- **trigger_execution_time**: Trigger execution time
- **start_time**: Processing start time (UTC)
- **target_datastore**: Target datastore name
- **target_entity**: Target table/entity name

**Remaining Pipeline Parameters**:
- **table_ddl**: JSON array with source database DDL for schema replication
- **event_payload**: Optional event data for event-driven scenarios
- **folder_path_from_trigger**: Optional folder path for file-triggered ingestion
- **data_factory_run_id**: Data Factory run ID so logs can be correlated between Spark and Data Factory

**Lakehouse and Environment Parameters** (set via `%%configure` magic):
- **default_lakehouse_name** / **default_lakehouse_id** / **default_lakehouse_workspace_id**: Target lakehouse context
- **spark_environment_id**: [Fabric Environment](https://learn.microsoft.com/en-us/fabric/data-engineering/environment-manage-compute) ID (optional, defaults to the initially deployed Fabric Environment)

### Detailed Logic and Steps

The notebook is organized into 10 numbered cells. Every cell's `except` block calls `log_failure_and_cleanup()`, which logs a "Failed" status to `Data_Pipeline_Logs`, flushes the structured run-log buffer to `Activity_Run_Logs`, and closes connections before re-raising the exception.

1. **Notebook Parameters**
   - Attach Fabric Environment for Spark compute configuration via `%%configure` magic if `spark_environment_id` is specified
   - Declare all input parameters with default values

2. **Initialize Helper Functions**
   - Execute helper notebooks to load reusable functions into the session:
     - `%run NB_Helper_Functions_1`
     - `%run NB_Helper_Functions_2`
     - `%run NB_Helper_Functions_3`

3. **Connect to Warehouses, Fetch Metadata, and Log "Started"**
    - Reset the structured notebook run-log buffer with `clear_run_log_buffer()`
   - Cast `table_id` and `trigger_step` from string to int
   - Create pyodbc connections to the metadata and logging warehouses via `create_warehouse_connection()`
   - Build a Fabric Spark Monitor URL for observability
   - Generate a UUID-based `log_id` and build a `DataMovementLogEntry`
   - Call `log_data_movement(logging_conn, log_entry, status='Started')` to record the run start
   - Call `fetch_metadata_from_warehouse(conn, table_id, target_datastore)` — replaces the pipeline's metadata Script activity
   - Call `fetch_logging_details(conn, table_id, target_datastore)` — replaces the pipeline's logging Script activity
   - Extract `orchestration_metadata`, `primary_config`, `advanced_config`, `datastore_config`, `latest_schema_details`, `watermark_value`, and `full_reload` from the fetched results
   - Close the metadata connection (logging connection stays open for later cells)

4. **Parse Configuration**
   - Parse all configuration objects from the metadata fetched in Cell 3 (no JSON parsing needed — data arrives as Python dicts from warehouse queries)
   - Calls: `parse_source_configuration()`, `parse_target_configuration()`, `parse_file_ingestion_paths()`, `parse_watermark_configuration()`, `extract_lineage_information()`, `parse_advanced_processing_configuration()`, `parse_primary_key_configuration()`, `parse_advanced_configuration_steps()`, `parse_dimension_table_configuration()`, `parse_warehouse_configuration()`, `extract_file_configuration()`
   - Populates lineage fields on the log entry for downstream logging

5. **Configure Spark Session & Initialize Tables**
   - Call `parse_performance_configuration()` and `parse_spark_configuration()`
   - Call `apply_spark_configurations()` to set timestamp rebase modes, change data feed, and lakehouse Spark settings
   - Call `create_date_dimension()` to populate the date dimension table if required

6. **Full Reload Check & Data Ingestion**
   - Call `determine_first_run_and_table_existence()` to check if target table exists and whether a full reload is needed
   - Call `route_to_ingestion_method()` to ingest from the configured source (Delta tables, files, or external databases)
    - On `NoDataFoundError`: calls `log_no_data_and_cleanup()` to log "Processed" with 0 records, flush structured `Activity_Run_Logs`, then exit gracefully
   - Returns `new_data` DataFrame, `new_watermark_value`, and `source_details`

7. **Column Standardization & Schema Alignment**
   - Call `cleanse_column_names()` — standardizes column names, updates primary keys and clustering columns
   - Call `add_timestamp_metadata_columns()` — adds `delta__created_datetime`, `delta__modified_datetime`
   - Call `create_schema_if_not_exists()` — ensures target schema path exists
   - Call `build_source_column_definitions()` — builds column definitions from DDL
   - Call `apply_source_type_casts()` — aligns source data types to target schema

8. **Data Cleansing, Transformations & Data Quality**
   - Call `data_cleansing()` — blank-to-null conversion, whitespace trimming
   - Call `transformation_functions()` — applies all configured transformations (column rename, derived columns, filters, deduplication, surrogate keys, pivoting, entity resolution, custom functions, etc.)
   - Call `execute_data_quality_checks()` — runs validation rules, returns warnings, failures, and quarantined data. Raises `DataQualityFailureError` (logged as "Failed") if any force-failure rules trigger
   - Call schema change detection: `get_md5_of_string()`, `get_schema_changes()`
   - Call `finalize_processing()` — prepares final DataFrame for write

9. **Write Data & Post-Processing**
   - Call `add_scd2_columns_for_dimensions()` for SCD2 dimension support
   - Call `build_statistics_columns_config()` for query optimization
   - Call `create_delta_table()` — creates the target Delta table with liquid clustering
   - Call `write_data_orchestrator()` — writes data using the configured merge strategy (append, overwrite, merge)
   - Call `write_quarantined_data()` — writes rejected rows to quarantine table
   - Call `post_processing_scd2_update()` — updates SCD2 records
   - Call `drop_external_table_for_shortcut()` — cleans up external table references
   - Call `execute_vacuum_if_needed()` — vacuums old Delta files
   - Call `cleanup_temporary_files()` — removes staging files

10. **Success Logging & Cleanup**
    - Populate the log entry with `source_details`, `event_end_time`, `watermark_value`, `records_processed`, `quarantined_records`, and `data_quality_warnings`
    - Call `log_data_movement(logging_conn, log_entry, status='Processed')` to record the successful run
    - Call `persist_run_log_entries(logging_conn, log_entry.log_id, log_entry.table_id)` to flush structured step-level messages to `Activity_Run_Logs`
    - If a schema change was detected, call `log_new_schema()` to record it in `Schema_Logs`
    - Close the logging warehouse connection

### Function to Helper Notebook Mapping

This section provides a detailed description of the PySpark helper functions that are used across notebooks to streamline data movement and transformation tasks within the medallion architecture (Bronze, Silver, and Gold layers). These reusable functions encapsulate common logic, promoting consistency, reducing code duplication, and enhancing the maintainability of the data pipeline framework.

> **Tip:** Run `python scripts/compare_helper_functions.py` to automatically verify that this table stays in sync with the helper notebook implementations.

**Total Functions:** 275 functions across 3 helper notebooks
- **NB_Helper_Functions_1:** 169 functions - Surrogate keys, cleansing, transformations, merges, SCD2, ingestion, data quality, schema validation, graceful exit handling
- **NB_Helper_Functions_2:** 39 functions - DDL generation, file ingestion, type mapping, Excel handling, batch readers
- **NB_Helper_Functions_3:** 67 functions - Configuration parsing, entity resolution, Spark optimization, utilities, notebook instantiation, lakehouse mounting

#### Core Processing & Orchestration

These functions manage the overall execution flow, including initialization, finalization, and dynamic function loading.

| Function | Helper Notebook | Purpose |
|----------|----------------|---------|
| `instantiate_notebook` | NB_Helper_Functions_3 | **Custom Notebook Loader:** Dynamically loads functions from **custom** notebooks (e.g., `NB_Custom_*`) into the current Spark session when metadata references them via `notebooks_to_run`. Uses a **dual-path strategy**: (1) **Production path** — loads from `.py` files in lakehouse `Files/custom_functions/` deployed via CI/CD, (2) **Dev fallback** — uses `getDefinition()` notebook API when `.py` files don't exist yet. Includes retry logic with exponential backoff. **Note:** Core helper functions (`NB_Helper_Functions_1/2/3`) are loaded via `%run` magic, not this function. |
| `_try_load_from_lakehouse_file` | NB_Helper_Functions_3 | Attempts to load custom functions from a `.py` file in the lakehouse `Files/custom_functions/` folder (production path). Reads the file and executes via IPython `run_cell()` so functions share the session namespace with helper functions. Returns `True` if loaded, `False` if file doesn't exist. |
| `_load_via_notebook_api` | NB_Helper_Functions_3 | Loads custom functions using the Fabric notebook `getDefinition()` API (development fallback). Used when `.py` files haven't been deployed via CI/CD. Retrieves notebook content and executes code cells via IPython. |
| `_get_notebook_code_cells` | NB_Helper_Functions_3 | Retrieves a Fabric notebook definition via `notebookutils.notebook.getDefinition()`, parses the JSON, and returns only the code cells. |
| `_execute_code_cells` | NB_Helper_Functions_3 | Executes a list of notebook code cells using IPython's `run_cell()` method, handling both list and string source formats. Now propagates execution errors by checking `result.error_in_exec`. |
| `finalize_processing` | NB_Helper_Functions_1 | Finalizes the data processing pipeline, handles failures, and adds schema tracking information before completion. |
| `exit_gracefully_no_data` | NB_Helper_Functions_1 | Handles graceful exit when no data is found. On first run (first_run=True), raises an exception indicating a configuration problem. On subsequent runs, exits with status "Processed" and zero records. |
| `log_and_print` | NB_Helper_Functions_1 | Provides standardized logging that integrates with Fabric's diagnostic system while displaying messages in the console. Supports multiple severity levels (info, warn, error) and enables centralized log collection in Azure Log Analytics for monitoring and alerting. |
| `convert_datetime_to_string` | NB_Helper_Functions_1 | Converts datetime values to ISO format strings for watermark tracking and logging. |
| `route_to_ingestion_method` | NB_Helper_Functions_1 | Routes to the appropriate ingestion method based on source configuration (Fabric table vs raw files). |
| `write_data_orchestrator` | NB_Helper_Functions_1 | Orchestrates the complete data writing process including batching logic and merge strategy selection. |

#### Data Ingestion

This group includes functions for ingesting data from various sources, including Fabric tables and raw files, with support for incremental loading.

| Function | Helper Notebook | Purpose |
|----------|----------------|---------|
| `build_exit_context` | NB_Helper_Functions_2 | Builds a standardized exit context dictionary for file ingestion functions, ensuring consistent structure for graceful exit handling across all call sites. |
| `ingest_from_fabric_table` | NB_Helper_Functions_1 | **Orchestrator:** Ingests data from Fabric Delta tables, supporting incremental loads via watermarking. |
| `_extract_new_watermark_value` | NB_Helper_Functions_1 | Extracts the latest watermark value from a table to determine the starting point for the next incremental load. |
| `_construct_watermark_filter` | NB_Helper_Functions_1 | Builds the SQL filter condition for watermark-based incremental processing. |
| `_extract_and_validate_watermark` | NB_Helper_Functions_1 | Retrieves and validates the new watermark value from the source table. |
| `_ingest_with_custom_transformation_function` | NB_Helper_Functions_1 | Handles data ingestion using a user-defined custom function for specialized logic. |
| `_ingest_from_table` | NB_Helper_Functions_1 | Manages the core logic for ingesting data from Fabric tables with watermark filtering. |
| `_ingest_from_table_with_watermark` | NB_Helper_Functions_1 | Wraps `_ingest_from_table` with standard watermark extraction logic for traditional incremental loads. |
| `_ingest_from_table_with_cdf` | NB_Helper_Functions_1 | **Orchestrator:** Handles ingestion from Fabric tables using Change Data Feed with version-based watermarking. Routes to appropriate CDF function based on `first_run` flag: calls `_read_full_table_with_cdf_columns` for initial loads or `_read_cdf_incremental` for incremental loads. |
| `_read_full_table_with_cdf_columns` | NB_Helper_Functions_1 | Handles **initial/first run** CDF ingestion by reading the full Delta table and adding CDF metadata columns (_commit_version, _commit_timestamp, _change_type) for downstream compatibility. Sets watermark to current table version + 1. Used when `first_run=True`. |
| `_read_cdf_incremental` | NB_Helper_Functions_1 | Handles **incremental** CDF ingestion by reading changes from Delta table using Change Data Feed with `startingVersion` parameter. Filters to relevant change types (insert, update_postimage, delete) - automatically excludes update_preimage. Includes version existence checking to gracefully handle cases where requested version doesn't exist yet. Advances watermark to current table version + 1 when data exists, or preserves watermark when no data after filtering. Used when `first_run=False`. |
| `ingest_raw_files` | NB_Helper_Functions_2 | **Orchestrator:** Manages the ingestion of raw files from the Bronze layer, supporting various paths and formats. |
| `ingest_raw_files_with_base_path` | NB_Helper_Functions_2 | Ingests files from a time-partitioned base path, ideal for structured, date-based folders. |
| `ingest_raw_files_with_wildcard_path` | NB_Helper_Functions_2 | Ingests files using a wildcard path for flexible discovery and incremental processing. |
| `read_all_files_in_paths` | NB_Helper_Functions_2 | Reads all files from a list of paths, handling different formats and custom logic. |
| `_read_files_in_batch` | NB_Helper_Functions_2 | Processes file paths in parallelized batches to accelerate ingestion when large numbers of files exist. |
| `_read_csv_batch` | NB_Helper_Functions_2 | Reads multiple CSV/TSV/TXT files in a single Spark action for efficient batch processing. |
| `_read_json_batch` | NB_Helper_Functions_2 | Reads multiple JSON files in a single Spark action for efficient batch processing. |
| `_read_parquet_batch` | NB_Helper_Functions_2 | Reads multiple Parquet files in a single Spark action for efficient batch processing. |
| `_extract_schema_and_options` | NB_Helper_Functions_2 | Extracts schema from kwargs dict for file readers, separating schema from other options. Logs a warning about silent data loss when schema enforcement is used. |
| `_read_files_sequentially` | NB_Helper_Functions_2 | Fallback sequential reader that trades speed for lower memory usage or deterministic ordering. |
| `_should_use_batch_mode` | NB_Helper_Functions_2 | Decides whether ingestion should use batched or sequential mode based on file counts and configuration. |
| `_resolve_file_extension` | NB_Helper_Functions_2 | Normalizes file extensions and maps them to the correct downstream reader. |
| `get_files_with_modified_date` | NB_Helper_Functions_2 | Retrieves file paths and their last modification timestamps for incremental file processing. |
| `_handle_custom_ingestion` | NB_Helper_Functions_2 | Manages ingestion using custom functions for proprietary or complex file formats. |
| `_process_file_by_extension` | NB_Helper_Functions_2 | Routes to the appropriate file reader based on the file extension. |
| `_handle_csv_tsv_txt` | NB_Helper_Functions_2 | Handles the reading of CSV, TSV, and TXT files. |
| `_handle_parquet` | NB_Helper_Functions_2 | Handles the reading of Parquet files. |
| `_handle_json` | NB_Helper_Functions_2 | Handles the reading of JSON files. |
| `_handle_excel` | NB_Helper_Functions_2 | Handles the reading of Excel files. |
| `_load_excel_sheets_to_dataframe` | NB_Helper_Functions_2 | Reads one, many, or all Excel sheets into a single pandas DataFrame with sheet metadata. |
| `_validate_excel_sheet_config` | NB_Helper_Functions_2 | Validates the `sheet_name` configuration, enforcing single, comma-separated, or wildcard sheet requests. |
| `_build_excel_pandas_kwargs` | NB_Helper_Functions_2 | Builds the pandas keyword arguments (dtype, header) used for Excel ingestion to keep behavior consistent. |
| `_parse_requested_sheets` | NB_Helper_Functions_2 | Splits and trims comma-separated sheet names while validating that at least one sheet is requested. |
| `_read_requested_excel_sheets` | NB_Helper_Functions_2 | Reads all requested sheets (or all sheets via `*`) into pandas DataFrames and returns them keyed by sheet name. |
| `_combine_excel_sheet_frames` | NB_Helper_Functions_2 | Appends the `sheet_name` metadata column and concatenates multiple sheet DataFrames into a single pandas DataFrame. |
| `_handle_xml` | NB_Helper_Functions_2 | Handles the reading of XML files. |
| `_stage_dataframe_as_csv` | NB_Helper_Functions_2 | Stages a DataFrame as CSV for intermediate processing. |
| `extract_file_configuration` | NB_Helper_Functions_3 | Extracts and processes file-specific configuration parameters from metadata. |
| `_resolve_file_header_settings` | NB_Helper_Functions_3 | Resolves file header configuration settings from metadata. |
| `_resolve_encoding` | NB_Helper_Functions_3 | Resolves file encoding configuration from metadata. |
| `_resolve_xml_settings` | NB_Helper_Functions_3 | Resolves XML-specific configuration settings. |
| `_resolve_on_bad_records_mode` | NB_Helper_Functions_3 | Determines how to handle malformed records during ingestion. |
| `_build_schema_kwargs` | NB_Helper_Functions_3 | Builds schema-related keyword arguments for file reading operations. |

#### Lakehouse Mounting Utilities

Functions providing local file system access to lakehouse files for custom ingestion functions that need libraries requiring local paths (e.g., `zipfile`, `PIL`, `PyPDF2`).

| Function | Helper Notebook | Purpose |
|----------|----------------|--------|
| `_mount_lakehouse_for_local_access` | NB_Helper_Functions_3 | Mounts a lakehouse to a unique `/mount_table_{table_id}` mount point to enable local file system access for custom file ingestion. Extracts the lakehouse root from ABFSS paths and includes duplicate mount detection. |
| `_mount_abfss_path_for_local_access` | NB_Helper_Functions_3 | Convenience wrapper for write-oriented scenarios. Mounts the lakehouse for a single ABFSS path and returns the resolved local path along with mount details. |
| `_unmount_lakehouse` | NB_Helper_Functions_3 | Unmounts a lakehouse mount point to clean up resources after file processing. Safe to call even if mount point doesn't exist. |
| `_convert_abfss_paths_to_local` | NB_Helper_Functions_3 | Converts a list of ABFSS paths to local mounted file system paths for use with standard Python file I/O after mounting. |

#### DDL & Table Management

Functions for creating and managing Delta table schemas, including DDL generation from various source databases.

| Function | Helper Notebook | Purpose |
|----------|----------------|---------|
| `build_source_column_definitions` | NB_Helper_Functions_2 | **Orchestrator:** Converts source database DDL metadata into source-aligned column definitions by routing to the correct generator based on source type. Uses the `DDL_GENERATORS` registry dictionary — if you add a new database source type, you must register a corresponding `create_<source>_table_ddl` function in this dictionary (see [Adding Custom Ingestion Logic](Extending_the_Accelerator.md#adding-custom-ingestion-logic)). |
| `apply_source_type_casts` | NB_Helper_Functions_2 | Applies source-aligned type casts to ingested DataFrame columns before writing; physical table creation is handled by `create_delta_table`. |
| `create_delta_table` | NB_Helper_Functions_1 | Dynamically creates a Delta table based on an input DataFrame's schema with optimal configuration including liquid clustering. |
| `create_oracle_table_ddl` | NB_Helper_Functions_2 | Converts Oracle DDL to Spark Delta table DDL with Oracle-specific type mappings (NUMBER, VARCHAR2, CLOB, etc.). |
| `create_db2_table_ddl` | NB_Helper_Functions_2 | Converts IBM DB2 DDL to Spark Delta table DDL with DB2-specific type mappings (INTEGER, SMALLINT, CHAR, etc.). |
| `create_sql_server_table_ddl` | NB_Helper_Functions_2 | Converts Microsoft SQL Server DDL to Spark Delta table DDL with SQL Server-specific mappings (NVARCHAR, DATETIME2, etc.). |
| `create_postgre_sql_table_ddl` | NB_Helper_Functions_2 | Converts PostgreSQL DDL to Spark Delta table DDL with PostgreSQL-specific mappings (SERIAL, TEXT, BYTEA, etc.). |
| `create_my_sql_table_ddl` | NB_Helper_Functions_2 | Converts MySQL DDL to Spark Delta table DDL with MySQL-specific mappings (TINYINT, MEDIUMTEXT, ENUM, etc.). |
| `_updated_column_definition` | NB_Helper_Functions_2 | Updates column definitions based on nullable constraints and configuration settings. |
| `_apply_common_type_casts` | NB_Helper_Functions_2 | Applies common type casting logic that's shared across different database sources (DATE, TIMESTAMP, BOOLEAN conversions). |
| `create_schema_if_not_exists` | NB_Helper_Functions_3 | Creates database schema in target lakehouse if it doesn't already exist. |
| `check_target_table_exists` | NB_Helper_Functions_3 | Checks if target Delta table exists in the specified workspace and lakehouse. |
| `determine_first_run_and_table_existence` | NB_Helper_Functions_3 | Determines if this is first run and validates table existence for merge operations. |
| `drop_table_for_full_reload` | NB_Helper_Functions_3 | Drops target table when full reload is requested via parameter. |
| `drop_external_table_for_shortcut` | NB_Helper_Functions_3 | Drops external tables created for OneLake shortcuts to prevent SQL endpoint conflicts. |

#### Data Cleansing

This group focuses on standardizing and cleaning data to ensure consistency and quality.

| Function | Helper Notebook | Purpose |
|----------|----------------|---------|
| `data_cleansing` | NB_Helper_Functions_1 | **Orchestrator:** Applies configured string-focused cleansing operations including trim whitespace and blank string to null conversion. Use `change_data_types` when an explicit type cast is required. |
| `cleanse_column_names` | NB_Helper_Functions_1 | Applies column name standardization to a DataFrame and its associated metadata including transformations, data quality rules, and primary keys. |
| `column_name_cleansing` | NB_Helper_Functions_1 | Standardizes column names according to enterprise naming conventions (title case, removing special characters, handling reserved keywords). |
| `_apply_column_name_cleansing_to_list` | NB_Helper_Functions_1 | Applies column name cleansing to lists of column names in metadata configurations. |
| `_trim_column_names` | NB_Helper_Functions_1 | Removes leading/trailing whitespace from column names before other normalization steps. |
| `_collapse_underscores` | NB_Helper_Functions_1 | Replaces repeated underscores with a single underscore to keep column names tidy. |
| `_apply_case_conversion` | NB_Helper_Functions_1 | Converts column names to the configured casing (`lower`, `upper`, or `title`). |
| `_replace_non_alphanumeric` | NB_Helper_Functions_1 | Swaps illegal characters in column names with underscores. |
| `add_timestamp_metadata_columns` | NB_Helper_Functions_1 | Adds system-generated timestamp columns (`delta__created_datetime`, `delta__modified_datetime`) for lineage and auditing. |
| `_trim_string_data` | NB_Helper_Functions_1 | Trims whitespace from string column values according to configuration. |
| `_replace_blank_with_null` | NB_Helper_Functions_1 | Converts empty strings to `NULL` for downstream consistency. |
| `_exact_string_replacement` | NB_Helper_Functions_1 | Performs deterministic string substitutions that power the `exact_replace` column cleansing option. |
| `_regex_replacement` | NB_Helper_Functions_1 | Applies regex-based replacements when column cleansing specifies `regex_find` / `regex_replace`. |

#### Data Quality

Functions for executing a wide range of data quality checks to validate data integrity.

| Function | Helper Notebook | Purpose |
|----------|----------------|---------|
| `execute_data_quality_checks` | NB_Helper_Functions_1 | **Orchestrator:** Executes a series of data quality checks and captures the results. |
| `_data_quality_checks` | NB_Helper_Functions_1 | **Orchestrator:** Adds tracking index, runs corrupt-record and PK checks, evaluates all configured checks in one parallel pass, then applies deterministic quarantine precedence. |
| `_DQ_DISPATCH` | NB_Helper_Functions_1 | Module-level dict mapping DQ category name → validation function. |
| `_build_dq_extra_args` | NB_Helper_Functions_1 | Builds per-category extra keyword args (e.g. `datastore_config` for referential integrity, `target_table_name` for anomaly). |
| `_dispatch_dq_check` | NB_Helper_Functions_1 | Routes a single DQ step to its validation function via `_DQ_DISPATCH`, normalising the return tuple. |
| `_run_all_dq_checks_parallel` | NB_Helper_Functions_1 | Evaluates all configured DQ checks against one immutable snapshot and returns warnings, failures, quarantine candidates, and row-level markers. |
| `_apply_deterministic_quarantine_candidates` | NB_Helper_Functions_1 | Applies first-match precedence per `delta__idx`, appends quarantined rows, and removes them in one pass. |
| `_record_dq_result` | NB_Helper_Functions_1 | Centralized helper for recording data quality check results in a consistent JSON format. |
| `_get_dq_category_display_name` | NB_Helper_Functions_1 | Gets user-friendly display name for a data quality category for reporting purposes. |
| `_quarantine_rows` | NB_Helper_Functions_1 | Centralized helper for quarantining violating rows from the main DataFrame. |
| `_handle_corrupt_records` | NB_Helper_Functions_1 | Identifies and handles records that do not conform to the expected schema. |
| `_validate_primary_keys` | NB_Helper_Functions_1 | Validates the uniqueness of primary keys in the dataset. |
| `_validate_condition` | NB_Helper_Functions_1 | Validates data using custom SQL-based condition logic defined in metadata. |
| `_validate_batch_size` | NB_Helper_Functions_1 | Validates if the batch meets a minimum record count threshold. |
| `_validate_referential_integrity` | NB_Helper_Functions_1 | Validates referential integrity by looking up values in a reference table. |
| `_validate_not_null` | NB_Helper_Functions_1 | Validates that specified columns do not contain null values. |
| `_validate_unique` | NB_Helper_Functions_1 | Validates that values in specified columns are unique across the dataset. |
| `_validate_range` | NB_Helper_Functions_1 | Validates that numeric or date values fall within specified minimum and maximum bounds. |
| `_validate_freshness` | NB_Helper_Functions_1 | Validates data freshness by checking that the newest record timestamp is within the configured age threshold. |
| `_validate_completeness` | NB_Helper_Functions_1 | Validates that non-null percentage of specified columns meets a minimum completeness threshold. |
| `_validate_anomaly` | NB_Helper_Functions_1 | **Orchestrator:** Detects statistical anomalies in numeric columns using IQR or Z-score methods. |
| `_validate_anomaly_single_column` | NB_Helper_Functions_1 | Applies anomaly detection logic to a single column, calculating baseline statistics and identifying outliers. |
| `_load_anomaly_baseline_data` | NB_Helper_Functions_1 | Loads baseline data and validates it has sufficient records for anomaly detection. |
| `_calculate_zscore_statistics` | NB_Helper_Functions_1 | Calculates mean and standard deviation for z-score anomaly detection. |
| `_calculate_iqr_statistics` | NB_Helper_Functions_1 | Calculates IQR bounds (Q1, Q3, lower/upper bounds) for anomaly detection. |
| `_find_zscore_anomalies` | NB_Helper_Functions_1 | Finds anomalies using z-score method based on standard deviation threshold. |
| `_find_iqr_anomalies` | NB_Helper_Functions_1 | Finds anomalies using IQR method based on interquartile range bounds. |
| `_handle_anomaly_results` | NB_Helper_Functions_1 | Handles anomaly detection results including quarantine logic and result recording. |
| `_validate_pattern` | NB_Helper_Functions_1 | **Orchestrator:** Validates data against common patterns using predefined regex templates. Supports 13 pattern types with configurable null handling. |
| `_validate_pattern_single_column` | NB_Helper_Functions_1 | Applies pattern validation to a single column using regex matching. |
| `_get_pattern_validation_regex` | NB_Helper_Functions_1 | Returns the appropriate regex pattern for a given pattern type (us_phone, uk_phone, email, us_zip, uk_postcode, us_ssn, date formats, url, credit_card, ip_address, alpha_only, alphanumeric_only, numeric_only, guid). |

#### Schema Management

Functions for detecting and managing schema changes over time.

| Function | Helper Notebook | Purpose |
|----------|----------------|---------|
| `analyze_schema_changes` | NB_Helper_Functions_1 | **Orchestrator:** Extracts and analyzes schema information to detect changes. |
| `handle_schema_change_failures` | NB_Helper_Functions_1 | Manages failures or warnings based on schema change detection policies. |
| `get_schema_changes` | NB_Helper_Functions_3 | Compares two schemas and identifies all differences (new, dropped, changed columns). |
| `get_md5_of_string` | NB_Helper_Functions_3 | Generates an MD5 hash of a schema string for efficient change detection. |
| `update_spark_column_descriptions` | NB_Helper_Functions_3 | Updates Spark table column descriptions, often to indicate primary key status. |
| `validate_table_schema_contract` | NB_Helper_Functions_1 | Validates that a DataFrame's schema matches the expected schema contract for Delta table sources. |
| `_parse_expected_schema` | NB_Helper_Functions_1 | Parses an expected schema string into a dictionary of column names and types. |
| `_normalize_spark_type` | NB_Helper_Functions_1 | Normalizes Spark data type names to standard lowercase forms for comparison. |

#### Data Transformation

This group contains functions for applying metadata-driven transformations to shape the data.

| Function | Helper Notebook | Purpose |
|----------|----------------|---------|
| `transformation_functions` | NB_Helper_Functions_1 | **Orchestrator:** Applies a sequence of metadata-driven transformations to a DataFrame. |
| `_rename_columns` | NB_Helper_Functions_1 | Renames columns for schema alignment or business naming conventions. |
| `_create_derived_column` | NB_Helper_Functions_1 | Creates new columns using SQL expressions for calculated fields. |
| `_remove_columns` | NB_Helper_Functions_1 | Removes columns that are not needed in the target schema. |
| `_select_columns` | NB_Helper_Functions_1 | Selects a specific set of columns to be kept in the target schema. |
| `_filter_data` | NB_Helper_Functions_1 | Applies row-level filters to subset data based on business rules. |
| `_drop_duplicates` | NB_Helper_Functions_1 | **Orchestrator:** Applies drop_duplicates transformations. Routes to exact match or ordered deduplication based on presence of `order_by` attribute. |
| `_parse_drop_duplicates_columns` | NB_Helper_Functions_1 | Parses and validates the column_name parameter for drop_duplicates, returning column list or None for all columns. |
| `_parse_order_specifications` | NB_Helper_Functions_1 | Parses and validates order_by and order_direction parameters for ordered deduplication. |
| `_drop_exact_duplicates` | NB_Helper_Functions_1 | Drops exact duplicate rows using PySpark's native `dropDuplicates()` on specified columns. |
| `_drop_duplicates_with_ordering` | NB_Helper_Functions_1 | Drops duplicates keeping one row per partition using window function with `row_number()` based on ordering. |
| `_change_data_types` | NB_Helper_Functions_1 | Converts column data types to specified PySpark data types. |
| `_apply_null_handling` | NB_Helper_Functions_1 | Handles null values with drop, replace, or convert operations. |
| `_drop_null_rows` | NB_Helper_Functions_1 | Drops rows that contain null values in specified columns. |
| `_replace_nulls_with_default` | NB_Helper_Functions_1 | Replaces null values with specified default values. |
| `_convert_values_to_null` | NB_Helper_Functions_1 | Converts specific values to null based on configuration. |
| `_replace_values` | NB_Helper_Functions_1 | Replaces multiple different values across columns with a specific value. |
| `_mask_sensitive_data` | NB_Helper_Functions_1 | Masks sensitive data for PII protection using character replacement. |
| `_add_row_hash` | NB_Helper_Functions_1 | Adds hash column for change detection and data lineage tracking. |
| `_pivot_data` | NB_Helper_Functions_1 | Pivots data to convert rows to columns using group and pivot operations. |
| `_prepare_pivot_configuration` | NB_Helper_Functions_1 | Validates the pivot metadata (group, pivot, value columns, aggregation list, output naming pattern) and normalizes column lists before execution. |
| `_build_pivot_aggregation_expressions` | NB_Helper_Functions_1 | Maps requested aggregation names (sum, avg, min, max, count, first, last) to the corresponding Spark functions for multi-metric pivots. |
| `_unpivot_data` | NB_Helper_Functions_1 | Unpivots data to convert columns to rows (melt operation). |
| `_execute_custom_transformation_function` | NB_Helper_Functions_1 | Executes user-defined custom transformation functions for specialized logic. |
| `_validate_transformation_results` | NB_Helper_Functions_1 | Validates that transformation steps have not unintentionally removed all data. |
| `_validate_columns_exist` | NB_Helper_Functions_1 | Validates that required columns exist in the DataFrame before transformation. |
| `_create_surrogate_key` | NB_Helper_Functions_1 | Creates surrogate keys for dimension tables during transformation. |
| `_attach_dimension_surrogate_key` | NB_Helper_Functions_1 | Inserts foreign surrogate keys into fact tables. |
| `_join_data` | NB_Helper_Functions_1 | Performs join operations between DataFrames. |
| `_add_window_function` | NB_Helper_Functions_1 | **Orchestrator:** Applies add_window_function transformations using the helper stack below. |
| `_parse_window_function_config` | NB_Helper_Functions_1 | Parses metadata for window functions, normalizes comma-separated lists, and prepares a config dictionary. |
| `_validate_window_function_config` | NB_Helper_Functions_1 | Confirms window function inputs are valid, required columns exist, and order directions align with order_by columns. |
| `_log_window_function_configuration` | NB_Helper_Functions_1 | Logs partitioning, ordering, and source column details to aid troubleshooting. |
| `_build_window_spec` | NB_Helper_Functions_1 | Builds the PySpark `WindowSpec` based on partition and order settings. |
| `_apply_window_function` | NB_Helper_Functions_1 | Executes the requested window/ranking/aggregation function against the prepared window spec. |
| `_aggregate_data` | NB_Helper_Functions_1 | **Orchestrator:** Applies aggregate_data transformations using the helper stack below. |
| `_parse_aggregate_config` | NB_Helper_Functions_1 | Parses aggregate metadata, normalizes comma-separated lists, and builds a reusable config dictionary. |
| `_validate_aggregate_config` | NB_Helper_Functions_1 | Ensures aggregate configuration lengths match, functions are allowed, and required columns exist before execution. |
| `_log_aggregate_config` | NB_Helper_Functions_1 | Logs aggregate settings (group-by columns, function pairs, output names) for observability. |
| `_build_grouped_dataframe` | NB_Helper_Functions_1 | Creates the grouped DataFrame scope or aggregates across the full dataset when no group columns are provided. |
| `_build_aggregate_expressions` | NB_Helper_Functions_1 | Maps each aggregation request to the appropriate Spark function and output alias. |
| `_transform_datetime` | NB_Helper_Functions_1 | **Orchestrator:** Applies transform_datetime operations using the helper stack below. |
| `_parse_transform_datetime_config` | NB_Helper_Functions_1 | Parses and normalizes datetime transformation metadata, ensuring operation and output column requirements are satisfied. |
| `_validate_transform_datetime_config` | NB_Helper_Functions_1 | Validates datetime transformation inputs, enforces column requirements, and derives helper values (days, months, formats). |
| `_log_transform_datetime_config` | NB_Helper_Functions_1 | Logs the datetime transformation details (operation, columns) for observability and troubleshooting. |
| `_apply_transform_datetime_operation` | NB_Helper_Functions_1 | Executes the requested datetime operation using keyword arguments to keep future extensions simple. |
| `_union_data` | NB_Helper_Functions_1 | Unions multiple DataFrames together. |
| `_sort_data` | NB_Helper_Functions_1 | Sorts DataFrame by one or more columns with configurable sort directions (asc/desc). |
| `_explode_array` | NB_Helper_Functions_1 | Explodes array column into multiple rows, duplicating other column values for each array element. |
| `_flatten_struct` | NB_Helper_Functions_1 | Flattens nested struct columns into individual columns with configurable prefix and field selection. |
| `_split_column` | NB_Helper_Functions_1 | Splits a string column into multiple columns based on a delimiter. |
| `_concat_columns` | NB_Helper_Functions_1 | Concatenates multiple columns into a single column with configurable separator and null handling. |
| `_conditional_column` | NB_Helper_Functions_1 | Creates a column with conditional logic (CASE WHEN equivalent) using conditions and values from metadata. |
| `_string_functions` | NB_Helper_Functions_1 | Applies string transformation functions (upper, lower, trim, ltrim, rtrim, reverse, length, initcap, soundex) to columns. |
| `_normalize_text` | NB_Helper_Functions_1 | Normalizes text data for consistency and matching with operations like lowercase, trim, collapse_whitespace, remove_punctuation, etc. |
| `reorder_columns_for_output` | NB_Helper_Functions_1 | Reorders columns for output, typically moving metadata columns to the end. |

#### Surrogate Key & Dimension Management

Functions for creating and managing surrogate keys, foreign keys, and Slowly Changing Dimensions (SCD).

| Function | Helper Notebook | Purpose |
|----------|----------------|---------|
| `create_date_dimension` | NB_Helper_Functions_3 | Creates a comprehensive date dimension table for analytical workloads. |
| `surr_keys_dim` | NB_Helper_Functions_1 | **Orchestrator:** Generates and assigns surrogate keys for dimension table records. |
| `_sk_prepare_existing_data` | NB_Helper_Functions_1 | Loads existing dimension data from the target table to prepare for key assignment. |
| `_calculate_base_key` | NB_Helper_Functions_1 | Computes the maximum existing key to ensure new keys are sequential. |
| `_prepare_prior_keys` | NB_Helper_Functions_1 | Prepares existing key mappings, handling SCD2 active records. |
| `_validate_input_duplicates` | NB_Helper_Functions_1 | Guards against duplicate business keys in the incoming data. |
| `_join_with_existing_keys` | NB_Helper_Functions_1 | Performs a null-safe join to map existing surrogate keys to incoming data. |
| `_assign_new_keys` | NB_Helper_Functions_1 | Assigns new, sequential surrogate keys to rows that do not have one. |
| `_reorder_columns_with_sk_first` | NB_Helper_Functions_1 | Moves the surrogate key column to the front of the DataFrame. |
| `_attach_dimension_surrogate_key` | NB_Helper_Functions_1 | **Core Logic:** Attaches a foreign surrogate key to a fact table DataFrame, linking it to a dimension. |
| `_extract_surrogate_key_configuration` | NB_Helper_Functions_1 | Extracts and processes the configuration for surrogate key insertion. |
| `_setup_temp_views` | NB_Helper_Functions_1 | Registers temporary views to be used in SQL join operations. |
| `_extract_dimension_columns` | NB_Helper_Functions_1 | Extracts dimension column names from the join logic. |
| `_prepare_additional_columns` | NB_Helper_Functions_1 | Prepares additional dimension columns to be added to the fact table. |
| `_validate_join_uniqueness` | NB_Helper_Functions_1 | Validates the uniqueness of join keys in the dimension table to prevent ambiguity. |
| `_execute_surrogate_key_join` | NB_Helper_Functions_1 | Executes the final join to attach the surrogate keys to the fact data. |
| `insert_null_row` | NB_Helper_Functions_1 | Creates and appends a standardized "unknown" member row (with SK -1) to dimension tables. |
| `scd_dimensions` | NB_Helper_Functions_1 | **Orchestrator:** Implements the full SCD Type 2 logic, tracking historical changes in dimensions. |
| `_scd2_prepare_existing_data` | NB_Helper_Functions_1 | Loads existing active dimension records to prepare for change detection. |
| `_prepare_comparison_columns` | NB_Helper_Functions_1 | Identifies the columns to be used for comparing records to detect changes. |
| `_calculate_hash_comparison` | NB_Helper_Functions_1 | Calculates hash values for efficient change detection between old and new records. |
| `_get_changed_dimensions_values` | NB_Helper_Functions_1 | Retrieves the full data for records that have changed. |
| `_get_new_dimensions_values` | NB_Helper_Functions_1 | Retrieves the full data for new records. |
| `_process_deleted_records` | NB_Helper_Functions_1 | Handles the logic for processing records that have been deleted at the source. |
| `_process_modified_records` | NB_Helper_Functions_1 | Processes records that have been modified but not deleted. |
| `_create_new_versions` | NB_Helper_Functions_1 | Inserts new versions for records that have been modified. |
| `_prepare_new_records` | NB_Helper_Functions_1 | Inserts completely new records into the dimension. |
| `_execute_final_merge` | NB_Helper_Functions_1 | Combines all updates (new, modified, deleted) and executes the final merge into the target table. |
| `add_scd2_columns_for_dimensions` | NB_Helper_Functions_3 | Adds the necessary tracking columns (`scd_start_date`, `scd_end_date`, `scd_active`) for SCD2. |
| `_add_scd2_columns_with_deletion_tracking` | NB_Helper_Functions_3 | Internal helper that stamps SCD2 columns while honoring soft-delete semantics. |
| `_add_scd2_columns_without_deletion_tracking` | NB_Helper_Functions_3 | Adds SCD2 columns for dimensions that do not track deletions. |
| `post_processing_scd2_update` | NB_Helper_Functions_3 | Adjusts start dates for single-version dimension records to ensure they are available for all historical facts. Includes guard logic: only runs when output is lakehouse table, merge_type is 'scd2', and records were processed. |

#### Data Writing & Merging

Functions responsible for writing data to its destination, supporting various merge strategies.

| Function | Helper Notebook | Purpose |
|----------|----------------|---------|
| `merge_data` | NB_Helper_Functions_1 | **Orchestrator:** Executes data merge operations using one of multiple strategies (merge, append, overwrite, merge_and_delete, merge_mark_unmatched_deleted, merge_mark_all_deleted, replace_where, warehouse_spark_connector, scd2, output_file). |
| `get_merge_condition` | NB_Helper_Functions_1 | Generates a null-safe merge condition string (<=> operator) for DataFrame merge operations based on primary keys. |
| `_prepare_merge_config` | NB_Helper_Functions_1 | Prepares merge condition and update columns for Delta table merge operations, excluding system columns. |
| `_apply_datetime_substitutions` | NB_Helper_Functions_1 | Applies datetime placeholders (%Y, %m, %d, %H, %M, %S, etc.) to file paths with local datetime import to avoid conflicts. |
| `_write_spark_file_with_rename` | NB_Helper_Functions_1 | Writes DataFrame using Spark coalesce(1) with configurable delimiter, then renames part-xxxx file to user-specified filename via notebookutils.fs. |
| `_write_excel_file` | NB_Helper_Functions_1 | Writes DataFrame to Excel file using pandas with row count validation (~1M limit). |
| `_write_output_file` | NB_Helper_Functions_1 | **Orchestrator:** Routes file output to format-specific handlers (CSV, TXT, Parquet, JSON, JSONL, Excel) with datetime substitution. |
| `_write_warehouse_spark_connector` | NB_Helper_Functions_1 | Writes data to a Fabric Warehouse table using the Spark connector with proper authentication. |
| `_handle_first_run` | NB_Helper_Functions_1 | Handles the initial write operation for a new table, creating the Delta table structure. |
| `_handle_append` | NB_Helper_Functions_1 | Handles a simple append operation, adding all new data to the table without deduplication. |
| `_handle_overwrite` | NB_Helper_Functions_1 | Handles a full table replacement, including schema evolution with unionByName. |
| `_handle_merge` | NB_Helper_Functions_1 | Handles a standard upsert (update/insert) operation based on primary keys using Delta merge API. |
| `_handle_merge_and_delete` | NB_Helper_Functions_1 | Handles a merge that also physically deletes records marked for deletion in the source using whenNotMatchedBySource. |
| `_handle_merge_mark_unmatched_deleted` | NB_Helper_Functions_1 | Handles a merge that soft-deletes records in the target that are no longer in the source by setting a deletion flag. |
| `_handle_merge_mark_all_deleted` | NB_Helper_Functions_1 | Handles a merge that soft-deletes all records that are matched in the source for specific business scenarios. |
| `_handle_replace_where` | NB_Helper_Functions_1 | Handles a selective partition overwrite based on a column's values using Delta replaceWhere operation. |
| `_get_records_processed` | NB_Helper_Functions_1 | Retrieves the count of records processed in the last write operation from Delta table history. |
| `_build_filter_expression_for_batch` | NB_Helper_Functions_1 | Builds filter expressions for batch processing operations based on batch metadata columns. |
| `get_unique_batch_metadata` | NB_Helper_Functions_1 | Retrieves unique batch metadata values for processing large datasets in smaller chunks. |
| `process_single_batch` | NB_Helper_Functions_1 | Processes a single batch of data with filtering, transformation, and merge operations. |
| `get_records_written_for_table` | NB_Helper_Functions_1 | Gets the number of records written from the Delta table's history using operationMetrics. |
| `write_quarantined_data` | NB_Helper_Functions_1 | Writes data quality violations to a separate quarantine table for investigation and remediation. |
| `build_statistics_columns_config` | NB_Helper_Functions_1 | Builds the optional Delta statistics table properties for query optimization. Returns `delta.dataSkippingStatsColumns` when explicit columns are configured, returns `delta.dataSkippingNumIndexedCols` when the first-N option is configured, and otherwise leaves both properties unmanaged so tables use Fabric's built-in automated statistics behavior. These properties are applied when the accelerator creates a table; existing tables are not reconciled in the per-table notebook write path. Explicit column mode automatically excludes columns with unsupported types (Boolean, Array, Map, Struct, Binary, Null) to prevent `IllegalArgumentException`. |
| `_filter_unsupported_stats_columns` | NB_Helper_Functions_1 | Filters out columns with data types unsupported by Delta data skipping (BooleanType, ArrayType, MapType, StructType, BinaryType, NullType). Applied before configuring statistics to prevent `IllegalArgumentException`. |

#### Configuration & Metadata Parsing

Functions for parsing and processing configuration metadata from the control tables into usable formats.

| Function | Helper Notebook | Purpose |
|----------|----------------|---------|
| `parse_json_metadata` | NB_Helper_Functions_3 | **Orchestrator:** Main entry point for parsing all JSON metadata parameters passed to notebooks. |
| `clean_advanced_config` | NB_Helper_Functions_3 | Cleans and normalizes the advanced configuration list, removing empty or invalid entries. |
| `normalize_schema_details` | NB_Helper_Functions_3 | Normalizes schema details from various formats into a consistent structure. |
| `extract_schema_tracking_info` | NB_Helper_Functions_3 | Extracts schema tracking information including schema ID and MD5 hash from latest schema details. |
| `parse_source_configuration` | NB_Helper_Functions_3 | Parses source configuration including connection details, query logic, and ingestion parameters. |
| `_get_datastore_config` | NB_Helper_Functions_3 | Retrieves datastore configuration from the Datastore_Configuration table with helpful error message if missing. |
| `determine_medallion_layer_defaults` | NB_Helper_Functions_3 | Determines default configuration values (merge type, default watermark column, column name cleansing) based on medallion layer (Bronze/Silver/Gold). Silver defaults to the `delta__modified_datetime` watermark column for curated tables. |
| `parse_target_configuration` | NB_Helper_Functions_3 | Parses target configuration including workspace, datastore, table names, and output settings. |
| `parse_file_ingestion_paths` | NB_Helper_Functions_3 | Parses file ingestion path configurations including source files lakehouse path and staging paths. |
| `parse_watermark_configuration` | NB_Helper_Functions_3 | Parses watermark configuration for incremental loading including column name, data type, and initial value. |
| `parse_advanced_processing_configuration` | NB_Helper_Functions_3 | Parses advanced processing configuration including batch processing, quarantine table, and output format settings. |
| `parse_primary_key_configuration` | NB_Helper_Functions_3 | Parses primary key configuration from comma-separated string into list format. |
| `parse_advanced_configuration_steps` | NB_Helper_Functions_3 | Parses and categorizes advanced configuration steps into transformations and data quality checks. |
| `parse_dimension_table_configuration` | NB_Helper_Functions_3 | Parses dimension table configuration including SCD2 enablement and comparison columns. |
| `parse_warehouse_configuration` | NB_Helper_Functions_3 | Parses Fabric Warehouse configuration including endpoint, authentication, and connection settings. |
| `parse_performance_configuration` | NB_Helper_Functions_3 | Parses performance configuration including liquid clustering, vacuum, and statistics columns. |
| `parse_spark_configuration` | NB_Helper_Functions_3 | Parses custom Spark configuration settings for session-level optimizations. |
| `parse_bronze_layer_spark_configuration` | NB_Helper_Functions_3 | Returns default Spark configurations optimized for Bronze layer ingestion. |
| `parse_silver_layer_spark_configuration` | NB_Helper_Functions_3 | Returns default Spark configurations optimized for Silver layer transformations. |
| `parse_gold_layer_spark_configuration` | NB_Helper_Functions_3 | Returns default Spark configurations optimized for Gold layer aggregations and analytics. |
| `apply_spark_configurations` | NB_Helper_Functions_3 | Applies custom Spark configurations to the active Spark session including adaptive query execution, broadcast settings, etc. |
| `extract_lineage_information` | NB_Helper_Functions_3 | Extracts source and target lineage details (medallion layer and system type) from configuration for logging and data flow tracking through the medallion architecture. |

#### Utility & Helper Functions

Miscellaneous utility functions for common operations.

| Function | Helper Notebook | Purpose |
|----------|----------------|---------|
| `create_schema_if_not_exists` | NB_Helper_Functions_3 | Creates database schema in target lakehouse if it doesn't already exist. |
| `drop_table_for_full_reload` | NB_Helper_Functions_3 | Drops target table when full reload is requested via parameter. |
| `check_target_table_exists` | NB_Helper_Functions_3 | Checks if target Delta table exists in the specified workspace and lakehouse. |
| `determine_first_run_and_table_existence` | NB_Helper_Functions_3 | Determines if this is first run and validates table existence for merge operations. |
| `drop_external_table_for_shortcut` | NB_Helper_Functions_3 | Drops external tables created for OneLake shortcuts to prevent SQL endpoint conflicts. |
| `execute_vacuum_if_needed` | NB_Helper_Functions_3 | Evaluates table history and invokes vacuum only when thresholds require it. |
| `check_recent_vacuum_operations` | NB_Helper_Functions_3 | Checks Delta table history to determine if vacuum was recently executed. |
| `execute_vacuum_on_table` | NB_Helper_Functions_3 | Executes Delta VACUUM operation to remove old file versions based on retention period. |
| `cleanup_temporary_files` | NB_Helper_Functions_3 | Removes temporary staging files from file ingestion operations. |

#### Entity Resolution

Advanced functions for Master Data Management (MDM) to match and link records.

| Function | Helper Notebook | Purpose |
|----------|----------------|---------|
| `entity_resolution` | NB_Helper_Functions_3 | **Orchestrator:** Implements a comprehensive entity resolution system with multiple comparison techniques. |
| `ngram_matching` | NB_Helper_Functions_3 | Performs efficient N-gram based pre-filtering for fuzzy matching using MinHash LSH to improve scalability. |
| `_get_id_columns` | NB_Helper_Functions_3 | Retrieves the primary and secondary dataset ID column names for matching. |
| `_apply_self_comparison_filter` | NB_Helper_Functions_3 | Applies a filter to avoid duplicate comparisons when matching a dataset against itself. |
| `_merge_comparison_results` | NB_Helper_Functions_3 | Merges new comparison results with the accumulated results from previous steps. |
| `_extract_entity_configuration` | NB_Helper_Functions_3 | Extracts and validates the configuration parameters for the entity resolution process. |
| `_prepare_datasets` | NB_Helper_Functions_3 | Prepares the primary and secondary datasets with unique identifiers and aliased columns. |
| `_perform_exact_soundex_comparisons` | NB_Helper_Functions_3 | Performs exact and phonetic (Soundex) comparisons between datasets. |
| `_perform_fuzzy_comparisons` | NB_Helper_Functions_3 | Performs fuzzy matching using Levenshtein distance to find similar but not identical records. |
| `_perform_percent_difference_comparisons` | NB_Helper_Functions_3 | Performs percent difference comparisons for numeric fields. |
| `_apply_matching_rules` | NB_Helper_Functions_3 | Applies auto-match and manual review logic to categorize the comparison results. |
| `_apply_transitive_mapping` | NB_Helper_Functions_3 | Uses graph algorithms (networkx) to find transitive relationships between matched records. |
| `_assemble_final_results` | NB_Helper_Functions_3 | Combines the matched and unmatched records into the final, resolved result set. |

### Error Handling
- All major operations wrapped in try-except blocks
- Failures logged to Data Pipeline Logs table
- Schema mismatches can trigger warnings or failures based on configuration
- Data quality violations handled according to metadata rules (warn/quarantine/fail)

### Performance Optimizations
- Dynamic Spark compute via [Fabric Environments](https://learn.microsoft.com/en-us/fabric/data-engineering/environment-manage-compute)
- Liquid clustering for frequently queried columns
- Statistics computation for join/filter columns
- Efficient merge strategies based on data characteristics
- Parallel processing where applicable

## Other Utility Notebooks

## Metadata Warehouse Stored Procedures

**Keywords:** stored procedures, FIFO_Status, Get_Pipeline_Tables, Pivot_Primary_Config, Get_Advanced_Metadata, Get_Watermark_Value, Get_Schema_Details, Get_Datastore_Details, Log_Data_Movement, Log_New_Schema, Get_Exploratory_Analysis_Input, Get_Last_Run_Status, Create_Date_Dimension, metadata warehouse, SP

This section provides a detailed overview of the stored procedures defined in the Fabric Metadata Warehouse, which play a crucial role in facilitating data movement between the layers of the medallion architecture (Bronze, Silver, and Gold). These stored procedures encapsulate reusable logic, enabling efficient, consistent, and metadata-driven operations across the data ingestion and transformation process.

The following picture summarizes all the stored procedures defined in the Fabric warehouse:

![Warehouse stored procedures](images/dwh-sps.png)

## FIFO Status

Confirms there is no existing ingestion occurring for a Table ID as a new invocation for the Table ID is kicked off.

### Parameters
- **table_id** int
- **target_datastore** varchar(255)

### Output Columns
- **Proceed** - 'Yes' if no blocking run exists and ingestion can proceed

## Get Datastore Details

Resolves a datastore name to its full `Datastore_Configuration` row. Used by PL_02 pipelines to look up environment-specific connection details at runtime, so that metadata SQL stays environment-agnostic (no raw GUIDs). If the datastore name is not found, the procedure throws an error listing all available datastores.

### Parameters
- **datastore_name** varchar(100) - Name of the datastore to look up (e.g., `bronze`, `silver`, `gold`)

### Output Columns
- **Datastore_Name** - Name of the datastore
- **Datastore_Type** - Type of datastore (Lakehouse/Warehouse)
- **Datastore_ID** - Fabric item ID of the datastore
- **Workspace_ID** - Fabric workspace ID containing the datastore
- **Workspace_Name** - Name of the Fabric workspace
- **Medallion_Layer** - Medallion architecture layer (Bronze/Silver/Gold)
- **Endpoint** - SQL analytics endpoint for the datastore
- **Connection_ID** - Connection identifier for the datastore

## Get Watermark Value

Gets the watermark value for a specific table ID from the Data Pipeline Logs table.

### Parameters
- **table_id** int
- **target_datastore** varchar(255)
- **processing_phase** varchar(50) - 'Staging' (extract to files) or 'Batch' (load to tables). Default: 'Batch'

### Output Columns
- **watermark_value** - The resolved watermark value from the last successful run
- **matched_records** - Count of previous successful runs found
- **full_reload** - 'Yes' if triggered by FULL_RELOAD, NULL otherwise

## Get Schema Details

Gets the schema details value for a specific table ID from the Schema Logs table.

### Parameters
- **table_id** int

### Output Columns
- **Schema_ID** - Unique schema identifier (or 'NoData' if no schema exists)
- **Schema_Details** - PySpark schema representation (or 'NoData' if no schema exists)
- **Schema_Arrival_Time** - Timestamp when the schema was recorded (NULL if no schema exists)

## Log Data Movement

Creates a logging record for when data movement starts, finishes, and fails.

### Parameters
- **log_id** varchar(4000) 
- **table_id** int 
- **source_details** varchar(4000) 
- **target_datastore** varchar(4000)
- **target_entity** varchar(4000) 
- **event_start_time** DATETIME2(7)
- **event_end_time** DATETIME2(7)
- **status** varchar(4000) 
- **watermark_value** varchar(4000) 
- **records_processed** varchar(4000) 
- **quarantined_records** varchar(4000) 
- **data_quality_warnings** varchar(4000) 
- **data_quality_failures** varchar(4000) 
- **fabric_monitor_url** varchar(4000) 
- **trigger_name** varchar(4000) 
- **trigger_step** int
- **trigger_id** varchar(4000) 
- **trigger_time** DATETIME2(7)
- **source_medallion_layer** varchar(50) - Medallion layer of the source (Bronze/Silver/Gold)
- **source_type** varchar(100) - Type of source (Lakehouse/Warehouse)
- **target_medallion_layer** varchar(50) - Medallion layer of the target (Bronze/Silver/Gold)
- **target_type** varchar(100) - Type of target (Lakehouse/Warehouse)
- **processing_phase** varchar(50) - 'Staging' (extract to files) or 'Batch' (load to tables). Default: 'Batch' 

## Log New Schema

Logs new schemas in the Schema Logs table and records schema changes in the Schema Changes table.

### Parameters
- **table_id** int
- **datastore_name** varchar(4000) - Name of the datastore (lakehouse/warehouse)
- **table_name** varchar(4000)
- **schema_id** varchar(4000)
- **schema_details** varchar(max) - PySpark schema representation
- **schema_updates** varchar(max) - JSON array of schema changes (column, data_type, change_type)
- **fabric_monitor_url** varchar(4000)
- **end_time** datetime2(6) - Timestamp when schema was processed

## Pivot Primary Config

Extract Primary Config Metadata values for a specific Table ID. Values are pivoted for easy use of values later in data pipeline.

### Parameters
- **table_id** nvarchar(50)

### Output Columns
- Dynamic columns based on `{Configuration_Category}_{Configuration_Name}` pattern for the given Table_ID (e.g., `source_details_datastore_name`, `target_details_merge_type`)

## Get Advanced Metadata

Extract Advanced Config Metadata values for a specific Table ID. Values are concatenated for easy use of values later in data pipeline

### Parameters
- **table_id** nvarchar(50)

### Output Columns
- **Configuration_Category** - Category of the configuration (e.g., `data_transformation_steps`, `data_quality`)
- **Configuration_Name_Instance_Number** - Instance number for ordering multiple configurations of the same type
- **advanced_settings** - JSON string containing all configuration attributes for that category/instance

## Get Exploratory Analysis Input

Get table details needed to run exploratory data analysis on Delta tables. Returns tables that are due for profiling based on their configured `data_profiling_frequency` setting.

### Parameters
- **trigger_name** varchar(255)

### Output Columns
- **Table_ID** - Unique identifier from the Orchestration Metadata table
- **Target_Datastore** - Lakehouse or Warehouse name
- **Target_Entity** - Target table name
- **Data_Profiling_Frequency** - Configured profiling frequency (daily/weekly/monthly/never)
- **Last_Run_Datetime** - When EDA was last run on this table
- **Days_Since_Last_Run** - Number of days since last EDA run

## Get Last Run Status

Gets the status of the last pipeline run for a specific table ID.

### Parameters
- **table_id** int

### Output Columns
- **Last_Ingestion_Status** - Status of the last run ('Processed' or 'Failed')

## Get Pipeline Tables

Returns the tables to process for a given trigger, grouped by `Order_Of_Operations`. Each row represents one processing step containing a comma-separated list of table details. The source datastore name is included from Primary Configuration if it exists, otherwise empty.

### Parameters
- **trigger_name** varchar(255) - Name of the trigger to get tables for
- **start_with_step** int (optional, default: `0`) - Minimum `Order_Of_Operations` step to include
- **table_ids** varchar(4000) (optional, default: `'0'`) - Comma-separated list of Table_IDs to filter by, or `'0'` for all tables

### Output Columns
- **Trigger_Name** - Name of the trigger
- **Order_Of_Operations** - Processing step number
- **Pipeline_Table_Details** - Comma-separated list of table details in the format: `'Table_ID:Processing_Method:Target_Datastore:Target_Entity:Source_Datastore:Staging_Lakehouse:Spark_Environment_ID:Log_ID'` (source, staging, and spark-environment values are empty when not configured; `Log_ID` is a pre-generated GUID so the calling pipeline can log to `Activity_Run_Logs` even when the downstream notebook or activity fails to start)

## Create Date Dimension

Creates a comprehensive date dimension table for analytical workloads. Populates the Date_Dimension table with dates from 2025-03-26 to 2035-12-31 if the table is empty.

### Parameters
- None

---

