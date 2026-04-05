# Extending the Accelerator

> Last updated: 2026-03-29

This guide covers all the ways you can customize the Fabric Data Platform Accelerator to meet your specific needs.

Use the canonical reference docs for metadata and custom-function decisions while working through this guide:

- [METADATA_REFERENCE.md](METADATA_REFERENCE.md) for valid metadata categories, names, attributes, and accepted values
- [CUSTOM_FUNCTION_SELECTION.md](CUSTOM_FUNCTION_SELECTION.md) for choosing the correct custom function type
- [TRANSFORMATION_DECISION_TREE.md](TRANSFORMATION_DECISION_TREE.md) for escalation from built-ins to custom code

---

## Table of Contents

- [Adding Custom Transformation Functions](#adding-custom-transformation-functions)
- [Adding Custom Ingestion Logic](#adding-custom-ingestion-logic)
- [Adding Reusable Helper Functions](#adding-reusable-helper-functions)
- [Modifying Core Notebooks](#modifying-core-notebooks)
- [Version Control with Git Tags](#version-control-with-git-tags)
- [Testing Your Changes](#testing-your-changes)

---

## Adding Custom Transformation Functions

The fastest way to add custom logic without touching core code.

### Step 1: Create a Custom Functions Notebook

Create a new notebook (e.g., `NB_Custom_Sales_Transforms`) with your functions:

```python
# NB_Custom_Sales_Transforms.Notebook

def transform_calculate_margin(new_data, metadata, spark):
    """
    Calculate profit margin from revenue and cost columns.

    Parameters:
    - new_data: PySpark DataFrame (the current data being processed)
    - metadata: dict containing orchestration_metadata, primary_config, datastore_config, function_config, event_payload
    - spark: SparkSession

    Returns:
    - new_data: PySpark DataFrame (transformed)
    """
    from pyspark.sql.functions import col, round as spark_round

    # ⭐ RECOMMENDED: Access your custom attributes from function_config
    # function_config contains your transformation step's attributes as simple key-value pairs
    function_config = metadata.get('function_config', {})
    revenue_col = function_config.get('revenue_column', 'revenue')
    cost_col = function_config.get('cost_column', 'cost')

    # ⚠️ AVOID: advanced_config is a list of dicts for ALL transformation steps - difficult to parse
    # Only use if you need to access OTHER transformation steps' configuration

    # Example transformation
    new_data = new_data.withColumn(
        "profit_margin",
        spark_round((col(revenue_col) - col(cost_col)) / col(revenue_col) * 100, 2)
    )

    return new_data
```

### Step 2: Reference in Metadata

```sql
INSERT INTO dbo.Data_Pipeline_Metadata_Advanced_Configuration
(Table_ID, Configuration_Category, Configuration_Name, Configuration_Name_Instance_Number, Configuration_Attribute_Name, Configuration_Attribute_Value)
VALUES
-- Required attributes
(100, 'data_transformation_steps', 'custom_transformation_function', 1, 'functions_to_execute', 'transform_calculate_margin'),
(100, 'data_transformation_steps', 'custom_transformation_function', 1, 'notebooks_to_run', 'NB_Custom_Sales_Transforms'),
-- Custom attributes for your function (optional - accessed via metadata dict)
(100, 'data_transformation_steps', 'custom_transformation_function', 1, 'revenue_column', 'total_revenue'),
(100, 'data_transformation_steps', 'custom_transformation_function', 1, 'cost_column', 'total_cost'),
(100, 'data_transformation_steps', 'custom_transformation_function', 1, 'output_column', 'margin_percent');
```

### Function Signature

See the template notebook for the required function signature and available metadata:

📄 **[Custom_Transformation_Function.ipynb](resources/Custom_Transformation_Function.ipynb)**

---

## Adding Custom Ingestion Logic

### Option A: Add a New Source Type to the Pipeline (Recommended for External Sources)

For REST APIs and other external sources, the accelerator uses Fabric's native Copy activity with a switch statement in `PL_02_Get_External_Data_Copy`. You can add new source types directly in the Fabric UI.

**Existing source types:** `oracle`, `azure_sql`, `sql_server`, `postgre_sql`, `my_sql`, `db2`, `rest_api`

**To add a new external source type:**

1. **Create a Fabric connection** for your source type in the workspace (Settings → Connections)

2. **Open the pipeline** `PL_02_Get_External_Data_Copy` in the Fabric UI

3. **Find the "Connection" Switch activity** — this routes to different Copy activities based on `source_details_source`

4. **Add a new case:**
   - Click the Switch activity
   - In the Cases section, click **+ Add case**
   - Enter your source type name (e.g., `salesforce`, `dynamics365`)

5. **Add a Copy activity inside your new case:**
   - Drag a Copy activity into the case
   - Configure the **Source**:
     - Select your connector type
     - The connection is resolved at runtime via `datastore_name` → `Datastore_Configuration.Connection_ID` lookup. Use the expression `@pipeline().parameters.primary_config.source_details_datastore_name` to reference the registered datastore name.
     - Use `@pipeline().parameters.primary_config.source_details_query` for any query/filter
   - Configure the **Sink** (copy from an existing case—they all write to Lakehouse Files)

6. **Add SetVariable activities** (copy from an existing case):
   - One to capture `rows_copied_count`
   - One to capture `source_details`

7. **(If incremental) Update the watermark pipeline:**
   - Open `PL_02_Get_External_Data_Watermark` in the Fabric UI
   - Find the Switch activity that routes based on `source_details_source`
   - Add a new case for your source type with a Lookup activity to fetch the max watermark value
   - Copy the pattern from an existing case (e.g., `azure_sql`) and adjust the query for your connector

8. **(If DDL-based) Register a DDL generator in `NB_Helper_Functions_2`:**
   - The function `build_source_column_definitions` routes DDL generation through the `DDL_GENERATORS` dictionary. If your new source uses DDL extraction (via `PL_02_Get_External_Data_Metadata`), you must:
     1. Create a `create_<source>_table_ddl` function that maps your source's data types to Spark Delta types
     2. Register it in the `DDL_GENERATORS` dictionary:
        ```python
        DDL_GENERATORS = {
            'oracle': create_oracle_table_ddl,
            'azure_sql': create_sql_server_table_ddl,
            'sql_server': create_sql_server_table_ddl,
            'db2': create_db2_table_ddl,
            'postgre_sql': create_postgre_sql_table_ddl,
            'my_sql': create_my_sql_table_ddl,
            'your_source': create_your_source_table_ddl   # ← Add your entry
        }
        ```
   - Without this registration, `build_source_column_definitions` will raise an exception: *"Add logic to support creating DDL for the source"*
   - Copy an existing generator function (e.g., `create_sql_server_table_ddl`) as a starting template and adjust the type mappings

9. **Configure via metadata** using `source_details_source` = your new case value

This approach:
- ✅ Uses Fabric's native connectors (better performance, managed authentication)
- ✅ Integrates with watermark tracking and error handling
- ✅ Follows the existing patterns customers are familiar with

### Option A.2: Add a Dataflow Gen 2 to PL_02 for External Staging

Instead of (or in addition to) adding Copy Activity cases, you can add a **dynamic Dataflow Gen 2 activity** to `PL_02_Get_External_Data_Copy`. This is useful when:

- Your external source is best handled by **Power Query** connectors (e.g., sources with native Power Query connectors but no Fabric Copy Activity connector)
- You want to leverage **Power Query transformations** during the staging/extraction phase
- You have **existing Dataflow Gen 2 artifacts** that already extract external data into Lakehouse Files

**How it works:**

1. The Dataflow Gen 2 extracts data from the external source and stages it into Lakehouse Files (just like a Copy Activity would)
2. The `pipeline_stage_and_batch` processing method picks up the staged files via `NB_Batch_Processing` as usual
3. Data flows through the normal Bronze → Silver → Gold medallion layers from there

**To add a Dataflow Gen 2 to PL_02:**

1. **Create your Dataflow Gen 2** in the Fabric workspace — configure it to write output to the Lakehouse Files staging path
2. **Open `PL_02_Get_External_Data_Copy`** in the Fabric UI
3. **Add a Dataflow Gen 2 activity** — either as a new case in the Switch activity or as a parallel activity, depending on your routing needs
4. **Configure the dataflow activity** to reference your Dataflow Gen 2 (parameterize it dynamically if you want a single activity to handle multiple dataflows)
5. **Set metadata** with `Processing_Method = 'pipeline_stage_and_batch'` and configure `source_details` to route through your dataflow case

> 💡 **Key distinction:** This is different from `execute_fabric_dataflow` (a standalone processing method). Here, the Dataflow Gen 2 acts as the **extraction/staging mechanism** within the `pipeline_stage_and_batch` pattern, so you still get all the framework benefits: watermark tracking, schema management, data quality checks, and cleansing in the notebook layer.

This approach:
- ✅ Leverages Power Query's extensive connector library for external sources
- ✅ Maintains the full `pipeline_stage_and_batch` framework benefits (watermarking, schema tracking, quality checks)
- ✅ Can be parameterized dynamically to handle multiple sources with a single dataflow activity
- ⚠️ Requires manual configuration in the Fabric UI (not metadata-driven out of the box)

### Option B: Custom Table Ingestion Function (For Complex SQL Logic)

Use `custom_table_ingestion_function` when you need PySpark logic that can't be achieved with Copy activities—for example, calling multiple APIs and joining results, or complex data assembly from multiple database tables.

### Step 1: Create Custom Ingestion Notebook

```python
# NB_Custom_Complex_Ingestion.Notebook

def ingest_with_api_joins(metadata, spark):
    """
    Example: Fetch data from multiple endpoints and join in Spark.

    Use this pattern when:
    - You need to call multiple APIs and combine results
    - You need complex transformation during ingestion
    - The source requires custom authentication flows

    For simple REST API ingestion, use `source_details_source = 'rest_api'`
    with a Fabric connection instead.
    """
    import requests
    from pyspark.sql.functions import col

    # Get configuration from metadata - stores Key Vault name and secret NAME (not value)
    # Access custom attributes using primary_config.get() with the EXACT Configuration_Name from metadata
    # e.g., metadata row: (200, 'source_details', 'custom_table_ingestion_function_base_url', 'https://...')
    #       accessed as:  primary_config.get("custom_table_ingestion_function_base_url")
    primary_config = metadata.get('primary_config', {})
    base_url = primary_config.get("custom_table_ingestion_function_base_url")
    keyvault_name = primary_config.get("custom_table_ingestion_function_keyvault_name")
    secret_name = primary_config.get("custom_table_ingestion_function_api_key_secret_name")  # This is the NAME of the secret, not the secret itself

    # Retrieve actual secret at runtime from Key Vault
    api_key = notebookutils.credentials.getSecret(keyvault_name, secret_name)
    headers = {"Authorization": f"Bearer {api_key}"}

    # Fetch from multiple endpoints
    customers = requests.get(f"{base_url}/customers", headers=headers).json()
    orders = requests.get(f"{base_url}/orders", headers=headers).json()

    # Convert to DataFrames and join
    customers_df = spark.createDataFrame(customers["data"])
    orders_df = spark.createDataFrame(orders["data"])

    df = orders_df.join(customers_df, "customer_id", "left")

    return df
```

### Step 2: Configure in Primary Metadata

> ⚠️ **Never store actual secrets in metadata.** Store only the Key Vault name and secret **name** (not value). The function retrieves the actual secret at runtime.

```sql
INSERT INTO dbo.Data_Pipeline_Metadata_Primary_Configuration
(Table_ID, Configuration_Category, Configuration_Name, Configuration_Value)
VALUES
(200, 'source_details', 'custom_table_ingestion_function_notebook', 'NB_Custom_Complex_Ingestion'),
(200, 'source_details', 'custom_table_ingestion_function', 'ingest_with_api_joins'),
(200, 'source_details', 'custom_table_ingestion_function_base_url', 'https://api.example.com/v1'),
-- Store Key Vault NAME and secret NAME only - never actual secret values!
(200, 'source_details', 'custom_table_ingestion_function_keyvault_name', 'your-keyvault-name'),
(200, 'source_details', 'custom_table_ingestion_function_api_key_secret_name', 'example-api-key-secret-name');
```

### Function Signature

See the template notebook for the required function signature and available metadata:

📄 **[Custom_Table_Ingestion_Function.ipynb](resources/Custom_Table_Ingestion_Function.ipynb)**

---

## Adding Reusable Helper Functions

When multiple custom notebooks need the same utility code (authentication, API clients, data validation helpers, etc.), put that code in a **new helper functions notebook** rather than duplicating it across custom notebooks or modifying core notebooks.

### Why Not Put Reusable Code in Custom Notebooks?

Custom function notebooks (e.g., `NB_Custom_OSDU_Ingestion`) are loaded via `instantiate_notebook()`, which executes their code into the shared IPython session namespace. This means:

- ✅ Custom functions **can already call** all helper functions from `NB_Helper_Functions_1/2/3` (e.g., `log_and_print()`, `_get_datastore_config()`)
- ❌ But code defined in one custom notebook is **not guaranteed to be available** in another custom notebook — loading order depends on which entity runs first
- ❌ Duplicating reusable code across custom notebooks creates maintenance burden — a fix in one copy doesn't propagate to others

### The Solution: NB_Helper_Functions_4

Create your own helper functions notebook that gets loaded via `%run` alongside the core helpers. Because `%run` executes **before** any custom notebooks are loaded, your reusable functions are guaranteed to be available everywhere.

#### Step 1: Create NB_Helper_Functions_4

Create a new notebook in your Fabric workspace:

```python
# NB_Helper_Functions_4 — Your organization's reusable helpers
# This notebook is NOT part of the core accelerator and will NOT be overwritten during upgrades.

# =============================================================================
# AUTHENTICATION HELPERS
# =============================================================================

def authenticate_with_keyvault(keyvault_name, secret_name):
    """
    Retrieve a secret from Azure Key Vault for API authentication.
    Reusable across any custom ingestion notebook that needs auth.
    """
    token = notebookutils.credentials.getSecret(keyvault_name, secret_name)
    return {"Authorization": f"Bearer {token}"}


# =============================================================================
# API CLIENT HELPERS  
# =============================================================================

def call_paginated_api(base_url, headers, page_size=100, max_pages=None):
    """
    Generic paginated API client. Returns all records across pages.
    Reusable by any custom notebook that calls REST APIs.
    """
    import requests
    all_records = []
    url = base_url
    page = 0
    while url:
        response = requests.get(url, headers=headers, params={"page_size": page_size})
        response.raise_for_status()
        data = response.json()
        all_records.extend(data.get('results', []))
        url = data.get('next_page_url')
        page += 1
        if max_pages and page >= max_pages:
            break
    log_and_print(f"Fetched {len(all_records)} total records from {page} pages")
    return all_records


# =============================================================================
# DATA VALIDATION HELPERS
# =============================================================================

def validate_required_columns(df, required_columns, context=""):
    """
    Validate that a DataFrame contains expected columns.
    Raises ValueError with details if columns are missing.
    """
    missing = [c for c in required_columns if c not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns{' in ' + context if context else ''}: {missing}")
    log_and_print(f"Column validation passed — all {len(required_columns)} required columns present")
```

> 💡 **Note:** Your helpers can call functions from `NB_Helper_Functions_1/2/3` (like `log_and_print()`) because `%run NB_Helper_Functions_4` executes **after** the core helpers are loaded.

#### Step 2: Add %run to Processing Notebooks

Add `%run NB_Helper_Functions_4` to the notebooks that orchestrate custom functions. Add it **after** the existing `%run NB_Helper_Functions_3` line:

**In `NB_Batch_Processing`:**
```python
%run NB_Helper_Functions_1
%run NB_Helper_Functions_2
%run NB_Helper_Functions_3
%run NB_Helper_Functions_4    # ← Add this line
```

#### Step 3: Use in Custom Notebooks

Your custom function notebooks can now call these helpers directly — no imports needed:

```python
# NB_Custom_OSDU_Ingestion — entity-specific logic only

def ingest_osdu_wells(metadata, spark):
    """Ingest well data from OSDU API."""
    primary_config = metadata.get('primary_config', {})
    kv_name = primary_config.get('custom_table_ingestion_function_keyvault_name')
    secret = primary_config.get('custom_table_ingestion_function_api_secret_name')
    
    # ✅ From NB_Helper_Functions_4 — shared across all OSDU custom notebooks
    headers = authenticate_with_keyvault(kv_name, secret)
    
    base_url = primary_config.get('custom_table_ingestion_function_api_url')
    # ✅ From NB_Helper_Functions_4 — reusable paginated API client
    records = call_paginated_api(f"{base_url}/wells", headers)
    
    df = spark.createDataFrame(records)
    
    # ✅ From NB_Helper_Functions_4 — shared validation
    validate_required_columns(df, ['well_id', 'well_name', 'status'])
    
    return df
```

### Upgrade Safety

| File | Owned By | Overwritten on Upgrade? |
|------|----------|------------------------|
| `NB_Helper_Functions_1` | Accelerator | ✅ Yes — don't modify |
| `NB_Helper_Functions_2` | Accelerator | ✅ Yes — don't modify |
| `NB_Helper_Functions_3` | Accelerator | ✅ Yes — don't modify |
| `NB_Helper_Functions_4` | **You** | ❌ No — not in the accelerator repo |
| `NB_Custom_*` notebooks | **You** | ❌ No — not in the accelerator repo |

> ⚠️ **The `%run NB_Helper_Functions_4` line you add to `NB_Batch_Processing`** will need to be re-added after an accelerator upgrade that overwrites `NB_Batch_Processing`. Track this in your [upgrade checklist](#managing-updates-from-upstream).
>
> **Note on parameter model:** `NB_Batch_Processing` now receives lightweight parameters (warehouse endpoints, table ID, trigger context) instead of pre-built JSON. If you have custom integrations that invoke this notebook directly, you must update them to pass the new parameters. See [Core Components Reference - Batch Ingestion Notebook](CORE_COMPONENTS_REFERENCE.md#batch-ingestion-notebook-nb_batch_processing) for the current parameter list.

### When to Use What

| Code Type | Where to Put It | Example |
|-----------|----------------|--------|
| Entity-specific logic | Custom notebook (`NB_Custom_*`) | OSDU well-specific field mapping |
| Reusable across your custom notebooks | `NB_Helper_Functions_4` | Auth helpers, API clients, validation |
| Core accelerator functionality | `NB_Helper_Functions_1/2/3` (via PR to accelerator repo) | New built-in transformation type |

---

## Modifying Core Notebooks

Sometimes you need to modify the core helper functions or batch processing logic. Here's how to do it effectively.

### Understanding the Core Notebooks

| Notebook | Purpose | Modification Complexity |
|----------|---------|------------------------|
| `NB_Helper_Functions_1` | Transformations, DQ checks, merging, SCD2 | Moderate—many interdependent functions |
| `NB_Helper_Functions_2` | DDL generation, file ingestion | Lower—more isolated functions |
| `NB_Helper_Functions_3` | Config parsing, orchestration utilities, warehouse connections, logging helpers | Higher—affects all processing |
| `NB_Batch_Processing` | Main processing flow with integrated metadata fetching and logging (10 cells) | Highest—orchestrates everything including pyodbc connections, Started/Processed/Failed logging, and schema change tracking |

### Before You Modify

1. **Check if a custom function can achieve the same result** — It's faster to implement and easier to maintain

2. **Understand the function's callers** — Use `grep_search` or your IDE to find all places a function is called:
   ```
   Search for: function_name(
   ```

3. **Review the test coverage** — Check `integration_tests/notebooks/` for existing tests:
   ```
   test_transformations_basic.py    — Basic transformation tests
   test_transformations_advanced.py — Complex transformation tests
   test_data_quality.py             — DQ check tests
   test_merge_operations.py         — Merge/write tests
   ```

### Making the Modification

1. **Create a feature branch**:
   ```bash
   git checkout -b feature/my-enhancement
   ```

2. **Make your changes** to the notebook

3. **Update or add tests** in `integration_tests/notebooks/`

4. **Run the test suite** in Fabric (see [Running the Test Suite](#running-the-test-suite))

5. **Update documentation** if you're adding new configuration options:
    - Add to [Metadata Reference](METADATA_REFERENCE.md)
    - Update [METADATA_GENERATION_GUIDE.md](METADATA_GENERATION_GUIDE.md) if it affects metadata generation
    - Update [TRANSFORMATION_PATTERNS_REFERENCE.md](TRANSFORMATION_PATTERNS_REFERENCE.md) if adding/changing transformation patterns

6. **Update validation** — If you added new config options, update `.github/skills/metadata-validation/validate_metadata_sql.py`

### Managing Updates from Upstream

If you've modified core notebooks and want to pull updates from the accelerator:

**Option A: Rebase your changes**
```bash
git fetch upstream
git rebase upstream/main
# Resolve conflicts in notebook files
```

**Option B: Cherry-pick specific updates**
```bash
git fetch upstream
git log upstream/main --oneline  # Find commits you want
git cherry-pick <commit-hash>
```

**Option C: Maintain a patch file**
```bash
# Create patch of your changes
git diff upstream/main -- src/NB_Helper_Functions_1.Notebook > my_changes.patch

# After pulling updates, reapply
git apply my_changes.patch
```

### Keeping Track of Your Modifications

Add a comment header to any modified core notebook:

```python
# =============================================================================
# LOCAL MODIFICATIONS
# =============================================================================
# 2026-01-02: Added support for custom_xyz transformation (John Doe)
# 2026-01-15: Fixed edge case in _merge_data for nullable keys (Jane Smith)
# =============================================================================
```

---

## Version Control with Git Tags

Track your releases and enable rollback with Git tags.

### Creating Release Tags

```bash
# Tag a release when deploying to production
git tag -a v2.1.0 -m "Release 2.1.0: Added entity resolution, fixed SCD2 edge case"
git push origin v2.1.0

# List all tags
git tag -l "v*"

# View tag details
git show v2.1.0
```

### Versioning Strategy

| Environment | Tagging Pattern | Example |
|-------------|-----------------|---------|
| Production releases | `v{major}.{minor}.{patch}` | `v2.1.0` |
| Hotfixes | `v{major}.{minor}.{patch}-hotfix.{n}` | `v2.1.0-hotfix.1` |
| Pre-release testing | `v{major}.{minor}.{patch}-rc.{n}` | `v2.2.0-rc.1` |

### Rolling Back

If a deployment causes issues:

```bash
# Check out the previous stable version
git checkout v2.0.0

# Or create a hotfix branch from the stable version
git checkout -b hotfix/v2.0.1 v2.0.0
```

### Changelog

Maintain a `CHANGELOG.md` to document changes:

```markdown
## [2.1.0] - 2026-01-02
### Added
- Entity resolution functions for MDM scenarios
- validate_pattern DQ check with 13 pattern types

### Fixed
- SCD2 single-version dimension start date handling

### Changed
- Improved error messages for surrogate key failures
```

---

## Testing Your Changes

### Validating Metadata Configuration

Run the validation script before committing:
```bash
python .github/skills/metadata-validation/validate_metadata_sql.py <path_to_metadata_sql_file>
```

### Testing Custom Functions

Test in a scratch notebook before referencing in metadata:

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()

# Create test data
test_df = spark.createDataFrame([
    (100.0, 60.0),
    (200.0, 150.0)
], ["revenue", "cost"])

# Build metadata dict (mimics what the accelerator passes)
metadata = {
    "function_config": {
        "revenue_column": "revenue",
        "cost_column": "cost",
        "output_column": "margin"
    }
}

# Test your function
result = transform_calculate_margin(test_df, metadata, spark)
result.show()
```

### Testing with a Single Entity

Run a single Table_ID without affecting other entities:

1. **Open** `PL_01a_For_Each_Trigger_Step` in the Fabric UI
2. **Click Run** and set parameters:
   - `trigger_name`: Your trigger (e.g., `TR_Daily_Load`)
   - `table_ids`: The specific Table_ID to test (e.g., `100`)
3. **Monitor** the pipeline run to validate your custom function works correctly

> 💡 The `table_ids` parameter defaults to `0` (all entities). Pass a specific ID to test just one.

### Running the Test Suite

If you've modified core notebooks, run the unit tests in Fabric:

1. **Open** `integration_tests/notebooks/` in your Fabric workspace
2. **Run the test notebooks** against your modified helper functions
3. **Review results** to ensure no regressions

> 💡 Tests are designed to run in Fabric notebooks, not locally. They depend on Spark and Fabric-specific APIs.

---

## Troubleshooting

### Adding Debug Logging

Use the built-in `log_and_print()` function for consistent logging that integrates with Fabric diagnostics:

```python
def transform_with_logging(new_data, metadata, spark):
    """Custom function with debug logging using the standard log_and_print function."""

    log_and_print(f"Metadata keys: {metadata.keys()}", "info")
    log_and_print(f"Input schema: {new_data.schema.simpleString()}", "info")
    log_and_print(f"Input row count: {new_data.count()}", "info")

    # Your logic
    result_df = new_data  # ... transformations

    log_and_print(f"Output row count: {result_df.count()}", "info")

    return result_df
```

**Log Levels:**
- `"info"` — General processing steps (default)
- `"warn"` — Non-critical issues that don't stop processing
- `"error"` — Critical failures

> **Note:** `NB_Batch_Processing` now uses `log_failure_and_cleanup()` in every `except` block to log "Failed" status to `Data_Pipeline_Logs` before re-raising exceptions. It also calls `log_data_movement()` directly for status tracking (Started/Processed) and `log_new_schema()` for schema change recording. If you modify error handling in the notebook, ensure these logging calls are preserved to maintain observability.

See [Monitoring and Logging](MONITORING_AND_LOGGING.md#application-logging-framework) for details on viewing logs in Log Analytics.
