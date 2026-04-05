# Stored Procedure Unit Tests

Unit tests for the Fabric Data Platform Accelerator's stored procedures in the Metadata Warehouse.

## Overview

This test suite validates the core stored procedures that power the ingestion engine:

| Test File | Stored Procedure | Purpose |
|-----------|------------------|---------|
| `test_fifo_status.py` | `FIFO_Status` | Concurrency check - prevents overlapping runs |
| `test_get_last_run_status.py` | `Get_Last_Run_Status` | Returns last batch execution status |
| `test_get_watermark_value.py` | `Get_Watermark_Value` | Retrieves incremental watermark |
| `test_log_data_movement.py` | `Log_Data_Movement` | Pipeline logging and DQ notifications |
| `test_pivot_primary_config.py` | `Pivot_Primary_Config` | Transforms config rows to columns |
| `test_get_advanced_metadata.py` | `Get_Advanced_Metadata` | Returns advanced config JSON |
| `test_get_schema_details.py` | `Get_Schema_Details` | Retrieves schema snapshots |
| `test_log_new_schema.py` | `Log_New_Schema` | Logs schema changes |
| `test_get_exploratory_analysis_input.py` | `Get_Exploratory_Analysis_Input` | EDA scheduling logic |

## Setup

### Prerequisites

1. **Python 3.9+**
2. **ODBC Driver 18 for SQL Server**
   - Windows: [Download from Microsoft](https://learn.microsoft.com/en-us/sql/connect/odbc/download-odbc-driver-for-sql-server)
   - Linux: `sudo apt-get install msodbcsql18`
3. **Access to Fabric Warehouse** with appropriate permissions

### Install Dependencies

```bash
# From repo root
pip install -r integration_tests/stored_procedures/requirements.txt
```

### Environment Variables

#### Local Development (Interactive Auth)

```bash
# Required
export FABRIC_WAREHOUSE_ENDPOINT="your-workspace.datawarehouse.fabric.microsoft.com"
export FABRIC_WAREHOUSE_NAME="metadata_warehouse"

# Optional (defaults to interactive)
export FABRIC_TEST_AUTH_TYPE="interactive"
```

#### CI/CD with OIDC / Workload Identity Federation (RECOMMENDED)

This is the **recommended approach** for CI/CD - no secrets stored in pipelines!

```bash
export FABRIC_WAREHOUSE_ENDPOINT="your-workspace.datawarehouse.fabric.microsoft.com"
export FABRIC_WAREHOUSE_NAME="metadata_warehouse"
export FABRIC_TEST_AUTH_TYPE="access_token"

# Obtain token using pre-authenticated Azure CLI (via OIDC)
export SQL_ACCESS_TOKEN=$(az account get-access-token --resource "https://database.windows.net" --query "accessToken" -o tsv)
```

The ADO pipeline at `ado_pipelines/StoredProcedureTests/release.yml` handles this automatically:
1. AzureCLI@2 task authenticates via federated credentials (OIDC)
2. Obtains SQL access token using `az account get-access-token`
3. Passes token to pytest via `SQL_ACCESS_TOKEN` environment variable

#### CI/CD with Service Principal Secret (NOT RECOMMENDED)

```bash
export FABRIC_WAREHOUSE_ENDPOINT="your-workspace.datawarehouse.fabric.microsoft.com"
export FABRIC_WAREHOUSE_NAME="metadata_warehouse"
export FABRIC_TEST_AUTH_TYPE="service_principal"
export AZURE_TENANT_ID="your-tenant-id"
export AZURE_CLIENT_ID="your-app-id"
export AZURE_CLIENT_SECRET="your-secret"
```

> ⚠️ **Warning**: This approach requires storing secrets. Use OIDC instead.

## Running Tests

### Run All Tests

```bash
pytest integration_tests/stored_procedures/ -v
```

### Run Specific Test File

```bash
pytest integration_tests/stored_procedures/test_fifo_status.py -v
```

### Run Specific Test

```bash
pytest integration_tests/stored_procedures/test_fifo_status.py::TestFIFOStatus::test_no_log_history_returns_yes -v
```

### Run with Coverage

```bash
pytest integration_tests/stored_procedures/ --cov=integration_tests/stored_procedures -v
```

### Parallel Execution (faster)

```bash
pytest integration_tests/stored_procedures/ -n auto -v
```

## Test Architecture

### Transaction Rollback Pattern

All tests use a **transaction rollback pattern** for isolation:

```python
@pytest.fixture
def db_cursor(db_connection):
    cursor = db_connection.cursor()
    cursor.execute("BEGIN TRANSACTION")
    yield cursor
    cursor.execute("ROLLBACK")  # Auto-cleanup!
    cursor.close()
```

**Benefits:**
- ✅ No test data persists after tests
- ✅ Tests are fully isolated
- ✅ No manual cleanup required
- ✅ Fast execution (no DELETE statements)

### Test Table_IDs

Tests use **NEGATIVE Table_IDs** to ensure test data can never be confused with real metadata:

```python
@pytest.fixture
def test_table_id() -> int:
    return -99999  # Negative = obviously test data, can't be real
```

> ⚠️ **Important**: Real Table_IDs are always positive integers. Using negative values guarantees test data is immediately identifiable and can never accidentally match production records.

### Helper Functions

The `helpers.py` module provides utilities:

```python
from helpers import exec_proc, exec_proc_expect_error, utc_now_str, utc_days_ago

# Execute stored procedure
results = exec_proc(cursor, 'FIFO_Status', table_id=1, target_datastore='Bronze')

# Expect error
error_msg = exec_proc_expect_error(cursor, 'FIFO_Status', table_id=1, ...)
assert 'in progress' in error_msg
```

## Test Categories

### 🔴 Critical Path Tests
- `test_fifo_status.py` - Concurrency guard
- `test_get_watermark_value.py` - Incremental processing

### 🟡 Important Tests  
- `test_log_data_movement.py` - Audit logging
- `test_get_last_run_status.py` - Failure detection

### 🟢 Supporting Tests
- `test_pivot_primary_config.py` - Config transformation
- `test_get_advanced_metadata.py` - Advanced settings
- `test_get_schema_details.py` - Schema tracking
- `test_log_new_schema.py` - Schema evolution
- `test_get_exploratory_analysis_input.py` - EDA scheduling

## Adding New Tests

### Template

```python
"""
Unit Tests for [Procedure_Name] Stored Procedure
=================================================

Tests [what the procedure does].

Author: Your Name
Date: 2026
"""

import pytest
from helpers import exec_proc

class TestProcedureName:
    """Test suite for [dbo].[Procedure_Name] stored procedure."""
    
    def test_basic_case(self, db_cursor, test_table_id):
        """
        GIVEN: [preconditions]
        WHEN: [action]
        THEN: [expected result]
        """
        # Setup
        # ...
        
        # Execute
        results = exec_proc(db_cursor, 'Procedure_Name', param=value)
        
        # Assert
        assert results[0][0] == expected_value
```

### Fixture Usage

```python
def test_with_fixtures(self, db_cursor, test_table_id, 
                       setup_primary_config, setup_log_entry):
    # Setup test data using fixtures
    setup_primary_config(test_table_id, 'Category', 'Name', 'Value')
    setup_log_entry(log_id='TEST', table_id=test_table_id, status='Processed', ...)
    
    # Test logic
    results = exec_proc(db_cursor, 'MyProc', table_id=test_table_id)
```

### ⚠️ Critical: Test Data Must Match Real Metadata Format

When setting up test data with `setup_primary_config`, **always use the exact same `Configuration_Category`, `Configuration_Name`, and `Configuration_Value` casing that appears in actual metadata SQL files** (i.e., `snake_case`). Do NOT match internal stored procedure assumptions.

```python
# ✅ CORRECT: Matches real metadata SQL files (snake_case)
setup_primary_config(test_table_id, 'watermark_details', 'data_type', 'datetime')
setup_primary_config(test_table_id, 'watermark_details', 'data_type', 'numeric')

# ❌ WRONG: Matches a buggy SP — test passes but hides the bug
setup_primary_config(test_table_id, 'WatermarkDetails', 'DataType', 'Datetime')
```

**Why this matters:** If a stored procedure queries for the wrong column names (e.g., PascalCase instead of snake_case), tests that insert data matching those wrong names will pass — hiding the bug. Tests should reflect production data so that SP bugs surface as test failures.

**Reference:** The canonical format for all `Configuration_Category` and `Configuration_Name` values is defined in `docs/METADATA_GENERATION_GUIDE.md` and the `src/metadata/` SQL files.

## CI/CD Integration

### Azure DevOps Pipeline (OIDC - RECOMMENDED)

Use the pre-built pipeline at `ado_pipelines/StoredProcedureTests/release.yml`:

```yaml
# Reference the pipeline in your azure-pipelines.yml
trigger:
  paths:
    include:
      - src/metadata_warehouse.Warehouse/**
      - integration_tests/stored_procedures/**

resources:
  pipelines:
    - pipeline: stored-proc-tests
      source: 'StoredProcedureTests'
```

Or use this snippet for inline OIDC authentication:

```yaml
- task: AzureCLI@2
  displayName: 'Run Stored Procedure Tests'
  inputs:
    azureSubscription: 'your-service-connection'  # Federated credential
    scriptType: 'bash'
    scriptLocation: 'inlineScript'
    inlineScript: |
      # Get SQL access token via pre-authenticated Azure CLI (OIDC)
      export SQL_ACCESS_TOKEN=$(az account get-access-token \
        --resource "https://database.windows.net" \
        --query "accessToken" -o tsv)
      
      export FABRIC_WAREHOUSE_ENDPOINT="your-endpoint.datawarehouse.fabric.microsoft.com"
      export FABRIC_WAREHOUSE_NAME="metadata_warehouse"
      export FABRIC_TEST_AUTH_TYPE="access_token"
      
      pip install -r integration_tests/stored_procedures/requirements.txt
      pytest integration_tests/stored_procedures/ -v --junitxml=test-results.xml

- task: PublishTestResults@2
  inputs:
    testResultsFiles: 'test-results.xml'
```

### GitHub Actions (OIDC)

```yaml
- name: 'Azure Login via OIDC'
  uses: azure/login@v1
  with:
    client-id: ${{ secrets.AZURE_CLIENT_ID }}
    tenant-id: ${{ secrets.AZURE_TENANT_ID }}
    subscription-id: ${{ secrets.AZURE_SUBSCRIPTION_ID }}

- name: Run Stored Procedure Tests
  env:
    FABRIC_WAREHOUSE_ENDPOINT: ${{ secrets.FABRIC_ENDPOINT }}
    FABRIC_WAREHOUSE_NAME: metadata_warehouse
    FABRIC_TEST_AUTH_TYPE: access_token
  run: |
    export SQL_ACCESS_TOKEN=$(az account get-access-token \
      --resource "https://database.windows.net" \
      --query "accessToken" -o tsv)
    pip install -r integration_tests/stored_procedures/requirements.txt
    pytest integration_tests/stored_procedures/ -v
```

## Troubleshooting

### Connection Issues

```
pyodbc.InterfaceError: ('IM002', '[IM002] [Microsoft][ODBC Driver Manager] Data source name not found')
```
**Fix:** Install ODBC Driver 18 for SQL Server

### Authentication Issues

```
Login failed for user
```
**Fix:** Verify your Azure AD account has access to the Fabric Warehouse

### Permission Issues

```
The EXECUTE permission was denied on object
```
**Fix:** Grant EXECUTE permission on stored procedures to your test identity

## Test Count

| File | Tests |
|------|-------|
| `test_fifo_status.py` | 10 |
| `test_get_last_run_status.py` | 9 |
| `test_get_watermark_value.py` | 15 |
| `test_log_data_movement.py` | 14 |
| `test_pivot_primary_config.py` | 10 |
| `test_get_advanced_metadata.py` | 10 |
| `test_get_schema_details.py` | 9 |
| `test_log_new_schema.py` | 11 |
| `test_get_exploratory_analysis_input.py` | 14 |
| **Total** | **~102** |
