# Pipeline Integration Tests

End-to-end integration tests for Fabric Data Pipelines that validate the complete ingestion flow from source files to target tables.

## Overview

These tests run **actual Fabric pipelines** against a test workspace and validate:
1. ✅ End-to-end data flow (file → Bronze → validated)
2. ✅ Multiple file types (CSV, Parquet, JSON)
3. ✅ Processing method routing (batch vs pipeline_stage_and_batch)
4. ✅ Multi-step orchestration ordering
5. ✅ FIFO concurrency protection
6. ✅ Error propagation and logging
7. ✅ Parallel execution safety
8. ✅ Proper logging in `Data_Pipeline_Logs`

## Test Architecture

```
┌─────────────────────┐     ┌─────────────────────┐     ┌─────────────────────┐
│  Test Setup         │────▶│  Pipeline Execution │────▶│  Validation         │
│  - Upload to OneLake│     │  - Trigger via API  │     │  - Check Logs       │
│  - Insert metadata  │     │  - Wait for complete│     │  - Verify target    │
│  - Negative IDs     │     │  - Capture errors   │     │  - Verify tables    │
└─────────────────────┘     └─────────────────────┘     └─────────────────────┘
```

## Test Suites

| Test Suite | Description |
|------------|-------------|
| `TestCSVIngestionEndToEnd` | Full CSV ingestion flow with data validation |
| `TestProcessingMethodRouting` | Verifies batch vs pipeline_stage_and_batch routing |
| `TestMultiStepOrchestration` | Tests step ordering and failure propagation |
| `TestFIFOConcurrencyProtection` | Tests blocking/allowing concurrent runs |
| `TestErrorPropagationAndLogging` | Tests failure logging behavior |
| `TestParallelExecutionSafety` | Tests multiple Table_IDs in same step |
| `TestFileTypeCoverage` | CSV, Parquet, JSON ingestion |
| `TestMetadataValidation` | Negative IDs, inactive records |

## Key Design Principles

### 1. Negative Table_IDs
All test metadata uses **negative Table_IDs** (e.g., `-99999`) to ensure test data can never be confused with real metadata.

### 2. End-to-End Data Validation
Tests don't just check log entries - they verify:
- Tables created in Bronze lakehouse
- Data actually landed with correct record counts
- Proper error handling when things fail

### 3. OneLake File Upload
Tests upload real files to OneLake using the Azure Data Lake Storage Gen2 REST API:
- Files uploaded to `/_test_data/` folder in lakehouse
- Uses OIDC identity for authentication (no secrets)
- Files automatically cleaned up after test

### 4. Transaction Isolation
- Test metadata is inserted before each test
- Test metadata is deleted after each test
- Test files are uploaded to a dedicated `/_test_data/` folder
- All cleanup happens automatically via fixtures

## Prerequisites

1. **Fabric Workspace** with deployed accelerator
2. **Service Principal** with:
   - Workspace Contributor access
   - SQL endpoint access to Metadata Warehouse
   - OneLake storage access
3. **OIDC/Workload Identity Federation** configured in Azure DevOps

## Environment Variables

```powershell
# Required
$env:FABRIC_WORKSPACE_ID = "your-workspace-guid"
$env:FABRIC_WAREHOUSE_ENDPOINT = "your-endpoint.datawarehouse.fabric.microsoft.com"

# For OIDC auth (CI/CD - REQUIRED for pipeline tests)
$env:FABRIC_TEST_AUTH_TYPE = "access_token"
$env:SQL_ACCESS_TOKEN = "<obtained via Get-AzAccessToken>"
$env:FABRIC_ACCESS_TOKEN = "<obtained via Get-AzAccessToken>"
$env:ONELAKE_ACCESS_TOKEN = "<obtained via Get-AzAccessToken for storage.azure.com>"

# For interactive auth (local dev - metadata tests only)
$env:FABRIC_TEST_AUTH_TYPE = "interactive"
```

## Running Tests

### Run All Tests
```powershell
pytest integration_tests/pipelines/ -v
```

### Run Specific Test Suite
```powershell
# End-to-end CSV tests
pytest integration_tests/pipelines/test_file_ingestion_pipeline.py::TestCSVIngestionEndToEnd -v

# Processing method tests
pytest integration_tests/pipelines/test_file_ingestion_pipeline.py::TestProcessingMethodRouting -v

# Orchestration tests
pytest integration_tests/pipelines/test_file_ingestion_pipeline.py::TestMultiStepOrchestration -v
```

### Run with Verbose Output
```powershell
pytest integration_tests/pipelines/ -v --tb=long
```

## OneLake File Operations

The tests use these helper functions from `conftest.py`:

| Function | Purpose |
|----------|---------|
| `upload_file_to_lakehouse()` | Upload test files to OneLake Files folder |
| `delete_file_from_lakehouse()` | Clean up test files after test |
| `delete_directory_from_lakehouse()` | Clean up test directories recursively |
| `create_test_directory()` | Create `_test_data` folder in lakehouse |
| `verify_table_exists_in_lakehouse()` | Wait for and validate table creation |

## CI/CD Integration

Tests are integrated into the Workspace_CICD pipelines using **PowerShell** and run after deployment.

```yaml
- task: AzurePowerShell@5
  name: RunPipelineIntegrationTests
  inputs:
    azureSubscription: '$(SERVICE_CONNECTION_NAME)'
    ScriptType: 'InlineScript'
    azurePowerShellVersion: 'LatestVersion'
    Inline: |
      # Get tokens via OIDC
      $sqlToken = (Get-AzAccessToken -ResourceUrl "https://database.windows.net").Token
      $fabricToken = (Get-AzAccessToken -ResourceUrl "https://api.fabric.microsoft.com").Token
      $storageToken = (Get-AzAccessToken -ResourceUrl "https://storage.azure.com").Token
      
      # Set env vars and run tests
      $env:SQL_ACCESS_TOKEN = $sqlToken
      $env:FABRIC_ACCESS_TOKEN = $fabricToken
      $env:ONELAKE_ACCESS_TOKEN = $storageToken
      python -m pytest integration_tests/pipelines/ -v
```

See `ado_pipelines/Workspace_CICD/release.yml` for full configuration.
