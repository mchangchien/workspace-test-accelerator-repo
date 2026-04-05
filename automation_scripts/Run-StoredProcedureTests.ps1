<#
.SYNOPSIS
    Runs stored procedure unit tests against a Fabric Warehouse.

.DESCRIPTION
    This script runs pytest unit tests against Fabric Warehouse stored procedures:
    - Gets SQL access token via Azure PowerShell (OIDC)
    - Discovers warehouse endpoint from Fabric API
    - Sets environment variables for pytest
    - Runs tests and outputs JUnit XML results

.PARAMETER SourceDirectory
    The root directory containing the source files (typically Build.SourcesDirectory).

.PARAMETER GitFolderName
    The name of the Git folder containing the workspace artifacts (e.g., 'src').
    Used to locate the Variable Library and extract metadata_warehouse_id.

.PARAMETER TestResultsPath
    The path where JUnit XML test results will be written.

.EXAMPLE
    .\Run-StoredProcedureTests.ps1 -SourceDirectory "C:\source" -GitFolderName "src" -TestResultsPath "C:\results\test-results.xml"
#>

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$SourceDirectory,

    [Parameter(Mandatory = $true)]
    [string]$GitFolderName,

    [Parameter(Mandatory = $true)]
    [string]$TestResultsPath
)

$ErrorActionPreference = "Stop"

# Load throttling-aware API wrapper
. "$PSScriptRoot/Invoke-FabricApiWithRetry.ps1"

Write-Host "=============================================="
Write-Host "Running Stored Procedure Unit Tests"
Write-Host "=============================================="

# Check if integration_tests/stored_procedures folder exists
$testFolder = "$SourceDirectory/integration_tests/stored_procedures"
if (-not (Test-Path $testFolder)) {
    throw "integration_tests/stored_procedures folder not found at $testFolder. This folder is required for stored procedure tests."
}

# Install Python test dependencies
Write-Host "Installing test dependencies..."
pip install -r "$testFolder/requirements.txt"
if ($LASTEXITCODE -ne 0) {
    throw "Failed to install test dependencies"
}

# Get SQL access token using pre-authenticated Azure PowerShell (OIDC)
Write-Host "Obtaining access tokens..."
$sqlToken = ConvertFrom-SecureString -SecureString (Get-AzAccessToken -AsSecureString -ResourceUrl "https://database.windows.net").Token -AsPlainText
if ([string]::IsNullOrEmpty($sqlToken)) {
    throw "Failed to obtain SQL access token"
}
Write-Host "   ✓ SQL access token obtained"

# Get Fabric API token
$fabricToken = ConvertFrom-SecureString -SecureString (Get-AzAccessToken -AsSecureString -ResourceUrl "https://api.fabric.microsoft.com").Token -AsPlainText
if ([string]::IsNullOrEmpty($fabricToken)) {
    throw "Failed to obtain Fabric API access token"
}
Write-Host "   ✓ Fabric API token obtained"

# Extract metadata_warehouse_id from Variable Library
Write-Host "Extracting variables from Variable Library..."
$vars = & "$PSScriptRoot/Get-VariableLibraryValues.ps1" -SourceDirectory $SourceDirectory -GitFolderName $GitFolderName -RequiredVariables @('metadata_workspace_id', 'metadata_warehouse_id')
$metadataWorkspaceId = $vars['metadata_workspace_id']
$metadataWarehouseId = $vars['metadata_warehouse_id']

# Get warehouse details by ID from Fabric API
Write-Host "Getting warehouse details by ID..."
$headers = @{ Authorization = "Bearer $fabricToken" }
$warehouseUrl = "https://api.fabric.microsoft.com/v1/workspaces/$metadataWorkspaceId/warehouses/$metadataWarehouseId"
$warehouse = Invoke-FabricRestMethodWithRetry -Uri $warehouseUrl -Headers $headers

$warehouseEndpoint = $warehouse.properties.connectionString
$warehouseName = $warehouse.displayName

if ([string]::IsNullOrEmpty($warehouseEndpoint)) {
    throw "Failed to get warehouse endpoint for warehouse '$warehouseName'"
}

Write-Host "   ✓ Warehouse endpoint: $warehouseEndpoint"
Write-Host "   ✓ Warehouse name (database): $warehouseName"

# Set environment variables for pytest
$env:FABRIC_WAREHOUSE_ENDPOINT = $warehouseEndpoint
$env:FABRIC_WAREHOUSE_NAME = $warehouseName
$env:FABRIC_TEST_AUTH_TYPE = "access_token"
$env:SQL_ACCESS_TOKEN = $sqlToken
$env:PYTHONUNBUFFERED = "1"

# Run pytest
Write-Host ""
Write-Host "Running tests..."
Write-Host "=============================================="
python -m pytest "$testFolder" -v -s --tb=short --junitxml="$TestResultsPath"

$testExitCode = $LASTEXITCODE

Write-Host ""
Write-Host "=============================================="
Write-Host "Stored Procedure Tests completed with exit code: $testExitCode"
Write-Host "=============================================="

if ($testExitCode -ne 0) {
    throw "Stored Procedure Tests failed with exit code $testExitCode. See test output above for details."
}
