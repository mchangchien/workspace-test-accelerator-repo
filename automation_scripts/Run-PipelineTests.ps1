<#
.SYNOPSIS
    Runs pipeline integration tests against a Fabric workspace.

.DESCRIPTION
    This script runs pytest integration tests against Fabric pipelines:
    - Gets SQL and Fabric API access tokens via Azure PowerShell (OIDC)
    - Discovers warehouse endpoint from Fabric API
    - Sets environment variables for pytest
    - Runs tests and outputs JUnit XML results

.PARAMETER SourceDirectory
    The root directory containing the source files (typically Build.SourcesDirectory).

.PARAMETER TestResultsPath
    The path where JUnit XML test results will be written.

.PARAMETER GitFolderName
    The name of the Git folder containing the workspace artifacts (e.g., 'src').
    Used to locate the Variable Library and extract metadata_lakehouse_name.

.EXAMPLE
    .\Run-PipelineTests.ps1 -SourceDirectory "C:\source" -GitFolderName "src" -TestResultsPath "C:\results\test-results.xml"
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
Write-Host "Running Pipeline Integration Tests"
Write-Host "=============================================="

# Check if integration_tests/pipelines folder exists
$testFolder = "$SourceDirectory/integration_tests/pipelines"
if (-not (Test-Path $testFolder)) {
    throw "integration_tests/pipelines folder not found at $testFolder. This folder is required for pipeline tests."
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

# Get OneLake storage token (needed for file upload/download in pipeline tests)
$storageToken = ConvertFrom-SecureString -SecureString (Get-AzAccessToken -AsSecureString -ResourceUrl "https://storage.azure.com").Token -AsPlainText
if ([string]::IsNullOrEmpty($storageToken)) {
    throw "Failed to obtain OneLake storage token"
}
Write-Host "   ✓ OneLake storage token obtained"

# Extract variables from Variable Library
Write-Host "Extracting variables from Variable Library..."
$vars = & "$PSScriptRoot/Get-VariableLibraryValues.ps1" -SourceDirectory $SourceDirectory -GitFolderName $GitFolderName -RequiredVariables @('metadata_workspace_id', 'metadata_warehouse_id', 'metadata_lakehouse_name')
$metadataWorkspaceId = $vars['metadata_workspace_id']
$metadataWarehouseId = $vars['metadata_warehouse_id']
$metadataLakehouseName = $vars['metadata_lakehouse_name']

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
$env:FABRIC_WORKSPACE_ID = $metadataWorkspaceId
$env:FABRIC_WAREHOUSE_ENDPOINT = $warehouseEndpoint
$env:FABRIC_WAREHOUSE_NAME = $warehouseName
$env:FABRIC_METADATA_LAKEHOUSE_NAME = $metadataLakehouseName
$env:GIT_FOLDER_NAME = $GitFolderName
$env:FABRIC_TEST_AUTH_TYPE = "access_token"
$env:SQL_ACCESS_TOKEN = $sqlToken
$env:FABRIC_ACCESS_TOKEN = $fabricToken
$env:FABRIC_TOKEN = $fabricToken
$env:ONELAKE_ACCESS_TOKEN = $storageToken
$env:PYTHONUNBUFFERED = "1"

# Run pytest
Write-Host ""
Write-Host "Running tests..."
Write-Host "=============================================="
python -m pytest "$testFolder" -v -s --tb=short --junitxml="$TestResultsPath"

$testExitCode = $LASTEXITCODE

Write-Host ""
Write-Host "=============================================="
Write-Host "Pipeline Integration Tests completed with exit code: $testExitCode"
Write-Host "=============================================="

if ($testExitCode -ne 0) {
    throw "Pipeline Integration Tests failed with exit code $testExitCode. See test output above for details."
}
