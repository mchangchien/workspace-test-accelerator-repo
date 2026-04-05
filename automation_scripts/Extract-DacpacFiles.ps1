<#
.SYNOPSIS
    Extracts DACPAC files from Fabric Warehouses in a workspace.

.DESCRIPTION
    This script extracts DACPAC schema files from all Fabric Warehouses in a workspace:
    - Gets list of warehouses from Fabric API
    - Extracts DACPAC for each warehouse (excluding StagingWarehouse)
    - Saves DACPAC files to the specified output directory

.PARAMETER WorkspaceId
    The GUID of the workspace containing the warehouses.

.PARAMETER OutputPath
    The directory where DACPAC files will be saved.

.EXAMPLE
    .\Extract-DacpacFiles.ps1 -WorkspaceId "abc-123" -OutputPath "./Dacpacs"
#>

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$WorkspaceId,

    [Parameter(Mandatory = $true)]
    [string]$OutputPath
)

$ErrorActionPreference = "Stop"

# Load throttling-aware API wrapper
. "$PSScriptRoot/Invoke-FabricApiWithRetry.ps1"

Write-Host "=============================================="
Write-Host "Extracting DACPAC Files from Fabric Warehouses"
Write-Host "=============================================="
Write-Host "Workspace ID: $WorkspaceId"
Write-Host "Output Path: $OutputPath"

# Get Microsoft Entra ID access token for Fabric API using Azure CLI
$access_token = az account get-access-token --resource "https://api.fabric.microsoft.com" | ConvertFrom-Json
$access_token = $access_token.accessToken

# Define headers for API requests
$headers = @{
    Authorization = "Bearer $access_token"
    'Content-Type' = "application/json"
}

# Define the base URL for Fabric API
$BaseUrl = "https://api.fabric.microsoft.com/v1"

# Construct URL to get warehouses from the workspace
$get_warehouse_url = "$BaseUrl/workspaces/$WorkspaceId/warehouses"

Write-Host ""
Write-Host "Fetching warehouse list..."

# Invoke API to get warehouse details
$warehouse_details = Invoke-FabricRestMethodWithRetry -Uri $get_warehouse_url -Headers $headers

# Extract the 'value' array from the response
$warehouse_details = $warehouse_details.value

if (-not $warehouse_details -or $warehouse_details.Count -eq 0) {
    Write-Host "No warehouses found in workspace $WorkspaceId"
    exit 0
}

Write-Host "   Found $($warehouse_details.Count) warehouse(s)"

# Get Microsoft Entra ID access token for SQL Database resource
$sql_access_token = az account get-access-token --resource "https://database.windows.net" | ConvertFrom-Json
$sql_access_token = $sql_access_token.accessToken

# Create a directory to store DACPAC files
if (-not (Test-Path $OutputPath)) {
    New-Item -ItemType Directory -Path $OutputPath -Force | Out-Null
}

Write-Host ""
Write-Host "Extracting DACPACs..."

$extractedCount = 0

# Loop through each warehouse
foreach ($warehouse in $warehouse_details) {
    $warehouse_name = $warehouse.displayName
    $warehouse_connection_string = $warehouse.properties.connectionString

    # Skip warehouses named "StagingWarehouse"
    if ($warehouse_name -like "*StagingWarehouse*") {
        Write-Host "   ⏭️ Skipping: $warehouse_name (staging warehouse)"
        continue
    }

    Write-Host "   📦 Extracting: $warehouse_name"

    # Use sqlpackage utility to extract DACPAC
    $dacpacPath = "$OutputPath/$warehouse_name.dacpac"
    
    sqlpackage /at:$sql_access_token `
        /Action:Extract `
        /TargetFile:"$dacpacPath" `
        /SourceConnectionString:"Server=tcp:$warehouse_connection_string,1433;Initial Catalog=$warehouse_name;MultipleActiveResultSets=False;Encrypt=True;TrustServerCertificate=False;Connection Timeout=30;"

    if ($LASTEXITCODE -eq 0) {
        Write-Host "      ✓ Saved to: $dacpacPath"
        $extractedCount++
    } else {
        Write-Host "      ✗ Failed to extract DACPAC for $warehouse_name"
    }
}

Write-Host ""
Write-Host "=============================================="
Write-Host "DACPAC Extraction Complete"
Write-Host "   Extracted: $extractedCount DACPAC file(s)"
Write-Host "=============================================="
