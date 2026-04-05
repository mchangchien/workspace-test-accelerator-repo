<#
.SYNOPSIS
    Deploy full reload records to the Data_Pipeline_Logs table.

.DESCRIPTION
    Reads CSV files with Table_ID and Target_Lakehouse columns and inserts
    full reload log records into the Metadata warehouse Data_Pipeline_Logs table.
    Uses the Variable Library to discover the warehouse endpoint and derives the
    database name from the Fabric API (never hardcoded).
    Called from both Azure DevOps and GitHub Actions pipelines.

.PARAMETER UpdatedFilePaths
    JSON array string of file paths to the updated full reload CSV files.

.PARAMETER GitFolderName
    The name of the Git folder containing the workspace artifacts.

.PARAMETER SourceDirectory
    The root directory containing the source files (typically Build.SourcesDirectory).

.EXAMPLE
    ./Deploy-FullReloadRecords.ps1 -UpdatedFilePaths '["data_pipelines/full_reloads/reload.csv"]' -GitFolderName "src" -SourceDirectory "C:\source"
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)]
    [string]$UpdatedFilePaths,

    [Parameter(Mandatory)]
    [string]$GitFolderName,

    [Parameter(Mandatory)]
    [string]$SourceDirectory
)

# Dot-source retry wrapper
. "$PSScriptRoot/Invoke-FabricApiWithRetry.ps1"

# Helper to get fresh auth headers
function Get-FabricHeaders {
    $token = ConvertFrom-SecureString -SecureString (Get-AzAccessToken -AsSecureString -ResourceURL 'https://api.fabric.microsoft.com/').Token -AsPlainText
    return @{
        Authorization  = "Bearer $token"
        'Content-Type' = "application/json"
    }
}

$ErrorActionPreference = 'Stop'

$headers = Get-FabricHeaders
$refresh_headers = { Get-FabricHeaders }

# Install SqlServer module if not already available
if (-not (Get-Module -ListAvailable -Name SqlServer)) {
    Install-Module -Name SqlServer -Force
}

# Get access tokens
$sql_access_token = ConvertFrom-SecureString -SecureString (Get-AzAccessToken -AsSecureString -ResourceURL 'https://database.windows.net/').Token -AsPlainText

#region SQL Endpoint Discovery via Variable Library
# =====================================================================================
# Get warehouse endpoint, workspace ID, and warehouse ID from Variable Library,
# then derive the database name from the Fabric API (never hardcoded).
# =====================================================================================
Write-Output "Extracting variables from Variable Library..."
$vars = & "$PSScriptRoot/Get-VariableLibraryValues.ps1" -SourceDirectory $SourceDirectory -GitFolderName $GitFolderName -RequiredVariables @('metadata_workspace_id', 'metadata_warehouse_id', 'metadata_warehouse_endpoint')
$metadata_workspace_id = $vars['metadata_workspace_id']
$metadata_warehouse_id = $vars['metadata_warehouse_id']
$sql_endpoint_url = $vars['metadata_warehouse_endpoint']

# Get warehouse display name (used as database name) via Fabric API
Write-Output "Getting warehouse details..."
$warehouse_url = "https://api.fabric.microsoft.com/v1/workspaces/$metadata_workspace_id/warehouses/$metadata_warehouse_id"
try {
    $warehouse = Invoke-FabricRestMethodWithRetry -Uri $warehouse_url -Headers $headers -RefreshHeaders $refresh_headers
}
catch {
    throw "Failed to get warehouse details for workspace '$metadata_workspace_id', warehouse '$metadata_warehouse_id'. Ensure the IDs in the Variable Library are correct and the service principal has access. Error: $($_.Exception.Message)"
}
$database_name = $warehouse.displayName

if ([string]::IsNullOrWhiteSpace($database_name)) {
    throw "Warehouse display name is empty for warehouse '$metadata_warehouse_id' in workspace '$metadata_workspace_id'. Cannot determine database name."
}

Write-Output "SQL endpoint: $sql_endpoint_url"
Write-Output "Database: $database_name"
#endregion

# Wake up SQL endpoint with retry
$max_retries = 3
for ($i = 1; $i -le $max_retries; $i++) {
    try {
        Invoke-Sqlcmd -ServerInstance $sql_endpoint_url -Database $database_name -AccessToken $sql_access_token -Query "SELECT 1"
        Write-Output "SQL endpoint is ready."
        break
    }
    catch {
        if ($i -lt $max_retries) {
            Write-Warning "SQL endpoint not ready yet. Retrying in 10 seconds... ($i/$max_retries)"
            Start-Sleep -Seconds 10
        }
        else {
            Write-Warning "SQL endpoint failed to wake up after $max_retries attempts. Proceeding anyway."
        }
    }
}

# Parse updated file paths from JSON
try {
    $paths = $UpdatedFilePaths | ConvertFrom-Json
}
catch {
    throw "Failed to parse updated_file_paths as JSON. Received: '$UpdatedFilePaths'. Error: $($_.Exception.Message)"
}

if ($paths.Count -eq 0) {
    Write-Output "No file paths provided. Nothing to do."
    return
}

$errors = @()

foreach ($path in $paths) {
    Write-Output "`n=== Processing file: $path ==="

    # Validate file exists
    if (-not (Test-Path $path)) {
        $errors += "File not found: '$path'. Ensure the file exists and the path is correct."
        continue
    }

    # Import Table_IDs from CSV (force array)
    $tables = @(Import-Csv $path -Delimiter "," | Select-Object Table_ID, Target_Lakehouse)
    Write-Output "Found $($tables.Count) table(s) in CSV."

    # Validate CSV has required columns
    $row_num = 0
    foreach ($table in $tables) {
        $row_num++
        if ([string]::IsNullOrWhiteSpace($table.Table_ID)) {
            throw "CSV validation error in '$path' row $row_num`: Table_ID is empty. All Table_ID values must be provided."
        }
        if ([string]::IsNullOrWhiteSpace($table.Target_Lakehouse)) {
            throw "CSV validation error in '$path' row $row_num`: Target_Lakehouse is empty. All Target_Lakehouse values must be provided."
        }
    }

    foreach ($table in $tables) {
        $table_id = $table.Table_ID
        $target_lakehouse = $table.Target_Lakehouse
        Write-Output "Adding full reload logging record for Table_ID: $table_id (Lakehouse: $target_lakehouse)"

        # Build log id and date strings
        $date_string = Get-Date -Format "yyyyMMdd_HHmm" -AsUTC
        $date_value = Get-Date -Format "yyyy/MM/dd HH:mm" -AsUTC
        $logid = "FullReload_${table_id}_${date_string}"

        # Use Invoke-Sqlcmd -Variable for safer query construction
        $query = "INSERT INTO [dbo].[Data_Pipeline_Logs]([Log_ID], [Table_ID], [Target_Datastore], [Ingestion_End_Time], [Ingestion_Status], [Watermark_Value]) VALUES ('`$(logid)', '`$(table_id)', '`$(target_lakehouse)', '`$(date_value)', 'Processed', 'FULL_RELOAD')"
        try {
            Invoke-Sqlcmd -ServerInstance $sql_endpoint_url `
                -Database $database_name -AccessToken $sql_access_token `
                -Query $query `
                -Variable "logid=$logid", "table_id=$table_id", "target_lakehouse=$target_lakehouse", "date_value=$date_value"
            Write-Output "Successfully inserted reload record for Table_ID: $table_id"
        }
        catch {
            $errors += "Failed to insert full reload record for Table_ID '$table_id' (Lakehouse: '$target_lakehouse', LogID: '$logid'). Error: $($_.Exception.Message). File: $path"
        }
    }
}

# Report summary
if ($errors.Count -gt 0) {
    Write-Host "`n========== ERRORS SUMMARY ($($errors.Count) error(s)) ==========" -ForegroundColor Red
    foreach ($err in $errors) {
        Write-Host $err -ForegroundColor Red
    }
    throw "Deploy-FullReloadRecords completed with $($errors.Count) error(s). See above for details."
}

Write-Output "`nDeploy-FullReloadRecords completed successfully."
