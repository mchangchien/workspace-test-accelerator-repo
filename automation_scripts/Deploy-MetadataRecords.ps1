<#
.SYNOPSIS
    Deploys metadata SQL records and datastore configuration to the Fabric warehouse.

.DESCRIPTION
    This script handles the deployment of metadata SQL files including:
    - Discovering metadata notebooks from metadata/*.Notebook/notebook-content.sql
    - Discovering datastore config notebooks from datastores/*.Notebook/notebook-content.sql
    - Comparing Git timestamps with database records to find changed files
    - Executing SQL scripts for new/modified metadata files
    - Updating the dbo.Metadata_Files tracking table

.PARAMETER GitFolderName
    The name of the Git folder containing the workspace artifacts.

.PARAMETER SourceDirectory
    The root directory containing the source files (typically Build.SourcesDirectory).

.EXAMPLE
    .\Deploy-MetadataRecords.ps1 -GitFolderName "dev" -SourceDirectory "C:\source"
#>

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$GitFolderName,

    [Parameter(Mandatory = $true)]
    [string]$SourceDirectory,

    [Parameter(Mandatory = $true)]
    [ValidateSet("DEV", "QA", "PROD")]
    [string]$Environment
)

$ErrorActionPreference = "Stop"

# Load throttling-aware API wrapper
. "$PSScriptRoot/Invoke-FabricApiWithRetry.ps1"

Write-Host "=============================================="
Write-Host "Metadata SQL Deployment"
Write-Host "=============================================="
Write-Host "   Git Folder: $GitFolderName"
Write-Host ""

#region Environment Setup
# =====================================================================================
# Environment diagnostics (optional): list locally available package providers.
# =====================================================================================
Write-Host "Checking PowerShell module availability..."
Get-Module -Name PowerShellGet -ListAvailable | Out-Null
Get-Module -Name Microsoft.PowerShell.PSResourceGet -ListAvailable | Out-Null

# Ensure SqlServer cmdlets are present
Write-Host "Installing SqlServer module..."
Install-Module -Name SqlServer -Force
#endregion

#region Token Acquisition
# =====================================================================================
# Acquire tokens for Fabric REST API and SQL endpoint
# =====================================================================================
Write-Host "Acquiring access tokens..."

$accessToken = ConvertFrom-SecureString -SecureString (Get-AzAccessToken -AsSecureString -ResourceURL 'https://api.fabric.microsoft.com/').Token -AsPlainText
$headers = @{
    Authorization  = "Bearer $accessToken"
    'Content-Type' = "application/json"
}

$sqlAccessToken = ConvertFrom-SecureString -SecureString (Get-AzAccessToken -AsSecureString -ResourceURL 'https://database.windows.net/').Token -AsPlainText
#endregion

#region SQL Endpoint Discovery
# =====================================================================================
# Get warehouse endpoint and name from Variable Library + Fabric API
# =====================================================================================
Write-Host "Extracting variables from Variable Library..."
$vars = & "$PSScriptRoot/Get-VariableLibraryValues.ps1" -SourceDirectory $SourceDirectory -GitFolderName $GitFolderName -RequiredVariables @('metadata_workspace_id', 'metadata_warehouse_id', 'metadata_warehouse_endpoint')
$metadataWorkspaceId = $vars['metadata_workspace_id']
$metadataWarehouseId = $vars['metadata_warehouse_id']
$sqlEndpointUrl = $vars['metadata_warehouse_endpoint']

# Get warehouse display name (used as database name) via Fabric API
Write-Host "Getting warehouse details by ID..."
$warehouseUrl = "https://api.fabric.microsoft.com/v1/workspaces/$metadataWorkspaceId/warehouses/$metadataWarehouseId"
$warehouse = Invoke-FabricRestMethodWithRetry -Uri $warehouseUrl -Headers $headers
$warehouseName = $warehouse.displayName

Write-Host "   SQL Endpoint: $sqlEndpointUrl"
Write-Host "   Database: $warehouseName"

# Warm-up: ping the Metadata DB to auto-resume a paused SQL endpoint
Write-Host "Warming up SQL endpoint..."
try {
    $null = Invoke-Sqlcmd -ServerInstance "$sqlEndpointUrl" `
        -Database $warehouseName -AccessToken $sqlAccessToken `
        -Query "SELECT DB_NAME()"
    Write-Host "   ✅ SQL endpoint is active"
}
catch {
    Write-Host "   ⏳ Endpoint paused, waiting for startup..."
    Start-Sleep -Seconds 5
}
#endregion

#region Load Prior State
# =====================================================================================
# Load prior metadata state from dbo.Metadata_Files
# =====================================================================================
Write-Host ""
Write-Host "=============================================="
Write-Host "Loading Prior Metadata State"
Write-Host "=============================================="

$metadataPriorLastModified = Invoke-Sqlcmd -ServerInstance "$sqlEndpointUrl" `
    -Database $warehouseName -AccessToken $sqlAccessToken `
    -Query "SELECT * FROM dbo.Metadata_Files"

if ($metadataPriorLastModified) {
    Write-Host "   Found $($metadataPriorLastModified.Count) previously deployed file(s)"
    $metadataPriorLastModified | ForEach-Object {
        Write-Host "      - $($_.File_Name): $($_.Last_Modified)"
    }
}
else {
    Write-Host "   No prior metadata files found (first deployment)"
}
#endregion

#region Discover Metadata Notebooks
# =====================================================================================
# Identify candidate metadata notebooks from the repo using Git
# =====================================================================================
Write-Host ""
Write-Host "=============================================="
Write-Host "Discovering Metadata & Datastore SQL Files"
Write-Host "=============================================="

# Pattern for metadata notebooks (trigger configurations)
$metadataPattern = "$GitFolderName/metadata/*.Notebook/notebook-content.sql"
# Pattern for datastore configuration notebooks (environment-specific)
$datastorePattern = "$GitFolderName/datastores/*.Notebook/notebook-content.sql"

Write-Host "   Searching for metadata: $metadataPattern"
Write-Host "   Searching for datastore: $datastorePattern"

$metadataFiles = git ls-tree -r --name-only HEAD | Where-Object { $_ -like $metadataPattern }
$datastoreFiles = git ls-tree -r --name-only HEAD | Where-Object { $_ -like $datastorePattern }

# Combine both file sets
$files = @()
if ($metadataFiles) {
    if ($metadataFiles -is [string]) { $metadataFiles = @($metadataFiles) }
    $files += $metadataFiles
}
if ($datastoreFiles) {
    if ($datastoreFiles -is [string]) { $datastoreFiles = @($datastoreFiles) }
    # Filter to only the datastore file matching the target environment
    $datastoreFiles = $datastoreFiles | Where-Object { $_ -like "*$Environment*" }
    if (-not $datastoreFiles) {
        Write-Host "   ⚠️ No datastore file found matching environment: $Environment"
    }
    else {
        $files += $datastoreFiles
        Write-Host "   ✅ Selected datastore for $Environment environment"
    }
}

if (-not $files -or $files.Count -eq 0) {
    throw "No metadata or datastore SQL files found. Please ensure your metadata folder exists at '$GitFolderName/metadata/' and/or datastores folder at '$GitFolderName/datastores/' with .Notebook subdirectories."
}

Write-Host "   Found $($files.Count) SQL file(s):"
if ($metadataFiles) { Write-Host "      - Metadata notebooks: $($metadataFiles.Count)" }
if ($datastoreFiles) { Write-Host "      - Datastore notebooks: $($datastoreFiles.Count)" }

# Build metadata snapshot from Git
$metadataNewLastModified = @()

foreach ($file in $files) {
    $modTime = git log -1 --format="%ad" --date=format:"%Y-%m-%d %H:%M:%S" -- "$file"
    $fullPath = Resolve-Path $file
    # Use the .Notebook folder name as identifier (not the leaf filename which is always 'notebook-content.sql')
    $notebookFolder = Split-Path (Split-Path $file -Parent) -Leaf
    
    $metadataNewLastModified += [PSCustomObject]@{
        File_Name     = $notebookFolder
        Full_Path     = $fullPath
        Last_Modified = [datetime]::ParseExact($modTime, 'yyyy-MM-dd HH:mm:ss', $null)
    }
    
    Write-Host "      - $notebookFolder (Modified: $modTime)"
}
#endregion

#region Identify Changed Files
# =====================================================================================
# Compare Git snapshot vs prior DB snapshot to find updated/new files
# =====================================================================================
Write-Host ""
Write-Host "=============================================="
Write-Host "Identifying Changed Files"
Write-Host "=============================================="

$updatedFiles = foreach ($item1 in $metadataNewLastModified) {
    $item2 = $metadataPriorLastModified | Where-Object { $_.File_Name -eq $item1.File_Name }
    # Include file if it's new (!$item2) OR if it's been modified (timestamp is newer)
    if (!$item2 -or ($item1.Last_Modified -gt $item2.Last_Modified)) {
        $item1
    }
}

if ($updatedFiles) {
    Write-Host "   Found $($updatedFiles.Count) file(s) to deploy:"
    $updatedFiles | ForEach-Object {
        Write-Host "      - $($_.File_Name)"
    }
}
else {
    Write-Host "   ✅ No changes detected - all metadata is up to date"
}
#endregion

#region Execute SQL Files
# =====================================================================================
# Execute SQL for changed files
# =====================================================================================
if ($updatedFiles -and $updatedFiles.Count -gt 0) {
    Write-Host ""
    Write-Host "=============================================="
    Write-Host "Executing Metadata SQL Files"
    Write-Host "=============================================="
    
    foreach ($file in $updatedFiles) {
        $content = Get-Content -Path $file.Full_Path -Raw
        
        Write-Host "   🔄 Executing: $($file.File_Name)"
        
        try {
            Invoke-Sqlcmd -ServerInstance "$sqlEndpointUrl" `
                -Database $warehouseName -AccessToken $sqlAccessToken `
                -Query "$content"
            Write-Host "      ✅ Success"
        }
        catch {
            Write-Host "      ❌ Failed: $($_.Exception.Message)"
            throw
        }
    }
    
    # Update tracking table
    Write-Host ""
    Write-Host "   Updating dbo.Metadata_Files tracking table..."
    
    $values = $metadataNewLastModified | ForEach-Object {
        "('$($_.File_Name)', '$($_.Last_Modified)')"
    }
    $insertQuery = "TRUNCATE TABLE dbo.Metadata_Files; INSERT INTO dbo.Metadata_Files (File_Name, Last_Modified) VALUES " + ($values -join ", ")
    
    Invoke-Sqlcmd -ServerInstance "$sqlEndpointUrl" `
        -Database $warehouseName -AccessToken $sqlAccessToken `
        -Query "$insertQuery"
    
    Write-Host "   ✅ Tracking table updated"
}
#endregion

Write-Host ""
Write-Host "=============================================="
Write-Host "✅ Metadata SQL Deployment Complete"
Write-Host "=============================================="
