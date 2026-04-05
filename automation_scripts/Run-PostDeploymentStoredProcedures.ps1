<#
.SYNOPSIS
    Runs post-deployment stored procedures against a Fabric Warehouse.

.DESCRIPTION
    Executes stored procedures that must run after workspace deployment to
    initialise reference data or perform one-time setup. Each procedure is
    expected to be idempotent (skip execution when data already exists).

    Currently executes:
      - [dbo].[Create_Date_Dimension] — populates the Date_Dimension table

    Customers can extend the $storedProcedures list to include their own
    post-deployment initialisation procedures.

.PARAMETER GitFolderName
    The name of the Git folder containing the workspace artifacts.

.PARAMETER SourceDirectory
    The root directory containing the source files (typically Build.SourcesDirectory).

.EXAMPLE
    .\Run-PostDeploymentStoredProcedures.ps1 -GitFolderName "src" -SourceDirectory "C:\source"
#>

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$GitFolderName,

    [Parameter(Mandatory = $true)]
    [string]$SourceDirectory
)

$ErrorActionPreference = "Stop"

# Load throttling-aware API wrapper
. "$PSScriptRoot/Invoke-FabricApiWithRetry.ps1"

# =====================================================================================
# CONFIGURATION: Stored procedures to execute after deployment.
# Each entry has:
#   - Name:           Fully-qualified SP name
#   - CheckQuery:     SQL that returns a row count; SP is SKIPPED when count > 0
#   - Description:    Human-readable purpose (used in logging only)
#
# To add a new post-deployment SP, append another hashtable to this array.
# The SP itself should also be idempotent as a safety net.
# =====================================================================================
$storedProcedures = @(
    @{
        Name        = "[dbo].[Create_Date_Dimension]"
        CheckQuery  = "SELECT COUNT(*) AS cnt FROM dbo.Date_Dimension"
        Description = "Populate Date_Dimension reference table"
    }
    # Example: add more post-deployment SPs here
    # @{
    #     Name        = "[dbo].[Seed_My_Lookup_Table]"
    #     CheckQuery  = "SELECT COUNT(*) AS cnt FROM dbo.My_Lookup_Table"
    #     Description = "Populate My_Lookup_Table with seed data"
    # }
)

Write-Host "=============================================="
Write-Host "Post-Deployment Stored Procedures"
Write-Host "=============================================="
Write-Host "   Git Folder: $GitFolderName"
Write-Host "   Procedures to evaluate: $($storedProcedures.Count)"
Write-Host ""

#region Environment Setup
# Ensure SqlServer cmdlets are present
Write-Host "Installing SqlServer module..."
Install-Module -Name SqlServer -Force
#endregion

#region Token Acquisition
Write-Host "Acquiring access tokens..."

$accessToken = ConvertFrom-SecureString -SecureString (Get-AzAccessToken -AsSecureString -ResourceURL 'https://api.fabric.microsoft.com/').Token -AsPlainText
$headers = @{
    Authorization  = "Bearer $accessToken"
    'Content-Type' = "application/json"
}

$sqlAccessToken = ConvertFrom-SecureString -SecureString (Get-AzAccessToken -AsSecureString -ResourceURL 'https://database.windows.net/').Token -AsPlainText
#endregion

#region SQL Endpoint Discovery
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

# Warm-up: ping the warehouse endpoint to auto-resume if paused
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

#region Execute Stored Procedures
Write-Host ""
Write-Host "=============================================="
Write-Host "Evaluating Stored Procedures"
Write-Host "=============================================="

$executedCount = 0
$skippedCount = 0
$failedCount = 0

foreach ($sp in $storedProcedures) {
    Write-Host ""
    Write-Host "--- $($sp.Name) ---"
    Write-Host "   Purpose: $($sp.Description)"

    # Check whether the SP needs to run
    try {
        $result = Invoke-Sqlcmd -ServerInstance "$sqlEndpointUrl" `
            -Database $warehouseName -AccessToken $sqlAccessToken `
            -Query $sp.CheckQuery

        $rowCount = $result.cnt
        if ($rowCount -gt 0) {
            Write-Host "   ⏭️  SKIPPED — target table already has $rowCount row(s)"
            $skippedCount++
            continue
        }

        Write-Host "   🔄 Table is empty — executing stored procedure..."
    }
    catch {
        # If the check query fails (e.g. table doesn't exist yet), still try to run the SP
        Write-Host "   ⚠️  Check query failed: $($_.Exception.Message)"
        Write-Host "   🔄 Attempting to execute stored procedure anyway..."
    }

    # Execute the stored procedure
    try {
        Invoke-Sqlcmd -ServerInstance "$sqlEndpointUrl" `
            -Database $warehouseName -AccessToken $sqlAccessToken `
            -Query "EXEC $($sp.Name)" `
            -QueryTimeout 300

        Write-Host "   ✅ Successfully executed $($sp.Name)"
        $executedCount++
    }
    catch {
        Write-Host "   ❌ FAILED to execute $($sp.Name): $($_.Exception.Message)"
        $failedCount++
    }
}
#endregion

#region Summary
Write-Host ""
Write-Host "=============================================="
Write-Host "Post-Deployment Summary"
Write-Host "=============================================="
Write-Host "   Executed: $executedCount"
Write-Host "   Skipped:  $skippedCount (already populated)"
Write-Host "   Failed:   $failedCount"

if ($failedCount -gt 0) {
    throw "One or more post-deployment stored procedures failed. See log above for details."
}

Write-Host ""
Write-Host "✅ Post-deployment stored procedures completed successfully."
#endregion
