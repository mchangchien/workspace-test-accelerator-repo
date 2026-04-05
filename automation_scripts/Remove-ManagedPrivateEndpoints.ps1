<#
.SYNOPSIS
    Remove managed private endpoints no longer in the CSV definitions.

.DESCRIPTION
    Compares existing managed private endpoints in Fabric workspaces with the CSV
    definitions and removes any that are no longer listed.
    Called from both Azure DevOps and GitHub Actions pipelines.

.PARAMETER UpdatedFilePaths
    JSON array string of file paths to the updated managed_private_endpoints.csv files.

.EXAMPLE
    ./Remove-ManagedPrivateEndpoints.ps1 -UpdatedFilePaths '["workspaces/dev/coredev/managed_private_endpoints.csv"]'
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)]
    [string]$UpdatedFilePaths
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

# Get all workspaces
$get_workspaces_url = "https://api.fabric.microsoft.com/v1/workspaces?roles=Admin"
try {
    $all_workspaces_details = Invoke-FabricRestMethodWithPagination -Uri $get_workspaces_url -Headers $headers -RefreshHeaders $refresh_headers
}
catch {
    throw "Failed to retrieve workspaces from Fabric API. Ensure the service principal has Admin access. Error: $($_.Exception.Message)"
}

$errors = @()

foreach ($path in $paths) {
    Write-Output "`n=== Processing file: $path ==="

    # Validate file exists
    if (-not (Test-Path $path)) {
        $errors += "File not found: '$path'. Ensure the file exists and the path is correct."
        continue
    }

    # Get workspace name from path
    $workspace_name = $path.split('/')[2]
    if ([string]::IsNullOrWhiteSpace($workspace_name)) {
        $errors += "Could not extract workspace name from path '$path'. Expected format: workspaces/<env>/<workspace>/managed_private_endpoints.csv"
        continue
    }

    $workspace_details = $all_workspaces_details.value | Where-Object { $_.displayName -eq $workspace_name }
    if ($null -eq $workspace_details) {
        $errors += "Workspace '$workspace_name' not found. Verify the workspace exists and the service principal has Admin access. File: $path"
        continue
    }
    $workspace_id = $workspace_details.id
    Write-Output "Workspace: $workspace_name ($workspace_id)"

    # Import managed private endpoints from CSV (force array)
    $managed_private_endpoints = @(Import-Csv $path -Delimiter ",")

    # Get list of MPE names from CSV (force array)
    $git_mpe_names = @($managed_private_endpoints | Select-Object -ExpandProperty MpeName)
    Write-Output "CSV defines $($git_mpe_names.Count) MPE(s)."

    # Get all existing MPEs for workspace
    $mpe_api_url = "https://api.fabric.microsoft.com/v1/workspaces/$workspace_id/managedPrivateEndpoints"
    try {
        $existing_mpes = Invoke-FabricRestMethodWithRetry -Method 'GET' -Uri $mpe_api_url -Headers $headers -RefreshHeaders $refresh_headers
    }
    catch {
        $errors += "Failed to retrieve existing MPEs for workspace '$workspace_name'. Error: $($_.Exception.Message)"
        continue
    }
    $existing_mpe_list = $existing_mpes.value
    $existing_mpe_names = @($existing_mpe_list | Select-Object -ExpandProperty name)
    Write-Output "Found $($existing_mpe_names.Count) existing MPE(s) in workspace."

    foreach ($mpe_name in $existing_mpe_names) {
        # If MPE is not in the CSV, delete it
        if ($git_mpe_names -notcontains $mpe_name) {
            $mpe_id = ($existing_mpe_list | Where-Object { $_.name -eq $mpe_name }).id
            Write-Output "Deleting MPE: $mpe_name (id: $mpe_id)"
            $mpe_delete_url = "https://api.fabric.microsoft.com/v1/workspaces/$workspace_id/managedPrivateEndpoints/$mpe_id"
            try {
                Invoke-FabricRestMethodWithRetry -Method 'DELETE' -Uri $mpe_delete_url -Headers $headers -RefreshHeaders $refresh_headers
                Write-Output "Successfully deleted MPE '$mpe_name'."
            }
            catch {
                $errors += "Failed to delete MPE '$mpe_name' (id: $mpe_id) in workspace '$workspace_name'. Error: $($_.Exception.Message)"
            }
        }
    }
}

# Report summary
if ($errors.Count -gt 0) {
    Write-Host "`n========== ERRORS SUMMARY ($($errors.Count) error(s)) ==========" -ForegroundColor Red
    foreach ($err in $errors) {
        Write-Host $err -ForegroundColor Red
    }
    throw "Remove-ManagedPrivateEndpoints completed with $($errors.Count) error(s). See above for details."
}

Write-Output "`nRemove-ManagedPrivateEndpoints completed successfully."
