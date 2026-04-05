<#
.SYNOPSIS
    Create managed private endpoints based on CSV definitions.

.DESCRIPTION
    Creates managed private endpoints in Fabric workspaces based on the
    managed_private_endpoints.csv files. Skips endpoints that already exist.
    Called from both Azure DevOps and GitHub Actions pipelines.

.PARAMETER UpdatedFilePaths
    JSON array string of file paths to the updated managed_private_endpoints.csv files.

.EXAMPLE
    ./Create-ManagedPrivateEndpoints.ps1 -UpdatedFilePaths '["workspaces/dev/coredev/managed_private_endpoints.csv"]'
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
    Write-Output "Found $($managed_private_endpoints.Count) MPE(s) in CSV."

    if ($managed_private_endpoints.Count -gt 0) {
        # Validate CSV data for required fields
        $row_num = 0
        foreach ($mpe in $managed_private_endpoints) {
            $row_num++
            if ([string]::IsNullOrWhiteSpace($mpe.MpeName)) {
                throw "CSV validation error in '$path' row $row_num: MpeName is empty. All MpeName values must be provided."
            }
            if ([string]::IsNullOrWhiteSpace($mpe.TargetPrivateLinkResourceId)) {
                throw "CSV validation error in '$path' row $row_num: TargetPrivateLinkResourceId is empty for MPE '$($mpe.MpeName)'."
            }
            if ([string]::IsNullOrWhiteSpace($mpe.TargetSubresourceType)) {
                throw "CSV validation error in '$path' row $row_num: TargetSubresourceType is empty for MPE '$($mpe.MpeName)'."
            }
            if ([string]::IsNullOrWhiteSpace($mpe.RequestMessage)) {
                throw "CSV validation error in '$path' row $row_num: RequestMessage is empty for MPE '$($mpe.MpeName)'."
            }
        }
    }

    # Get existing MPEs once per workspace (not per endpoint)
    $mpe_api_url = "https://api.fabric.microsoft.com/v1/workspaces/$workspace_id/managedPrivateEndpoints"
    try {
        $existing_mpes = Invoke-FabricRestMethodWithRetry -Method 'GET' -Uri $mpe_api_url -Headers $headers -RefreshHeaders $refresh_headers
    }
    catch {
        $errors += "Failed to retrieve existing MPEs for workspace '$workspace_name'. Error: $($_.Exception.Message)"
        continue
    }

    foreach ($mpe in $managed_private_endpoints) {
        $mpe_name = $mpe.MpeName.Trim()

        # Check if MPE already exists, create if not
        $mpe_already_exists = $existing_mpes.value | Where-Object { $_.name -eq $mpe_name }

        if ($null -ne $mpe_already_exists) {
            Write-Output "MPE '$mpe_name' already exists, skipping."
            continue
        }

        Write-Output "Creating Managed Private Endpoint: $mpe_name"
        $body = @{
            name                        = $mpe_name
            targetPrivateLinkResourceId = $mpe.TargetPrivateLinkResourceId.Trim()
            targetSubresourceType       = $mpe.TargetSubresourceType.Trim()
            requestMessage              = $mpe.RequestMessage.Trim()
        } | ConvertTo-Json

        try {
            Invoke-FabricRestMethodWithRetry -Method 'POST' -Uri $mpe_api_url -Headers $headers -Body $body -RefreshHeaders $refresh_headers
            Write-Output "Successfully created MPE '$mpe_name'."
        }
        catch {
            $errors += "Failed to create MPE '$mpe_name' in workspace '$workspace_name'. Error: $($_.Exception.Message)"
        }
    }
}

# Report summary
if ($errors.Count -gt 0) {
    Write-Host "`n========== ERRORS SUMMARY ($($errors.Count) error(s)) ==========" -ForegroundColor Red
    foreach ($err in $errors) {
        Write-Host $err -ForegroundColor Red
    }
    throw "Create-ManagedPrivateEndpoints completed with $($errors.Count) error(s). See above for details."
}

Write-Output "`nCreate-ManagedPrivateEndpoints completed successfully."
