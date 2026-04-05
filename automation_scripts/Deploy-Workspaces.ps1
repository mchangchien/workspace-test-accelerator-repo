<#
.SYNOPSIS
    Create or update Fabric workspaces based on workspace_settings.json files.

.DESCRIPTION
    Creates new workspaces or updates existing ones (description and capacity assignment)
    based on workspace_settings.json configuration files.
    Called from both Azure DevOps and GitHub Actions pipelines.

.PARAMETER UpdatedFilePaths
    JSON array string of file paths to the updated workspace_settings.json files.

.EXAMPLE
    ./Deploy-Workspaces.ps1 -UpdatedFilePaths '["workspaces/dev/coredev/workspace_settings.json"]'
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

$new_workspace_url = "https://api.fabric.microsoft.com/v1/workspaces"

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

    # Extract workspace name from the file path
    $workspace_name = $path.split('/')[2]
    if ([string]::IsNullOrWhiteSpace($workspace_name)) {
        $errors += "Could not extract workspace name from path '$path'. Expected format: workspaces/<env>/<workspace>/workspace_settings.json"
        continue
    }

    # Get content of the workspace settings file and parse
    try {
        $workspace_settings = Get-Content -Raw $path | ConvertFrom-Json | Select-Object *
    }
    catch {
        $errors += "Failed to parse workspace settings JSON in '$path'. Ensure the file contains valid JSON. Error: $($_.Exception.Message)"
        continue
    }
    $workspace_settings.displayName = $workspace_name
    $body_json = $workspace_settings | ConvertTo-Json
    Write-Output "Deploying workspace: $workspace_name"

    try {
        Invoke-FabricRestMethodWithRetry -Method 'POST' -Uri $new_workspace_url -Headers $headers -Body $body_json -RefreshHeaders $refresh_headers
        Write-Output "Successfully created workspace '$workspace_name'."
    }
    catch {
        # Safely parse the error response — it may not be JSON
        $error_code = $null
        try {
            $error_details = $_.ErrorDetails.Message | ConvertFrom-Json
            $error_code = $error_details.errorCode
        }
        catch {
            # Error response is not JSON
        }

        if ($error_code -eq "WorkspaceNameAlreadyExists") {
            Write-Output "Workspace '$workspace_name' already exists. Updating..."
            try {
                # Workspace exists, proceed to update
                $get_workspaces_url = "https://api.fabric.microsoft.com/v1/workspaces?roles=Admin"
                $response = Invoke-FabricRestMethodWithPagination -Uri $get_workspaces_url -Headers $headers -RefreshHeaders $refresh_headers
                $workspace_details = $response.value | Where-Object { $_.displayName -eq $workspace_name }
                if ($null -eq $workspace_details) {
                    $errors += "Workspace '$workspace_name' reported as existing but could not be found in workspaces list. Ensure the service principal has Admin access."
                    continue
                }
                $workspace_id = $workspace_details.id

                # Update workspace (description)
                $update_workspace_url = "$new_workspace_url/$workspace_id"
                $body_update = @{
                    displayName = $workspace_settings.displayName
                    description = $workspace_settings.description
                } | ConvertTo-Json
                Invoke-FabricWebRequestWithRetry -Method 'PATCH' -Uri $update_workspace_url -Headers $headers -Body $body_update -RefreshHeaders $refresh_headers

                # Assign capacity to the workspace
                if (-not [string]::IsNullOrWhiteSpace($workspace_settings.capacityId)) {
                    $body_capacity = @{
                        capacityId = $workspace_settings.capacityId
                    } | ConvertTo-Json
                    $assign_capacity_url = "$new_workspace_url/$workspace_id/assignToCapacity"
                    Invoke-FabricRestMethodWithRetry -Method 'POST' -Uri $assign_capacity_url -Headers $headers -Body $body_capacity -RefreshHeaders $refresh_headers
                }

                Write-Output "Successfully updated workspace '$workspace_name'."
            }
            catch {
                $errors += "Failed to update existing workspace '$workspace_name'. Error: $($_.Exception.Message)"
            }
        }
        else {
            $raw_error = if ($_.ErrorDetails.Message) { $_.ErrorDetails.Message } else { $_.Exception.Message }
            $errors += "Failed to create workspace '$workspace_name'. Error: $raw_error. File: $path"
        }
    }
}

# Report summary
if ($errors.Count -gt 0) {
    Write-Host "`n========== ERRORS SUMMARY ($($errors.Count) error(s)) ==========" -ForegroundColor Red
    foreach ($err in $errors) {
        Write-Host $err -ForegroundColor Red
    }
    throw "Deploy-Workspaces completed with $($errors.Count) error(s). See above for details."
}

Write-Output "`nDeploy-Workspaces completed successfully."
