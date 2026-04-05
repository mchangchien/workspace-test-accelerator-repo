<#
.SYNOPSIS
    Update workspace access rules based on CSV definitions.

.DESCRIPTION
    Adds, updates, and removes workspace role assignments in Fabric workspaces
    based on the workspace_access.csv files.
    Called from both Azure DevOps and GitHub Actions pipelines.

.PARAMETER UpdatedFilePaths
    JSON array string of file paths to the updated workspace_access.csv files.

.EXAMPLE
    ./Update-WorkspaceAccessRules.ps1 -UpdatedFilePaths '["workspaces/dev/coredev/workspace_access.csv"]'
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

    # Extract workspace name
    $workspace_name = $path.split('/')[2]
    if ([string]::IsNullOrWhiteSpace($workspace_name)) {
        $errors += "Could not extract workspace name from path '$path'. Expected format: workspaces/<env>/<workspace>/workspace_access.csv"
        continue
    }

    $workspace_details = $all_workspaces_details.value | Where-Object { $_.displayName -eq $workspace_name }
    if ($null -eq $workspace_details) {
        $errors += "Workspace '$workspace_name' not found. Verify the workspace exists and the service principal has Admin access. File: $path"
        continue
    }
    $workspace_id = $workspace_details.id
    Write-Output "Workspace: $workspace_name ($workspace_id)"

    # Import access rules from CSV (force array)
    $access_rules = @(Import-Csv $path -Delimiter ",")
    Write-Output "Found $($access_rules.Count) access rule(s) in CSV."

    if ($access_rules.Count -gt 0) {
        # Validate CSV data for required fields
        $row_num = 0
        foreach ($access_rule in $access_rules) {
            $row_num++
            foreach ($field in @('EntraType', 'EntraName', 'EntraID', 'WorkspaceAccess')) {
                if ([string]::IsNullOrWhiteSpace($access_rule.$field)) {
                    throw "CSV validation error in '$path' row $row_num`: $field is empty. All $field values must be provided."
                }
            }
        }
    }

    # Get unique Entra IDs from access rules (force array)
    $entra_ids = @($access_rules | Select-Object -ExpandProperty EntraID | Get-Unique)

    $role_assignments_url = "https://api.fabric.microsoft.com/v1/workspaces/$workspace_id/roleAssignments"

    foreach ($access_rule in $access_rules) {
        $entra_name = $access_rule.EntraName
        $workspace_role = $access_rule.WorkspaceAccess
        Write-Output "Adding workspace access rule: $entra_name -> $workspace_role"

        # Build request body using ConvertTo-Json (safe for special characters)
        $body = @{
            principal = @{
                id   = $access_rule.EntraID
                type = $access_rule.EntraType
            }
            role = $workspace_role
        } | ConvertTo-Json -Depth 5

        try {
            Invoke-FabricWebRequestWithRetry -Method 'POST' -Uri $role_assignments_url -Headers $headers -Body $body -RefreshHeaders $refresh_headers
            Write-Output "Successfully assigned '$workspace_role' to '$entra_name'."
        }
        catch {
            # Safely parse the error response — it may not be JSON
            $error_code = $null
            try {
                $response_body = $_.ErrorDetails.Message | ConvertFrom-Json
                $error_code = $response_body.errorCode
            }
            catch {
                # Error response is not JSON — fall through to re-throw
            }

            if ($error_code -eq "PrincipalAlreadyHasWorkspaceRolePermissions") {
                # Principal already has a role — update the existing assignment
                Write-Output "Principal '$entra_name' already has a role. Updating to '$workspace_role'."
                try {
                    $assignment_id = $response_body.moreDetails[0].relatedResource.resourceId
                    if ([string]::IsNullOrWhiteSpace($assignment_id)) {
                        throw "Could not extract existing assignment ID from API error response for principal '$entra_name'."
                    }
                    $update_url = "https://api.fabric.microsoft.com/v1/workspaces/$workspace_id/roleAssignments/$assignment_id"
                    Invoke-FabricWebRequestWithRetry -Method 'PATCH' -Uri $update_url -Headers $headers -Body $body -RefreshHeaders $refresh_headers
                    Write-Output "Successfully updated '$entra_name' to '$workspace_role'."
                }
                catch {
                    $errors += "Failed to update existing role for '$entra_name' in workspace '$workspace_name'. Error: $($_.Exception.Message)"
                }
            }
            else {
                $raw_error = if ($_.ErrorDetails.Message) { $_.ErrorDetails.Message } else { $_.Exception.Message }
                $errors += "Failed to assign '$workspace_role' to '$entra_name' in workspace '$workspace_name'. Error: $raw_error"
            }
        }
    }

    # Remove role assignments not in CSV
    # WARNING: Ensure the service principal running this pipeline is listed in the CSV,
    # otherwise it will remove its own access mid-execution.
    Write-Output "`nChecking for role assignments to remove..."
    try {
        $all_role_assignments = Invoke-FabricRestMethodWithRetry -Method 'GET' -Uri $role_assignments_url -Headers $headers -RefreshHeaders $refresh_headers
        $all_role_assignments = $all_role_assignments.value
    }
    catch {
        $errors += "Failed to retrieve current role assignments for workspace '$workspace_name'. Cannot check for removals. Error: $($_.Exception.Message)"
        continue
    }

    $deleted_role_assignments = $all_role_assignments | Where-Object { $entra_ids -notcontains $_.principal.id }

    foreach ($deleted_assignment in $deleted_role_assignments) {
        $principal_id = $deleted_assignment.principal.id
        $principal_type = $deleted_assignment.principal.type
        Write-Warning "Removing workspace access for principal: $principal_id (type: $principal_type)"
        $delete_url = "https://api.fabric.microsoft.com/v1/workspaces/$workspace_id/roleAssignments/$($deleted_assignment.id)"
        try {
            Invoke-FabricWebRequestWithRetry -Method 'DELETE' -Uri $delete_url -Headers $headers -RefreshHeaders $refresh_headers
            Write-Output "Successfully removed access for principal '$principal_id'."
        }
        catch {
            $errors += "Failed to remove role assignment for principal '$principal_id' in workspace '$workspace_name'. Error: $($_.Exception.Message)"
        }
    }
}

# Report summary
if ($errors.Count -gt 0) {
    Write-Host "`n========== ERRORS SUMMARY ($($errors.Count) error(s)) ==========" -ForegroundColor Red
    foreach ($err in $errors) {
        Write-Host $err -ForegroundColor Red
    }
    throw "Update-WorkspaceAccessRules completed with $($errors.Count) error(s). See above for details."
}

Write-Output "`nUpdate-WorkspaceAccessRules completed successfully."
