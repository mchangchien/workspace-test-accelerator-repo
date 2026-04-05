<#
.SYNOPSIS
    Update OneLake data access roles for lakehouses based on CSV definitions.

.DESCRIPTION
    Creates or updates OneLake data access roles based on access rules
    defined in data_access.csv files.
    Called from both Azure DevOps and GitHub Actions pipelines.

.PARAMETER UpdatedFilePaths
    JSON array string of file paths to the updated data_access.csv files.

.PARAMETER TenantId
    The Microsoft Entra tenant ID used for role assignment rules.

.EXAMPLE
    ./Update-OneLakeDataAccessRules.ps1 -UpdatedFilePaths '["workspaces/dev/coredev/data_access.csv"]' -TenantId "00000000-0000-0000-0000-000000000000"
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)]
    [string]$UpdatedFilePaths,

    [Parameter(Mandatory)]
    [string]$TenantId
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

    # Extract workspace name from the file path
    $workspace_name = $path.split('/')[2]
    if ([string]::IsNullOrWhiteSpace($workspace_name)) {
        $errors += "Could not extract workspace name from path '$path'. Expected format: workspaces/<env>/<workspace>/data_access.csv"
        continue
    }

    $workspace_details = $all_workspaces_details.value | Where-Object { $_.displayName -eq $workspace_name }
    if ($null -eq $workspace_details) {
        $errors += "Workspace '$workspace_name' not found. Verify the workspace exists and the service principal has Admin access. File: $path"
        continue
    }
    $workspace_id = $workspace_details.id
    Write-Output "Workspace: $workspace_name ($workspace_id)"

    # Import access rules from the CSV file (force array)
    $access_rules = @(Import-Csv $path -Delimiter ",")
    Write-Output "Found $($access_rules.Count) access rule(s) in CSV."

    if ($access_rules.Count -gt 0) {
        # Validate CSV data for required fields
        $row_num = 0
        foreach ($rule in $access_rules) {
            $row_num++
            foreach ($field in @('EntraType', 'EntraID', 'EntraName', 'Database', 'Schema', 'Entity', 'EntityType')) {
                if ([string]::IsNullOrWhiteSpace($rule.$field)) {
                    throw "CSV validation error in '$path' row $row_num`: $field is empty. All $field values must be provided."
                }
            }
        }
    }

    # Get unique databases from access rules (force array)
    $databases = @($access_rules | Select-Object Database -Unique | Select-Object -ExpandProperty Database)

    # Get lakehouse details for the workspace
    $get_lakehouse_url = "https://api.fabric.microsoft.com/v1/workspaces/$workspace_id/lakehouses"
    try {
        $all_lakehouses_details = Invoke-FabricRestMethodWithRetry -Method 'GET' -Uri $get_lakehouse_url -Headers $headers -RefreshHeaders $refresh_headers
    }
    catch {
        $errors += "Failed to retrieve lakehouses for workspace '$workspace_name'. Error: $($_.Exception.Message)"
        continue
    }

    # If no databases found, use all lakehouse display names
    if ($databases.Count -eq 0) {
        $databases = @($all_lakehouses_details.value | Select-Object -ExpandProperty displayName)
    }

    foreach ($db_name in $databases) {
        Write-Output "`nCreating Data Access Rules for Lakehouse: $db_name"

        # Get lakehouse details and ID
        $lakehouse_details = $all_lakehouses_details.value | Where-Object { $_.displayName -eq $db_name }
        if ($null -eq $lakehouse_details) {
            $available = @($all_lakehouses_details.value | Select-Object -ExpandProperty displayName) -join ', '
            $errors += "Lakehouse '$db_name' not found in workspace '$workspace_name'. Available lakehouses: [$available]. File: $path"
            continue
        }
        $lakehouse_id = $lakehouse_details.id

        # Initialize all assignments array
        $all_assignments = @()

        # Filter access rules for this database
        $database_access_rules = @($access_rules | Where-Object { $_.Database -eq $db_name })

        # Get unique Entra IDs for this database
        $entra_ids = @($database_access_rules | Select-Object -ExpandProperty EntraID | Get-Unique)

        foreach ($entra_id in $entra_ids) {
            # Initialize assignments array for this Entra ID
            $assignments = @()
            $entra_identity_name = ($database_access_rules | Where-Object { $_.EntraID -eq $entra_id } | Select-Object -First 1).EntraName

            foreach ($rule in $database_access_rules) {
                # Only process rules for this Entra ID
                if ($rule.EntraID -ne $entra_id) {
                    continue
                }
                $entity = $rule.Entity
                $entity_type = $rule.EntityType
                # Build assignment path for entity or entity type
                if ($entity -eq "*") {
                    $assignment = '"/' + (Get-Culture).TextInfo.ToTitleCase($entity_type) + '"'
                }
                else {
                    $assignment = '"/' + (Get-Culture).TextInfo.ToTitleCase($entity_type) + '/' + $entity + '"'
                }
                $assignments += $assignment
            }
            # Join assignments and build custom rule JSON
            $rules_for_entra_identity = $assignments -join ", "
            $rule_name = $entra_identity_name -replace "[^a-zA-Z0-9]"
            $custom_rule = '{"name": "' + $rule_name + '", "kind": "Policy", "decisionRules": [{"effect": "Permit", "permission": [{"attributeName": "Path", "attributeValueIncludedIn": [' + $rules_for_entra_identity + ']}, {"attributeName": "Action", "attributeValueIncludedIn": ["Read"]}]}], "members": {"microsoftEntraMembers": [{"tenantId": "' + $TenantId + '", "objectId": "' + $entra_id + '"}]}}'
            $custom_rule = $custom_rule | ConvertFrom-Json
            $all_assignments += $custom_rule
        }

        # Build JSON for all role assignments
        $onelake_role_assignments = @{
            value = $all_assignments
        } | ConvertTo-Json -Depth 100

        # Log the assignments JSON
        Write-Output $onelake_role_assignments

        # Call Fabric API to update data access roles
        $api_url = "https://api.fabric.microsoft.com/v1/workspaces/$workspace_id/items/$lakehouse_id/dataAccessRoles"
        try {
            Invoke-FabricRestMethodWithRetry -Method 'PUT' -Uri $api_url -Headers $headers -Body $onelake_role_assignments -RefreshHeaders $refresh_headers
            Write-Output "Successfully updated data access roles for lakehouse '$db_name'."
        }
        catch {
            $errors += "Failed to update data access roles for lakehouse '$db_name' in workspace '$workspace_name'. Error: $($_.Exception.Message)"
        }
    }
}

# Report summary
if ($errors.Count -gt 0) {
    Write-Host "`n========== ERRORS SUMMARY ($($errors.Count) error(s)) ==========" -ForegroundColor Red
    foreach ($err in $errors) {
        Write-Host $err -ForegroundColor Red
    }
    throw "Update-OneLakeDataAccessRules completed with $($errors.Count) error(s). See above for details."
}

Write-Output "`nUpdate-OneLakeDataAccessRules completed successfully."
