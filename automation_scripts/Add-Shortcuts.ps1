<#
.SYNOPSIS
    Add new OneLake and external shortcuts based on CSV files.

.DESCRIPTION
    Creates shortcuts in Fabric lakehouses based on the updated CSV files.
    Supports OneLake shortcuts, external shortcuts (ADLS Gen2, S3, etc.), and S3-compatible shortcuts.
    Called from both Azure DevOps and GitHub Actions pipelines.

.PARAMETER UpdatedFilePaths
    JSON array string of file paths to the updated shortcut CSV files.

.EXAMPLE
    ./Add-Shortcuts.ps1 -UpdatedFilePaths '["workspaces/dev/coredev/onelake_shortcuts.csv"]'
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

# Process each CSV file: resolve workspace → validate CSV → resolve lakehouses → create shortcuts
# Errors are collected (not thrown) so all files are attempted before reporting.
foreach ($path in $paths) {
    Write-Output "`n=== Processing file: $path ==="

    # Validate file exists
    if (-not (Test-Path $path)) {
        $errors += "File not found: '$path'. Ensure the file exists and the path is correct."
        continue
    }

    # Get workspace name from path (expected: workspaces/<env>/<workspace>/<file>.csv)
    $workspace_name = $path.split('/')[2]
    if ([string]::IsNullOrWhiteSpace($workspace_name)) {
        $errors += "Could not extract workspace name from path '$path'. Expected format: workspaces/<env>/<workspace>/<shortcuts>.csv"
        continue
    }

    $workspace_details = $all_workspaces_details.value | Where-Object { $_.displayName -eq $workspace_name }
    if ($null -eq $workspace_details) {
        $errors += "Workspace '$workspace_name' not found. Verify the workspace exists and the service principal has Admin access. File: $path"
        continue
    }
    $workspace_id = $workspace_details.id
    Write-Output "Workspace: $workspace_name ($workspace_id)"

    # Import shortcuts from CSV (force array)
    $shortcuts = @(Import-Csv $path -Delimiter ",")
    Write-Output "Found $($shortcuts.Count) shortcut(s) in CSV."

    # Validate required columns based on the CSV file type (OneLake vs external shortcuts)
    if ($shortcuts.Count -gt 0 -and $path.EndsWith('onelake_shortcuts.csv')) {
        $row_num = 0
        foreach ($shortcut in $shortcuts) {
            $row_num++
            foreach ($field in @('SourceWorkspaceId', 'SourceDatabaseId', 'SourcePath', 'TargetLakeHouseName', 'TargetPath', 'TargetName')) {
                if ([string]::IsNullOrWhiteSpace($shortcut.$field)) {
                    throw "CSV validation error in '$path' row $row_num`: $field is empty. All $field values must be provided."
                }
            }
        }
    }

    if ($shortcuts.Count -gt 0 -and $path.EndsWith('external_shortcuts.csv')) {
        $row_num = 0
        foreach ($shortcut in $shortcuts) {
            $row_num++
            foreach ($field in @('Type', 'ConnectionId', 'EndpointUrl', 'SourcePath', 'TargetLakeHouseName', 'TargetPath', 'TargetName')) {
                if ([string]::IsNullOrWhiteSpace($shortcut.$field)) {
                    throw "CSV validation error in '$path' row $row_num`: $field is empty. All $field values must be provided."
                }
            }
        }
    }

    # Get lakehouse details for workspace
    $get_lakehouse_url = "https://api.fabric.microsoft.com/v1/workspaces/$workspace_id/lakehouses"
    try {
        $all_lakehouses_details = Invoke-FabricRestMethodWithRetry -Method 'GET' -Uri $get_lakehouse_url -Headers $headers -RefreshHeaders $refresh_headers
    }
    catch {
        $errors += "Failed to retrieve lakehouses for workspace '$workspace_name'. Error: $($_.Exception.Message)"
        continue
    }

    foreach ($shortcut in $shortcuts) {
        # Get shortcut target details
        $target_lakehouse_name = $shortcut.TargetLakeHouseName.Trim()
        $target_path = $shortcut.TargetPath.Trim()
        $target_name = $shortcut.TargetName.Trim()
        $target_path_for_url = $target_path.TrimStart('/')

        # Get lakehouse details and id
        $lakehouse_details = $all_lakehouses_details.value | Where-Object { $_.displayName -eq $target_lakehouse_name }
        if ($null -eq $lakehouse_details) {
            $available = @($all_lakehouses_details.value | Select-Object -ExpandProperty displayName) -join ', '
            $errors += "Lakehouse '$target_lakehouse_name' not found in workspace '$workspace_name'. Available lakehouses: [$available]. File: $path, Shortcut: $target_name"
            continue
        }
        $lakehouse_id = $lakehouse_details.id

        Write-Output "Creating shortcut '$target_name' at path '$target_path' in lakehouse '$target_lakehouse_name'"

        # Determine shortcut type and build request body using ConvertTo-Json (safe for special characters)
        $shortcut_type = $shortcut.Type
        $external_shortcut_types = @("amazonS3", "googleCloudStorage", "adlsGen2", "azureBlobStorage")

        if ($null -eq $shortcut_type) {
            # OneLake shortcut
            $body = @{
                path   = $target_path
                name   = $target_name
                target = @{
                    oneLake = @{
                        workspaceId = $shortcut.SourceWorkspaceId.Trim()
                        itemId      = $shortcut.SourceDatabaseId.Trim()
                        path        = $shortcut.SourcePath.Trim()
                    }
                }
            } | ConvertTo-Json -Depth 5
        }
        elseif ($external_shortcut_types -contains $shortcut_type.Trim()) {
            # External shortcut (ADLS Gen2, S3, etc.)
            $shortcut_type = $shortcut_type.Trim()
            $target_def = @{}
            $target_def[$shortcut_type] = @{
                location     = $shortcut.EndpointUrl.Trim()
                subpath      = $shortcut.SourcePath.Trim()
                connectionId = $shortcut.ConnectionId.Trim()
            }
            $body = @{
                path   = $target_path
                name   = $target_name
                target = $target_def
            } | ConvertTo-Json -Depth 5
        }
        elseif ($shortcut_type.Trim() -eq "s3Compatible") {
            if ([string]::IsNullOrWhiteSpace($shortcut.Bucket)) {
                $errors += "Bucket is empty for s3Compatible shortcut '$target_name' in file '$path'. Bucket is required for s3Compatible shortcuts."
                continue
            }
            $shortcut_type = $shortcut_type.Trim()
            $target_def = @{}
            $target_def[$shortcut_type] = @{
                location     = $shortcut.EndpointUrl.Trim()
                bucket       = $shortcut.Bucket.Trim()
                subpath      = $shortcut.SourcePath.Trim()
                connectionId = $shortcut.ConnectionId.Trim()
            }
            $body = @{
                path   = $target_path
                name   = $target_name
                target = $target_def
            } | ConvertTo-Json -Depth 5
        }
        else {
            $errors += "Shortcut type '$shortcut_type' is not valid for shortcut '$target_name'. Supported types: OneLake (null), amazonS3, googleCloudStorage, adlsGen2, azureBlobStorage, s3Compatible. File: $path"
            continue
        }

        # Idempotency check: GET the shortcut to see if it already exists.
        #   - If it exists with the SAME target   → skip (no change needed).
        #   - If it exists with a DIFFERENT target → delete and recreate (Fabric has no PATCH for shortcuts).
        #   - If GET fails (404)                   → shortcut doesn't exist, create it.
        $shortcut_exists = $false
        $needs_update = $false
        try {
            $get_shortcut_url = "https://api.fabric.microsoft.com/v1/workspaces/$workspace_id/items/$lakehouse_id/shortcuts/$target_path_for_url/$target_name"
            $existing_shortcut = Invoke-FabricRestMethodWithRetry -Method 'GET' -Uri $get_shortcut_url -Headers $headers -RefreshHeaders $refresh_headers
            $shortcut_exists = $true

            # Compare existing target configuration with desired configuration
            if ($null -eq $shortcut_type) {
                # OneLake shortcut — compare workspaceId, itemId, and source path
                $existing_target = $existing_shortcut.target.oneLake
                if ($existing_target.workspaceId -ne $shortcut.SourceWorkspaceId.Trim() -or
                    $existing_target.itemId -ne $shortcut.SourceDatabaseId.Trim() -or
                    $existing_target.path -ne $shortcut.SourcePath.Trim()) {
                    $needs_update = $true
                }
            }
            elseif ($external_shortcut_types -contains $shortcut_type.Trim()) {
                # External shortcut — compare location, subpath, and connectionId
                $type_key = $shortcut_type.Trim()
                $existing_target = $existing_shortcut.target.$type_key
                if ($existing_target.location -ne $shortcut.EndpointUrl.Trim() -or
                    $existing_target.subpath -ne $shortcut.SourcePath.Trim() -or
                    $existing_target.connectionId -ne $shortcut.ConnectionId.Trim()) {
                    $needs_update = $true
                }
            }
            elseif ($shortcut_type.Trim() -eq "s3Compatible") {
                # S3-compatible shortcut — compare location, bucket, subpath, and connectionId
                $existing_target = $existing_shortcut.target.s3Compatible
                if ($existing_target.location -ne $shortcut.EndpointUrl.Trim() -or
                    $existing_target.bucket -ne $shortcut.Bucket.Trim() -or
                    $existing_target.subpath -ne $shortcut.SourcePath.Trim() -or
                    $existing_target.connectionId -ne $shortcut.ConnectionId.Trim()) {
                    $needs_update = $true
                }
            }
        }
        catch {
            # GET failed (404) — shortcut doesn't exist, will create below
        }

        # Skip if shortcut exists and target hasn't changed
        if ($shortcut_exists -and -not $needs_update) {
            Write-Output "Shortcut '$target_name' already exists with correct target in lakehouse '$target_lakehouse_name', skipping."
            continue
        }

        # Delete existing shortcut if target configuration has changed
        if ($shortcut_exists -and $needs_update) {
            Write-Output "Shortcut '$target_name' target has changed. Deleting and recreating..."
            try {
                $delete_url = "https://api.fabric.microsoft.com/v1/workspaces/$workspace_id/items/$lakehouse_id/shortcuts/$target_path_for_url/$target_name"
                Invoke-FabricRestMethodWithRetry -Method 'DELETE' -Uri $delete_url -Headers $headers -RefreshHeaders $refresh_headers
            }
            catch {
                $errors += "Failed to delete shortcut '$target_name' for recreation in lakehouse '$target_lakehouse_name', workspace '$workspace_name'. Error: $($_.Exception.Message). File: $path"
                continue
            }
        }

        # Create the shortcut
        try {
            $create_url = "https://api.fabric.microsoft.com/v1/workspaces/$workspace_id/items/$lakehouse_id/shortcuts?shortcutConflictPolicy=Abort"
            Invoke-FabricRestMethodWithRetry -Method 'POST' -Uri $create_url -Headers $headers -Body $body -RefreshHeaders $refresh_headers
            Write-Output "Successfully created shortcut '$target_name' in lakehouse '$target_lakehouse_name'."
        }
        catch {
            $errors += "Failed to create shortcut '$target_name' in lakehouse '$target_lakehouse_name', workspace '$workspace_name'. Error: $($_.Exception.Message). File: $path"
        }
    }
}

# Report summary
if ($errors.Count -gt 0) {
    Write-Host "`n========== ERRORS SUMMARY ($($errors.Count) error(s)) ==========" -ForegroundColor Red
    foreach ($err in $errors) {
        Write-Host $err -ForegroundColor Red
    }
    throw "Add-Shortcuts completed with $($errors.Count) error(s). See above for details."
}

Write-Output "`nAdd-Shortcuts completed successfully."
