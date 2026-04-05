<#
.SYNOPSIS
    Remove shortcuts that are no longer present in the CSV files.

.DESCRIPTION
    Compares existing shortcuts in Fabric lakehouses with the CSV definitions
    and removes any shortcuts that are no longer listed.
    Called from both Azure DevOps and GitHub Actions pipelines.

.PARAMETER UpdatedFilePaths
    JSON array string of file paths to the updated shortcut CSV files.

.EXAMPLE
    ./Remove-Shortcuts.ps1 -UpdatedFilePaths '["workspaces/dev/coredev/onelake_shortcuts.csv"]'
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
    Write-Output "CSV defines $($shortcuts.Count) shortcut(s)."

    # Get lakehouse details for workspace
    $get_lakehouse_url = "https://api.fabric.microsoft.com/v1/workspaces/$workspace_id/lakehouses"
    try {
        $all_lakehouses_details = Invoke-FabricRestMethodWithRetry -Method 'GET' -Uri $get_lakehouse_url -Headers $headers -RefreshHeaders $refresh_headers
    }
    catch {
        $errors += "Failed to retrieve lakehouses for workspace '$workspace_name'. Error: $($_.Exception.Message)"
        continue
    }

    # Get unique lakehouse names from shortcuts, or all lakehouses if CSV is empty
    $lakehouses = @($shortcuts | Select-Object TargetLakeHouseName -Unique | Select-Object -ExpandProperty TargetLakeHouseName)
    if ($lakehouses.Count -eq 0) {
        $lakehouses = @($all_lakehouses_details.value | Select-Object -ExpandProperty displayName)
    }

    foreach ($lakehouse in $lakehouses) {
        # Get lakehouse details and id
        $lakehouse_details = $all_lakehouses_details.value | Where-Object { $_.displayName -eq $lakehouse }
        if ($null -eq $lakehouse_details) {
            $available = @($all_lakehouses_details.value | Select-Object -ExpandProperty displayName) -join ', '
            $errors += "Lakehouse '$lakehouse' not found in workspace '$workspace_name'. Available lakehouses: [$available]. File: $path"
            continue
        }
        $lakehouse_id = $lakehouse_details.id
        Write-Output "Processing lakehouse: $lakehouse ($lakehouse_id)"

        # Get all existing shortcuts for lakehouse
        $get_shortcut_url = "https://api.fabric.microsoft.com/v1/workspaces/$workspace_id/items/$lakehouse_id/shortcuts"
        try {
            $existing_shortcuts = Invoke-FabricRestMethodWithRetry -Method 'GET' -Uri $get_shortcut_url -Headers $headers -RefreshHeaders $refresh_headers
            $existing_shortcuts = $existing_shortcuts.value
        }
        catch {
            $errors += "Failed to retrieve existing shortcuts for lakehouse '$lakehouse' in workspace '$workspace_name'. Error: $($_.Exception.Message)"
            continue
        }

        # Filter existing shortcuts by type (external or OneLake)
        if ($path.EndsWith('external_shortcuts.csv')) {
            $existing_shortcuts = $existing_shortcuts | Where-Object { $_.target.type -ne 'OneLake' }
        }
        else {
            $existing_shortcuts = $existing_shortcuts | Where-Object { $_.target.type -eq 'OneLake' }
        }

        # Build valid shortcut keys from CSV for this lakehouse (path + name)
        # Using name only is ambiguous because a lakehouse can contain the same shortcut name in multiple paths.
        $valid_shortcut_keys = @{}
        $csv_shortcuts_for_lakehouse = @($shortcuts | Where-Object { $_.TargetLakeHouseName -eq $lakehouse })
        foreach ($csv_shortcut in $csv_shortcuts_for_lakehouse) {
            $csv_shortcut_name = [string]$csv_shortcut.TargetName
            $csv_shortcut_path = [string]$csv_shortcut.TargetPath

            if ([string]::IsNullOrWhiteSpace($csv_shortcut_name) -or [string]::IsNullOrWhiteSpace($csv_shortcut_path)) {
                continue
            }

            $csv_key = "{0}|{1}" -f $csv_shortcut_path.Trim().TrimStart('/'), $csv_shortcut_name.Trim()
            $valid_shortcut_keys[$csv_key] = $true
        }

        # Track processed keys so duplicate API entries don't produce duplicate log lines/deletes.
        $processed_shortcut_keys = @{}

        foreach ($existing_shortcut in $existing_shortcuts) {
            $shortcut_name = $existing_shortcut.name
            $shortcut_path = $existing_shortcut.path
            $shortcut_key = "{0}|{1}" -f ([string]$shortcut_path).Trim().TrimStart('/'), ([string]$shortcut_name).Trim()

            if ($processed_shortcut_keys.ContainsKey($shortcut_key)) {
                continue
            }
            $processed_shortcut_keys[$shortcut_key] = $true

            # If shortcut (path + name) is not in the CSV, delete it
            if (-not $valid_shortcut_keys.ContainsKey($shortcut_key)) {
                Write-Output "Deleting shortcut '$shortcut_name' at path '$shortcut_path' in lakehouse '$lakehouse'."
                $shortcut_path_for_url = ([string]$shortcut_path).Trim().TrimStart('/')
                $delete_url = "https://api.fabric.microsoft.com/v1/workspaces/$workspace_id/items/$lakehouse_id/shortcuts/$shortcut_path_for_url/$shortcut_name"
                try {
                    Invoke-FabricRestMethodWithRetry -Method 'DELETE' -Uri $delete_url -Headers $headers -RefreshHeaders $refresh_headers
                    Write-Output "Successfully deleted shortcut '$shortcut_name'."
                }
                catch {
                    $errors += "Failed to delete shortcut '$shortcut_name' in lakehouse '$lakehouse', workspace '$workspace_name'. Error: $($_.Exception.Message)"
                }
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
    throw "Remove-Shortcuts completed with $($errors.Count) error(s). See above for details."
}

Write-Output "`nRemove-Shortcuts completed successfully."
