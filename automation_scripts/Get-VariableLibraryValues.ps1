<#
.SYNOPSIS
    Reads variables from the Variable Library JSON in the Git folder.

.DESCRIPTION
    Locates the Variable Library (VL_Workspace_Variables.VariableLibrary/variables.json)
    in the Git folder, parses it, and returns requested variables as a hashtable.
    Throws with a clear error if the Variable Library is not found, cannot be parsed,
    or any required variable is missing/empty.

.PARAMETER SourceDirectory
    The root directory containing the source files (typically Build.SourcesDirectory).

.PARAMETER GitFolderName
    The name of the Git folder containing the workspace artifacts (e.g., 'src').

.PARAMETER RequiredVariables
    An array of variable names that must exist and have non-empty values.

.OUTPUTS
    Hashtable mapping variable name to value for all requested variables.

.EXAMPLE
    $vars = & "$PSScriptRoot/Get-VariableLibraryValues.ps1" -SourceDirectory $SourceDirectory -GitFolderName "src" -RequiredVariables @('metadata_warehouse_id')
    $metadataWarehouseId = $vars['metadata_warehouse_id']
#>

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$SourceDirectory,

    [Parameter(Mandatory = $true)]
    [string]$GitFolderName,

    [Parameter(Mandatory = $true)]
    [string[]]$RequiredVariables
)

# Step 1: Look directly in the Git folder (non-recursive)
# Target VL_Workspace_Variables specifically so other Variable Libraries (e.g., VL_Shortcut_Variables) don't cause a multi-match error
$gitFolderPath = Join-Path $SourceDirectory $GitFolderName
$narrowPattern = Join-Path $gitFolderPath "VL_Workspace_Variables.VariableLibrary" "variables.json"
$variableFiles = @(Get-ChildItem -Path $narrowPattern -ErrorAction SilentlyContinue)

# Step 2: If nothing found, search recursively under the Git folder
if ($variableFiles.Count -eq 0) {
    Write-Host "   Variable Library not found at top level of '$GitFolderName', searching recursively..."
    $variableFiles = @(Get-ChildItem -Path $gitFolderPath -Filter "variables.json" -Recurse -ErrorAction SilentlyContinue |
        Where-Object { $_.Directory.Name -eq "VL_Workspace_Variables.VariableLibrary" })
}

# Step 3: If still nothing found, search recursively under the entire source directory
if ($variableFiles.Count -eq 0) {
    Write-Host "   Variable Library not found in '$GitFolderName', searching entire source directory..."
    $variableFiles = @(Get-ChildItem -Path $SourceDirectory -Filter "variables.json" -Recurse -ErrorAction SilentlyContinue |
        Where-Object { $_.Directory.Name -eq "VL_Workspace_Variables.VariableLibrary" })
}

if ($variableFiles.Count -eq 0) {
    throw "Variable Library not found anywhere under '$SourceDirectory'. Ensure the Variable Library (VL_Workspace_Variables.VariableLibrary) exists in the Git folder '$GitFolderName'."
}

if ($variableFiles.Count -gt 1) {
    $paths = ($variableFiles | ForEach-Object { $_.FullName }) -join "`n   - "
    throw "Multiple Variable Libraries found. Expected exactly one, but found $($variableFiles.Count):`n   - $paths`nRemove duplicates so only one Variable Library exists."
}

$variablesJsonPath = $variableFiles[0].FullName
Write-Host "   Found Variable Library: $variablesJsonPath"

try {
    $variablesJson = Get-Content -Path $variablesJsonPath -Raw | ConvertFrom-Json
} catch {
    throw "Failed to parse Variable Library JSON at '$variablesJsonPath': $($_.Exception.Message)"
}

$result = @{}

foreach ($varName in $RequiredVariables) {
    $found = $variablesJson.variables | Where-Object { $_.name -eq $varName } | Select-Object -First 1
    if (-not $found -or [string]::IsNullOrEmpty($found.value)) {
        throw "'$varName' variable not found or empty in Variable Library at '$variablesJsonPath'. Add this variable to the Variable Library."
    }
    $result[$varName] = $found.value
    Write-Host "   $varName = '$($found.value)'"
}

return $result
