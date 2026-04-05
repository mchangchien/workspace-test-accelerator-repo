<#
.SYNOPSIS
    Validates metadata SQL files before deployment using the metadata validation engine.

.DESCRIPTION
    This script runs the metadata SQL validator against all metadata notebooks
    in the workspace. It is designed to be called as a pre-deployment gate in
    CI/CD pipelines (both Azure DevOps and GitHub Actions).

    The validator checks metadata SQL files against the Data Dictionary for
    correctness, completeness, and best practices. It exits with code 1 only
    when errors are found — warnings do NOT cause a failure.

    The Environment parameter controls which datastore configuration notebook
    (e.g., datastore_DEV.Notebook, datastore_QA.Notebook, datastore_PROD.Notebook)
    is used to resolve valid datastore names. Defaults to DEV.

    Exit codes:
        0 = All files passed (may have warnings)
        1 = Validation errors found (deployment should be blocked)

.PARAMETER GitFolderName
    The name of the Git folder containing the workspace artifacts.
    This is used as the --base-dir argument to the validator.

.PARAMETER SourceDirectory
    The root directory containing the source files (typically Build.SourcesDirectory
    or github.workspace). Defaults to the current directory.

.PARAMETER Environment
    The target environment used to resolve the correct datastore configuration notebook.
    Valid values: DEV, QA, PROD. Defaults to DEV.

.EXAMPLE
    # Azure DevOps
    .\Validate-MetadataRecords.ps1 -GitFolderName "dev" -SourceDirectory "$(Build.SourcesDirectory)" -Environment "QA"

.EXAMPLE
    # GitHub Actions
    .\Validate-MetadataRecords.ps1 -GitFolderName "dev" -SourceDirectory "${{ github.workspace }}" -Environment "PROD"

.EXAMPLE
    # Local development (defaults to DEV)
    .\Validate-MetadataRecords.ps1 -GitFolderName "src"
#>

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$GitFolderName,

    [Parameter(Mandatory = $false)]
    [string]$SourceDirectory = (Get-Location).Path,

    [Parameter(Mandatory = $false)]
    [string]$Environment = "DEV"
)

$ErrorActionPreference = "Stop"

Write-Host "=============================================="
Write-Host "Metadata SQL Validation"
Write-Host "=============================================="
Write-Host "   Git Folder: $GitFolderName"
Write-Host "   Source Directory: $SourceDirectory"
Write-Host "   Environment: $Environment"
Write-Host ""

#region Locate Validator
# =====================================================================================
# Find the validation script relative to the source directory
# =====================================================================================
$validatorPath = Join-Path $SourceDirectory ".github/skills/metadata-validation/validate_metadata_sql.py"

if (-not (Test-Path $validatorPath)) {
    Write-Host "❌ Validator script not found at: $validatorPath"
    exit 1
}

Write-Host "   Validator: $validatorPath"
Write-Host ""
#endregion

#region Run Validation
# =====================================================================================
# Execute the Python validator
# The validator exits with code 0 for warnings-only, code 1 for errors
# =====================================================================================
Write-Host "Validating metadata SQL files..."
Write-Host ""

Push-Location $SourceDirectory
try {
    python $validatorPath --base-dir $GitFolderName --environment $Environment
    $exitCode = $LASTEXITCODE
}
finally {
    Pop-Location
}

Write-Host ""
if ($exitCode -eq 0) {
    Write-Host "=============================================="
    Write-Host "✅ Metadata Validation Passed"
    Write-Host "=============================================="
}
else {
    Write-Host "=============================================="
    Write-Host "❌ Metadata Validation Failed (errors found)"
    Write-Host "=============================================="
    throw "Metadata validation failed with $exitCode error(s). Fix the errors above and re-run."
}
#endregion
