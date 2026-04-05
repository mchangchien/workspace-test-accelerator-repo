<#
.SYNOPSIS
    Detect changed files from git diff and output them as JSON arrays for downstream pipeline stages.

.DESCRIPTION
    Uses git diff to find changed files matching a glob pattern between two commits,
    then outputs them as ADO pipeline variables (##vso) or GitHub Actions step outputs ($GITHUB_OUTPUT).
    Supports splitting by dev/qa/prod environment folders or outputting a single list.

    Works with any merge strategy (squash, merge commit, rebase) because it diffs
    between a before/after commit range rather than inspecting a single commit tree.

    This script replaces the inline PowerShell that was duplicated across all
    ADO orchestration pipelines and GH Actions orchestration workflows.

.PARAMETER CommitSha
    The git commit SHA to diff against (e.g., $(Build.SourceVersion) or ${{ github.sha }}).

.PARAMETER BeforeSha
    Optional. The git commit SHA of the branch head before the push. In GitHub Actions,
    pass ${{ github.event.before }}. If omitted, the script falls back to CommitSha~1
    (first parent), which works correctly for squash, merge, and rebase commits.

.PARAMETER FilePattern
    Glob-like pattern to filter changed files (e.g., "workspaces/*/*/*_shortcuts.csv").

.PARAMETER SplitByEnvironment
    When set, filters results into dev/qa/prod buckets and outputs separate variables.
    When not set, outputs a single paths_to_updated_files variable.

.PARAMETER OutputMode
    'ado' for Azure DevOps ##vso variables, 'github' for $GITHUB_OUTPUT file.

.EXAMPLE
    # GitHub Actions with env split (recommended: pass BeforeSha)
    ./Get-UpdatedFilePaths.ps1 -CommitSha "abc123" -BeforeSha "def456" -FilePattern "workspaces/*/*/data_access.csv" -SplitByEnvironment -OutputMode github

.EXAMPLE
    # ADO with env split (BeforeSha omitted, falls back to CommitSha~1)
    ./Get-UpdatedFilePaths.ps1 -CommitSha "abc123" -FilePattern "workspaces/*/*/data_access.csv" -SplitByEnvironment -OutputMode ado

.EXAMPLE
    # ADO without env split (TriggerFullReloads)
    ./Get-UpdatedFilePaths.ps1 -CommitSha "abc123" -FilePattern "data_pipelines/full_reloads/*.csv" -OutputMode ado

.EXAMPLE
    # GitHub Actions with env split
    ./Get-UpdatedFilePaths.ps1 -CommitSha "abc123" -BeforeSha "def456" -FilePattern "workspaces/*/*/workspace_access.csv" -SplitByEnvironment -OutputMode github
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)]
    [string]$CommitSha,

    [Parameter()]
    [string]$BeforeSha,

    [Parameter(Mandatory)]
    [string]$FilePattern,

    [switch]$SplitByEnvironment,

    [Parameter(Mandatory)]
    [ValidateSet('ado', 'github')]
    [string]$OutputMode
)

# Determine the base commit to diff against.
# If BeforeSha is provided (e.g., github.event.before), use it directly.
# Otherwise fall back to the first parent of CommitSha, which works for
# squash merges, regular merge commits, and rebase merges alike.
if ($BeforeSha) {
    $baseRef = $BeforeSha
    Write-Host "Using explicit BeforeSha: $baseRef"
}
else {
    $baseRef = "$CommitSha~1"
    Write-Host "No BeforeSha provided — falling back to first parent: $baseRef"
}

# Get the list of changed files between base and head, forcing result into an array
$paths = @(git diff --name-only $baseRef $CommitSha)

# Filter to only matching files, forcing result into an array
$updated_files = @($paths | Where-Object { $_ -like $FilePattern })

# Log what we found
Write-Host "Found $($updated_files.Count) updated file(s) matching pattern '$FilePattern'"
Write-Host (ConvertTo-Json -InputObject $updated_files -Compress)

# Fail-safe: if the CI/CD pipeline triggered (path filter matched), but git diff
# returned zero matching files, something is unexpected. Fail loudly so the user
# knows to investigate rather than silently succeeding.
if ($updated_files.Count -eq 0) {
    throw ("No changed files found for pattern '$FilePattern' between $baseRef and $CommitSha. " +
           "Verify the commit range is correct and that the expected files were included in this push.")
}

if ($SplitByEnvironment) {
    # Split into dev/qa/prod environment buckets (always output JSON arrays)
    $updated_files_dev  = ConvertTo-Json -InputObject @($updated_files | Where-Object { $_ -like "*/dev/*" })  -Compress
    $updated_files_qa   = ConvertTo-Json -InputObject @($updated_files | Where-Object { $_ -like "*/qa/*" })   -Compress
    $updated_files_prod = ConvertTo-Json -InputObject @($updated_files | Where-Object { $_ -like "*/prod/*" }) -Compress

    Write-Host "Dev:  $updated_files_dev"
    Write-Host "QA:   $updated_files_qa"
    Write-Host "Prod: $updated_files_prod"

    if ($OutputMode -eq 'ado') {
        Write-Host "##vso[task.setvariable variable=dev_paths_to_updated_files;isOutput=true]$updated_files_dev"
        Write-Host "##vso[task.setvariable variable=qa_paths_to_updated_files;isOutput=true]$updated_files_qa"
        Write-Host "##vso[task.setvariable variable=prod_paths_to_updated_files;isOutput=true]$updated_files_prod"
    }
    else {
        "dev_paths_to_updated_files=$updated_files_dev" >> $env:GITHUB_OUTPUT
        "qa_paths_to_updated_files=$updated_files_qa" >> $env:GITHUB_OUTPUT
        "prod_paths_to_updated_files=$updated_files_prod" >> $env:GITHUB_OUTPUT
    }
}
else {
    # Single output (no environment split)
    $updated_files_json = ConvertTo-Json -InputObject @($updated_files) -Compress

    Write-Host "All: $updated_files_json"

    if ($OutputMode -eq 'ado') {
        Write-Host "##vso[task.setvariable variable=paths_to_updated_files;isOutput=true]$updated_files_json"
    }
    else {
        "paths_to_updated_files=$updated_files_json" >> $env:GITHUB_OUTPUT
    }
}
