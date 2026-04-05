<#
.SYNOPSIS
    Deploys custom function notebooks to the lakehouse Files folder.

.DESCRIPTION
    This script handles the deployment of custom notebook .py files including:
    - Scanning metadata SQL files for custom function notebook references
    - Finding the referenced notebooks in src/ by matching .platform displayName
    - Using a manifest file (MD5 hashes) to detect changed/new/orphaned files
    - Copying notebook-content.py files to lakehouse Files/custom_functions/ folder
    - Removing orphaned .py files no longer referenced in metadata

    The deployed .py files are used by instantiate_notebook() for fast production
    loading via IPython run_cell() instead of the notebook API fallback.

    Change detection uses a manifest.json stored alongside the .py files in OneLake.
    On each run, local files are MD5-hashed and compared against the manifest.
    Only changed/new files are uploaded, and orphaned files are deleted.
    This avoids listing all files or downloading them for comparison.

.PARAMETER TargetWorkspaceId
    The GUID of the target workspace.

.PARAMETER GitFolderName
    The name of the Git folder containing the workspace artifacts.

.PARAMETER SourceDirectory
    The root directory containing the source files (typically Build.SourcesDirectory).

.PARAMETER LakehouseName
    Optional override for the lakehouse name. If not specified, reads from the
    Variable Library (metadata_lakehouse_name).

.EXAMPLE
    .\Deploy-CustomNotebooks.ps1 -TargetWorkspaceId "def-456" -GitFolderName "dev" -SourceDirectory "C:\source"
#>

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$TargetWorkspaceId,

    [Parameter(Mandatory = $true)]
    [string]$GitFolderName,

    [Parameter(Mandatory = $true)]
    [string]$SourceDirectory,

    [Parameter(Mandatory = $false)]
    [string]$LakehouseName
)

# Static folder for custom functions - must match CUSTOM_FUNCTIONS_FOLDER in NB_Helper_Functions_3
$TargetFolder = "custom_functions"

$ErrorActionPreference = "Stop"

# Load throttling-aware API wrapper
. "$PSScriptRoot/Invoke-FabricApiWithRetry.ps1"

#region Extract metadata_lakehouse_name from Variable Library
if (-not $LakehouseName) {
    Write-Host "Extracting metadata_lakehouse_name from Variable Library..."
    $vars = & "$PSScriptRoot/Get-VariableLibraryValues.ps1" -SourceDirectory $SourceDirectory -GitFolderName $GitFolderName -RequiredVariables @('metadata_lakehouse_name')
    $LakehouseName = $vars['metadata_lakehouse_name']
    Write-Host ""
}
#endregion

Write-Host "=============================================="
Write-Host "Custom Notebook Deployment"
Write-Host "=============================================="
Write-Host "   Target Workspace: $TargetWorkspaceId"
Write-Host "   Git Folder: $GitFolderName"
Write-Host "   Lakehouse: $LakehouseName"
Write-Host "   Target Folder: Files/$TargetFolder/"
Write-Host ""

#region Token Acquisition
# =====================================================================================
# Acquire tokens for Fabric REST API and OneLake
# =====================================================================================
Write-Host "Acquiring access tokens..."

$accessToken = ConvertFrom-SecureString -SecureString (Get-AzAccessToken -AsSecureString -ResourceURL 'https://api.fabric.microsoft.com/').Token -AsPlainText
$headers = @{
    Authorization  = "Bearer $accessToken"
    'Content-Type' = "application/json"
}

$storageToken = ConvertFrom-SecureString -SecureString (Get-AzAccessToken -AsSecureString -ResourceURL 'https://storage.azure.com/').Token -AsPlainText
$storageHeaders = @{
    Authorization    = "Bearer $storageToken"
    'x-ms-version'   = "2021-06-08"
}
#endregion

#region Lakehouse Discovery
# =====================================================================================
# Discover the target lakehouse and its OneLake path
# =====================================================================================
Write-Host "Discovering lakehouse..."

$getLakehouseUrl = "https://api.fabric.microsoft.com/v1/workspaces/$TargetWorkspaceId/lakehouses"
$allLakehousesDetails = Invoke-FabricRestMethodWithRetry -Uri $getLakehouseUrl -Headers $headers

$lakehouse = $allLakehousesDetails.value | Where-Object { $_.displayName -eq $LakehouseName }

if (-not $lakehouse) {
    throw "Lakehouse '$LakehouseName' not found in workspace. Available: $($allLakehousesDetails.value.displayName -join ', ')"
}

$lakehouseId = $lakehouse.id
$oneLakePath = $lakehouse.properties.oneLakeFilesPath

Write-Host "   Lakehouse ID: $lakehouseId"
Write-Host "   OneLake Path: $oneLakePath"
#endregion

#region Discover Custom Notebooks from Metadata
# =====================================================================================
# Scan metadata SQL files to find referenced custom function notebooks
# =====================================================================================
Write-Host ""
Write-Host "=============================================="
Write-Host "Scanning Metadata for Custom Function Notebooks"
Write-Host "=============================================="

# Find all metadata SQL files
$metadataPath = "$GitFolderName/metadata"
$metadataSqlFiles = git ls-tree -r --name-only HEAD | Where-Object { $_ -like "$metadataPath/*.sql" }

if (-not $metadataSqlFiles) {
    Write-Host "   ℹ️ No metadata SQL files found in $metadataPath"
    Write-Host ""
    Write-Host "=============================================="
    Write-Host "✅ Custom Notebook Deployment Complete (no metadata found)"
    Write-Host "=============================================="
    exit 0
}

# Handle single result
if ($metadataSqlFiles -is [string]) { 
    $metadataSqlFiles = @($metadataSqlFiles) 
}

Write-Host "   Found $($metadataSqlFiles.Count) metadata SQL file(s)"

# Search for custom function notebook references in metadata
# Patterns: custom_transformation_function_notebook, custom_table_ingestion_function_notebook, custom_file_ingestion_function_notebook, custom_staging_function_notebook
$referencedNotebooks = @{}

foreach ($sqlFile in $metadataSqlFiles) {
    $content = Get-Content $sqlFile -Raw -ErrorAction SilentlyContinue
    if (-not $content) { continue }
    
    # Match patterns like: 'custom_transformation_function_notebook', 'NB_My_Custom_Logic'
    # or: 'notebooks_to_run', 'NB_Custom_Foo,NB_Custom_Bar'
    $patterns = @(
        "custom_transformation_function_notebook[^,]*,\s*'([^']+)'"
        "custom_table_ingestion_function_notebook[^,]*,\s*'([^']+)'"
        "custom_file_ingestion_function_notebook[^,]*,\s*'([^']+)'"
        "custom_staging_function_notebook[^,]*,\s*'([^']+)'"
        "notebooks_to_run[^,]*,\s*'([^']+)'"
    )
    
    foreach ($pattern in $patterns) {
        $matches = [regex]::Matches($content, $pattern, [System.Text.RegularExpressions.RegexOptions]::IgnoreCase)
        foreach ($match in $matches) {
            # Handle comma-separated notebook names (e.g., 'NB_Foo,NB_Bar')
            $notebookNames = $match.Groups[1].Value -split ',' | ForEach-Object { $_.Trim() }
            foreach ($nbName in $notebookNames) {
                if ($nbName -and -not $referencedNotebooks.ContainsKey($nbName)) {
                    $referencedNotebooks[$nbName] = $sqlFile
                    Write-Host "      Found: $nbName (in $(Split-Path $sqlFile -Leaf))"
                }
            }
        }
    }
}

if ($referencedNotebooks.Count -eq 0) {
    Write-Host "   ℹ️ No custom function notebooks referenced in metadata"
    Write-Host ""
    Write-Host "=============================================="
    Write-Host "✅ Custom Notebook Deployment Complete (nothing to deploy)"
    Write-Host "=============================================="
    exit 0
}

Write-Host ""
Write-Host "   Total unique notebooks referenced: $($referencedNotebooks.Count)"

#endregion

#region Find Notebooks in Repository
# =====================================================================================
# Find the referenced notebooks by matching .platform displayName
# =====================================================================================
Write-Host ""
Write-Host "=============================================="
Write-Host "Locating Notebooks in Repository"
Write-Host "=============================================="

# Get all .platform files in the Git folder
$platformFiles = git ls-tree -r --name-only HEAD | Where-Object { $_ -like "$GitFolderName/*.Notebook/.platform" }

if (-not $platformFiles) {
    Write-Host "   ⚠️ No notebook .platform files found in src/"
    exit 1
}

# Handle single result
if ($platformFiles -is [string]) { 
    $platformFiles = @($platformFiles) 
}

# Build a map of displayName -> notebook folder path
$notebookMap = @{}
foreach ($platformFile in $platformFiles) {
    $platformContent = Get-Content $platformFile -Raw | ConvertFrom-Json
    $displayName = $platformContent.metadata.displayName
    $notebookFolder = Split-Path $platformFile -Parent
    $notebookMap[$displayName] = $notebookFolder
}

# Find the referenced notebooks and compute MD5 hashes
$notebooksToProcess = @()

foreach ($notebookName in $referencedNotebooks.Keys) {
    if ($notebookMap.ContainsKey($notebookName)) {
        $notebookFolder = $notebookMap[$notebookName]
        $contentFile = Join-Path $notebookFolder "notebook-content.py"
        
        if (Test-Path $contentFile) {
            $fullPath = Resolve-Path $contentFile
            
            # Compute MD5 hash of local file content
            $md5 = [System.Security.Cryptography.MD5]::Create()
            $fileBytes = [System.IO.File]::ReadAllBytes($fullPath)
            $hashBytes = $md5.ComputeHash($fileBytes)
            $localHash = [BitConverter]::ToString($hashBytes).Replace('-', '').ToLowerInvariant()
            $md5.Dispose()
            
            $notebooksToProcess += [PSCustomObject]@{
                Notebook_Name = $notebookName
                Source_Path   = $fullPath
                Target_Name   = "$notebookName.py"
                MD5_Hash      = $localHash
            }
            
            Write-Host "      ✓ $notebookName (MD5: $($localHash.Substring(0,8))...)"
        }
        else {
            Write-Host "      ⚠️ $notebookName - notebook-content.py not found"
        }
    }
    else {
        Write-Host "      ❌ $notebookName - NOT FOUND in repository!"
        Write-Host "         Referenced in: $($referencedNotebooks[$notebookName])"
        Write-Host "         Create the notebook or fix the metadata reference."
    }
}

if ($notebooksToProcess.Count -eq 0) {
    Write-Host ""
    Write-Host "   ⚠️ No matching notebooks found in repository"
    Write-Host ""
    Write-Host "=============================================="
    Write-Host "⚠️ Custom Notebook Deployment Complete (notebooks missing)"
    Write-Host "=============================================="
    exit 1
}
#endregion

#region Download Manifest and Detect Changes
# =====================================================================================
# Download manifest.json from OneLake and compare MD5 hashes to detect changes
# =====================================================================================
Write-Host ""
Write-Host "=============================================="
Write-Host "Checking Deployment Manifest"
Write-Host "=============================================="

# OneLake ADLS Gen2 endpoint
$oneLakeEndpoint = "https://onelake.dfs.fabric.microsoft.com"
$workspaceName = (Invoke-FabricRestMethodWithRetry -Uri "https://api.fabric.microsoft.com/v1/workspaces/$TargetWorkspaceId" -Headers $headers).displayName

$manifestPath = "Files/$TargetFolder/manifest.json"
$manifestUrl = "$oneLakeEndpoint/$workspaceName/$LakehouseName.Lakehouse/$manifestPath"

# Download existing manifest (single API call)
$deployedManifest = @{}
try {
    $manifestContent = Invoke-FabricRestMethodWithRetry -Uri $manifestUrl -Headers $storageHeaders
    
    # Parse manifest: { "files": { "NB_Foo.py": "md5hash", ... } }
    if ($manifestContent -is [string]) {
        $manifestContent = $manifestContent | ConvertFrom-Json
    }
    
    if ($manifestContent.files) {
        foreach ($prop in $manifestContent.files.PSObject.Properties) {
            $deployedManifest[$prop.Name] = $prop.Value
        }
    }
    
    Write-Host "   Downloaded manifest with $($deployedManifest.Count) file(s) tracked"
}
catch {
    if ($_.Exception.Response.StatusCode -eq 404 -or $_.Exception.Response.StatusCode -eq 403) {
        Write-Host "   No existing manifest found (first deployment or folder empty)"
    }
    else {
        Write-Host "   ⚠️ Could not download manifest: $($_.Exception.Message)"
        Write-Host "   Proceeding with full deployment (all files will be uploaded)"
    }
}

# Compare local hashes against manifest to identify changes
Write-Host ""
Write-Host "=============================================="
Write-Host "Identifying Changed Notebooks"
Write-Host "=============================================="

$notebooksToDeploy = @()

foreach ($notebook in $notebooksToProcess) {
    $deployedHash = $deployedManifest[$notebook.Target_Name]
    
    if (-not $deployedHash) {
        $notebooksToDeploy += $notebook
    }
    elseif ($deployedHash -ne $notebook.MD5_Hash) {
        $notebooksToDeploy += $notebook
    }
}

if ($notebooksToDeploy.Count -gt 0) {
    Write-Host "   Found $($notebooksToDeploy.Count) notebook(s) to deploy:"
    foreach ($nb in $notebooksToDeploy) {
        $status = if ($deployedManifest[$nb.Target_Name]) { "updated" } else { "new" }
        Write-Host "      - $($nb.Notebook_Name) ($status)"
    }
}
else {
    Write-Host "   ✅ No changes detected - all notebooks are up to date"
}
#endregion

#region Deploy Notebooks
# =====================================================================================
# Upload changed notebooks to OneLake
# =====================================================================================
if ($notebooksToDeploy -and $notebooksToDeploy.Count -gt 0) {
    Write-Host ""
    Write-Host "=============================================="
    Write-Host "Deploying Custom Notebooks"
    Write-Host "=============================================="
    
    foreach ($notebook in $notebooksToDeploy) {
        $content = Get-Content -Path $notebook.Source_Path -Raw -Encoding UTF8
        $contentBytes = [System.Text.Encoding]::UTF8.GetBytes($content)
        
        # Target path in OneLake
        $targetPath = "Files/$TargetFolder/$($notebook.Target_Name)"
        $uploadUrl = "$oneLakeEndpoint/$workspaceName/$LakehouseName.Lakehouse/$targetPath`?resource=file"
        
        Write-Host "   🔄 Deploying: $($notebook.Notebook_Name)"
        
        try {
            # Create/overwrite file
            $createHeaders = $storageHeaders.Clone()
            $createHeaders['Content-Length'] = 0
            
            $null = Invoke-FabricRestMethodWithRetry -Method 'PUT' -Uri $uploadUrl -Headers $createHeaders
            
            # Append content
            $appendUrl = "$oneLakeEndpoint/$workspaceName/$LakehouseName.Lakehouse/$targetPath`?action=append&position=0"
            $appendHeaders = $storageHeaders.Clone()
            $appendHeaders['Content-Length'] = $contentBytes.Length
            
            $null = Invoke-FabricRestMethodWithRetry -Method 'PATCH' -Uri $appendUrl -Headers $appendHeaders -Body $contentBytes
            
            # Flush to commit
            $flushUrl = "$oneLakeEndpoint/$workspaceName/$LakehouseName.Lakehouse/$targetPath`?action=flush&position=$($contentBytes.Length)"
            $null = Invoke-FabricRestMethodWithRetry -Method 'PATCH' -Uri $flushUrl -Headers $storageHeaders
            
            Write-Host "      ✅ Success -> $targetPath"
        }
        catch {
            Write-Host "      ❌ Failed: $($_.Exception.Message)"
            throw
        }
    }
}
#endregion

#region Cleanup Orphaned Files
# =====================================================================================
# Delete deployed .py files that are no longer referenced in any metadata SQL
# Uses the manifest to identify orphans (no need to list files from OneLake)
# =====================================================================================
Write-Host ""
Write-Host "=============================================="
Write-Host "Cleaning Up Orphaned Custom Functions"
Write-Host "=============================================="

# Build a set of expected target filenames from the notebooks we found in the repo
$expectedFiles = @{}
foreach ($notebook in $notebooksToProcess) {
    $expectedFiles[$notebook.Target_Name] = $true
}

$orphanedFiles = @()

foreach ($manifestFileName in $deployedManifest.Keys) {
    if (-not $expectedFiles.ContainsKey($manifestFileName)) {
        $orphanedFiles += $manifestFileName
    }
}

if ($orphanedFiles.Count -gt 0) {
    Write-Host "   Found $($orphanedFiles.Count) orphaned file(s) to remove:"
    
    foreach ($orphanFile in $orphanedFiles) {
        $deletePath = "Files/$TargetFolder/$orphanFile"
        $deleteUrl = "$oneLakeEndpoint/$workspaceName/$LakehouseName.Lakehouse/$deletePath"
        
        Write-Host "   🗑️ Deleting: $orphanFile"
        
        try {
            $null = Invoke-FabricRestMethodWithRetry -Method 'DELETE' -Uri $deleteUrl -Headers $storageHeaders
            Write-Host "      ✅ Deleted -> $deletePath"
        }
        catch {
            Write-Host "      ⚠️ Failed to delete: $($_.Exception.Message)"
            # Non-fatal - continue with remaining deletions
        }
    }
}
else {
    Write-Host "   ✅ No orphaned files found - all deployed files are referenced in metadata"
}
#endregion

#region Update Manifest
# =====================================================================================
# Build and upload the new manifest reflecting current state
# =====================================================================================
Write-Host ""
Write-Host "=============================================="
Write-Host "Updating Deployment Manifest"
Write-Host "=============================================="

# Build new manifest from all notebooks that should be deployed
$newManifest = @{}
foreach ($notebook in $notebooksToProcess) {
    $newManifest[$notebook.Target_Name] = $notebook.MD5_Hash
}

$manifestJson = @{ files = $newManifest } | ConvertTo-Json -Compress
$manifestBytes = [System.Text.Encoding]::UTF8.GetBytes($manifestJson)

try {
    # Create/overwrite manifest file
    $createManifestUrl = "$oneLakeEndpoint/$workspaceName/$LakehouseName.Lakehouse/$manifestPath`?resource=file"
    $createHeaders = $storageHeaders.Clone()
    $createHeaders['Content-Length'] = 0
    $null = Invoke-FabricRestMethodWithRetry -Method 'PUT' -Uri $createManifestUrl -Headers $createHeaders
    
    # Append content
    $appendManifestUrl = "$oneLakeEndpoint/$workspaceName/$LakehouseName.Lakehouse/$manifestPath`?action=append&position=0"
    $appendHeaders = $storageHeaders.Clone()
    $appendHeaders['Content-Length'] = $manifestBytes.Length
    $null = Invoke-FabricRestMethodWithRetry -Method 'PATCH' -Uri $appendManifestUrl -Headers $appendHeaders -Body $manifestBytes
    
    # Flush to commit
    $flushManifestUrl = "$oneLakeEndpoint/$workspaceName/$LakehouseName.Lakehouse/$manifestPath`?action=flush&position=$($manifestBytes.Length)"
    $null = Invoke-FabricRestMethodWithRetry -Method 'PATCH' -Uri $flushManifestUrl -Headers $storageHeaders
    
    Write-Host "   ✅ Manifest updated ($($newManifest.Count) entries)"
}
catch {
    Write-Host "   ⚠️ Failed to update manifest: $($_.Exception.Message)"
    Write-Host "   Next run will re-deploy all files (safe but slower)"
}
#endregion

Write-Host ""
Write-Host "=============================================="
Write-Host "✅ Custom Notebook Deployment Complete"
Write-Host "=============================================="
Write-Host "   Processed: $($notebooksToProcess.Count) notebook(s)"
Write-Host "   Deployed: $($notebooksToDeploy.Count) notebook(s)"
Write-Host "   Removed: $($orphanedFiles.Count) orphaned file(s)"
Write-Host "   Manifest: $($newManifest.Count) entries"
Write-Host "   Target: $LakehouseName.Lakehouse/Files/$TargetFolder/"
Write-Host ""
