<#
.SYNOPSIS
    Deploys Fabric workspace artifacts and replaces environment-specific IDs.

.DESCRIPTION
    This script handles the deployment of Fabric workspace artifacts and environment-specific
    ID replacements. When DeployWorkspace is true, it performs full deployment:
    - Lakehouse, Warehouse, Eventhouse, and MirroredDatabase artifacts (Phase 1)
    - Notebook, DataPipeline, Report, SemanticModel, VariableLibrary, etc. (Phases 2-4)

    Regardless of DeployWorkspace, it always replaces source workspace IDs with target IDs:
    - Lakehouse IDs and SQL Endpoint IDs
    - Warehouse IDs and Connection Strings
    - Workspace Names and IDs
    - Notebook IDs
    - Environment IDs

    When DeployWorkspace is false (e.g., only deploying metadata or custom notebooks),
    the script skips Fabric CI/CD deployment phases but still performs all ID replacements.
    If target artifacts don't exist, the script fails with an error indicating that a full
    workspace deployment is required first.

.PARAMETER DevWorkspaceId
    The GUID of the development (source) workspace.

.PARAMETER TargetWorkspaceId
    The GUID of the target workspace to deploy to.

.PARAMETER GitFolderName
    The name of the Git folder containing the workspace artifacts.

.PARAMETER Environment
    The target environment name (e.g., 'QA', 'Prod').

.PARAMETER SourceDirectory
    The root directory containing the source files (typically Build.SourcesDirectory).

.PARAMETER DeployDacpacs
    Whether to deploy DACPAC files to Fabric Warehouse. Default: true.

.PARAMETER DeployWorkspace
    Whether to deploy workspace artifacts via Fabric CI/CD. When false, only ID replacements
    run. Default: true.

.PARAMETER ExportMappingsPath
    Optional path to export a JSON file containing all source-to-target ID mappings.
    Used by downstream test workflows to apply replacements without redundant API calls.

.PARAMETER SkipIdReplacement
    When set, skips all Fabric API calls for ID discovery and all ID replacement logic.
    Use for same-workspace deployments (e.g., dev branch → dev workspace) where source
    and target IDs are identical. Deployment phases (fabric-cicd) still run normally.

.EXAMPLE
    .\Deploy-WorkspaceArtifacts.ps1 -DevWorkspaceId "abc-123" -TargetWorkspaceId "def-456" -GitFolderName "dev" -Environment "QA" -SourceDirectory "C:\source"

.EXAMPLE
    .\Deploy-WorkspaceArtifacts.ps1 -DevWorkspaceId "abc-123" -TargetWorkspaceId "def-456" -GitFolderName "dev" -Environment "QA" -SourceDirectory "C:\source" -DeployWorkspace $false

.EXAMPLE
    .\Deploy-WorkspaceArtifacts.ps1 -DevWorkspaceId "abc-123" -TargetWorkspaceId "def-456" -GitFolderName "dev" -Environment "QA" -SourceDirectory "C:\source" -ExportMappingsPath "C:\output\mappings.json"
#>

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$DevWorkspaceId,

    [Parameter(Mandatory = $true)]
    [string]$TargetWorkspaceId,

    [Parameter(Mandatory = $true)]
    [string]$GitFolderName,

    [Parameter(Mandatory = $true)]
    [string]$Environment,

    [Parameter(Mandatory = $true)]
    [string]$SourceDirectory,

    [Parameter(Mandatory = $false)]
    [bool]$DeployDacpacs = $true,

    [Parameter(Mandatory = $false)]
    [bool]$DeployWorkspace = $true,

    [Parameter(Mandatory = $false)]
    [string]$ExportMappingsPath = "",

    [Parameter(Mandatory = $false)]
    [switch]$SkipIdReplacement
)

$ErrorActionPreference = "Stop"

# Load throttling-aware API wrapper
. "$PSScriptRoot/Invoke-FabricApiWithRetry.ps1"

#region Helper Functions

# Token acquisition via Azure CLI + headers for Fabric API
function Get-FabricHeaders {
    $tokenResponse = az account get-access-token --resource "https://api.fabric.microsoft.com" | ConvertFrom-Json
    return @{
        Authorization  = "Bearer $($tokenResponse.accessToken)"
        'Content-Type' = "application/json"
    }
}

# Acquire initial headers and define a refresh scriptblock for retry-on-throttle
$headers = Get-FabricHeaders
$refreshHeaders = { Get-FabricHeaders }

function Replace-IdsInFiles {
    <#
    .SYNOPSIS
        Replaces source IDs with target IDs in all files under the specified path.
    #>
    param(
        [string]$Path,
        [string]$SourceId,
        [string]$TargetId,
        [string]$Description
    )
    
    Get-ChildItem -Path $Path -Recurse -File -Exclude "*.yml" | ForEach-Object {
        $filePath = $_.FullName
        $relativePath = $filePath.Replace("$SourceDirectory/", "").Replace("$SourceDirectory\", "")
        $content = Get-Content -Path $filePath -Raw
        if ($content -match $SourceId) {
            $updatedContent = $content.Replace($SourceId, $TargetId)
            Set-Content -Path $filePath -Value $updatedContent -NoNewline -Encoding UTF8
            Write-Host "      ✅ Updated: $relativePath"
        }
    }
}
#endregion

#region Main Script
Write-Host "=============================================="
Write-Host "Fabric Workspace Artifact Deployment"
Write-Host "=============================================="
Write-Host "   Source Workspace: $DevWorkspaceId"
Write-Host "   Target Workspace: $TargetWorkspaceId"
Write-Host "   Environment: $Environment"
Write-Host "   Git Folder: $GitFolderName"
Write-Host "   Deploy Workspace: $DeployWorkspace"
Write-Host "   Deploy DACPACs: $DeployDacpacs"
Write-Host "   Skip ID Replacement: $SkipIdReplacement"
Write-Host ""

if (-not $DeployWorkspace) {
    Write-Host "=============================================="
    Write-Host "⚠️  WORKSPACE DEPLOYMENT DISABLED"
    Write-Host "=============================================="
    Write-Host "   Fabric CI/CD deployments (Phases 1-4) will be SKIPPED."
    Write-Host "   Only environment-specific ID replacements will run."
    Write-Host "   Target workspace must already contain deployed artifacts."
    Write-Host ""
}

if ($SkipIdReplacement) {
    Write-Host "=============================================="
    Write-Host "⏭️  ID REPLACEMENT SKIPPED (same-workspace deployment)"
    Write-Host "=============================================="
    Write-Host "   Source and target are the same workspace — no ID changes needed."
    Write-Host "   Fabric CI/CD deployment phases will still run."
    Write-Host ""
}

$BaseUrl = "https://api.fabric.microsoft.com/v1"

if (-not $SkipIdReplacement) {
# Retrieve workspace details
Write-Host "Retrieving workspace details..."
$devWorkspaceDetails = Invoke-FabricRestMethodWithRetry -Uri "$BaseUrl/workspaces/$DevWorkspaceId" -Headers $headers -RefreshHeaders $refreshHeaders
$devWorkspaceName = $devWorkspaceDetails.displayName

$targetWorkspaceDetails = Invoke-FabricRestMethodWithRetry -Uri "$BaseUrl/workspaces/$TargetWorkspaceId" -Headers $headers -RefreshHeaders $refreshHeaders
$targetWorkspaceName = $targetWorkspaceDetails.displayName

Write-Host "   Source: $devWorkspaceName"
Write-Host "   Target: $targetWorkspaceName"
Write-Host ""
} # end: not SkipIdReplacement — workspace details

if ($DeployWorkspace) {
    # Update workspace_cicd.py with target workspace details
    Write-Host "Configuring deployment scripts..."
    $cicdScriptPath = "$SourceDirectory/workspace_cicd/workspace_cicd.py"
    (Get-Content $cicdScriptPath) -Replace 'INSERT_WORKSPACEID', $TargetWorkspaceId | Set-Content $cicdScriptPath
    (Get-Content $cicdScriptPath) -Replace 'INSERT_ENVIRONMENT', $Environment | Set-Content $cicdScriptPath
    (Get-Content $cicdScriptPath) -Replace 'INSERT_GITFOLDERNAME', $GitFolderName | Set-Content $cicdScriptPath

    # Create deployment script variants from the base script (BEFORE modifying the base)
    # 1. Database artifacts (Lakehouse, Warehouse, etc.)
    $itemsInScopeDatabase = '["Lakehouse", "Warehouse", "Eventhouse", "KQLDatabase", "MirroredDatabase", "SQLDatabase"]'
    (Get-Content $cicdScriptPath) -Replace '"INSERT_ITEMS_IN_SCOPE"', $itemsInScopeDatabase | Set-Content "$SourceDirectory/workspace_cicd/workspace_cicd_database.py"

    # 2. Notebooks and Environments (deployed before Variable Library to get their IDs)
    $itemsInScopeNotebooks = '["Notebook", "Environment"]'
    (Get-Content $cicdScriptPath) -Replace '"INSERT_ITEMS_IN_SCOPE"', $itemsInScopeNotebooks | Set-Content "$SourceDirectory/workspace_cicd/workspace_cicd_notebooks.py"

    # 3. All other artifacts (excluding database artifacts, Notebook, and Environment which are deployed separately)
    $itemsInScopeOther = '["DataPipeline", "Report", "SemanticModel", "VariableLibrary", "CopyJob", "KQLQueryset", "Reflex", "Eventstream", "KQLDashboard", "Dataflow", "GraphQLApi", "ApacheAirflowJob", "MountedDataFactory", "DataAgent", "UserDataFunction", "MLExperiment", "SparkJobDefinition"]'
    (Get-Content $cicdScriptPath) -Replace '"INSERT_ITEMS_IN_SCOPE"', $itemsInScopeOther | Set-Content $cicdScriptPath
}

if (-not $SkipIdReplacement) {
# Retrieve source warehouse details (needed for later replacements)
$sourceWarehouseDetails = (Invoke-FabricRestMethodWithRetry -Uri "$BaseUrl/workspaces/$DevWorkspaceId/warehouses" -Headers $headers -RefreshHeaders $refreshHeaders).value
} # end: not SkipIdReplacement — source warehouse details

# =====================================================================================
# PHASE 1: Deploy database artifacts (Lakehouse, Warehouse, Eventhouse, MirroredDatabase)
# =====================================================================================
if ($DeployWorkspace) {
    Write-Host ""
    Write-Host "=============================================="
    Write-Host "Phase 1: Deploying Database Artifacts"
    Write-Host "=============================================="
    python -u "$SourceDirectory/workspace_cicd/workspace_cicd_database.py"
    if ($LASTEXITCODE -ne 0) {
        throw "Phase 1 failed: Database artifact deployment returned exit code $LASTEXITCODE"
    }
}
else {
    Write-Host ""
    Write-Host "=============================================="
    Write-Host "⚠️  Phase 1: SKIPPED (Deploy Workspace is disabled)"
    Write-Host "=============================================="
}

if (-not $SkipIdReplacement) {
# =====================================================================================
# LAKEHOUSE ID REPLACEMENT
# =====================================================================================
Write-Host ""
Write-Host "=============================================="
Write-Host "Replacing Lakehouse IDs"
Write-Host "=============================================="

$targetLakehouseDetails = (Invoke-FabricRestMethodWithRetry -Uri "$BaseUrl/workspaces/$TargetWorkspaceId/lakehouses" -Headers $headers -RefreshHeaders $refreshHeaders).value | 
    Select-Object id, displayName, @{Name = "SQLEndpointId"; Expression = { $_.properties.sqlEndpointProperties.id } }

if ($null -eq $targetLakehouseDetails) {
    if ($DeployWorkspace) {
        throw "Target lakehouse details are null. Ensure the Phase 1 database deployment succeeded."
    }
    $targetLakehouseDetails = @()
}

Write-Host "Found $($targetLakehouseDetails.Count) lakehouse(s) in target workspace"

$sourceLakehouseDetails = (Invoke-FabricRestMethodWithRetry -Uri "$BaseUrl/workspaces/$DevWorkspaceId/lakehouses" -Headers $headers -RefreshHeaders $refreshHeaders).value | 
    Select-Object id, displayName, @{Name = "SQLEndpointId"; Expression = { $_.properties.sqlEndpointProperties.id } }

$artifactPath = "$SourceDirectory/$GitFolderName/"

# Warn about source lakehouses missing from target when workspace deployment is disabled
if (-not $DeployWorkspace) {
    foreach ($sourceLH in $sourceLakehouseDetails) {
        if ($sourceLH.displayName.contains("StagingLakehouseForDataflows")) { continue }
        $matchingTarget = $targetLakehouseDetails | Where-Object { $_.displayName -eq $sourceLH.displayName }
        if ($null -eq $matchingTarget) {
            Write-Warning "Lakehouse '$($sourceLH.displayName)' exists in the source workspace but not in the target workspace. Its ID will not be replaced. If this is unexpected, run a full workspace deployment first."
        }
    }
}

foreach ($item in $targetLakehouseDetails) {
    $Name = $item.displayName
    
    if ($Name.contains("StagingLakehouseForDataflows")) {
        Write-Host "   ⏭️ Skipping: StagingLakehouseForDataflows"
        continue
    }
    
    $sourceLakehouse = $sourceLakehouseDetails | Where-Object { $_.displayName -eq $Name }
    
    if ($null -eq $sourceLakehouse) {
        Write-Host "   ⚠️ No source lakehouse found for: $Name - skipping"
        continue
    }
    
    $targetLakehouseId = $item.id
    $sourceLakehouseId = $sourceLakehouse.id
    
    if ($sourceLakehouseId -eq $targetLakehouseId) {
        Write-Host "   ⏭️ Lakehouse IDs already match for: $Name"
    }
    else {
        Write-Host "   🔄 Replacing lakehouse ID for: $Name"
        Write-Host "      Source: $sourceLakehouseId → Target: $targetLakehouseId"
        Replace-IdsInFiles -Path $artifactPath -SourceId $sourceLakehouseId -TargetId $targetLakehouseId -Description "lakehouse ID"
    }
    
    $targetSqlEndpointId = $item.SQLEndpointId
    $sourceSqlEndpointId = $sourceLakehouse.SQLEndpointId
    
    if ($sourceSqlEndpointId -eq $targetSqlEndpointId) {
        Write-Host "   ⏭️ SQL Endpoint IDs already match for: $Name"
    }
    else {
        Write-Host "   🔄 Replacing SQL Endpoint ID for: $Name"
        Write-Host "      Source: $sourceSqlEndpointId → Target: $targetSqlEndpointId"
        Replace-IdsInFiles -Path $artifactPath -SourceId $sourceSqlEndpointId -TargetId $targetSqlEndpointId -Description "SQL endpoint ID"
    }
}

Write-Host ""
Write-Host "✅ Lakehouse ID replacement complete"
Write-Host "=============================================="

# =====================================================================================
# WAREHOUSE ID REPLACEMENT
# =====================================================================================
Write-Host ""
Write-Host "=============================================="
Write-Host "Replacing Warehouse IDs and Connection Strings"
Write-Host "=============================================="

$targetWarehouseDetails = (Invoke-FabricRestMethodWithRetry -Uri "$BaseUrl/workspaces/$TargetWorkspaceId/warehouses" -Headers $headers -RefreshHeaders $refreshHeaders).value

if ($null -eq $targetWarehouseDetails) {
    if ($DeployWorkspace) {
        throw "Target warehouse details are null. Ensure the Phase 1 database deployment succeeded."
    }
    $targetWarehouseDetails = @()
}

Write-Host "Found $($targetWarehouseDetails.Count) warehouse(s) in target workspace"

# Warn about source warehouses missing from target when workspace deployment is disabled
if (-not $DeployWorkspace) {
    foreach ($sourceWH in $sourceWarehouseDetails) {
        if ($sourceWH.displayName.contains("StagingWarehouseForDataflows")) { continue }
        $matchingTarget = $targetWarehouseDetails | Where-Object { $_.displayName -eq $sourceWH.displayName }
        if ($null -eq $matchingTarget) {
            Write-Warning "Warehouse '$($sourceWH.displayName)' exists in the source workspace but not in the target workspace. Its ID will not be replaced. If this is unexpected, run a full workspace deployment first."
        }
    }
}

foreach ($item in $targetWarehouseDetails) {
    $Name = $item.displayName
    
    if ($Name.contains("StagingWarehouseForDataflows")) {
        Write-Host "   ⏭️ Skipping: StagingWarehouseForDataflows"
        continue
    }
    
    $sourceWarehouse = $sourceWarehouseDetails | Where-Object { $_.displayName -eq $Name }
    
    if ($null -eq $sourceWarehouse) {
        Write-Host "   ⚠️ No source warehouse found for: $Name - skipping"
        continue
    }
    
    $targetWarehouseId = $item.id
    $sourceWarehouseId = $sourceWarehouse.id
    $targetConnectionString = $item.properties.connectionString
    $sourceConnectionString = $sourceWarehouse.properties.connectionString
    
    if ($sourceWarehouseId -eq $targetWarehouseId) {
        Write-Host "   ⏭️ Warehouse IDs already match for: $Name"
    }
    else {
        Write-Host "   🔄 Replacing warehouse ID for: $Name"
        Write-Host "      Source: $sourceWarehouseId → Target: $targetWarehouseId"
        
        Get-ChildItem -Path $artifactPath -Recurse -File -Exclude "*.yml" | ForEach-Object {
            $filePath = $_.FullName
            $relativePath = $filePath.Replace("$SourceDirectory/", "").Replace("$SourceDirectory\", "")
            $content = Get-Content -Path $filePath -Raw
            if ($content -match $sourceWarehouseId) {
                $updatedContent = $content -replace $sourceWarehouseId, $targetWarehouseId
                Set-Content -Path $filePath -Value $updatedContent -NoNewline -Encoding UTF8
                Write-Host "      ✅ Updated: $relativePath"
            }
        }
    }
    
    if ($sourceConnectionString -eq $targetConnectionString) {
        Write-Host "   ⏭️ Connection strings already match for: $Name"
    }
    else {
        Write-Host "   🔄 Replacing connection string for: $Name"
        Write-Host "      Source: $sourceConnectionString"
        Write-Host "      Target: $targetConnectionString"
        
        Get-ChildItem -Path $artifactPath -Recurse -File -Exclude "*.yml" | ForEach-Object {
            $filePath = $_.FullName
            $relativePath = $filePath.Replace("$SourceDirectory/", "").Replace("$SourceDirectory\", "")
            $content = Get-Content -Path $filePath -Raw
            if ($content -match [regex]::Escape($sourceConnectionString)) {
                $updatedContent = $content -replace [regex]::Escape($sourceConnectionString), $targetConnectionString
                Set-Content -Path $filePath -Value $updatedContent -NoNewline -Encoding UTF8
                Write-Host "      ✅ Updated: $relativePath"
            }
        }
    }
}

Write-Host ""
Write-Host "✅ Warehouse ID replacement complete"
Write-Host "=============================================="

# =====================================================================================
# WORKSPACE NAME/ID REPLACEMENT
# =====================================================================================
Write-Host ""
Write-Host "=============================================="
Write-Host "Replacing Workspace Name and ID"
Write-Host "=============================================="
Write-Host "   Source workspace: $devWorkspaceName ($DevWorkspaceId)"
Write-Host "   Target workspace: $targetWorkspaceName ($TargetWorkspaceId)"

Get-ChildItem -Path $artifactPath -Recurse -File -Exclude "*.yml" | ForEach-Object {
    $filePath = $_.FullName
    $relativePath = $filePath.Replace("$SourceDirectory/", "").Replace("$SourceDirectory\", "")
    $content = Get-Content -Path $filePath -Raw
    $originalContent = $content
    
    # Replace Power BI connection string
    $content = $content -replace "powerbi://api.powerbi.com/v1.0/myorg/$devWorkspaceName", "powerbi://api.powerbi.com/v1.0/myorg/$targetWorkspaceName"
    
    # Replace workspace name in quotes
    $devWorkspaceNameReplace = '"' + $devWorkspaceName + '"'
    $targetWorkspaceNameReplace = '"' + $targetWorkspaceName + '"'
    $content = $content -replace $devWorkspaceNameReplace, $targetWorkspaceNameReplace
    
    # Replace workspace id
    $content = $content -replace $DevWorkspaceId, $TargetWorkspaceId
    
    if ($content -ne $originalContent) {
        Set-Content -Path $filePath -Value $content -NoNewline -Encoding UTF8
        Write-Host "   ✅ Updated: $relativePath"
    }
}

Write-Host ""
Write-Host "✅ Workspace name/ID replacement complete"
Write-Host "=============================================="
} # end: not SkipIdReplacement — lakehouse/warehouse/workspace replacements

# =====================================================================================
# PHASE 2: Deploy Notebooks and Environments (before Variable Library to get their IDs)
# =====================================================================================
if ($DeployWorkspace) {
    Write-Host ""
    Write-Host "=============================================="
    Write-Host "Phase 2: Deploying Notebooks and Environments to Target Workspace"
    Write-Host "=============================================="
    python -u "$SourceDirectory/workspace_cicd/workspace_cicd_notebooks.py"
    if ($LASTEXITCODE -ne 0) {
        throw "Phase 2 failed: Notebook and Environment deployment returned exit code $LASTEXITCODE"
    }
    Write-Host "✅ Notebook and Environment deployment complete"
    Write-Host "=============================================="
}
else {
    Write-Host ""
    Write-Host "=============================================="
    Write-Host "⚠️  Phase 2: SKIPPED (Deploy Workspace is disabled)"
    Write-Host "=============================================="
}

# =====================================================================================
# PHASE 3: Deploy DACPACs to Fabric Warehouse
# =====================================================================================
if ($DeployWorkspace -and $DeployDacpacs) {
    Write-Host ""
    Write-Host "=============================================="
    Write-Host "Phase 3: Deploying DACPACs to Fabric Warehouse"
    Write-Host "=============================================="

    # Get SQL access token
    $sqlToken = (az account get-access-token --resource "https://database.windows.net" | ConvertFrom-Json).accessToken

    # Get warehouse details from target workspace
    $warehousesUrl = "$BaseUrl/workspaces/$TargetWorkspaceId/warehouses"
    $warehousesResponse = Invoke-FabricRestMethodWithRetry -Uri $warehousesUrl -Headers $headers -RefreshHeaders $refreshHeaders
    $warehouses = $warehousesResponse.value

    if (-not $warehouses -or $warehouses.Count -eq 0) {
        throw "No warehouses found in workspace $TargetWorkspaceId"
    }

    Write-Host "Found $($warehouses.Count) warehouse(s) in target workspace"

    # Get list of DACPAC files
    $dacpacPath = "$SourceDirectory/Dacpacs"
    $dacpacFiles = Get-ChildItem -Path $dacpacPath -Filter "*.dacpac" -File -ErrorAction SilentlyContinue

    if (-not $dacpacFiles -or $dacpacFiles.Count -eq 0) {
        Write-Host "⚠️ No DACPAC files found in $dacpacPath - skipping DACPAC deployment"
    }
    else {
        Write-Host "Found $($dacpacFiles.Count) DACPAC file(s) to deploy"
        
        # Deploy each DACPAC to matching warehouse
        foreach ($dacpac in $dacpacFiles) {
            $warehouseName = [System.IO.Path]::GetFileNameWithoutExtension($dacpac.Name)
            
            # Skip staging warehouses
            if ($warehouseName -like "*StagingWarehouse*") {
                Write-Host "   ⏭️ Skipping staging warehouse: $warehouseName"
                continue
            }
            
            # Find matching warehouse in target workspace
            $targetWarehouse = $warehouses | Where-Object { $_.displayName -eq $warehouseName }
            
            if (-not $targetWarehouse) {
                Write-Host "   ⚠️ No matching warehouse found for $warehouseName - skipping"
                continue
            }
            
            $connectionString = $targetWarehouse.properties.connectionString
            Write-Host ""
            Write-Host "   🔄 Deploying: $($dacpac.Name)"
            Write-Host "      Target: $warehouseName"
            Write-Host "      Endpoint: $connectionString"
            
            Write-Host "      Running sqlpackage..."
            
            sqlpackage /at:$sqlToken /Action:Publish /SourceFile:"$($dacpac.FullName)" /TargetConnectionString:"Server=tcp:$connectionString,1433;Initial Catalog=$warehouseName;MultipleActiveResultSets=False;Encrypt=True;TrustServerCertificate=False;Connection Timeout=30;" /p:ExcludeObjectTypes="Users;Permissions;RoleMembership"
            
            if ($LASTEXITCODE -ne 0) {
                throw "DACPAC deployment failed for $warehouseName"
            }
            
            Write-Host "      ✅ Successfully deployed $warehouseName"
        }
    }

    Write-Host ""
    Write-Host "✅ DACPAC Deployment Complete"
    Write-Host "=============================================="
}
else {
    Write-Host ""
    Write-Host "=============================================="
    if (-not $DeployWorkspace) {
        Write-Host "⚠️  Phase 3: DACPAC Deployment SKIPPED (Deploy Workspace is disabled)"
    }
    else {
        Write-Host "Phase 3: DACPAC Deployment SKIPPED (disabled via parameter)"
    }
    Write-Host "=============================================="
}

if (-not $SkipIdReplacement) {
# =====================================================================================
# NOTEBOOK ID REPLACEMENT: Update Variable Library with target workspace notebook IDs
# =====================================================================================
Write-Host ""
Write-Host "=============================================="
Write-Host "Replacing Notebook IDs in Variable Library"
Write-Host "=============================================="

# Get notebooks from source (dev) workspace
$sourceNotebooks = (Invoke-FabricRestMethodWithRetry -Uri "$BaseUrl/workspaces/$DevWorkspaceId/notebooks" -Headers $headers -RefreshHeaders $refreshHeaders).value | 
    Select-Object id, displayName

# Get notebooks from target workspace
$targetNotebooks = (Invoke-FabricRestMethodWithRetry -Uri "$BaseUrl/workspaces/$TargetWorkspaceId/notebooks" -Headers $headers -RefreshHeaders $refreshHeaders).value | 
    Select-Object id, displayName

if ($null -eq $targetNotebooks) { $targetNotebooks = @() }
if ($null -eq $sourceNotebooks) { $sourceNotebooks = @() }

Write-Host "Found $($targetNotebooks.Count) notebook(s) in target workspace"

# Warn about source notebooks missing from target when workspace deployment is disabled
if (-not $DeployWorkspace) {
    foreach ($srcNB in $sourceNotebooks) {
        $matchingTarget = $targetNotebooks | Where-Object { $_.displayName -eq $srcNB.displayName }
        if ($null -eq $matchingTarget) {
            Write-Warning "Notebook '$($srcNB.displayName)' exists in the source workspace but not in the target workspace. Its ID will not be replaced. If this is unexpected, run a full workspace deployment first."
        }
    }
}

if ($targetNotebooks.Count -eq 0) {
    Write-Host "⚠️ No notebooks found in either workspace. Skipping notebook ID replacement."
}
else {
    foreach ($targetNotebook in $targetNotebooks) {
        $notebookName = $targetNotebook.displayName
        $targetNotebookId = $targetNotebook.id
        
        # Find matching notebook in source workspace
        $sourceNotebook = $sourceNotebooks | Where-Object { $_.displayName -eq $notebookName }
        
        if ($null -eq $sourceNotebook) {
            Write-Host "   ⚠️ No source notebook found for: $notebookName - skipping"
            continue
        }
        
        $sourceNotebookId = $sourceNotebook.id
        
        if ($sourceNotebookId -eq $targetNotebookId) {
            Write-Host "   ⏭️ Notebook IDs already match for: $notebookName"
            continue
        }
        
        Write-Host "   🔄 Replacing notebook ID for: $notebookName"
        Write-Host "      Source: $sourceNotebookId → Target: $targetNotebookId"
        
        # Replace notebook ID in all files (including Variable Library)
        Get-ChildItem -Path $artifactPath -Recurse -File -Exclude "*.yml" | ForEach-Object {
            $filePath = $_.FullName
            $relativePath = $filePath.Replace("$SourceDirectory/", "").Replace("$SourceDirectory\", "")
            $content = Get-Content -Path $filePath -Raw
            if ($content -match $sourceNotebookId) {
                $updatedContent = $content.Replace($sourceNotebookId, $targetNotebookId)
                Set-Content -Path $filePath -Value $updatedContent -NoNewline -Encoding UTF8
                Write-Host "      ✅ Updated: $relativePath"
            }
        }
    }
    
    Write-Host ""
    Write-Host "✅ Notebook ID replacement complete"
}

Write-Host "=============================================="

# =====================================================================================
# ENVIRONMENT ID REPLACEMENT: Update Variable Library with target workspace environment IDs
# =====================================================================================
Write-Host ""
Write-Host "=============================================="
Write-Host "Replacing Environment IDs in Variable Library"
Write-Host "=============================================="

# Get environments from source (dev) workspace
$sourceEnvironments = (Invoke-FabricRestMethodWithRetry -Uri "$BaseUrl/workspaces/$DevWorkspaceId/environments" -Headers $headers -RefreshHeaders $refreshHeaders).value | 
    Select-Object id, displayName

# Get environments from target workspace
$targetEnvironments = (Invoke-FabricRestMethodWithRetry -Uri "$BaseUrl/workspaces/$TargetWorkspaceId/environments" -Headers $headers -RefreshHeaders $refreshHeaders).value | 
    Select-Object id, displayName

if ($null -eq $targetEnvironments) { $targetEnvironments = @() }
if ($null -eq $sourceEnvironments) { $sourceEnvironments = @() }

Write-Host "Found $($targetEnvironments.Count) environment(s) in target workspace"

# Warn about source environments missing from target when workspace deployment is disabled
if (-not $DeployWorkspace) {
    foreach ($srcEnv in $sourceEnvironments) {
        $matchingTarget = $targetEnvironments | Where-Object { $_.displayName -eq $srcEnv.displayName }
        if ($null -eq $matchingTarget) {
            Write-Warning "Environment '$($srcEnv.displayName)' exists in the source workspace but not in the target workspace. Its ID will not be replaced. If this is unexpected, run a full workspace deployment first."
        }
    }
}

if ($targetEnvironments.Count -eq 0) {
    Write-Host "⚠️ No environments found in either workspace. Skipping environment ID replacement."
}
else {
    foreach ($targetEnvironment in $targetEnvironments) {
        $environmentName = $targetEnvironment.displayName
        $targetEnvironmentId = $targetEnvironment.id
        
        # Find matching environment in source workspace
        $sourceEnvironment = $sourceEnvironments | Where-Object { $_.displayName -eq $environmentName }
        
        if ($null -eq $sourceEnvironment) {
            Write-Host "   ⚠️ No source environment found for: $environmentName - skipping"
            continue
        }
        
        $sourceEnvironmentId = $sourceEnvironment.id
        
        if ($sourceEnvironmentId -eq $targetEnvironmentId) {
            Write-Host "   ⏭️ Environment IDs already match for: $environmentName"
            continue
        }
        
        Write-Host "   🔄 Replacing environment ID for: $environmentName"
        Write-Host "      Source: $sourceEnvironmentId → Target: $targetEnvironmentId"
        
        # Replace environment ID in all files (including Variable Library)
        Get-ChildItem -Path $artifactPath -Recurse -File -Exclude "*.yml" | ForEach-Object {
            $filePath = $_.FullName
            $relativePath = $filePath.Replace("$SourceDirectory/", "").Replace("$SourceDirectory\", "")
            $content = Get-Content -Path $filePath -Raw
            if ($content -match $sourceEnvironmentId) {
                $updatedContent = $content.Replace($sourceEnvironmentId, $targetEnvironmentId)
                Set-Content -Path $filePath -Value $updatedContent -NoNewline -Encoding UTF8
                Write-Host "      ✅ Updated: $relativePath"
            }
        }
    }
    
    Write-Host ""
    Write-Host "✅ Environment ID replacement complete"
}

Write-Host "=============================================="
} # end: not SkipIdReplacement — notebook/environment replacements

# =====================================================================================
# PHASE 4: Deploy remaining artifacts (including Variable Library with updated IDs)
# =====================================================================================
if ($DeployWorkspace) {
    Write-Host ""
    Write-Host "=============================================="
    Write-Host "Phase 4: Deploying Remaining Artifacts"
    Write-Host "=============================================="
    python -u "$SourceDirectory/workspace_cicd/workspace_cicd.py"
    if ($LASTEXITCODE -ne 0) {
        throw "Phase 4 failed: Remaining artifact deployment returned exit code $LASTEXITCODE"
    }
}
else {
    Write-Host ""
    Write-Host "=============================================="
    Write-Host "⚠️  Phase 4: SKIPPED (Deploy Workspace is disabled)"
    Write-Host "=============================================="
}

# =====================================================================================
# EXPORT ID MAPPINGS (for downstream test workflows to reuse without API calls)
# =====================================================================================
if ($ExportMappingsPath -and -not $SkipIdReplacement) {
    Write-Host ""
    Write-Host "=============================================="
    Write-Host "Exporting ID Mappings"
    Write-Host "=============================================="
    
    $idMappings = [System.Collections.ArrayList]::new()
    
    # Workspace-level mappings
    if ($DevWorkspaceId -ne $TargetWorkspaceId) {
        [void]$idMappings.Add(@{ source = $DevWorkspaceId; target = $TargetWorkspaceId; type = "workspace-id"; name = "Workspace ID" })
    }
    if ($devWorkspaceName -ne $targetWorkspaceName) {
        [void]$idMappings.Add(@{ source = "powerbi://api.powerbi.com/v1.0/myorg/$devWorkspaceName"; target = "powerbi://api.powerbi.com/v1.0/myorg/$targetWorkspaceName"; type = "workspace-pbi-url"; name = "Power BI Connection" })
        $quotedSource = '"' + $devWorkspaceName + '"'
        $quotedTarget = '"' + $targetWorkspaceName + '"'
        [void]$idMappings.Add(@{ source = $quotedSource; target = $quotedTarget; type = "workspace-name"; name = "Workspace Name" })
    }
    
    # Lakehouse mappings
    foreach ($item in $targetLakehouseDetails) {
        if ($item.displayName.contains("StagingLakehouseForDataflows")) { continue }
        $src = $sourceLakehouseDetails | Where-Object { $_.displayName -eq $item.displayName }
        if ($null -eq $src) { continue }
        if ($src.id -ne $item.id) {
            [void]$idMappings.Add(@{ source = $src.id; target = $item.id; type = "lakehouse-id"; name = $item.displayName })
        }
        if ($src.SQLEndpointId -ne $item.SQLEndpointId) {
            [void]$idMappings.Add(@{ source = $src.SQLEndpointId; target = $item.SQLEndpointId; type = "sql-endpoint-id"; name = $item.displayName })
        }
    }
    
    # Warehouse mappings
    foreach ($item in $targetWarehouseDetails) {
        if ($item.displayName.contains("StagingWarehouseForDataflows")) { continue }
        $src = $sourceWarehouseDetails | Where-Object { $_.displayName -eq $item.displayName }
        if ($null -eq $src) { continue }
        if ($src.id -ne $item.id) {
            [void]$idMappings.Add(@{ source = $src.id; target = $item.id; type = "warehouse-id"; name = $item.displayName })
        }
        if ($src.properties.connectionString -ne $item.properties.connectionString) {
            [void]$idMappings.Add(@{ source = $src.properties.connectionString; target = $item.properties.connectionString; type = "warehouse-connection"; name = $item.displayName })
        }
    }
    
    # Notebook mappings
    if ($null -ne $targetNotebooks) {
        foreach ($item in $targetNotebooks) {
            $src = $sourceNotebooks | Where-Object { $_.displayName -eq $item.displayName }
            if ($null -eq $src) { continue }
            if ($src.id -ne $item.id) {
                [void]$idMappings.Add(@{ source = $src.id; target = $item.id; type = "notebook-id"; name = $item.displayName })
            }
        }
    }
    
    # Environment mappings
    if ($null -ne $targetEnvironments) {
        foreach ($item in $targetEnvironments) {
            $src = $sourceEnvironments | Where-Object { $_.displayName -eq $item.displayName }
            if ($null -eq $src) { continue }
            if ($src.id -ne $item.id) {
                [void]$idMappings.Add(@{ source = $src.id; target = $item.id; type = "environment-id"; name = $item.displayName })
            }
        }
    }
    
    # Export to JSON
    $exportDir = Split-Path -Path $ExportMappingsPath -Parent
    if ($exportDir -and -not (Test-Path $exportDir)) {
        New-Item -ItemType Directory -Path $exportDir -Force | Out-Null
    }
    
    $exportData = @{
        generatedAt       = (Get-Date -Format "o")
        sourceWorkspaceId = $DevWorkspaceId
        targetWorkspaceId = $TargetWorkspaceId
        mappingCount      = $idMappings.Count
        mappings          = @($idMappings)
    }
    
    $exportData | ConvertTo-Json -Depth 10 | Set-Content -Path $ExportMappingsPath -Encoding UTF8
    
    Write-Host "   ✅ Exported $($idMappings.Count) mapping(s) to: $ExportMappingsPath"
    Write-Host "=============================================="
}

Write-Host ""
Write-Host "=============================================="
if ($DeployWorkspace) {
    Write-Host "✅ Workspace Artifact Deployment Complete"
}
else {
    Write-Host "✅ Environment ID Replacement Complete (workspace deployment was skipped)"
}
Write-Host "=============================================="
#endregion
