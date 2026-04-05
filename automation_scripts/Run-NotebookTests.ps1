<#
.SYNOPSIS
    Uploads and executes integration tests in Fabric notebooks.

.DESCRIPTION
    This script handles the execution of integration tests including:
    - Reading the metadata lakehouse name from the Variable Library in Git
    - Uploading test files to the metadata lakehouse (Files/integration_tests/)
    - Finding the NB_Integration_Tests notebook
    - Executing tests in parallel batches with the lakehouse name as a parameter
    - Monitoring execution and reporting results

.PARAMETER SourceDirectory
    The root directory containing the source files (typically Build.SourcesDirectory).

.PARAMETER GitFolderName
    The name of the Git folder containing the workspace artifacts (e.g., 'src').
    Used to locate the Variable Library and extract metadata_lakehouse_name.

.PARAMETER TestFilesPath
    The path to the directory containing test files. Defaults to "integration_tests/notebooks".

.PARAMETER MaxWaitMinutes
    Maximum time to wait for test completion. Defaults to 30 minutes.

.PARAMETER ParallelBatches
    Number of parallel batches to split tests into. Defaults to 4.

.EXAMPLE
    .\Run-NotebookTests.ps1 -SourceDirectory "C:\source" -GitFolderName "src"
#>

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$SourceDirectory,

    [Parameter(Mandatory = $true)]
    [string]$GitFolderName,

    [Parameter(Mandatory = $false)]
    [string]$TestFilesPath = "integration_tests/notebooks",

    [Parameter(Mandatory = $false)]
    [int]$MaxWaitMinutes = 30,

    [Parameter(Mandatory = $false)]
    [int]$ParallelBatches = 4
)

$ErrorActionPreference = "Stop"

# Load shared Fabric API retry module
. "$PSScriptRoot/Invoke-FabricApiWithRetry.ps1"

Write-Host "========================================="
Write-Host "Integration Test Execution"
Write-Host "========================================="

Write-Host "   Git Folder: $GitFolderName"
Write-Host "   Test Files Path: $TestFilesPath"
Write-Host "   Max Wait: $MaxWaitMinutes minutes"
Write-Host "   Parallel Batches: $ParallelBatches"
Write-Host ""

#region Extract variables from Variable Library
Write-Host "Step 0: Extracting variables from Variable Library..."
$vars = & "$PSScriptRoot/Get-VariableLibraryValues.ps1" -SourceDirectory $SourceDirectory -GitFolderName $GitFolderName -RequiredVariables @('metadata_workspace_id', 'metadata_lakehouse_name', 'metadata_lakehouse_id', 'metadata_warehouse_endpoint', 'metadata_warehouse_name')
$workspaceId = $vars['metadata_workspace_id']
$metadataLakehouseName = $vars['metadata_lakehouse_name']
$metadataLakehouseId = $vars['metadata_lakehouse_id']
$metadataWarehouseEndpoint = $vars['metadata_warehouse_endpoint']
$metadataWarehouseName = $vars['metadata_warehouse_name']
Write-Host ""
#endregion

#region Token Acquisition
# Get access tokens
$accessToken = ConvertFrom-SecureString -SecureString (Get-AzAccessToken -AsSecureString -ResourceURL 'https://api.fabric.microsoft.com/').Token -AsPlainText
$headers = @{
    Authorization  = "Bearer $accessToken"
    'Content-Type' = "application/json"
}
$BaseUrl = "https://api.fabric.microsoft.com/v1"

# Get OneLake access token for file upload
$onelakeToken = ConvertFrom-SecureString -SecureString (Get-AzAccessToken -AsSecureString -ResourceURL 'https://storage.azure.com/').Token -AsPlainText
$onelakeHeaders = @{
    Authorization  = "Bearer $onelakeToken"
    'x-ms-version' = '2021-06-08'
}
#endregion

# Use lakehouse ID and name directly from Variable Library - no API call needed
$lakehouseId = $metadataLakehouseId
$lakehouseName = $metadataLakehouseName
Write-Host "   Workspace: $workspaceId"
Write-Host "   Lakehouse: $lakehouseName (ID: $lakehouseId)"

#region Step 2: Upload test files
Write-Host ""
Write-Host "Step 2: Uploading test files to lakehouse..."

$unitTestPath = "$SourceDirectory/$TestFilesPath"
$testFiles = Get-ChildItem -Path $unitTestPath -Filter "test_*.py" -File

if ($testFiles.Count -eq 0) {
    Write-Host "⚠️ No test files found in $unitTestPath"
    exit 0
}

# OneLake path for uploads
$onelakePath = "https://onelake.dfs.fabric.microsoft.com/$workspaceId/$lakehouseId/Files/integration_tests"

# Delete existing directory to ensure clean state
Write-Host "   Clearing existing integration_tests folder..."
try {
    $deleteDirUrl = "$onelakePath`?recursive=true"
    Invoke-RestMethod -Method 'DELETE' -Uri $deleteDirUrl -Headers $onelakeHeaders -ErrorAction SilentlyContinue
    Write-Host "   Deleted existing directory"
}
catch {
    Write-Host "   Directory did not exist or already empty"
}

# Create the integration_tests directory
try {
    $createDirUrl = "$onelakePath`?resource=directory"
    Invoke-RestMethod -Method 'PUT' -Uri $createDirUrl -Headers $onelakeHeaders
    Write-Host "   Created directory: Files/integration_tests/"
}
catch {
    Write-Host "   Directory created"
}

# Upload each test file
foreach ($file in $testFiles) {
    $fileName = $file.Name
    $fileContent = Get-Content -Path $file.FullName -Raw -Encoding UTF8
    $fileBytes = [System.Text.Encoding]::UTF8.GetBytes($fileContent)
    
    # Create file
    $createFileUrl = "$onelakePath/$fileName`?resource=file"
    Invoke-RestMethod -Method 'PUT' -Uri $createFileUrl -Headers $onelakeHeaders -ErrorAction SilentlyContinue
    
    # Upload content
    $uploadUrl = "$onelakePath/$fileName`?position=0&action=append"
    $uploadHeaders = $onelakeHeaders.Clone()
    $uploadHeaders['Content-Type'] = 'application/octet-stream'
    Invoke-RestMethod -Method 'PATCH' -Uri $uploadUrl -Headers $uploadHeaders -Body $fileBytes
    
    # Flush (finalize)
    $flushUrl = "$onelakePath/$fileName`?position=$($fileBytes.Length)&action=flush"
    Invoke-RestMethod -Method 'PATCH' -Uri $flushUrl -Headers $onelakeHeaders
    
    Write-Host "   ✅ Uploaded: $fileName"
}

Write-Host "   Uploaded $($testFiles.Count) test files"
#endregion

#region Step 3: Find NB_Integration_Tests notebook
Write-Host ""
Write-Host "Step 3: Finding NB_Integration_Tests notebook..."

$getNotebooksUrl = "$BaseUrl/workspaces/$workspaceId/items?type=Notebook"
$notebooks = Invoke-FabricRestMethodWithRetry -Method 'GET' -Uri $getNotebooksUrl -Headers $headers
$integrationTestNotebook = $notebooks.value | Where-Object { $_.displayName -like "*NB_Integration_Tests*" } | Select-Object -First 1

if (-not $integrationTestNotebook) {
    Write-Host "⚠️ NB_Integration_Tests notebook not found - skipping test execution"
    Write-Host "   Test files have been uploaded to: Files/integration_tests/"
    exit 0
}

$notebookId = $integrationTestNotebook.id
Write-Host "   Found: $($integrationTestNotebook.displayName) (ID: $notebookId)"
#endregion

#region Step 4: Execute tests in parallel batches
Write-Host ""
Write-Host "Step 4: Executing integration tests in parallel..."

# Split test files into batches
$testFileNames = $testFiles | ForEach-Object { $_.Name }
$batchSize = [Math]::Ceiling($testFileNames.Count / $ParallelBatches)
$batches = @()
for ($i = 0; $i -lt $ParallelBatches; $i++) {
    $start = $i * $batchSize
    $batchFiles = $testFileNames | Select-Object -Skip $start -First $batchSize
    if ($batchFiles.Count -gt 0) {
        $batches += , @($batchFiles)
    }
}

Write-Host "   Splitting $($testFileNames.Count) test files into $($batches.Count) batches"

# Start all notebook executions in parallel
$jobInstances = @()
$batchNum = 0
foreach ($batch in $batches) {
    $batchNum++
    $testFileNamesParam = $batch -join ","
    Write-Host "   Batch $batchNum : $testFileNamesParam"
    
    # Run notebook with test_file_names parameter
    $runNotebookUrl = "$BaseUrl/workspaces/$workspaceId/items/$notebookId/jobs/instances?jobType=RunNotebook"
    $body = @{
        executionData = @{
            parameters = @{
                test_file_names = @{
                    value = $testFileNamesParam
                    type  = "string"
                }
                metadata_lakehouse_name = @{
                    value = $lakehouseName
                    type  = "string"
                }
                metadata_warehouse_endpoint = @{
                    value = $metadataWarehouseEndpoint
                    type  = "string"
                }
                metadata_warehouse_name = @{
                    value = $metadataWarehouseName
                    type  = "string"
                }
            }
        }
    } | ConvertTo-Json -Depth 10
    
    try {
        $runResponse = Invoke-FabricWebRequestWithRetry -Method 'POST' -Uri $runNotebookUrl -Headers $headers -Body $body -ContentType 'application/json' -UseBasicParsing
        
        # Get job instance ID from Location header
        $locationHeader = $runResponse.Headers['Location']
        if ($locationHeader) {
            $locationUrl = if ($locationHeader -is [array]) { $locationHeader[0] } else { $locationHeader }
            $jobInstanceId = ($locationUrl -split '/')[-1]
        }
        else {
            $responseBody = $runResponse.Content | ConvertFrom-Json
            $jobInstanceId = $responseBody.id
        }
        
        if ($jobInstanceId) {
            $jobInstances += [PSCustomObject]@{
                BatchNum      = $batchNum
                JobInstanceId = $jobInstanceId
                Status        = "Running"
                TestFiles     = $testFileNamesParam
            }
            Write-Host "   ✅ Batch $batchNum started (Job ID: $jobInstanceId)"
        }
        else {
            Write-Host "   ⚠️ Batch $batchNum started but could not get job ID"
        }
    }
    catch {
        Write-Host "   ❌ Failed to start batch $batchNum : $($_.Exception.Message)"
    }
}

if ($jobInstances.Count -eq 0) {
    throw "Failed to start any notebook executions"
}

Write-Host ""
Write-Host "   Started $($jobInstances.Count) parallel notebook executions"
Write-Host "   Waiting for all to complete..."
#endregion

#region Step 5: Monitor execution
$maxRetries = $MaxWaitMinutes * 2  # 30 second intervals
$retryCount = 0
$allCompleted = $false
$anyFailed = $false

while (-not $allCompleted -and $retryCount -lt $maxRetries) {
    Start-Sleep -Seconds 30
    $retryCount++
    
    $stillRunning = 0
    foreach ($job in $jobInstances) {
        if ($job.Status -eq "Running") {
            $statusUrl = "$BaseUrl/workspaces/$workspaceId/items/$notebookId/jobs/instances/$($job.JobInstanceId)"
            try {
                $statusResponse = Invoke-FabricRestMethodWithRetry -Method 'GET' -Uri $statusUrl -Headers $headers
                $status = $statusResponse.status
                
                if ($status -eq "Completed") {
                    $job.Status = "Completed"
                    Write-Host "   ✅ Batch $($job.BatchNum) completed"
                }
                elseif ($status -eq "Failed") {
                    $job.Status = "Failed"
                    $anyFailed = $true
                    Write-Host "   ❌ Batch $($job.BatchNum) failed"
                }
                elseif ($status -eq "Cancelled") {
                    $job.Status = "Cancelled"
                    $anyFailed = $true
                    Write-Host "   ⚠️ Batch $($job.BatchNum) cancelled"
                }
                else {
                    $stillRunning++
                }
            }
            catch {
                $stillRunning++
            }
        }
    }
    
    if ($stillRunning -eq 0) {
        $allCompleted = $true
    }
    else {
        Write-Host "   Polling... $stillRunning batch(es) still running (attempt $retryCount of $maxRetries)"
    }
}
#endregion

#region Results Summary
Write-Host ""
Write-Host "   ========================================="
Write-Host "   Integration Test Results Summary"
Write-Host "   ========================================="
foreach ($job in $jobInstances) {
    $statusIcon = switch ($job.Status) {
        "Completed" { "✅" }
        "Failed" { "❌" }
        "Cancelled" { "⚠️" }
        default { "⏳" }
    }
    Write-Host "   $statusIcon Batch $($job.BatchNum): $($job.Status)"
}

if ($anyFailed) {
    Write-Host ""
    Write-Host "   ❌ One or more test batches failed!"
    Write-Host "   Check the notebook outputs in Fabric for details."
    throw "One or more integration test batches failed. See notebook outputs in Fabric for details."
}

if (-not $allCompleted) {
    Write-Host ""
    Write-Host "   ⚠️ Timed out waiting for integration tests to complete ($MaxWaitMinutes min)"
    throw "Timed out waiting for integration tests to complete after $MaxWaitMinutes minutes."
}

Write-Host ""
Write-Host "========================================="
Write-Host "✅ Integration Test Execution Complete"
Write-Host "========================================="
#endregion
