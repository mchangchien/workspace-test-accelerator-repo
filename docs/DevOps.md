# DevOps Guide for Fabric Data Platform Accelerator

> Last updated: 2026-03-29

Use this file when the question is about CI/CD setup, automation pipelines, multi-developer environments, workspace deployment, access control, shortcuts, or managed private endpoints.

This guide provides instructions for DevOps engineers to set up, configure, and manage the automation and CI/CD aspects of the Fabric Data Platform Solution Accelerator.

## Table of Contents

1.  [Initial Setup & Prerequisites](#1-initial-setup--prerequisites)
    *   [How to Set Up the Fabric Environment and Import IP](#how-to-set-up-the-fabric-environment-and-import-ip)
    *   [Post Initial Deployment Artifact Review](#post-initial-deployment-artifact-review)
2.  [Enabling a Multi-Developer Environment](#2-enabling-a-multi-developer-environment)
    * [Steps After Branching Out](#steps-after-branching-out)
3.  [Automation Environment Prerequisites](#3-automation-environment-prerequisites)
    *   [Azure DevOps](#azure-devops)
    *   [GitHub Actions](#github-actions)
4.  [CI/CD Pipeline Configuration](#4-cicd-pipeline-configuration)
    *   [Where to Find Pipelines in Internal Repo](#where-to-find-pipelines-in-internal-repo)
    *   [How to Enable Pipelines in Customer Environment](#how-to-enable-pipelines-in-customer-environment)
    *   [How to Run CI/CD Pipelines](#how-to-run-cicd-pipelines)
5.  [Pre-Built Automation](#5-pre-built-automation)
    *   [Metadata Table Records](#metadata-table-records)
    *   [Intentional Duplicate Target Writers](#intentional-duplicate-target-writers)
    *   [Custom Function Notebooks](#custom-function-notebooks)
    *   [Workspace CI/CD](#workspace-cicd)
    *   [Trigger Full Reloads](#trigger-full-reloads)
    *   [Workspace Deployment](#workspace-deployment)
    *   [Workspace Access Control](#workspace-access-control)
    *   [Data Access Control](#data-access-control)
    *   [Shortcuts](#shortcuts)
    *   [Managed Private Endpoints](#managed-private-endpoints)
    *   [Bulk Create or Delete Workspaces](#bulk-create-or-delete-workspaces)

---

# 1. Initial Setup & Prerequisites

**Keywords:** initial setup, deployment, Fabric environment, import IP, post-deployment, artifact review, workspace setup, prerequisites

## How to Set Up the Fabric Environment and Import IP

Deployment instructions can be found [here](Deployment_Guide.md).

## Post Initial Deployment Artifact Review
A structured evaluation process conducted after the initial deployment to ensure all artifacts (pipelines, notebooks, configurations, reports) align with project requirements, quality standards, and best practices.

### Key Artifacts Overview
*   **Lakehouses**: Bronze, Silver, Gold layers for data processing.
    *   Bronze: Raw data (original format and Delta).
    *   Silver: Cleaned and enriched data.
    *   Gold: Refined data for analysis (star schema, wide tables).
    *   Metadata Lakehouse: Dedicated lakehouse for metadata management and CI/CD operations.
*   **Notebooks**:
    *   Primarily executed through pipelines.
    *   Includes batch processing, metadata export, EDA, and log extraction.
*   **Metadata Warehouse**:
    *   SQL tables, stored procedures, views.
    *   Stores metadata for pipelines, logging, ETL, and pre-built reports.
*   **Pipelines**:
    *   Orchestrator and nested pipelines for modular automation.
    *   Includes metadata import, EDA, CI/CD support, and feature branch sync.
*   **Pre-built Reports**:
    *   Data Movement monitoring.
    *   Exploratory Data Analysis summaries.
    *   Data Lineage visualization.

---
# 2. Enabling a Multi-Developer Environment

![](images/DevEnvironmentSetUp.png)

![](images/FeatureVsDevWorkspace.png)

![](images/DevProcessOverview.png)

![](images/HowDataEngineersWorkTogether.png)

![](images/HowDataEngineersWorkTogether2.png)

## Steps After Branching Out

> ⚠️ **Why these steps are manual (as of February 2026)**: Fabric Warehouse does not support Git sync when the caller uses a service principal for authentication. Because Git sync is an all-or-nothing operation at the workspace level, this single limitation blocks syncing **all** artifacts (notebooks, pipelines, lakehouses, etc.) from Git to a new workspace — not just the warehouse. Until Microsoft adds service principal support for Warehouse Git integration, feature workspace setup requires these manual steps.

### Automated Setup (Recommended)

Use the **`NB_Setup_Feature_Workspace`** notebook to automate all post-sync configuration in a single run:

1. **Create & sync** the feature workspace in Fabric (manual — connect to your feature branch via the Fabric UI)
2. **Open `NB_Setup_Feature_Workspace`** in your feature workspace
3. **Edit the configuration cell** at the top:
   - Set `DATASTORE_NOTEBOOK` (e.g., `"datastore_DEV"`)
   - Set `METADATA_NOTEBOOKS` list (e.g., `["metadata_Testing"]`)
   - Optionally adjust `METADATA_WAREHOUSE_NAME`, `METADATA_LAKEHOUSE_NAME`
4. **Run All** — the notebook automatically:
   - Discovers all workspace artifacts (warehouse, lakehouses, notebooks, environment)
   - Updates `FeatureWorkspaceConfig` overrides in `VL_Workspace_Variables` with correct resource IDs
   - Activates the value set
   - Executes the datastore configuration SQL against the warehouse
   - Executes your metadata SQL notebooks against the warehouse
   - Verifies everything was written correctly
5. **Test** — run `PL_01a_For_Each_Trigger_Step` to confirm the pipeline picks up your feature workspace metadata

### Manual Setup (Alternative)

If you prefer to set up the feature workspace manually (or need to troubleshoot), follow these steps:

1. Prepare the feature workspace
    - Open the Metadata Warehouse in your feature workspace (Warehouse SQL editor or Fabric shared query UI).
    - Locate the appropriate file named metadata_{trigger_name}.sql under shared queries.

2. Execute the metadata script
    - Run the metadata_{trigger_name}.sql file in the feature workspace to insert/update orchestration/primary/advanced metadata records.
    - The .sql file can be found under the Metadata Warehouse shared queries view.
    - After execution, validate success with a quick check (replace {trigger_name}):
      - SELECT COUNT(*) FROM dbo.Data_Pipeline_Metadata_Orchestration WHERE Trigger_Name = '{trigger_name}';
      - Confirm the expected number of rows and no execution errors in the SQL job output/log.

3. Activate FeatureWorkspaceConfig
    - Open VL_Workspace_Variables (Workspace Variables / Configuration UI or the variable store used by your CI pipeline).
    - Set the configuration toggle or option named FeatureWorkspaceConfig to active (or set its value to true/active).

4. Configure Metadata connection variables
    - In VL_Workspace_Variables set these values to point to your feature workspace Metadata Warehouse and Metadata Lakehouse:
      - metadata_workspace_id: {feature_workspace_id}
      - metadata_warehouse_id: {metadata_warehouse_resource_id}
      - metadata_warehouse_endpoint: {metadata_warehouse_sql_endpoint_or_url}
      - metadata_warehouse_name: {metadata_warehouse_display_name}
      - metadata_lakehouse_id: {metadata_lakehouse_id}
    - Use the exact resource IDs/endpoints used by the feature workspace (copy/paste to avoid typos).

5. Configure Notebook ID variables
    - In VL_Workspace_Variables, update the following notebook ID variables to point to your feature workspace notebooks:
      - `notebook_id_batch_processing`: {NB_Batch_Processing notebook ID}
      - `notebook_id_exploratory_data_analysis`: {NB_Run_Exploratory_Data_Analysis notebook ID}
    - To find a notebook ID: Open the notebook in Fabric → Copy the GUID from the URL (e.g., `.../notebooks/{notebook_id}?...`)

6. Verify configuration
    - Refresh the workspace/config UI and confirm FeatureWorkspaceConfig shows active.
    - Run the PL_01a_For_Each_Trigger_Step pipeline and confirm it picks up the feature workspace metadata.

Notes
- Keep the metadata_{trigger_name}.sql idempotent (DELETE then INSERT) so repeated test runs are safe.
- Record the actual IDs/endpoints you used, and revert FeatureWorkspaceConfig when finished testing if required by your team practice.
- If any step fails, capture error text and pipeline logs before retrying. 

---

## 3. Automation Environment Prerequisites

A detailed prerequisites PowerPoint deck should be provided by the architect. The full prerequisites deck can be found on the catalog website: [Unify your Intelligent Data with Fabric](https://catalog.ms/CatalogueOffer?Title=Unify%20your%20Intelligent%20Data%20with%20Fabric&OID=2203).

For CI/CD platform-specific prerequisites (service connections, federated identity, environments, runners), see [Workspace_CICD_Guide.md](Workspace_CICD_Guide.md#4-prerequisites).

---

# 4. CI/CD Pipeline Configuration

The detailed workspace deployment pipeline documentation now lives in [Workspace_CICD_Guide.md](Workspace_CICD_Guide.md). Use that file as the single source of truth for:

*   pipeline architecture and deployment sequence
*   Azure DevOps and GitHub Actions setup
*   required variable groups, environments, and secrets
*   trigger-path configuration
*   testing, day-to-day workflow, and troubleshooting

Use this DevOps guide for the broader operations surface around the accelerator; use [Workspace_CICD_Guide.md](Workspace_CICD_Guide.md) when the question is specifically how workspace CI/CD is configured or run.

---

## 5. Pre-Built Automation

**Keywords:** automation, CI/CD pipelines, metadata deployment, workspace CI/CD, trigger full reloads, workspace deployment, access control, shortcuts, managed private endpoints, datastore configuration, custom notebooks, ADO, GitHub Actions

### Datastore Configuration

Purpose: Register Fabric datastores (Lakehouses, Warehouses) in a scalable, CI/CD-friendly manner. This replaces the Variable Library approach which doesn't scale beyond a handful of datastores.

Why use a table instead of Variable Library?
- **Scalability**: Supports 100+ lakehouses without pipeline variable limits
- **CI/CD friendly**: Deploy via SQL notebooks like metadata - one notebook per environment
- **Self-service**: Data engineers can register new datastores via SQL INSERT
- **Queryable**: Join with lineage, logs, and metadata for reporting

Folder structure
```
src/datastores/
├── datastore_DEV.Notebook/
│   ├── .platform
│   └── notebook-content.sql
├── datastore_TEST.Notebook/
│   └── ...
└── datastore_PROD.Notebook/
    └── ...
```

How to author
- Create one SQL notebook per environment in the `datastores/` folder.
- Naming convention: `datastore_{ENVIRONMENT}.Notebook/notebook-content.sql`
- Each notebook contains environment-specific GUIDs for all datastores.

Idempotency
- Make the file idempotent by truncating the table before inserting:

```sql
TRUNCATE TABLE dbo.Datastore_Configuration;

INSERT INTO [dbo].[Datastore_Configuration] 
    (Datastore_Name, Datastore_Type, Datastore_ID, Workspace_ID, Workspace_Name, Medallion_Layer, Endpoint, Connection_ID)
VALUES
('bronze', 'Lakehouse', '<lakehouse-guid>', '<workspace-guid>', 'dev', 'Bronze', '<sql-analytics-endpoint>', NULL),
('silver', 'Lakehouse', '<lakehouse-guid>', '<workspace-guid>', 'dev', 'Silver', '<sql-analytics-endpoint>', NULL),
('gold', 'Lakehouse', '<lakehouse-guid>', '<workspace-guid>', 'dev', 'Gold', '<sql-analytics-endpoint>', NULL),
('metadata', 'Warehouse', '<warehouse-guid>', '<workspace-guid>', 'dev', 'Gold', '<endpoint-url>', NULL);
```

Table schema
| Column | Type | Description |
|--------|------|-------------|
| Datastore_Name | varchar(100) | Logical name: 'bronze', 'silver', 'sales_lakehouse' |
| Datastore_Type | varchar(50) | 'Lakehouse' or 'Warehouse' |
| Datastore_ID | varchar(100) | Fabric artifact GUID |
| Workspace_ID | varchar(100) | Fabric workspace GUID |
| Workspace_Name | varchar(500) | Environment name: 'dev', 'prod' |
| Medallion_Layer | varchar(50) | 'Bronze', 'Silver', 'Gold', or NULL |
| Endpoint | varchar(500) | SQL endpoint for Warehouse or Lakehouse SQL Analytics endpoint. **Recommended for both** — enables Copilot live data queries via `/fdp-06-investigate` |
| Connection_ID | varchar(100) | Optional Fabric Connection ID from Manage Connections and Gateways for authentication |

Adding a new datastore
1. Create the Lakehouse/Warehouse in Fabric.
2. Copy the artifact GUID and workspace GUID from Fabric.
3. Add an INSERT row to the appropriate environment notebook.
4. Commit and deploy via CI/CD.

> ⚠️ **IMPORTANT: Multi-Environment Setup Required**
> 
> You must create a datastore notebook for **each environment** (DEV, QA, PROD) with environment-specific GUIDs. Without this, CI/CD promotion will fail because higher environments won't have datastore configuration.
> 
> | Environment | Notebook | Contains |
> |-------------|----------|----------|
> | Development | `datastore_DEV.Notebook` | DEV workspace/lakehouse/warehouse GUIDs |
> | QA/Test | `datastore_QA.Notebook` | QA workspace/lakehouse/warehouse GUIDs |
> | Production | `datastore_PROD.Notebook` | PROD workspace/lakehouse/warehouse GUIDs |
>
> Each environment has different Fabric artifact GUIDs - the same lakehouse name "bronze" will have different IDs in DEV vs PROD.

CI/CD workflow
- The `Deploy-MetadataRecords.ps1` script automatically discovers datastore notebooks from `datastores/*.Notebook/`.
- Deploy the environment-specific notebook as part of your workspace CI/CD pipeline.
- Datastore configuration is deployed alongside metadata table records.

---

### Metadata Table Records

Purpose: manage metadata/control-table updates via Git so DevOps pipelines can apply changes reliably and repeatably.

How to author
- Create SQL notebooks in the `metadata/` folder with one notebook per trigger.
- Folder structure: `metadata/metadata_{trigger_name}.Notebook/notebook-content.sql`
- **Structure the file in exactly 3 sections** (one per metadata table):
  1. **Section 1**: Single INSERT statement for ALL orchestration records (all Table_IDs for this trigger)
  2. **Section 2**: Single INSERT statement for ALL primary configuration records (all Table_IDs for this trigger)
  3. **Section 3**: Single INSERT statement for ALL advanced configuration records (all Table_IDs for this trigger, if any)
- **Combine multiple Table_IDs into the same INSERT statement** - this makes pipelines fast and efficient.
- **Only create additional INSERT statements for the same table when you exceed 1000 rows** in a single INSERT.
- Do NOT create one INSERT per Table_ID - that makes pipelines slow.

Idempotency
- Make the file idempotent by deleting existing records for the trigger before inserting. Put this block at the top (replace {trigger_name}):

```sql
DELETE FROM [dbo].[Data_Pipeline_Metadata_Advanced_Configuration]
WHERE [Table_ID] IN (
    SELECT [Table_ID] 
    FROM [dbo].[Data_Pipeline_Metadata_Orchestration] 
    WHERE [Trigger_Name] = '{trigger_name}'
);

DELETE FROM [dbo].[Data_Pipeline_Metadata_Primary_Configuration]
WHERE [Table_ID] IN (
    SELECT [Table_ID] 
    FROM [dbo].[Data_Pipeline_Metadata_Orchestration] 
    WHERE [Trigger_Name] = '{trigger_name}'
);

DELETE FROM [dbo].[Data_Pipeline_Metadata_Orchestration] 
WHERE [Trigger_Name] = '{trigger_name}';
```

Recommended contents order
1. Idempotent DELETE block (above).
2. **Section 1**: Single INSERT into Data_Pipeline_Metadata_Orchestration containing ALL Table_IDs.
3. **Section 2**: Single INSERT into Data_Pipeline_Metadata_Primary_Configuration containing ALL Table_IDs.
4. **Section 3**: Single INSERT into Data_Pipeline_Metadata_Advanced_Configuration containing ALL Table_IDs (if any).

**Important**: Each section should have ONE INSERT statement that includes multiple Table_IDs. Only create a second INSERT statement for the same table if you exceed 1000 rows.

**Example structure for a trigger with 2 tables**:
```sql
-- Section 1: Orchestration for ALL tables
INSERT INTO dbo.Data_Pipeline_Metadata_Orchestration (...)
VALUES
    ('TriggerName', 1, 101, ...), -- Table_ID 101
    ('TriggerName', 1, 102, ...); -- Table_ID 102

-- Section 2: Primary Config for ALL tables
INSERT INTO dbo.Data_Pipeline_Metadata_Primary_Configuration (...)
VALUES
    (101, 'source_details', 'source', 'oracle'),
    (101, 'source_details', 'datastore_name', 'oracle_sales'),
    (102, 'source_details', 'source', 'oracle'),
    (102, 'source_details', 'datastore_name', 'oracle_sales');

-- Section 3: Advanced Config for ALL tables (if needed)
INSERT INTO dbo.Data_Pipeline_Metadata_Advanced_Configuration (...)
VALUES
    (101, 'data_quality', 'validate_condition', 1, ...),
    (102, 'data_transformation_steps', 'derived_column', 1, ...);
```

Formatting requirements
- Place each logical metadata row (each VALUES tuple) on a single physical line in the .sql file to simplify diff reviews and automated parsing.
- Keep inline comments (`--`) on the same line as the configuration they describe where practical; avoid multi-line comments.

Workflow
1. Make changes in a feature branch: update or add the appropriate metadata_{trigger_name}.sql shared query.
1. If changes do not appear in Fabric's Git view:
    1. Open the Warehouse in Fabric and click the refresh icon (top-left).
    1. Wait a few seconds for the UI to sync.
1. Create a pull request into the dev branch and merge it. Merging triggers the DEV release pipeline (orchestration_release_dev.yml) which deploys workspace artifacts, metadata, and custom notebooks to the dev workspace, then runs integration tests — monitor the pipeline run and verify success in the logs and target metadata tables.
1. Create a pull request to main and merge. After merge, workspace_cicd/release.yml runs and applies metadata to qa/prod.

Best practices
- Validate SQL locally or in a sandboxed dev workspace before PR.
- Keep files focused (one trigger per file) and add a brief header comment with trigger_name, author, and date.
- Limit batch sizes to 1000 rows per INSERT to avoid timeouts.
- Avoid manual changes to metadata tables in higher environments — manage changes through Git and the pipeline.
- Monitor pipeline run logs to confirm inserts applied successfully.

This approach ensures version control, traceability, and reliable multi-environment deployments for metadata records.

### Intentional Duplicate Target Writers

Default policy is one writer per target table (`Target_Datastore + Target_Entity`) to prevent accidental dual-writes.

When a duplicate writer is intentional (such as historical backfill or late-arriving correction), use a row-level exception comment on the orchestration VALUES row:

```sql
('LateArriving_Repair', 1, 220, 'silver', 'dbo.customers', 'customer_id', 'batch', 1) -- exception: late-arriving correction process
```

Operational checklist:
- Add a clear, auditable reason after `-- exception:`.
- Keep the comment on the same line as the orchestration row.
- Ensure wrapper pipeline/scheduler sequencing prevents concurrent writes to the same target.
- Review whether both writers are still needed after backfill or correction windows complete.

### Custom Function Notebooks

Purpose: Deploy custom PySpark notebooks (`NB_Custom_*`) to the lakehouse for production use. In production, the accelerator loads custom functions from `.py` files in the lakehouse `Files/custom_functions/` folder for faster, more reliable execution.

**How it works:**

| Environment | Loading Method | Source |
|-------------|---------------|--------|
| **Development** | Notebook API | Notebook in workspace (via `getDefinition()`) |
| **UAT/Production** | File read + run_cell | `.py` file in lakehouse `Files/custom_functions/` |

When `instantiate_notebook("NB_Custom_Products")` is called:
1. **First**, it checks for `/lakehouse/default/Files/custom_functions/NB_Custom_Products.py`
2. **If found**, reads the file and executes via `run_cell()` in the session namespace (fast, reliable)
3. **If not found**, falls back to notebook API (dev mode)

**Deployment script: `Deploy-CustomNotebooks.ps1`**

This script handles all custom notebook deployment:

| Step | Action |
|------|--------|
| 1 | Scans metadata SQL files for referenced custom function notebooks |
| 2 | Locates matching notebooks in git via `.platform` displayName |
| 3 | Downloads `manifest.json` from OneLake and compares MD5 hashes to detect changes |
| 4 | Uploads only changed/new files to lakehouse `Files/custom_functions/` |
| 5 | Removes orphaned `.py` files no longer referenced in metadata |
| 6 | Updates `manifest.json` with current file hashes |

> 💡 **Why this works:** Fabric notebooks in git are already valid Python files - markdown cells are just comments that Python ignores. No parsing or conversion is needed.

**Pipeline integration:**

```yaml
# Azure DevOps
- task: AzurePowerShell@5
  displayName: 'Deploy Custom Notebooks'
  inputs:
    azureSubscription: '$(ServiceConnection)'
    ScriptType: 'FilePath'
    ScriptPath: 'automation_scripts/Deploy-CustomNotebooks.ps1'
    ScriptArguments: >
      -TargetWorkspaceId "$(WorkspaceId)"
      -GitFolderName "$(GitFolder)"
      -SourceDirectory "$(Build.SourcesDirectory)"
    azurePowerShellVersion: 'LatestVersion'
```

**Parameters:**

| Parameter | Required | Description |
|-----------|----------|-------------|
| `TargetWorkspaceId` | Yes | Fabric workspace GUID |
| `GitFolderName` | Yes | Git folder containing workspace artifacts |
| `SourceDirectory` | Yes | Root of the git repo (typically `$(Build.SourcesDirectory)`) |
| `LakehouseName` | No | Target lakehouse (default: reads from `metadata_lakehouse_name` in Variable Library) |

**Target folder:**
All custom notebooks are deployed to a static folder: `Files/custom_functions/`

This matches the `CUSTOM_FUNCTIONS_FOLDER` constant in `NB_Helper_Functions_3` and cannot be changed via parameters to ensure consistency between the deployment script and runtime loading.

## Workspace CI/CD
This automation deploys Fabric workspace artifacts, metadata records, and custom function notebooks across environments.

The canonical guide for this workflow is [Workspace_CICD_Guide.md](Workspace_CICD_Guide.md). Use that file for the full deployment model, ID replacement behavior, required platform setup, pipeline file inventory, testing flow, and troubleshooting.

High-level operating rules:

*   Keep compute and orchestration artifacts in a single workspace if you want the built-in ID replacement flow to work without customization.
*   Treat Git as the source of truth for workspace artifacts and metadata.
*   Do not edit `workspace_cicd.py` directly; configure behavior through metadata, datastore notebooks, and pipeline variables.
*   Expect metadata validation and integration tests to run as part of the deployment flow.

If you need the exact Azure DevOps or GitHub workflow setup steps, go straight to [Workspace_CICD_Guide.md](Workspace_CICD_Guide.md).

#### workspace_cicd_test_stored_procedures.yml
*   **Type**: Reusable workflow (called by orchestration workflow).
*   **Purpose**: Runs pytest unit tests against Fabric Warehouse stored procedures.
*   **Prerequisites**: ODBC Driver 18 for SQL Server (installed automatically).
*   **Test Location**: `integration_tests/stored_procedures/`
*   **Output**: JUnit XML test results with pass/fail reporting.

#### workspace_cicd_test_pipelines.yml
*   **Type**: Reusable workflow (called by orchestration workflow).
*   **Purpose**: Tests file ingestion pipelines end-to-end via Fabric REST API.
*   **Test Isolation**: Uses NEGATIVE Table_IDs (-99999) to ensure test data never conflicts with real data.
*   **Test Location**: `integration_tests/pipelines/`
*   **Output**: JUnit XML test results with pass/fail reporting.

#### workspace_cicd_test_notebooks.yml
*   **Type**: Reusable workflow (called by orchestration workflow).
*   **Purpose**: Uploads test files and executes `NB_Integration_Tests` notebook.
*   **Test Location**: `integration_tests/notebooks/`
*   **Process**:
    1.  Uploads `test_*.py` files to metadata lakehouse (`Files/integration_tests/`).
    2.  Executes `NB_Integration_Tests` notebook which discovers and runs all unittest.TestCase classes.
    3.  Fails pipeline if any tests fail.

### Expected Test Durations

The following table shows typical execution times for the CI/CD test stages. These durations can vary based on Fabric capacity utilization and the number of tests.

| Test Stage | Typical Duration | Notes |
|------------|------------------|-------|
| **Stored Procedure Tests** | ~3 minutes | Fastest - runs pytest against SQL endpoints |
| **Notebook Integration Tests** | ~16 minutes | Longest - uploads test files and executes NB_Integration_Tests |
| **Pipeline Integration Tests** | ~12 minutes | Runs end-to-end pipeline tests via REST API |

> 💡 **Tip**: All three test stages run in parallel during the orchestration workflow, so total test time is determined by the slowest stage (~16 minutes for notebook tests).

> ⚠️ **Note**: Test durations may increase during periods of high Fabric capacity utilization or if additional tests are added. If tests are timing out, see the [FAQ section on test timeouts](FAQ.md#why-are-my-integration-tests-timing-out-in-the-release-pipeline).

### GitHub Actions Required Variables

The accelerator uses **GitHub Environments** (`development`, `qa`, `production`) to scope variables and secrets per environment. This avoids environment-prefixed variable names — instead of `DEV_WORKSPACE_ID`, `QA_WORKSPACE_ID`, etc., you configure `WORKSPACE_ID` once per environment.

**Repository-level variables** (Settings → Secrets and variables → Actions → Variables):

| Variable | Description |
|----------|-------------|
| `WORKSPACE_GIT_FOLDER_NAME` | Git folder name where workspace artifacts are stored |
| `DEV_WORKSPACE_ID` | Fabric workspace ID for development (repo-level because the reusable release needs the DEV workspace ID as the source for ID mapping when deploying to QA/PROD) |

**Environment-level variables** (Settings → Environments → [env name] → Environment variables):

| Variable | Environment | Description |
|----------|-------------|-------------|
| `WORKSPACE_ID` | `development` | Fabric workspace ID for development |
| `WORKSPACE_ID` | `qa` | Fabric workspace ID for QA |
| `WORKSPACE_ID` | `production` | Fabric workspace ID for production |

### GitHub Actions Required Secrets

Configure these as environment secrets for each GitHub environment (`development`, `qa`, `production`):

| Secret | Description |
|--------|-------------|
| `SERVICE_PRINCIPAL_CLIENT_ID` | Service Principal client ID |
| `TENANT_ID` | Azure AD tenant ID |
| `SUBSCRIPTION_ID` | Azure subscription ID |

> 💡 **Why no `DEV_SERVICE_PRINCIPAL_CLIENT_ID`?** Each job specifies an `environment:` which scopes `secrets.*` and `vars.*` automatically. The DEV release uses `environment: development`, so `secrets.SERVICE_PRINCIPAL_CLIENT_ID` resolves to the dev service principal. The reusable release uses `environment: ${{ inputs.environment }}`, so the same secret name resolves to QA or PROD automatically.

### Naming Conventions

All CI/CD pipelines follow consistent naming conventions across both Azure DevOps and GitHub Actions:

| Element | Convention | Examples |
|---------|------------|----------|
| **Pipeline parameters** | `snake_case` | `deploy_workspace`, `run_pipeline_tests`, `deploy_to_qa` |
| **Pipeline output variables** | `snake_case` | `dev_paths_to_updated_files`, `paths_to_updated_files` |
| **Environment variables** | `UPPER_SNAKE_CASE` | `DEPLOY_WORKSPACE`, `RUN_PIPELINE_TESTS` |
| **Repository/environment vars** | `UPPER_SNAKE_CASE` | `WORKSPACE_ID`, `WORKSPACE_GIT_FOLDER_NAME` |
| **PowerShell parameters** | `PascalCase` | `-CommitSha`, `-TargetWorkspaceId`, `-GitFolderName` |
| **Template parameters (ADO)** | `UPPER_SNAKE_CASE` | `ENVIRONMENT`, `SERVICE_CONNECTION_NAME`, `DEPLOY_DACPACS` |
| **Reusable workflow inputs (GH)** | `snake_case` | `environment`, `deploy_workspace`, `skip_id_replacements` |
| **Stage/job/deployment names** | `PascalCase` | `DeployToQA`, `BuildDacpacs`, `StoredProcedureTests` |

---

## Trigger Full Reloads
This process allows for controlled full reloads of data in higher environments.

**Workflow:**
1.  **Collaboration**: Data engineers consult with DevOps to trigger full reloads.
2.  **Understanding Full Reloads**:
    *   Needed when existing data is corrupt and requires a complete refresh, ignoring previous watermark values.
    *   While manual reloads might be done in `dev`, this automated process is for `qa` and `prod`.
3.  **Create Full Reload Request File**:
    *   Navigate to `data_pipelines/full_reloads/` in your Git repository.
    *   Add a **new CSV file** for each distinct full reload request (e.g., `FullReload_SalesData_YYYYMMDD.csv`). Do not append to existing files for new, unrelated reload requests.
    *   The CSV file specifies `Table ID`s to be reloaded and a reason. See template: [FullReloadTemplate.xlsx](resources/FullReloadTemplate.xlsx).
4.  **Git Workflow & Deployment**:
    *   Commit the new CSV file to a feature branch, PR to `main`.
    *   Merging triggers a dedicated DevOps pipeline for full reloads.
5.  **Pipeline Actions**:
    *   Adds a new logging record for each `Table ID` with `Watermark_Value` set to `'FULL_RELOAD'`.
    *   When the data processing pipeline next runs and encounters the `FULL_RELOAD` watermark, it drops and recreates the target Delta table (for Bronze/Silver/Gold) and archives previously ingested files (for Bronze files).

## Workspace Deployment
Automates the creation of new Fabric workspaces.

1.  **Process**: Deploys new Fabric workspaces linked to a specific capacity.
2.  **Configuration File**:
    *   Create a workspace-specific folder: `workspaces/{dev|qa|prod}/{YourWorkspaceName}/`.
    *   Inside this folder, add `workspace_settings.json`.
    *   **JSON Template**:
        ```json
        {
            "capacityId": "YOUR_FABRIC_CAPACITY_ID",
            "description": "{Insert Description}"
        }
        ```
3.  **Deployment**: Committing/updating this JSON file to `main` triggers the workspace deployment pipeline.

## Workspace Access Control
Manages user/group/service principal access to Fabric workspaces.

1.  **Process**: Assigns roles (Admin, Member, Contributor, Viewer) at the workspace level.
2.  **Configuration File**:
    *   In the workspace-specific folder (`workspaces/{dev|qa|prod}/{YourWorkspaceName}/`), add `workspace_access.csv`.
    *   This CSV file is the **single source of truth** for workspace access.
        *   To add access: Add a row.
        *   To modify access: Modify a row.
        *   To remove access: Delete a row.
    *   **Important**: Automation will remove any workspace access assignments made manually outside of this CSV file.
    *   Template: [WorkspaceAccessControlTemplate.xlsx](resources/WorkspaceAccessControlTemplate.xlsx).
3.  **Deployment**: Committing/updating this CSV to `main` triggers the relevant pipeline.

## Data Access Control
Automates OneLake data access role assignments for Lakehouses.

1.  **Process**: Creates or updates OneLake data access roles via the Fabric REST API based on CSV-defined access rules.
2.  **Configuration File**:
    *   In the workspace-specific folder (`workspaces/{dev|qa|prod}/{YourWorkspaceName}/`), add `data_access.csv`.
    *   **Columns**: `EntraType`, `EntraName`, `EntraID`, `Database`, `Schema`, `Entity`, `EntityType`
    *   This CSV is the **single source of truth** for data access.
    *   **Important**: Automation will remove any data access assignments made manually.
    *   Template: [DataAccessControlTemplate.xlsx](resources/DataAccessControlTemplate.xlsx).
3.  **Deployment**: Committing/updating this CSV to `main` triggers the relevant pipeline.

## Shortcuts
Manages OneLake and External shortcuts within a workspace. There are **two approaches** to deploying shortcuts — choose the one that fits your scenario.

### Approach 1: CSV-Based Shortcut Management (REST API)
Uses dedicated CSV files and a standalone pipeline to create/delete shortcuts via the Fabric REST API.

1.  **Process**: Automates creation and deletion of shortcuts.
    *   **Important**: Automation will remove any shortcuts created manually.
2.  **Configuration Files**:
    *   In the workspace-specific folder (`workspaces/{dev|qa|prod}/{YourWorkspaceName}/`):
        *   `onelake_shortcuts.csv`: For shortcuts between Fabric items within OneLake.
            *   Template: [OneLakeShortcutsTemplate.xlsx](resources/OneLakeShortcutsTemplate.xlsx).
        *   `external_shortcuts.csv`: For shortcuts to external storage (ADLS Gen2, S3, etc.).
            *   Template: [ExternalShortcutsTemplate.xlsx](resources/ExternalShortcutsTemplate.xlsx).
    *   To delete a shortcut, remove its row from the respective CSV.
3.  **Deployment**: Committing/updating these CSVs to `main` triggers the relevant pipeline.

### Approach 2: fabric-cicd Shortcut Publishing (Git-Based)
Deploys shortcuts that are defined inside Lakehouse Git definitions as part of the Workspace CI/CD pipeline. This uses the `enable_shortcut_publish` [feature flag](https://microsoft.github.io/fabric-cicd/latest/how_to/optional_feature/#feature-flags) in the `fabric-cicd` library.

**How it works:**
1.  Shortcuts created in a Lakehouse in the Dev workspace are saved to the Lakehouse's Git definition (alongside Tables/Files folders).
2.  The `workspace_cicd.py` script includes `append_feature_flag("enable_shortcut_publish")`, which tells `fabric-cicd` to deploy those shortcuts to the target workspace during Phase 1 (database artifact deployment).
3.  When the Lakehouse is deployed to QA/Prod, its shortcuts are deployed with it.

**Making shortcuts environment-aware with Variable Libraries:**

Shortcuts often reference environment-specific values (connection IDs, target workspace IDs, storage account paths). Fabric supports [assigning variables to shortcuts (preview)](https://learn.microsoft.com/en-us/fabric/onelake/assign-variables-to-shortcuts) so each environment resolves the correct value at runtime.

**Recommended setup — use a separate Variable Library (`VL_Shortcut_Variables`):**

We recommend a **dedicated Variable Library** for shortcut variables rather than adding them to `VL_Workspace_Variables`. Here's why:

| Concern | `VL_Workspace_Variables` | `VL_Shortcut_Variables` (Recommended) |
|---------|--------------------------|---------------------------------------|
| **Value sets** | Deliberately uses a single value set — CI/CD does find-and-replace of Dev GUIDs at deploy time | Uses dev/qa/prod value sets — Fabric resolves the active value set per workspace |
| **ID replacement** | IDs are replaced by `Deploy-WorkspaceArtifacts-And-ReplaceIds.ps1` | No script changes needed — Fabric handles resolution natively |
| **Scope** | Core platform variables (metadata warehouse, notebook IDs, etc.) | Shortcut-specific variables (connection IDs, storage paths, etc.) |
| **Lifecycle** | Tightly coupled to CI/CD pipeline phases | Can be managed independently by data engineers |

> ⚠️ **Why not reuse `VL_Workspace_Variables`?** The existing Variable Library is purposefully designed with a *single* value set because the CI/CD pipeline performs text-level find-and-replace of Dev GUIDs before deployment. Adding dev/qa/prod value sets to it would conflict with this mechanism. Shortcut variables, by contrast, are resolved by Fabric at runtime via the active value set — a fundamentally different pattern.

**Setup steps:**

1.  **Create `VL_Shortcut_Variables` in your Dev workspace** (Fabric UI → Create → Variable Library). Add variables such as:
    | Variable | Type | Example (Dev) | Description |
    |----------|------|---------------|-------------|
    | `shortcut_connection_id` | String | `abc-123-dev` | Fabric connection ID for external storage |
    | `shortcut_target_workspace_id` | String | `workspace-guid-dev` | Target workspace for OneLake shortcuts |
    | `shortcut_storage_url` | String | `https://devaccount.dfs.core.windows.net` | ADLS Gen2 endpoint |

2.  **Add value sets** for each environment (qa, prod) with environment-specific values. Set the `dev` value set as active in the Dev workspace.

3.  **Assign variables to shortcuts** in the Fabric UI:
    - Open the Lakehouse → right-click a shortcut → **Manage Shortcut** → **Edit variables**
    - Assign the variable (e.g., `shortcut_connection_id`) to the relevant shortcut property

4.  **Commit to Git** — the Variable Library and the Lakehouse (with variable-bound shortcuts) are saved in your Git repository under `src/`.

5.  **CI/CD deployment** — `fabric-cicd` deploys both the Variable Library and Lakehouses (with shortcuts). In QA/Prod, set the appropriate value set as active.

> ⚠️ **Preview limitation:** Assigning variables to shortcuts is currently only supported through the Fabric UX, not via the REST API. The variable *assignment* is persisted in the Lakehouse Git definition, so it only needs to be done once in Dev and then flows through CI/CD.

> 💡 **Tip:** Use `continue_on_shortcut_failure` feature flag if you want deployment to succeed even when individual shortcuts fail (e.g., if a connection isn't yet available in the target environment).

**When to use which approach:**

| Scenario | Recommended Approach |
|----------|---------------------|
| Shortcuts that are part of a Lakehouse's data architecture (e.g., shortcuts to external ADLS Gen2 data that feed ingestion) | **Approach 2** — fabric-cicd publishing with Variable Library |
| Bulk management of many shortcuts across workspaces with CSV-driven automation | **Approach 1** — CSV-based REST API |
| Shortcuts to cross-workspace OneLake tables with environment-specific workspace IDs | **Approach 2** — use `VL_Shortcut_Variables` with value sets |
| Ad-hoc or temporary shortcuts for testing | Manual (not managed by either approach) |

## Managed Private Endpoints
Automates the creation and deletion of Managed Private Endpoints for Spark notebooks to access Azure resources privately.

1.  **Process**: Manages MPEs for a workspace.
    *   **Important**: Automation will remove any MPEs created manually.
2.  **Configuration File**:
    *   In the workspace-specific folder (`workspaces/{dev|qa|prod}/{YourWorkspaceName}/`), add `managed_private_endpoints.csv`.
    *   To delete an MPE, remove its row.
    *   Template: [ManagedPrivateEndpointsTemplate.xlsx](resources/ManagedPrivateEndpointsTemplate.xlsx).
3.  **Deployment**: Committing/updating this CSV to `main` triggers the relevant pipeline.

## Bulk Create or Delete Workspaces
Facilitates creating or deleting multiple workspaces at once.

1.  **Process**: Uses dedicated CSV files to define bulk operations.
2.  **Configuration Files**:
    *   **Bulk Create**:
        *   Path: `workspaces/BulkCreate/`
        *   Create a new CSV file for each batch, e.g., `Create_YYYYMMDD.csv`.
        *   Template: [BulkCreateTemplate.xlsx](resources/BulkCreateTemplate.xlsx).
    *   **Bulk Delete**:
        *   Path: `workspaces/BulkDelete/`
        *   Create a new CSV file for each batch, e.g., `Delete_YYYYMMDD.csv`.
        *   Template: [BulkDeleteTemplate.xlsx](resources/BulkDeleteTemplate.xlsx).
3.  **Deployment**: Committing these files triggers specific bulk operation pipelines.
