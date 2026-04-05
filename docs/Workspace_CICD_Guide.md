# Workspace CI/CD Guide

> Last updated: 2026-03-04

Use this file when the question is about how workspace CI/CD pipelines are configured, triggered, or debugged across environments.

Automates deployment of your Fabric workspace across environments (Dev → QA → Prod). Covers **Azure DevOps** and **GitHub Actions**.

---

## Table of Contents

1. [Overview](#1-overview)
2. [Architecture](#2-architecture)
3. [How ID Replacement Works](#3-how-id-replacement-works)
4. [Prerequisites](#4-prerequisites)
5. [Setup: Azure DevOps](#5-setup-azure-devops)
6. [Setup: GitHub Actions](#6-setup-github-actions)
7. [Configure Trigger Paths](#7-configure-trigger-paths)
8. [Datastore Configuration](#8-datastore-configuration)
9. [Testing](#9-testing)
10. [Day-to-Day Workflow](#10-day-to-day-workflow)
11. [Troubleshooting](#11-troubleshooting)
12. [FAQ](#12-faq)

---

## 1. Overview

| Feature | Fabric Deployment Pipelines | Accelerator CI/CD |
|---------|----------------------------|--------------------|
| Source of truth | Fabric workspace | Git repository |
| Metadata deployment | Manual | Automated (SQL in Git) |
| Warehouse schema | Not supported | Automated via DACPAC |
| Custom function notebooks | Not supported | Automated to lakehouse |
| Integration tests | Not included | 3 parallel test suites |
| ID replacement | Manual | Automated |
| Rollback | Limited | Git revert + re-deploy |

**Key principles:** Git is the source of truth. Never edit QA/Prod directly. All IDs are replaced automatically.

> ⚠️ **Assumes compute/orchestration artifacts are in a single workspace.** The Workspace CI/CD pipeline deploys all artifacts from one Git folder to a **single target workspace** per environment, and performs ID replacement between one source and one target workspace. If you deployed notebooks, pipelines, warehouses, environments, or reports across separate workspaces (using `spark_compute_workspace_id`, `pipeline_workspace_id`, etc. in the initial deployment), the CI/CD pipeline cannot manage cross-workspace ID replacement out of the box. You would need to extend it with multiple deployment stages — one per workspace — each with its own Git folder and workspace ID pair.
>
> **Lakehouses are the exception** — they can live in any workspace without breaking CI/CD because they are referenced via `Datastore_Configuration` (per-environment SQL notebooks) rather than the ID replacement mechanism.
>
> For most teams, keeping all compute/orchestration artifacts in a single workspace is the simplest path to full CI/CD coverage.

---

## 2. Architecture

### Pipeline Flow

**Main orchestration (main branch):**
```
Build DACPACs → Deploy QA → Test QA (3 parallel) → Deploy PROD
                                │ SP Tests (~3 min)
                                │ Pipeline Tests (~12 min)
                                │ Notebook Tests (~16 min)
```

**DEV release (development branch):**
```
Deploy DEV (fabric-cicd, -SkipIdReplacement) → Test DEV (3 parallel)
                                                  │ SP Tests (~3 min)
                                                  │ Pipeline Tests (~12 min)
                                                  │ Notebook Tests (~16 min)
```

> 💡 The DEV pipeline uses `-SkipIdReplacement` because source and target are the same workspace — no ID translation is needed. Test workflows pass `skip_id_replacements: true` to skip downloading/applying ID mappings.

> ⚠️ **Why deployment instead of Git Sync for DEV?** As of February 2026, Fabric Warehouse does not support Git sync when the caller uses a service principal for authentication. Because Git sync is an all-or-nothing operation at the workspace level, this single limitation blocks syncing **all** artifacts (notebooks, pipelines, lakehouses, etc.) — not just the warehouse. The accelerator works around this by using `fabric-cicd` to deploy artifacts to the DEV workspace instead.

### Deployment Sequence

Each release runs these steps in order inside `Deploy-WorkspaceArtifacts-And-ReplaceIds.ps1`:

| Phase | What | Tool |
|-------|------|------|
| Pre-deploy | Validate metadata SQL files | `validate_metadata_sql.py` |
| Phase 1 | Deploy Lakehouses, Warehouses, Eventhouses | `fabric-cicd` |
| **ID Replace** | **Swap all Dev GUIDs → target GUIDs in Git files on disk** | **`Deploy-WorkspaceArtifacts-And-ReplaceIds.ps1`** |
| Phase 2 | Deploy Notebooks + Environments | `fabric-cicd` |
| Phase 3 | Deploy DACPAC to Warehouse | `SqlPackage` |
| **ID Replace** | **Swap Notebook + Environment IDs** (now that Phase 2 created them) | **`Deploy-WorkspaceArtifacts-And-ReplaceIds.ps1`** |
| Phase 4 | Deploy Pipelines, Variable Library, Reports, Semantic Models | `fabric-cicd` |
| Post-deploy | Deploy metadata SQL records | `Deploy-MetadataRecords.ps1` |
| Post-deploy | Deploy custom `.py` files to `Files/custom_functions/` | `Deploy-CustomNotebooks.ps1` |

> 💡 **DEV deployments** skip ID replacement phases entirely via the `-SkipIdReplacement` switch, since the source and target workspace are the same.

### Pipeline Files

| Purpose | Azure DevOps | GitHub Actions |
|---------|--------------|----------------|
| Main orchestration | `ado_pipelines/Workspace_CICD/orchestration.yml` | `.github/workflows/workspace_cicd_orchestration.yml` |
| DEV release (deploy + test) | `ado_pipelines/Workspace_CICD/orchestration_release_dev.yml` | `.github/workflows/workspace_cicd_dev_release.yml` |
| Release (template) | `ado_pipelines/Workspace_CICD/release.yml` | `.github/workflows/workspace_cicd_release.yml` |
| Test templates | `test-stored-procedures.yml`, `test-pipelines.yml`, `test-notebooks.yml` | Same names with `workspace_cicd_` prefix |

> ⚠️ `release.yml` and `test-*.yml` are **templates** — don't create separate pipelines for them.

---

## 3. How ID Replacement Works

This is the most important thing to understand. **You only ever use Dev workspace GUIDs in your code and metadata.** The CI/CD pipeline automatically rewrites them before deploying to QA/Prod.

### The Mechanism

`Deploy-WorkspaceArtifacts-And-ReplaceIds.ps1` does a **find-and-replace across every file** in your Git folder on the build agent's disk. It runs *between* fabric-cicd deployment phases so that when artifacts are deployed, they already contain the correct target IDs.

Here's exactly what happens:

```
For each artifact type (lakehouses, warehouses, notebooks, environments):
  1. Call Fabric REST API → GET all artifacts from Dev workspace → get their IDs
  2. Call Fabric REST API → GET all artifacts from Target workspace → get their IDs
  3. Match by displayName (e.g., "Bronze" in Dev → "Bronze" in QA)
  4. Find-and-replace the Dev GUID with the Target GUID in ALL files under src/
```

### What Gets Replaced and How

| What | Matched By | Where IDs Appear |
|------|-----------|-----------------|
| Workspace ID | Pipeline parameter (Dev → Target) | Variable Library, notebooks |
| Workspace Name | Pipeline parameter | Power BI connection strings, Variable Library |
| Lakehouse IDs | `displayName` match via Fabric API | Variable Library, notebook defaults |
| Lakehouse SQL Endpoint IDs | Parent lakehouse `displayName` | Variable Library |
| Warehouse IDs | `displayName` match via Fabric API | Variable Library, notebook defaults |
| Warehouse Connection Strings | Parent warehouse `displayName` | Variable Library, datastore configs |
| Notebook IDs | `displayName` match via Fabric API | Variable Library (notebook references) |
| Environment IDs | `displayName` match via Fabric API | Variable Library (`ENV_Default`) |

### Why the Phased Approach?

IDs can only be replaced **after the target artifacts exist**:

1. **Phase 1** deploys Lakehouses/Warehouses → now their IDs exist in the target
2. **Lakehouse/Warehouse ID replacement** runs → rewrites IDs in notebook files and Variable Library on disk
3. **Phase 2** deploys Notebooks/Environments → now *their* IDs exist in the target
4. **Notebook/Environment ID replacement** runs → rewrites IDs in Variable Library on disk
5. **Phase 4** deploys Variable Library (and remaining artifacts) → with all IDs already correct

### What About External Connections?

External connections (Oracle, SQL Server, SFTP) are **not** handled by ID replacement. Instead, they're managed through the `Datastore_Configuration` table — one SQL notebook per environment. See [Datastore Configuration](#8-datastore-configuration).

> 💡 **Bottom line:** Write your metadata with Dev GUIDs. The pipeline does a text-level find-and-replace on the build agent before deploying. Artifacts are matched by `displayName`, so keep names consistent across environments.

---

## 4. Prerequisites

- [ ] **Dev workspace** connected to Git
- [ ] **QA and Prod workspaces** created (not connected to Git)
- [ ] **Service Principals** with Contributor access to each workspace
- [ ] **Federated identity credentials** configured for OIDC (no secrets)

Tools (`fabric-cicd`, `SqlPackage`, `SqlServer` module) are installed automatically by the pipeline.

---

## 5. Setup: Azure DevOps

### Step 1: Create Service Connections

For each SP: **Project Settings** → **Service connections** → **Azure Resource Manager** → **Workload Identity federation (manual)**.

> 📖 [Microsoft docs: Azure Resource Manager service connection](https://learn.microsoft.com/en-us/azure/devops/pipelines/library/connect-to-azure?view=azure-devops)

### Step 2: Create Variable Group

Name: **`fabric_settings`** (must match exactly)

| Variable | Example |
|----------|---------|
| `DEV_SERVICE_CONNECTION_NAME` | `Fabric-Dev-SP` |
| `DEV_WORKSPACE_ID` | `abc12345-...` |
| `QA_SERVICE_CONNECTION_NAME` | `Fabric-QA-SP` |
| `QA_WORKSPACE_ID` | `def67890-...` |
| `PROD_SERVICE_CONNECTION_NAME` | `Fabric-Prod-SP` |
| `PROD_WORKSPACE_ID` | `ghi11111-...` |
| `TENANT_ID` | `tenant-guid` |
| `DEV_WORKSPACE_NAME` | `FabricAccelerator-Dev` |
| `WORKSPACE_GIT_FOLDER_NAME` | `MyWorkspace` |

> 💡 Find workspace IDs from the URL: `app.fabric.microsoft.com/groups/{workspace_id}/...`

### Step 3: Create Environments

| Environment | Purpose |
|------------|---------|
| `Fabric-Core-DEV` | Approval gate for DEV (used by DEV release test stage) |
| `Fabric-Core-QA` | Approval gate for QA |
| `Fabric-Core-PROD` | Approval gate for Prod |

### Step 4: Create Pipelines

Create pipelines for:
- `ado_pipelines/Workspace_CICD/orchestration.yml`
- `ado_pipelines/Workspace_CICD/orchestration_release_dev.yml`

Save without running — configure trigger paths first.

---

## 6. Setup: GitHub Actions

### Step 1: Federated Identity Credentials

For each SP → **Azure AD** → **App registrations** → **Certificates & secrets** → **Federated credentials**. Add one credential per GitHub environment (`development`, `qa`, `production`).

> 📖 [Microsoft docs: Configure federated identity](https://learn.microsoft.com/en-tra/workload-id/workload-identity-federation-create-trust?pivots=identity-wif-apps-methods-azp)

### Step 2: Create Environments

**Settings** → **Environments**: `development`, `qa`, `production`. Add required reviewers to `qa` and `production`.

### Step 3: Environment Secrets

For **each** environment:

| Secret | Description |
|--------|-------------|
| `SERVICE_PRINCIPAL_CLIENT_ID` | SP client ID for this environment |
| `TENANT_ID` | Azure AD tenant ID |
| `SUBSCRIPTION_ID` | Azure subscription ID |

For `development` only, also add `DEV_SERVICE_PRINCIPAL_CLIENT_ID`.

### Step 4: Repository Variables

**Settings** → **Secrets and variables** → **Actions** → **Variables**:

| Variable | Example |
|----------|---------|
| `DEV_WORKSPACE_ID` | `abc12345-...` |
| `QA_WORKSPACE_ID` | `def67890-...` |
| `PROD_WORKSPACE_ID` | `ghi11111-...` |
| `WORKSPACE_GIT_FOLDER_NAME` | `MyWorkspace` |

---

## 7. Configure Trigger Paths

> ⚠️ **Required for both platforms.** Variables can't be used in trigger paths.

Replace `YourWorkspaceFolderName` with your actual Git folder name in:

**Azure DevOps:**

| File | Replace |
|------|---------|
| `orchestration.yml` | `YourWorkspaceFolderName/*` → `MyWorkspace/*` |
| `orchestration_release_dev.yml` | `YourWorkspaceFolderName/**` → `MyWorkspace/**` |

**GitHub Actions:**

| File | Replace |
|------|---------|
| `workspace_cicd_orchestration.yml` | `YourWorkspaceFolderName/*` and `YourWorkspaceFolderName/**/*` |
| `workspace_cicd_dev_release.yml` | `YourWorkspaceFolderName/**` |

---

## 8. Datastore Configuration

Replaces `parameter.yml` (fabric-cicd's parameterization). Each environment gets its own SQL notebook:

```
src/datastores/
├── datastore_DEV.Notebook/notebook-content.sql
├── datastore_QA.Notebook/notebook-content.sql
└── datastore_PROD.Notebook/notebook-content.sql
```

Each populates `dbo.Datastore_Configuration` with environment-specific GUIDs:

```sql
TRUNCATE TABLE dbo.Datastore_Configuration;

INSERT INTO [dbo].[Datastore_Configuration]
    (Datastore_Name, Datastore_Type, Datastore_ID, Workspace_ID,
     Workspace_Name, Medallion_Layer, Endpoint, Connection_ID)
VALUES
('bronze',   'Lakehouse', '<lakehouse-guid>', '<workspace-guid>', 'qa', 'Bronze', NULL, NULL),
('silver',   'Lakehouse', '<lakehouse-guid>', '<workspace-guid>', 'qa', 'Silver', NULL, NULL),
('gold',     'Lakehouse', '<lakehouse-guid>', '<workspace-guid>', 'qa', 'Gold',   NULL, NULL),
('metadata', 'Warehouse', '<warehouse-guid>', '<workspace-guid>', 'qa', 'Gold',   '<endpoint>', NULL);
```

> ⚠️ **You must create a datastore notebook for each environment.** Without it, CI/CD promotion fails.

**External connections** (Oracle, SQL Server, SFTP) don't need CI/CD ID replacement. Metadata references them by `datastore_name`, which resolves to the environment-specific `Connection_ID` from `Datastore_Configuration` at runtime.

---

## 9. Testing

Three test suites run in parallel after deploying to **QA** (and optionally **DEV**) (~16 min total):

| Suite | Duration | Location |
|-------|----------|----------|
| Stored Procedure Tests | ~3 min | `integration_tests/stored_procedures/` |
| Pipeline Integration Tests | ~12 min | `integration_tests/pipelines/` |
| Notebook Integration Tests | ~16 min | `integration_tests/notebooks/` |

**Isolation:** Pipeline tests use negative Table_IDs (`-99999`). Notebook tests upload to `Files/integration_tests/`. All produce JUnit XML results.

**Skipping:** Azure DevOps — uncheck options in manual runs. GitHub Actions — set inputs to `false`.

**DEV testing:** The DEV release pipeline also runs the same 3 test suites after deployment. Since source and target are the same workspace, test workflows pass `skip_id_replacements: true` to skip the ID mappings download/apply steps.

> ⚠️ **Integration tests are not run against PROD.** They write test data (negative Table_IDs, test files, Delta tables) into the target environment and consume production compute capacity. QA tests validate the code; for PROD, rely on post-deployment smoke tests and monitoring instead. See [FAQ: Should I run integration tests in production?](FAQ.md#should-i-run-integration-tests-in-production)

---

## 10. Day-to-Day Workflow

### Data Engineers (Metadata)

```
Feature branch → edit metadata SQL → PR to development → auto-deploys to Dev + runs tests
→ PR to main → full deploy to QA → tests → PROD
```

### Platform Engineers (Notebooks/Pipelines)

```
Feature branch → edit in Dev workspace → commit via Fabric Git → PR to development
→ auto-deploys to Dev + runs tests → PR to main → full deploy to QA → tests → PROD
```

### What Triggers What

| Change | Branch | Pipeline |
|--------|--------|----------|
| Any workspace file | `development` | DEV Release (deploy via fabric-cicd + metadata + custom notebooks + 3 parallel test suites) |
| Any workspace file | `main` | Full Orchestration (build DACPACs → QA deploy → QA test → PROD deploy) |
| Manual dispatch | any | Configurable stages (each pipeline has toggles for deploy + test options) |

---

## 11. Troubleshooting

| Issue | Fix |
|-------|-----|
| "metadata validation" failure | Run `python .github/skills/metadata-validation/validate_metadata_sql.py <file>` locally |
| "artifact not found" during ID replacement | Target workspace is missing an artifact. Run full workspace deployment first (`deploy_workspace_artifacts = true`) |
| DACPAC deployment fails | Schema drift — check for manual changes in target warehouse |
| Tests timeout | Retry; consider scaling Fabric capacity during deployments |
| "Workspace not found" | Wrong workspace ID in variables — verify GUIDs |
| Metadata not deploying | Git timestamps unchanged — amend commit or touch the file |
| Custom notebooks not deploying | Notebook not referenced in metadata SQL via `instantiate_notebook()` |

### Verify Post-Deployment

```sql
SELECT * FROM dbo.Data_Pipeline_Metadata_Orchestration WHERE Trigger_Name = '{trigger}';
SELECT * FROM dbo.Metadata_Files ORDER BY Last_Modified DESC;
SELECT * FROM dbo.Datastore_Configuration;
```

---

## 12. FAQ

**Do I need `parameter.yml`?** No. The `Datastore_Configuration` table replaces it. Artifact IDs (lakehouses, notebooks, etc.) are swapped automatically by displayName matching.

**Deploy to QA only?** Yes — uncheck Prod in Azure DevOps or set `deploy_to_prod: false` in GitHub Actions.

**Only changed metadata?** The DEV release pipeline deploys all workspace artifacts plus metadata on every push to `development`. On `main`, the full orchestration pipeline runs, but `Deploy-MetadataRecords.ps1` only executes changed files (incremental via Git timestamps).

**What does `-SkipIdReplacement` do?** It tells `Deploy-WorkspaceArtifacts-And-ReplaceIds.ps1` to skip all ID replacement API calls and find-and-replace logic. Used by the DEV pipeline where source and target are the same workspace, so no ID translation is needed.

**Add a new environment?** Create workspace → create SP → add variables/secrets → create `datastore_{ENV}.Notebook` → add deployment stage to orchestration YAML.

**Rollbacks?** Revert commit → push to `main` → pipeline re-deploys previous state. Metadata is idempotent (DELETE then INSERT).

**Why deployment instead of Git Sync for DEV?** As of February 2026, Fabric Warehouse does not support Git sync when the caller uses a service principal. Since Git sync is all-or-nothing at the workspace level, this blocks syncing **all** artifacts — not just the warehouse. The accelerator uses `fabric-cicd` deployment instead. For warehouse schema, DACPAC deployment is used.

**Can I run manually?** Yes — both platforms support manual dispatch with toggles for each stage.

**What's `workspace_cicd.py`?** Don't edit it. Placeholders (`INSERT_WORKSPACEID`, etc.) are replaced at runtime by `Deploy-WorkspaceArtifacts-And-ReplaceIds.ps1`.

---

## Setup Checklist

### Azure DevOps
- [ ] Create Service Connections (one per SP)
- [ ] Create `fabric_settings` Variable Group
- [ ] Create `Fabric-Core-DEV`, `Fabric-Core-QA`, and `Fabric-Core-PROD` environments with approvers
- [ ] Create pipelines from `orchestration.yml` and `orchestration_release_dev.yml`
- [ ] Replace `YourWorkspaceFolderName` in trigger paths
- [ ] Create datastore notebooks for each environment
- [ ] Run a test deployment

### GitHub Actions
- [ ] Configure federated identity credentials per SP + environment
- [ ] Create `development`, `qa`, `production` environments with approvers
- [ ] Add environment secrets and repository variables
- [ ] Replace `YourWorkspaceFolderName` in trigger paths
- [ ] Create datastore notebooks for each environment
- [ ] Run a test deployment
