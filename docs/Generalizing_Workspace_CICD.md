# Generalizing the Workspace CI/CD Pipeline

> Last updated: 2026-03-07

> Deploy **any** Fabric workspace from one repo — no per-environment GitHub variables or ADO variable groups for workspace IDs.

---

## The Problem Today

The pipeline requires **multiple GitHub/ADO variables per workspace** — `DEV_WORKSPACE_ID`, a `WORKSPACE_ID` per environment, `WORKSPACE_GIT_FOLDER_NAME`, etc. On top of that, accelerator-specific steps (metadata deployment, custom notebooks, integration tests) fail on workspaces that don't use the accelerator. Managing many workspaces means variable sprawl that's hard to track and easy to break.

---

## The Fix: A Workspace Mapping CSV

Instead of configuring variables per workspace per environment, commit one CSV to the repo:

**`workspace_cicd/workspace_mapping.csv`**

| git_folder_name | dev_workspace_id | qa_workspace_id | prod_workspace_id | deploy_dacpacs | deploy_metadata | deploy_custom_notebooks | run_post_deploy_procs |
|-----------------|------------------|-----------------|---------------------|----------------|-----------------|-------------------------|-----------------------|
| SalesWorkspace | a1b2c3d4-... | e5f6a7b8-... | c9d0e1f2-... | true | false | false | false |
| AcceleratorWorkspace | 11112222-... | 33334444-... | 55556666-... | true | true | true | true |
| ReportsOnly | aaaabbbb-... | ccccdddd-... | eeeeffff-... | false | false | false | false |

**Add a workspace → add a row. That's it.**

### What each column controls

- **`git_folder_name`** — which repo folder has this workspace's artifacts
- **`dev_workspace_id`** — the source GUIDs that need to be found-and-replaced during deployment
- **`qa/prod_workspace_id`** — target workspace for each environment
- **`deploy_dacpacs`** — set `true` only if the workspace has warehouses
- **`deploy_metadata`** / **`deploy_custom_notebooks`** — set `true` only for accelerator workspaces; `false` skips those steps entirely
- **`run_post_deploy_procs`** — set `true` for workspaces that have stored procedures to run after deployment (e.g., populating reference tables like `Date_Dimension`). The script is idempotent — it checks whether tables are already populated and skips if so

### How the pipeline uses it

1. A new step at the top of the orchestration workflow reads the CSV and looks up the row matching the workspace being deployed.
2. The values from that row are passed as parameters to the release workflow — replacing what used to come from `${{ vars.WORKSPACE_ID }}`, `${{ vars.DEV_WORKSPACE_ID }}`, etc.
3. For **push triggers**, the pipeline detects which git folder changed (`git diff`), looks it up in the CSV, and deploys that workspace automatically.

### What still lives in secrets

Authentication credentials **cannot** go in a CSV checked into Git. These stay as GitHub Secrets / ADO service connections:

- `SERVICE_PRINCIPAL_CLIENT_ID`, `TENANT_ID`, `SUBSCRIPTION_ID`
- ADO service connection names

---

## Accelerator vs. Generic — It's Just the CSV Flags

The pipeline already has toggle-gated steps. The CSV columns replace what used to be manual workflow checkboxes:

| Pipeline Step | Runs for generic workspaces? | Controlled by |
|---------------|------------------------------|---------------|
| Deploy workspace artifacts + ID replacement | ✅ Always | Core step — always runs |
| Extract & deploy DACPACs | ✅ If warehouses exist | `deploy_dacpacs` |
| Validate & deploy metadata records | ❌ Accelerator only | `deploy_metadata` |
| Deploy custom function notebooks | ❌ Accelerator only | `deploy_custom_notebooks` |
| Run post-deployment stored procedures | ✅ If warehouses need reference data | `run_post_deploy_procs` |
| Run integration tests | ❌ Accelerator only | Add a `run_tests` column if needed |

Set the last three to `false` and the pipeline becomes a **generic Fabric workspace CI/CD** — it deploys artifacts via `fabric-cicd` and replaces environment-specific IDs. Nothing more.
