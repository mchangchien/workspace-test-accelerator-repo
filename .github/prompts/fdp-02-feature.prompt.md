---
agent: agent
description: "Set up a feature branch and workspace for isolated development and testing"
---

# Set Up Feature Branch Development

Set up a feature branch for: **{{ feature_description }}**

## Execution Order

Prompt-specific input: `{{ feature_description }}`.

## `vscode_askQuestions`-First Router

- Question: `What do you need help with in the feature workspace flow?`
- Options:
    - `Create the branch and workspace`
    - `Configure and test the feature workspace`
    - `Promote changes back to dev`
- Follow-up dimensions if still broad: workspace/branch setup, `NB_Setup_Feature_Workspace` configuration, or running tests/validating metadata.
- Route directly once the task is specific; do not dump the full multi-step lifecycle if the user only needs one phase.

## Workflow

1. **Create feature branch & workspace**: Create Git branch from dev → create feature workspace in Fabric → connect workspace to branch (manual UI sync).
2. **Configure with NB_Setup_Feature_Workspace**: Open notebook in feature workspace → set `DATASTORE_NOTEBOOK` and `METADATA_NOTEBOOKS` → Run All (auto-discovers artifacts, updates variables, activates FeatureWorkspaceConfig, executes SQL).
3. **Develop & test**: Create/update metadata SQL files → re-run NB_Setup_Feature_Workspace if metadata changes → run `PL_01a_For_Each_Trigger_Step` to test.
4. **Commit & PR to dev**: Commit metadata SQL to Git → create PR to dev → CI/CD applies metadata to dev workspace.
5. **Promote to production**: After dev validation, create PR to main → CI/CD deploys to qa/prod → monitor execution.

## Documentation Reference

For detailed setup instructions, use `grep_search` with the following patterns:

| Topic | File | Search Pattern |
|-------|------|----------------|
| Multi-Developer Setup | `docs/DevOps.md` | `# 2. Enabling a Multi-Developer Environment` |
| Feature Workspace Testing | `docs/FAQ.md` | `### How do I test metadata changes in my feature workspace` |
| Steps After Branching Out | `docs/DevOps.md` | `## Steps After Branching Out` |
