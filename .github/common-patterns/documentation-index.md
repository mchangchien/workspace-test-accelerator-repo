# Documentation Index

Use this shared index instead of repeating topic-to-file lookup tables across prompts and instructions.

## Global Accelerator Guidance

| Topic | Primary file | Search hint |
|-------|--------------|-------------|
| FAQ and common operations | `docs/FAQ.md` | product area keyword or task name |
| Metadata contract, overview, and validation | `docs/METADATA_REFERENCE.md` | metadata, validation, accepted values, configuration |
| Data ingestion scenarios | `docs/DATA_INGESTION_GUIDE.md` | source type, file format, custom function |
| Data transformation scenarios | `docs/DATA_TRANSFORMATION_GUIDE.md` | transformation name, DQ check, CDF, entity resolution |
| Data modeling (dim/fact) | `docs/DATA_MODELING_GUIDE.md` | dimension, fact, surrogate key, SCD2 |
| Core components (pipelines, notebooks, SPs) | `docs/CORE_COMPONENTS_REFERENCE.md` | pipeline name, notebook, stored procedure, helper function |
| Monitoring, logging, reports | `docs/MONITORING_AND_LOGGING.md` | logging, lineage, schema, DQ notification, report |
| DevOps and deployment | `docs/DevOps.md` | branch, deployment, pipeline, workspace |
| Restarting from failure | `docs/Restarting_Pipelines_From_Failure.md` | `Failed`, `restart`, `re-run` |

## Metadata and Authoring

| Topic | Primary file | Search hint |
|-------|--------------|-------------|
| Metadata contract and accepted values | `docs/METADATA_REFERENCE.md` | category name, config name, accepted value, attribute |
| Metadata authoring workflow | `docs/METADATA_AUTHORING_WORKFLOW.md` | authoring step, validation, workflow |
| Metadata generation and structure | `docs/METADATA_GENERATION_GUIDE.md` | table name, medallion, end-to-end examples |
| Legacy code conversion | `docs/LEGACY_CODE_CONVERSION_GUIDE.md` | legacy, conversion, decompose, mapping |
| Metadata validation rules | `.github/skills/metadata-validation/SKILL.md` | validator rule, failure message |
| Transformation escalation | `docs/TRANSFORMATION_DECISION_TREE.md` | tier, built-in vs custom, escalation |
| Custom function choice | `docs/CUSTOM_FUNCTION_SELECTION.md` | custom function type, source vs staging, table vs file |
| Transformation patterns | `docs/TRANSFORMATION_PATTERNS_REFERENCE.md` | transformation name or `data_transformation_steps` |
| DQ patterns and checks | `docs/METADATA_GENERATION_GUIDE.md` | `data_quality`, DQ check name |
| SQL file format and error prevention | `docs/METADATA_SQL_FILE_FORMAT.md` | SQL file format, file naming, error prevention |
| Ingestion pattern selection | `docs/INGESTION_PATTERNS_REFERENCE.md` | source type, ingestion pattern, custom source |

## Observability and Runtime

| Topic | Primary file | Search hint |
|-------|--------------|-------------|
| Run history and monitoring | `docs/FAQ.md` | `logging`, `monitor`, `lineage`, `run history` |
| Table observability references | `.github/skills/table-observability/SKILL.md` | route by domain: RH, DQ, SC, LN, DP, MC, LD |
| Pipeline debugging | `docs/Restarting_Pipelines_From_Failure.md` | failed trigger, failed table, restart |
| Trigger design and dependencies | `docs/Trigger_Design_and_Dependency_Management.md` | trigger, orchestration, dependency, parallelism |

## Notebooks and Internals

| Topic | Primary file | Search hint |
|-------|--------------|-------------|
| Notebook update checklist | `docs/Notebook_Update_Checklist.md` | notebook update, follow-up, sync |
| Extending the accelerator | `docs/Extending_the_Accelerator.md` | custom function, extending, helper |
| Batch ingestion notebook | `docs/CORE_COMPONENTS_REFERENCE.md` | `NB_Batch_Processing` |

## Code and Deployment Assets

| Topic | Primary file | Search hint |
|-------|--------------|-------------|
| Metadata deployment behavior | `automation_scripts/Deploy-MetadataRecords.ps1` | deployment step or parameter |
| Shared execution context and Variable Library resolution | `automation_scripts/resolve_execution_context.py` | branch, override, variable name, execution context |
| Fabric connection and warehouse resolution | `automation_scripts/resolve_metadata_warehouse_from_datastore.py` | bootstrap, token, endpoint |

## Use Pattern

1. Search `docs/FAQ.md` first for common operational questions.
2. Fall back to the canonical reference doc for metadata, decisions, or ingestion pattern choice.
3. Use source files only when the docs and skill references do not answer the question.