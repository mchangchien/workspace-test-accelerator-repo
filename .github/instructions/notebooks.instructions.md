---
applyTo: "**/*.Notebook/**"
---

# Notebook Instructions

> Auto-applied when working on notebook files (any `*.Notebook/` folder under the workspace Git folder).

---

## Architecture Context

Notebooks are the processing engine of the accelerator. They sit in the **Processing Layer** of this flow:

```
Orchestration (PL_01a/01b) → Metadata (Stored Procedures) → Data Movement (PL_02) → Processing (PL_03 → NB_Batch_Processing) → Logging
```

---

## Core Notebooks (Require Full Checklist)

| Notebook | Purpose | Key Functions |
|----------|---------|---------------|
| `NB_Helper_Functions_1` | Transformations, data quality, merge logic, SCD2 | `transformation_functions()`, `execute_data_quality_checks()`, `merge_data()` |
| `NB_Helper_Functions_2` | DDL generation, file ingestion utilities | `build_source_column_definitions()`, `apply_source_type_casts()`, `ingest_raw_files()` |
| `NB_Helper_Functions_3` | Orchestration, configuration, Spark session setup | `parse_json_metadata()`, `parse_source_configuration()`, `parse_spark_configuration()` |
| `NB_Batch_Processing` | Main processing engine — calls all helper functions | Entry point; orchestrates entire batch flow |

### NB_Batch_Processing — Orchestration Only

`NB_Batch_Processing` is a **pure orchestration notebook**. It must contain **ONLY** helper-function calls, variable assignments from their return values, and control flow (`if`/`try`/`for`) that decides *which* helpers to call. **All code logic — including data transformations, JSON serialization, string formatting, conditional computations, and any other business/processing logic — MUST live in helper functions** (`NB_Helper_Functions_1/2/3`).

If you need to add new behavior that is invoked from `NB_Batch_Processing`, implement it as a helper function and call it from the orchestration notebook.

---

## Utility Notebooks

| Notebook | Purpose |
|----------|---------|
| `NB_Generate_Lineage` | Generates data lineage records into Data_Pipeline_Lineage table |
| `NB_Run_Exploratory_Data_Analysis` | Runs exploratory data analysis on target tables |
| `NB_Integration_Tests` | Executes integration test suite for validation |

---

## Key Relationships (Impact Matrix)

| If You Change... | You May Also Need to Change... |
|------------------|-------------------------------|
| **Metadata Table schema** | Stored procedures that read/write it, notebooks that consume the data |
| **Stored Procedure output** | Pipelines that call it, notebooks that use the results |
| **Pipeline parameters** | Stored procedures providing the params, notebooks receiving them |
| **Notebook helper functions** | Other notebooks that call them, tests that validate them |
| **Config attributes** | Metadata reference docs, validation script, all consuming code |

---

## 🚫 FORBIDDEN

| ❌ Never Do This | Why |
|------------------|-----|
| Put code logic in `NB_Batch_Processing` | It is a pure orchestration notebook — all logic belongs in helper functions |
| Put top-level imports in custom notebooks (`Custom_*`) | Custom notebooks execute via `run_cell()` in the shared IPython namespace — top-level imports pollute `globals()` and can shadow critical symbols (e.g., the `f` alias for `pyspark.sql.functions`). Move all imports inside the function body. CI/CD validation enforces this. |
| Use `from X import *` in custom notebooks | Wildcard imports dump arbitrary names into the shared namespace — especially dangerous at scale with hundreds of custom functions |
| Make notebook changes without loading checklist | Will miss required sync steps |
| Add config attributes without updating canonical metadata reference | Validation and docs will be wrong |
| Change function signatures without updating docs | Breaks examples and user understanding |
| Deliver changes without listing follow-up items | User won't know what else needs updating |
| Skip unit test updates | Regressions will go undetected |

---

## Documentation Lookup

See [documentation-index.md](../common-patterns/documentation-index.md) for the shared index. Notebook-specific search patterns:

| Topic | File | Search Pattern |
|-------|------|----------------|
| Notebooks for Data Movement | `docs/CORE_COMPONENTS_REFERENCE.md` | `## Notebooks for Data Movement` |
| Custom Transformation Functions | `docs/DATA_TRANSFORMATION_GUIDE.md` | `## Using a custom function as a data transformation step` |
| Why Notebooks Not Wheel Files | `docs/FAQ.md` | `### Why does the solution use notebooks instead of wheel files?` |

---

## 🔴 MANDATORY: After Making Changes to Core Notebooks

You MUST complete ALL steps before delivering to the user:

### Step 1: Refresh Published Examples
Update documentation that references the changed functionality:
- `docs/DATA_INGESTION_GUIDE.md` — ingestion walkthroughs
- `docs/DATA_TRANSFORMATION_GUIDE.md` — transformation walkthroughs
- `docs/DATA_MODELING_GUIDE.md` — dimension/fact modeling
- `docs/CORE_COMPONENTS_REFERENCE.md` — pipeline/notebook/SP details
- `docs/MONITORING_AND_LOGGING.md` — logging and reports
- `docs/METADATA_GENERATION_GUIDE.md` — core rules, end-to-end examples
- `docs/LEGACY_CODE_CONVERSION_GUIDE.md` — legacy code conversion workflow
- `docs/TRANSFORMATION_PATTERNS_REFERENCE.md` — transformation SQL INSERT patterns
- `docs/METADATA_SQL_FILE_FORMAT.md` — SQL file format and error prevention

### Step 2: Sync Metadata Reference
If you added/changed/removed configuration options:
- Update the canonical contract in `docs/METADATA_REFERENCE.md`
- Update helper function documentation if signatures changed

### Step 3: Update Validation Logic
If you added new metadata parameters:
- Update the metadata validation logic so `.github/skills/metadata-validation/validate_metadata_sql.py` accepts and validates the new configuration attributes

### Step 4: Re-align Unit Tests
- Add/update tests in `integration_tests/notebooks/` for new behavior
- Remove/rewrite assertions that relied on old implementation
- Run tests to confirm no regressions

### Verification Checklist

Before completing the request, confirm:

- [ ] Documentation examples are updated (if applicable)
- [ ] Metadata reference reflects any new or changed attributes
- [ ] Metadata validation accepts new configurations (if applicable)
- [ ] Unit tests added/updated for changed behavior
- [ ] User is informed of any manual follow-up needed
