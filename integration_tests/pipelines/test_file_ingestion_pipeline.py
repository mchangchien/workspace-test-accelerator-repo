"""
End-to-End Tests for File Ingestion Pipeline
=============================================

ARCHITECTURE:
- ONE pipeline call (PL_01a_For_Each_Trigger_Step) processes ALL Table_IDs for a Trigger_Name
- Tests register multiple Table_IDs under ONE test trigger
- Pipeline is triggered ONCE and processes all registered entities
- Cleanup happens at the END of all tests (session scope)

FLOW:
1. Setup: Create test files in OneLake, insert test metadata (NEGATIVE Table_IDs)
2. Execute: Run pipeline ONCE with test Trigger_Name
3. Validate: Check logs and data for each Table_ID
4. Cleanup: Remove all test artifacts (session-scoped)

CRITICAL: All test Table_IDs are NEGATIVE to ensure isolation from production.

Author: Pipeline Integration Tests
Date: 2026
"""

import os
import pytest
import uuid
import time
import functools
import requests
from typing import Dict, Any

from conftest import (
    run_pipeline,
    insert_test_orchestration,
    insert_test_primary_config,
    get_log_entries,
    wait_for_log_entry,
    upload_file_to_lakehouse,
    create_test_directory,
    delete_directory_from_lakehouse,
    delete_table_from_lakehouse,
    get_onelake_token,
    TEST_TABLE_ID_BASE
)

# Fixed test directory name - cleared at start of each run
TEST_DATA_DIRECTORY = "_integration_test_data"

# All test tables use this schema to isolate from production data
TEST_SCHEMA = "reserved_for_testing"


# ==============================================================================
# HELPER: Skip decorator for CI/CD-only tests
# ==============================================================================

def requires_cicd_auth(func):
    """Decorator to skip tests that require CI/CD authentication."""
    @functools.wraps(func)
    @pytest.mark.skipif(
        os.environ.get('FABRIC_TEST_AUTH_TYPE', 'interactive') == 'interactive',
        reason="Pipeline tests require access_token auth (CI/CD)"
    )
    def wrapper(*args, **kwargs):
        return func(*args, **kwargs)
    return wrapper


# ==============================================================================
# SESSION-SCOPED FIXTURES: Setup once, cleanup once
# ==============================================================================

@pytest.fixture(scope='session')
def test_trigger_name():
    """Single trigger name for all tests in this session."""
    return f"_INTEGRATION_TEST_{uuid.uuid4().hex[:8].upper()}"


@pytest.fixture(scope='session')
def test_table_ids():
    """
    Allocate a pool of negative Table_IDs for all tests.
    Returns a dict mapping test names to their Table_IDs.
    """
    base = TEST_TABLE_ID_BASE
    return {
        'csv_basic': base - 1,
        'csv_missing_file': base - 2,
        'csv_large_batch': base - 3,
        'multi_step_1': base - 6,
        'multi_step_2': base - 7,
        'parallel_1': base - 8,
        'parallel_2': base - 9,
        'parallel_3': base - 10,
    }


@pytest.fixture(scope='session')
def fabric_api_session(fabric_api):
    """Session-scoped API configuration."""
    return fabric_api


@pytest.fixture(scope='session')
def pipeline_ids_session(pipeline_ids):
    """Session-scoped pipeline IDs."""
    return pipeline_ids


@pytest.fixture(scope='session')
def lakehouse_info_session(lakehouse_info):
    """Session-scoped lakehouse info."""
    return lakehouse_info


@pytest.fixture(scope='session')
def pipeline_execution(
    db_connection,
    fabric_api_session,
    pipeline_ids_session,
    lakehouse_info_session,
    test_trigger_name,
    test_table_ids,
    request
):
    """
    Session-scoped fixture that:
    1. Creates test directory in OneLake
    2. Uploads all test files
    3. Inserts all test metadata
    4. Runs the pipeline ONCE
    5. Returns results for validation
    
    Cleanup is registered via request.addfinalizer() so it ALWAYS runs,
    even if fixture setup fails partway through.
    """
    workspace_id = lakehouse_info_session['workspace_id']  # From Variable Library
    metadata_lakehouse_id = lakehouse_info_session['id']  # From Variable Library
    metadata_lakehouse_name = lakehouse_info_session['name']  # From Variable Library
    
    print(f"\n📍 Target OneLake location (from Variable Library):")
    print(f"   Workspace ID:  {workspace_id}")
    print(f"   Lakehouse:     {metadata_lakehouse_name} ({metadata_lakehouse_id})")
    print(f"   OneLake path:  https://onelake.dfs.fabric.microsoft.com/{workspace_id}/{metadata_lakehouse_id}/Files/")
    
    # Track created resources for cleanup
    created_table_ids = list(test_table_ids.values())
    created_tables = []
    test_files = {}
    
    # =========================================================================
    # REGISTER CLEANUP (runs even if setup fails partway through)
    # =========================================================================
    def _cleanup():
        """Guaranteed cleanup of all test artifacts."""
        cleanup_errors = []
        
        # --- 1. Clean up metadata records (all negative Table_IDs) ---
        sql_cleanup_queries = [
            "DELETE FROM dbo.Data_Pipeline_Logs WHERE Table_ID < 0",
            "DELETE FROM dbo.Data_Pipeline_Metadata_Advanced_Configuration WHERE Table_ID < 0",
            "DELETE FROM dbo.Data_Pipeline_Metadata_Primary_Configuration WHERE Table_ID < 0",
            "DELETE FROM dbo.Data_Pipeline_Metadata_Orchestration WHERE Table_ID < 0",
        ]
        try:
            cleanup_cursor = db_connection.cursor()  # Fresh cursor (auto-reconnects)
            for query in sql_cleanup_queries:
                cleanup_cursor.execute(query)
            db_connection.commit()
        except Exception as e:
            cleanup_errors.append(f"SQL cleanup failed: {e}")
        
        # --- 2. Delete only this test's table directories from OneLake ---
        # Don't delete the entire reserved_for_testing/ schema directory because
        # notebook integration tests (running in parallel) also use it.
        try:
            token = get_onelake_token()
            base_url = "https://onelake.dfs.fabric.microsoft.com"
            for table_entity in created_tables:
                # table_entity is e.g. "reserved_for_testing.test_csv_basic"
                table_dir = table_entity.replace('.', '/')
                table_path = f"{workspace_id}/{metadata_lakehouse_id}/Tables/{table_dir}"
                delete_url = f"{base_url}/{table_path}?recursive=true"
                resp = requests.delete(delete_url, headers={'Authorization': f'Bearer {token}'})
                if resp.status_code in (200, 202, 204):
                    print(f"   ✓ Deleted table directory: Tables/{table_dir}/")
                elif resp.status_code == 404:
                    pass  # Table directory never existed, nothing to clean
                else:
                    cleanup_errors.append(
                        f"Table directory cleanup failed for {table_dir}: {resp.status_code} - {resp.text}"
                    )
        except Exception as e:
            cleanup_errors.append(f"OneLake table cleanup failed: {e}")
        
        # --- 3. Delete test files directory ---
        try:
            delete_directory_from_lakehouse(workspace_id, metadata_lakehouse_id, TEST_DATA_DIRECTORY)
        except Exception as e:
            cleanup_errors.append(f"Test files cleanup failed: {e}")
        
        if cleanup_errors:
            print(f"\n⚠️ Cleanup had {len(cleanup_errors)} errors:")
            for err in cleanup_errors:
                print(f"  - {err}")
        else:
            print("\n✅ Test cleanup completed successfully")
    
    request.addfinalizer(_cleanup)
    
    # =========================================================================
    # PRE-CLEANUP: Remove any leftover test data from previous runs
    # =========================================================================
    cleanup_queries = [
        "DELETE FROM dbo.Data_Pipeline_Logs WHERE Table_ID < 0",
        "DELETE FROM dbo.Data_Pipeline_Metadata_Advanced_Configuration WHERE Table_ID < 0",
        "DELETE FROM dbo.Data_Pipeline_Metadata_Primary_Configuration WHERE Table_ID < 0",
        "DELETE FROM dbo.Data_Pipeline_Metadata_Orchestration WHERE Table_ID < 0",
    ]
    setup_cursor = db_connection.cursor()  # Fresh cursor for all setup operations
    for query in cleanup_queries:
        try:
            setup_cursor.execute(query)
        except Exception:
            pass  # Ignore errors during pre-cleanup
    db_connection.commit()
    print("\n🧹 Pre-cleanup: Removed any leftover test metadata from previous runs")
    
    # =========================================================================
    # PRE-CLEANUP STEP 2: Drop leftover pipeline test tables from metadata lakehouse
    # Don't delete the entire reserved_for_testing/ schema directory because
    # notebook integration tests (running in parallel) also use it.
    # =========================================================================
    pipeline_test_tables = [
        "test_csv_basic", "test_csv_missing", "test_csv_large",
        "test_step1", "test_step2",
        "test_parallel_1", "test_parallel_2", "test_parallel_3",
    ]
    print(f"🗑️ Pre-cleanup: Removing leftover pipeline test tables from Tables/{TEST_SCHEMA}/...")
    try:
        token = get_onelake_token()
        base_url = "https://onelake.dfs.fabric.microsoft.com"
        for table_name in pipeline_test_tables:
            table_path = f"{workspace_id}/{metadata_lakehouse_id}/Tables/{TEST_SCHEMA}/{table_name}"
            delete_url = f"{base_url}/{table_path}?recursive=true"
            resp = requests.delete(delete_url, headers={'Authorization': f'Bearer {token}'})
            if resp.status_code in (200, 202, 204):
                print(f"   ✓ Deleted table directory: Tables/{TEST_SCHEMA}/{table_name}/")
            elif resp.status_code == 404:
                pass  # No leftover
            else:
                print(f"   ⚠️ Pre-cleanup delete for {table_name} returned {resp.status_code}: {resp.text}")
    except Exception as e:
        print(f"   ⚠️ Pre-cleanup table delete failed: {e}")
    print("   ✓ Delta table pre-cleanup complete")
    
    # =========================================================================
    # STEP 1: Clear and recreate test directory (use fixed name, not UUID)
    # =========================================================================
    test_dir = TEST_DATA_DIRECTORY
    
    # Delete existing directory and all contents
    print(f"🗑️ Clearing test directory: {test_dir}")
    delete_result = delete_directory_from_lakehouse(workspace_id, metadata_lakehouse_id, test_dir)
    if delete_result.get('was_deleted'):
        print(f"   ✓ Deleted existing test directory")
    
    # Recreate clean directory
    create_test_directory(workspace_id, metadata_lakehouse_id, test_dir)
    print(f"   ✓ Created fresh test directory")
    
    # =========================================================================
    # STEP 2: Create test files
    # =========================================================================
    
    # CSV Basic Test File
    csv_basic = """id,name,value,created_date
1,Test One,100.50,2026-01-01
2,Test Two,200.75,2026-01-02
3,Test Three,300.25,2026-01-03
"""
    path = f"{test_dir}/csv_basic.csv"
    result = upload_file_to_lakehouse(workspace_id, metadata_lakehouse_id, path, csv_basic.encode('utf-8'))
    print(f"   ✓ Uploaded csv_basic.csv → {result.get('onelake_url', path)}")
    test_files['csv_basic'] = path
    
    # CSV Large Batch Test File (100 rows)
    rows = ["id,name,value,created_date"]
    for i in range(1, 101):
        rows.append(f"{i},Record {i},{i * 10.5},2026-01-{(i % 28) + 1:02d}")
    csv_large = "\n".join(rows) + "\n"
    path = f"{test_dir}/csv_large.csv"
    result = upload_file_to_lakehouse(workspace_id, metadata_lakehouse_id, path, csv_large.encode('utf-8'))
    print(f"   ✓ Uploaded csv_large.csv ({len(rows)} rows) → {result.get('onelake_url', path)}")
    test_files['csv_large_batch'] = path
    
    # Multi-step test files
    csv_step1 = "id,value\n1,step1_data\n"
    path = f"{test_dir}/step1.csv"
    result = upload_file_to_lakehouse(workspace_id, metadata_lakehouse_id, path, csv_step1.encode('utf-8'))
    print(f"   ✓ Uploaded step1.csv → {result.get('onelake_url', path)}")
    test_files['multi_step_1'] = path
    
    csv_step2 = "id,value\n2,step2_data\n"
    path = f"{test_dir}/step2.csv"
    result = upload_file_to_lakehouse(workspace_id, metadata_lakehouse_id, path, csv_step2.encode('utf-8'))
    print(f"   ✓ Uploaded step2.csv → {result.get('onelake_url', path)}")
    test_files['multi_step_2'] = path
    
    # Parallel test files (all Order 4)
    for i in range(1, 4):
        csv_parallel = f"id,value\n{i},parallel_{i}\n"
        path = f"{test_dir}/parallel_{i}.csv"
        result = upload_file_to_lakehouse(workspace_id, metadata_lakehouse_id, path, csv_parallel.encode('utf-8'))
        print(f"   ✓ Uploaded parallel_{i}.csv → {result.get('onelake_url', path)}")
        test_files[f'parallel_{i}'] = path
    
    # =========================================================================
    # STEP 3: Insert test metadata for ALL entities
    # =========================================================================
    print(f"\n📝 Inserting test metadata (trigger={test_trigger_name}):")
    
    # CSV Basic - Order 1
    table_id = test_table_ids['csv_basic']
    target_entity = f"{TEST_SCHEMA}.test_csv_basic"
    created_tables.append(target_entity)
    insert_test_orchestration(
        setup_cursor,
        trigger_name=test_trigger_name,
        table_id=table_id,
        target_datastore=metadata_lakehouse_name,
        target_entity=target_entity,
        processing_method='batch',
        primary_keys='id',
        order=1
    )
    insert_test_primary_config(setup_cursor, table_id, 'source_details', 
                               'wildcard_folder_path', test_files['csv_basic'])
    insert_test_primary_config(setup_cursor, table_id, 'source_details', 
                               'datastore_name', metadata_lakehouse_name)  # Variable name, not display name
    insert_test_primary_config(setup_cursor, table_id, 'source_details', 
                               'file_has_header_row', 'true')
    print(f"   ✓ csv_basic: Table_ID={table_id}, entity={target_entity}, order=1, datastore={metadata_lakehouse_name}, source={test_files['csv_basic']}")
    
    # CSV Missing File - Order 2 (runs in parallel with multi_step_2, failure won't block other Order 2 entities)
    table_id = test_table_ids['csv_missing_file']
    target_entity = f"{TEST_SCHEMA}.test_csv_missing"
    created_tables.append(target_entity)
    insert_test_orchestration(
        setup_cursor,
        trigger_name=test_trigger_name,
        table_id=table_id,
        target_datastore=metadata_lakehouse_name,
        target_entity=target_entity,
        processing_method='batch',
        primary_keys='id',
        order=2  # Runs in last iteration alongside multi_step_2
    )
    insert_test_primary_config(setup_cursor, table_id, 'source_details', 
                               'wildcard_folder_path', f'{test_dir}/DOES_NOT_EXIST.csv')
    insert_test_primary_config(setup_cursor, table_id, 'source_details', 
                               'datastore_name', metadata_lakehouse_name)  # Variable name, not display name
    print(f"   ✓ csv_missing_file: Table_ID={table_id}, entity={target_entity}, order=2, datastore={metadata_lakehouse_name}, source={test_dir}/DOES_NOT_EXIST.csv")
    
    # CSV Large Batch - Order 1
    table_id = test_table_ids['csv_large_batch']
    target_entity = f"{TEST_SCHEMA}.test_csv_large"
    created_tables.append(target_entity)
    insert_test_orchestration(
        setup_cursor,
        trigger_name=test_trigger_name,
        table_id=table_id,
        target_datastore=metadata_lakehouse_name,
        target_entity=target_entity,
        processing_method='batch',
        primary_keys='id',
        order=1
    )
    insert_test_primary_config(setup_cursor, table_id, 'source_details', 
                               'wildcard_folder_path', test_files['csv_large_batch'])
    insert_test_primary_config(setup_cursor, table_id, 'source_details', 
                               'datastore_name', metadata_lakehouse_name)  # Variable name, not display name
    insert_test_primary_config(setup_cursor, table_id, 'source_details', 
                               'file_has_header_row', 'true')
    print(f"   ✓ csv_large_batch: Table_ID={table_id}, entity={target_entity}, order=1, datastore={metadata_lakehouse_name}, source={test_files['csv_large_batch']}")
    
    # Multi-step 1 - Order 1 (runs in parallel with other Order 1 entities)
    table_id = test_table_ids['multi_step_1']
    target_entity = f"{TEST_SCHEMA}.test_step1"
    created_tables.append(target_entity)
    insert_test_orchestration(
        setup_cursor,
        trigger_name=test_trigger_name,
        table_id=table_id,
        target_datastore=metadata_lakehouse_name,
        target_entity=target_entity,
        processing_method='batch',
        primary_keys='id',
        order=1
    )
    insert_test_primary_config(setup_cursor, table_id, 'source_details', 
                               'wildcard_folder_path', test_files['multi_step_1'])
    insert_test_primary_config(setup_cursor, table_id, 'source_details', 
                               'datastore_name', metadata_lakehouse_name)  # Variable name, not display name
    insert_test_primary_config(setup_cursor, table_id, 'source_details', 
                               'file_has_header_row', 'true')
    print(f"   ✓ multi_step_1: Table_ID={table_id}, entity={target_entity}, order=1, datastore={metadata_lakehouse_name}, source={test_files['multi_step_1']}")
    
    # Multi-step 2 - Order 2 (must run AFTER multi_step_1 to test ordering)
    table_id = test_table_ids['multi_step_2']
    target_entity = f"{TEST_SCHEMA}.test_step2"
    created_tables.append(target_entity)
    insert_test_orchestration(
        setup_cursor,
        trigger_name=test_trigger_name,
        table_id=table_id,
        target_datastore=metadata_lakehouse_name,
        target_entity=target_entity,
        processing_method='batch',
        primary_keys='id',
        order=2
    )
    insert_test_primary_config(setup_cursor, table_id, 'source_details', 
                               'wildcard_folder_path', test_files['multi_step_2'])
    insert_test_primary_config(setup_cursor, table_id, 'source_details', 
                               'datastore_name', metadata_lakehouse_name)  # Variable name, not display name
    insert_test_primary_config(setup_cursor, table_id, 'source_details', 
                               'file_has_header_row', 'true')
    print(f"   ✓ multi_step_2: Table_ID={table_id}, entity={target_entity}, order=2, datastore={metadata_lakehouse_name}, source={test_files['multi_step_2']}")
    
    # Parallel entities - all Order 1 (run in parallel with other independent entities)
    for i in range(1, 4):
        table_id = test_table_ids[f'parallel_{i}']
        target_entity = f"{TEST_SCHEMA}.test_parallel_{i}"
        created_tables.append(target_entity)
        insert_test_orchestration(
            setup_cursor,
            trigger_name=test_trigger_name,
            table_id=table_id,
            target_datastore=metadata_lakehouse_name,
            target_entity=target_entity,
            processing_method='batch',
            primary_keys='id',
            order=1
        )
        insert_test_primary_config(setup_cursor, table_id, 'source_details', 
                                   'wildcard_folder_path', test_files[f'parallel_{i}'])
        insert_test_primary_config(setup_cursor, table_id, 'source_details', 
                                   'datastore_name', metadata_lakehouse_name)  # Variable name, not display name
        insert_test_primary_config(setup_cursor, table_id, 'source_details', 
                                   'file_has_header_row', 'true')
        print(f"   ✓ parallel_{i}: Table_ID={table_id}, entity={target_entity}, order=1, datastore={metadata_lakehouse_name}, source={test_files[f'parallel_{i}']}")
    
    db_connection.commit()
    
    # Verify metadata was inserted
    setup_cursor.execute(
        "SELECT COUNT(*) FROM dbo.Data_Pipeline_Metadata_Orchestration WHERE Trigger_Name = ?",
        test_trigger_name
    )
    orch_count = setup_cursor.fetchone()[0]
    print(f"\n✅ Inserted {orch_count} orchestration records for trigger: {test_trigger_name}")
    
    # =========================================================================
    # STEP 4: Run pipeline ONCE
    # =========================================================================
    orchestration_pipeline = pipeline_ids_session.get('PL_01a_For_Each_Trigger_Step')
    if not orchestration_pipeline:
        pytest.fail("Orchestration pipeline 'PL_01a_For_Each_Trigger_Step' not found")
    
    print(f"🚀 Running pipeline {orchestration_pipeline} with trigger_name={test_trigger_name}")
    
    # NOTE: Parameter name is lowercase 'trigger_name' (matches pipeline definition)
    pipeline_result = run_pipeline(
        fabric_api_session,
        orchestration_pipeline,
        {'trigger_name': test_trigger_name},
        timeout_seconds=1800  # 30 minutes for all entities
    )
    
    print(f"📋 Pipeline result: status={pipeline_result['status']}, duration={pipeline_result['duration_seconds']:.1f}s")
    
    # Return context for tests
    return {
        'trigger_name': test_trigger_name,
        'table_ids': test_table_ids,
        'test_files': test_files,
        'pipeline_result': pipeline_result,
        'created_tables': created_tables,
        'created_table_ids': created_table_ids,
        'test_dir': test_dir,
    }


# ==============================================================================
# TEST CLASS: Validate Pipeline Results
# ==============================================================================

class TestPipelineIntegration:
    """
    Tests that validate the results of the SINGLE pipeline execution.
    
    The pipeline has already run in pipeline_execution fixture.
    These tests check the results for each Table_ID.
    """
    
    def _assert_pipeline_ran(self, pipeline_execution):
        """Fail immediately if pipeline was cancelled or timed out (avoids 30s waits per test)."""
        status = pipeline_execution['pipeline_result']['status']
        if status == 'Cancelled':
            pytest.fail("Pipeline was cancelled - skipping log checks")
        if status == 'Timeout':
            pytest.fail("Pipeline timed out - skipping log checks")
    
    @requires_cicd_auth
    def test_pipeline_completed(self, pipeline_execution):
        """Pipeline should complete (may have entity failures, but not timeout)."""
        result = pipeline_execution['pipeline_result']
        assert result['status'] != 'Timeout', (
            f"Pipeline timed out after {result['duration_seconds']} seconds"
        )
        assert result['status'] in ('Completed', 'Failed'), (
            f"Pipeline ended with unexpected status: {result['status']}"
        )
    
    @requires_cicd_auth
    def test_csv_basic_ingestion(self, pipeline_execution, db_connection):
        """CSV basic file should be ingested with 3 records."""
        self._assert_pipeline_ran(pipeline_execution)
        table_id = pipeline_execution['table_ids']['csv_basic']
        
        log_entry = wait_for_log_entry(db_connection, table_id, 'Processed', timeout_seconds=30)
        assert log_entry is not None, f"No 'Processed' log for csv_basic (Table_ID: {table_id})"
        assert log_entry['Records_Processed'] == 3, (
            f"Expected 3 records, got {log_entry['Records_Processed']}"
        )
    
    @requires_cicd_auth
    def test_csv_missing_file_handled(self, pipeline_execution, db_connection):
        """Missing file should create a log entry (not crash pipeline)."""
        self._assert_pipeline_ran(pipeline_execution)
        table_id = pipeline_execution['table_ids']['csv_missing_file']
        
        # Should have some log entry - Skipped or similar
        log_entries = get_log_entries(db_connection, table_id)
        assert len(log_entries) > 0, (
            f"No log entries for missing file test (Table_ID: {table_id})"
        )
    
    @requires_cicd_auth
    def test_csv_large_batch_ingestion(self, pipeline_execution, db_connection):
        """Large CSV file should be ingested with 100 records."""
        self._assert_pipeline_ran(pipeline_execution)
        table_id = pipeline_execution['table_ids']['csv_large_batch']
        
        log_entry = wait_for_log_entry(db_connection, table_id, 'Processed', timeout_seconds=30)
        assert log_entry is not None, f"No 'Processed' log for csv_large_batch (Table_ID: {table_id})"
        assert log_entry['Records_Processed'] == 100, (
            f"Expected 100 records, got {log_entry['Records_Processed']}"
        )
    
    @requires_cicd_auth
    def test_multi_step_order_respected(self, pipeline_execution, db_connection):
        """Multi-step: Order 2 completes before Order 3."""
        self._assert_pipeline_ran(pipeline_execution)
        table_id_step1 = pipeline_execution['table_ids']['multi_step_1']
        table_id_step2 = pipeline_execution['table_ids']['multi_step_2']
        
        log_step1 = wait_for_log_entry(db_connection, table_id_step1, 'Processed', timeout_seconds=30)
        log_step2 = wait_for_log_entry(db_connection, table_id_step2, 'Processed', timeout_seconds=30)
        
        assert log_step1 is not None, "Step 1 (Order 2) did not produce a Processed log"
        assert log_step2 is not None, "Step 2 (Order 3) did not produce a Processed log"
        
        # Verify ordering by timestamps
        step1_end = log_step1.get('Ingestion_End_Time')
        step2_start = log_step2.get('Ingestion_Start_Time')
        
        if step1_end and step2_start:
            assert step1_end <= step2_start, (
                f"Order 2 should finish before Order 3 starts. "
                f"Step1 end: {step1_end}, Step2 start: {step2_start}"
            )
    
    @requires_cicd_auth
    def test_parallel_entities_all_processed(self, pipeline_execution, db_connection):
        """All parallel entities (Order 4) should be processed."""
        self._assert_pipeline_ran(pipeline_execution)
        for i in range(1, 4):
            table_id = pipeline_execution['table_ids'][f'parallel_{i}']
            
            log_entry = wait_for_log_entry(db_connection, table_id, 'Processed', timeout_seconds=30)
            assert log_entry is not None, (
                f"Parallel entity {i} (Table_ID: {table_id}) not processed"
            )
            assert log_entry['Records_Processed'] == 1, (
                f"Parallel {i}: expected 1 record, got {log_entry['Records_Processed']}"
            )
    
    @requires_cicd_auth
    def test_all_entities_have_logs(self, pipeline_execution, db_connection):
        """Every Table_ID should have at least one log entry."""
        self._assert_pipeline_ran(pipeline_execution)
        table_ids = pipeline_execution['table_ids']
        
        missing_logs = []
        for name, table_id in table_ids.items():
            log_entries = get_log_entries(db_connection, table_id)
            if len(log_entries) == 0:
                missing_logs.append(f"{name} (Table_ID: {table_id})")
        
        assert len(missing_logs) == 0, (
            f"Missing log entries for: {missing_logs}"
        )
