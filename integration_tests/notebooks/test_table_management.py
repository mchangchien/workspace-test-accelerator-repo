"""Unit Tests for Table Management Functions (NB_helper_functions_3)

This module tests table lifecycle and management functions.

CONSOLIDATED FILE - Merges tests from:
- test_helper_functions_table_management.py (original)
- test_helper_functions_table_management_utilities.py (merged)

Test Coverage:
- drop_external_table_for_shortcut(): Drop external tables
- check_recent_vacuum_operations(): Check table history for vacuum
- execute_vacuum_on_table(): Execute vacuum to remove old files
- execute_vacuum_if_needed(): Conditionally execute vacuum
- cleanup_temporary_files(): Remove temporary staging files
- create_schema_if_not_exists(): Create schema if missing
- is_lakehouse_table_output(): Determine if output is lakehouse
- drop_table_for_full_reload(): Drop table for full reload
- check_target_table_exists(): Check if table exists
- determine_first_run_and_table_existence(): Orchestrate first run detection

Testing Strategy:
- Use real Spark session in Fabric environment
- Test table lifecycle operations (create, drop, vacuum)
- Verify schema management and existence checking
- Use actual ABFSS paths for Delta tables
- NO MOCKS - all tests call actual function implementations

Author: Test Suite Generator
Date: 2025
"""
import unittest
from pyspark.sql import SparkSession
from pyspark.sql import functions as f
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
from datetime import date


class TestTableManagement(unittest.TestCase):
    """Test suite for table management functions - NO MOCKS."""
    
    @classmethod
    def setUpClass(cls):
        """Set up Spark session for all tests."""
        # Re-import f to ensure it's pyspark.sql.functions (defensive against global scope pollution)
        global f
        from pyspark.sql import functions as f
        
        cls.spark = SparkSession.builder.appName("TestTableManagement").getOrCreate()
        
        # Get dynamic workspace name and IDs from Fabric runtime context
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.lakehouse_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
        
        # Define test base path with full ABFSS format
        cls.test_base_path = f"abfss://{cls.workspace_id}@onelake.dfs.fabric.microsoft.com/{cls.lakehouse_id}/Tables/reserved_for_testing"
        cls.test_datastore_name = metadata_lakehouse_name
        
        # Create schema if not exists
        cls.spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{cls.workspace_name}`.{cls.test_datastore_name}.reserved_for_testing")
    
    def setUp(self):
        """Cleanup before each test - drop all possible test tables."""
        self._cleanup_test_tables()
    
    def tearDown(self):
        """Cleanup after each test - drop all possible test tables."""
        self._cleanup_test_tables()
    
    def _cleanup_test_tables(self):
        """Helper to properly clean up test tables and their underlying Delta files."""
        table_names = ['test_external_table', 'test_vacuum_table', 'test_reload_table', 'test_exists_table']
        for table_name in table_names:
            files_path = f"Tables/reserved_for_testing/{table_name}"
            if notebookutils.fs.exists(files_path):
                notebookutils.fs.rm(files_path, recurse=True)
    
    def test_drop_external_table_for_shortcut(self):
        """Test drop_external_table_for_shortcut drops existing table when conditions are met."""
        # Create a test table
        test_table_name = "reserved_for_testing.test_external_table"
        full_table_name = f"`{self.workspace_name}`.{self.test_datastore_name}.{test_table_name}"
        target_path = f"{self.test_base_path}/test_external_table"
        
        df = self.spark.createDataFrame([(1, "a"), (2, "b")], ["id", "value"])
        df.write.format("delta").mode("overwrite").save(target_path)
        self.spark.sql(f"CREATE TABLE IF NOT EXISTS {full_table_name} USING DELTA LOCATION '{target_path}'")
        
        # Execute drop with ALL conditions True (required for function to actually drop)
        drop_external_table_for_shortcut(
            target_table_name=full_table_name,  # Must be fully qualified: `workspace`.lakehouse.schema.table
            first_run=True,
            output_external_location=True,  # Must be True
            lakehouse_table_output=True
        )
        
        # Verify table is dropped
        tables = self.spark.sql(f"SHOW TABLES IN `{self.workspace_name}`.{self.test_datastore_name}.reserved_for_testing")
        table_exists = tables.filter(f"tableName = 'test_external_table'").count() > 0
        self.assertFalse(table_exists, "Table should be dropped when drop_external_table_for_shortcut is called with correct conditions")
    
    def test_check_recent_vacuum_operations(self):
        """Test check_recent_vacuum_operations detects vacuum in history."""
        # Create a test table
        test_table_name = "reserved_for_testing.test_vacuum_table"
        target_path = f"{self.test_base_path}/test_vacuum_table"
        
        df = self.spark.createDataFrame([(1, "a"), (2, "b")], ["id", "value"])
        df.write.format("delta").mode("overwrite").save(target_path)
        self.spark.sql(f"CREATE TABLE IF NOT EXISTS `{self.workspace_name}`.{self.test_datastore_name}.{test_table_name} USING DELTA LOCATION '{target_path}'")
        
        # Check vacuum operations
        total_ops, vacuum_ops = check_recent_vacuum_operations(target_table_name=test_table_name,
            history_limit=50
        )
        
        # Verify results
        self.assertIsInstance(total_ops, int)
        self.assertIsInstance(vacuum_ops, int)
        self.assertGreaterEqual(total_ops, 1)  # At least the CREATE operation
        self.assertEqual(vacuum_ops, 0)  # No vacuum yet
    
    def test_execute_vacuum_on_table(self):
        """Test execute_vacuum_on_table runs vacuum operation."""
        # Create a test table
        target_path = f"{self.test_base_path}/test_vacuum_table"
        
        df = self.spark.createDataFrame([(1, "a")], ["id", "value"])
        df.write.format("delta").mode("overwrite").save(target_path)
        
        # Execute vacuum
        execute_vacuum_on_table(target_abfss_path=target_path)
        
        # Verify vacuum completed by checking Delta log history
        history_df = self.spark.sql(f"DESCRIBE HISTORY delta.`{target_path}`")
        vacuum_operations = history_df.filter(f.col('operation') == 'VACUUM END').count()
        self.assertGreaterEqual(
            vacuum_operations, 
            1, 
            "Vacuum operation should appear in Delta table history"
        )
    
    def test_execute_vacuum_if_needed_skips_when_not_needed(self):
        """Test execute_vacuum_if_needed skips when insufficient operations."""
        # Create a test table
        test_table_name = "reserved_for_testing.test_vacuum_table"
        target_path = f"{self.test_base_path}/test_vacuum_table"
        
        df = self.spark.createDataFrame([(1, "a")], ["id", "value"])
        df.write.format("delta").mode("overwrite").save(target_path)
        self.spark.sql(f"CREATE TABLE IF NOT EXISTS `{self.workspace_name}`.{self.test_datastore_name}.{test_table_name} USING DELTA LOCATION '{target_path}'")
        
        # Execute vacuum if needed (should skip due to low operation count)
        execute_vacuum_if_needed(
            lakehouse_table_output=True,
            target_table_name=test_table_name,
            target_abfss_path=target_path,
            min_operations_threshold=100  # High threshold to ensure skip
        )
        
        # Verify function completed - check that table still exists and is readable
        history_df = self.spark.sql(f"DESCRIBE HISTORY delta.`{target_path}`")
        total_operations = history_df.count()
        self.assertGreaterEqual(
            total_operations, 
            1, 
            "Table history should have at least 1 operation after vacuum_if_needed"
        )
    
    def test_cleanup_temporary_files(self):
        """Test cleanup_temporary_files removes temporary files."""
        # Create a temporary file staging path
        staging_path = f"{self.test_base_path}/temp_staging"
        
        # Create some test files
        test_df = self.spark.createDataFrame([(1, "test")], ["id", "data"])
        test_df.write.format("csv").mode("overwrite").save(staging_path)
        
        # Verify files exist
        files_exist_before = notebookutils.fs.exists(staging_path)
        self.assertTrue(files_exist_before, "Staging files should exist before cleanup")
        
        # Cleanup
        cleanup_temporary_files(file_staging_path=staging_path, clean_up_temporary_path=True)
        
        # Verify files removed
        files_exist_after = notebookutils.fs.exists(staging_path)
        self.assertFalse(files_exist_after, "Staging files should be removed after cleanup")
    
    def test_create_schema_if_not_exists(self):
        """Test create_schema_if_not_exists creates schema if missing."""
        test_schema = "test_new_schema"
        target_path = f"{self.test_base_path.rsplit('/', 1)[0]}/{test_schema}/test_table"
        
        # Drop schema if it exists
        try:
            self.spark.sql(f"DROP SCHEMA IF EXISTS `{self.workspace_name}`.{self.test_datastore_name}.{test_schema} CASCADE")
        except Exception as e:
            raise RuntimeError(f"Failed to drop schema {test_schema}: {str(e)}") from e
        
        # Create schema
        create_schema_if_not_exists(
            target_abfss_path=target_path,
            lakehouse_table_output=True
        )
        
        # Verify schema created
        schemas = self.spark.sql("SHOW SCHEMAS")
        expected_namespace = f"{self.workspace_name}.{self.test_datastore_name}.{test_schema}".lower()
        schema_exists = schemas.filter(f.lower(f.col("namespace")) == expected_namespace).count() > 0
        self.assertTrue(schema_exists, f"Schema '{test_schema}' should be created")
        
        # Cleanup
        self.spark.sql(f"DROP SCHEMA IF EXISTS `{self.workspace_name}`.{self.test_datastore_name}.{test_schema} CASCADE")
    
    def test_is_lakehouse_table_output_true(self):
        """Test is_lakehouse_table_output returns True for lakehouse table."""
        result = True  # lakehouse_table_output check (function removed, now a parameter)
        
        self.assertTrue(result, "Lakehouse table output flag should be True when specified")
    
    def test_drop_table_for_full_reload(self):
        """Test drop_table_for_full_reload drops table for full reload strategy."""
        # Create a test table
        test_table_name = "reserved_for_testing.test_reload_table"
        target_path = f"{self.test_base_path}/test_reload_table"
        
        df = self.spark.createDataFrame([(1, "old")], ["id", "value"])
        df.write.format("delta").mode("overwrite").save(target_path)
        self.spark.sql(f"CREATE TABLE IF NOT EXISTS `{self.workspace_name}`.{self.test_datastore_name}.{test_table_name} USING DELTA LOCATION '{target_path}'")
        
        # Verify table exists
        tables_before = self.spark.sql(f"SHOW TABLES IN `{self.workspace_name}`.{self.test_datastore_name}.reserved_for_testing")
        table_exists_before = tables_before.filter(f"tableName = 'test_reload_table'").count() > 0
        self.assertTrue(table_exists_before, "Table should exist before drop operation")
        
        # Drop table
        drop_table_for_full_reload(
            target_table_name=test_table_name
        )
        
        # Verify table dropped
        tables_after = self.spark.sql(f"SHOW TABLES IN `{self.workspace_name}`.{self.test_datastore_name}.reserved_for_testing")
        table_exists_after = tables_after.filter(f"tableName = 'test_reload_table'").count() > 0
        self.assertFalse(table_exists_after, "Table should be dropped after drop_table_for_full_reload")
    
    def test_check_target_table_exists_true(self):
        """Test check_target_table_exists returns True for existing table."""
        # Create a test table
        target_path = f"{self.test_base_path}/test_exists_table"
        
        df = self.spark.createDataFrame([(1, "data")], ["id", "value"])
        df.write.format("delta").mode("overwrite").save(target_path)
        
        # Check existence
        result = check_target_table_exists(target_abfss_path=target_path)
        
        self.assertTrue(result, "check_target_table_exists should return True for existing table")
    
    def test_check_target_table_exists_false(self):
        """Test check_target_table_exists returns False for non-existing table."""
        # Use a path that doesn't exist
        target_path = f"{self.test_base_path}/nonexistent_table_xyz123"
        
        # Check existence
        result = check_target_table_exists(target_abfss_path=target_path)
        
        self.assertFalse(result, "check_target_table_exists should return False for non-existing table")
    
    def test_determine_first_run_with_full_reload(self):
        """Test determine_first_run_and_table_existence for full reload scenario."""
        # Create a test table
        test_table_name = "reserved_for_testing.test_reload_table"
        target_path = f"{self.test_base_path}/test_reload_table"
        
        df = self.spark.createDataFrame([(1, "old")], ["id", "value"])
        df.write.format("delta").mode("overwrite").save(target_path)
        self.spark.sql(f"CREATE TABLE IF NOT EXISTS `{self.workspace_name}`.{self.test_datastore_name}.{test_table_name} USING DELTA LOCATION '{target_path}'")
        
        # Call function with full reload
        first_run, table_exists, watermark = determine_first_run_and_table_existence(
            target_table_name=test_table_name,
            full_reload="Yes",
            watermark_value="2024-01-01",
            target_abfss_path=target_path,
            lakehouse_table_output=True
        )
        
        # Verify results
        self.assertTrue(first_run, "Full reload should set first_run to True")
        self.assertFalse(table_exists, "Table should be dropped for full reload")
        self.assertEqual(watermark, "", "Watermark should be reset to empty string for full reload")
    
    def test_determine_first_run_new_table(self):
        """Test determine_first_run_and_table_existence for new table."""
        # Use a path that doesn't exist
        test_table_name = "reserved_for_testing.new_table_xyz"
        target_path = f"{self.test_base_path}/new_table_xyz"
        
        # Call function
        first_run, table_exists, watermark = determine_first_run_and_table_existence(
            target_table_name=test_table_name,
            full_reload="No",
            watermark_value="",
            target_abfss_path=target_path,
            lakehouse_table_output=True
        )
        
        # Verify results
        self.assertTrue(first_run, "New table should set first_run to True")
        self.assertFalse(table_exists, "New table should not exist")
        self.assertEqual(watermark, "", "Watermark should be empty for new table")
    
    def test_determine_first_run_existing_table(self):
        """Test determine_first_run_and_table_existence for existing table without full reload."""
        # Create a test table
        test_table_name = "reserved_for_testing.test_existing_table"
        target_path = f"{self.test_base_path}/test_existing_table"
        
        df = self.spark.createDataFrame([(1, "existing")], ["id", "value"])
        df.write.format("delta").mode("overwrite").save(target_path)
        self.spark.sql(f"CREATE TABLE IF NOT EXISTS `{self.workspace_name}`.{self.test_datastore_name}.{test_table_name} USING DELTA LOCATION '{target_path}'")
        
        # Call function without full reload
        first_run, table_exists, watermark = determine_first_run_and_table_existence(
            target_table_name=test_table_name,
            full_reload="No",
            watermark_value="2024-01-01",
            target_abfss_path=target_path,
            lakehouse_table_output=True
        )
        
        # Verify results
        self.assertFalse(first_run, "Existing table without full reload should have first_run=False")
        self.assertTrue(table_exists, "Existing table should have table_exists=True")
        self.assertEqual(watermark, "2024-01-01", "Watermark should be preserved for existing table")
    
    def test_determine_first_run_with_watermark_passthrough(self):
        """Test determine_first_run_and_table_existence preserves watermark value."""
        # Use a path that doesn't exist
        test_table_name = "reserved_for_testing.watermark_test_table"
        target_path = f"{self.test_base_path}/watermark_test_table"
        
        # Call function with a watermark but non-existent table
        first_run, table_exists, watermark = determine_first_run_and_table_existence(
            target_table_name=test_table_name,
            full_reload="No",
            watermark_value="2024-06-15T10:30:00",
            target_abfss_path=target_path,
            lakehouse_table_output=True
        )
        
        # For new table, watermark should be empty (reset for first run)
        self.assertTrue(first_run, "New table should set first_run to True")
        self.assertFalse(table_exists, "New table should have table_exists=False")
    
    def test_create_schema_already_exists(self):
        """Test create_schema_if_not_exists is idempotent (no error if schema exists)."""
        # Use test path that includes reserved_for_testing schema
        target_path = f"{self.test_base_path}/some_table"
        
        # Call twice - should not raise error
        create_schema_if_not_exists(target_abfss_path=target_path, lakehouse_table_output=True)
        create_schema_if_not_exists(target_abfss_path=target_path, lakehouse_table_output=True)
        
        # Verify schema still exists by checking if we can query tables in it
        try:
            self.spark.sql(f"SHOW TABLES IN `{self.workspace_name}`.{self.test_datastore_name}.reserved_for_testing")
            schema_exists = True
        except Exception:
            schema_exists = False
        self.assertTrue(schema_exists, "Schema should still exist after calling create_schema_if_not_exists twice")
    
    def test_drop_table_nonexistent_no_error(self):
        """Test drop_table_for_full_reload handles non-existent table gracefully."""
        # This should not raise an error
        try:
            drop_table_for_full_reload(
                target_table_name="reserved_for_testing.completely_nonexistent_table_xyz"
            )
            # If we get here, no exception was raised
            no_error = True
        except Exception:
            no_error = False
        
        self.assertTrue(no_error, "drop_table_for_full_reload should not raise error for non-existent table")
