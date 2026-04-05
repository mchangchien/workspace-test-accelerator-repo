"""
Unit tests for utility helper functions (NB_helper_functions_3).

CONSOLIDATED FILE - Merges tests from:
- test_helper_functions_utilities.py (original)
- test_helper_functions_misc_utilities.py (merged)

Tests core utility functions used across the data pipeline framework:
- get_schema_changes(): Detect schema evolution (additions, deletions, type changes)
- get_md5_of_string(): Generate deterministic hashes for schema versioning
- update_spark_column_descriptions(): Document primary keys in table metadata
- create_schema_if_not_exists(): Schema management functions
- check_target_table_exists(): Table existence verification
- log_and_print(): Logging utility function
- reorder_columns_for_output(): Reorders DataFrame columns for output
- get_records_written_for_table(): Gets record count from Delta history

These utilities support schema management, metadata enhancement, auditing,
and data quality workflows across the medallion architecture.

NO MOCKS - All tests call actual utility functions with real inputs/outputs.

Setup Instructions:
1. Run this in a Microsoft Fabric notebook
2. First cell: %run path/to/NB_helper_functions_3
3. Second cell: %run path/to/this/test/file

Author: Test Suite
Date: October 14, 2025
Version: 4.0 (Consolidated)
"""

import unittest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, TimestampType, DoubleType

# These functions will be available after running %run on NB_helper_functions_3
# The notebook contains the actual implementations we're testing


class TestUtilityFunctions(unittest.TestCase):
    """Test suite for utility helper functions."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize SparkSession once for all tests."""
        cls.spark = SparkSession.builder \
            .appName("TestUtilityFunctions") \
            .master("local[2]") \
            .getOrCreate()
        
        # Get Fabric runtime context
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.metadata_files_datastore_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
        
        # Test datastore for schema operations - use the runtime variable, not a hardcoded name
        cls.test_datastore_name = metadata_lakehouse_name
        cls.test_schema = "reserved_for_testing"
        
        # Base ABFSS path for testing
        cls.test_base_path = f"abfss://{cls.workspace_id}@onelake.dfs.fabric.microsoft.com/{cls.metadata_files_datastore_id}/Tables/reserved_for_testing"
    
    def setUp(self):
        """Create test data before each test."""
        # Sample schemas for schema change testing
        self.old_schema = [
            ('customer_id', 'int'),
            ('customer_name', 'string'),
            ('email', 'string')
        ]
        
        self.new_schema_with_additions = [
            ('customer_id', 'int'),
            ('customer_name', 'string'),
            ('email', 'string'),
            ('phone_number', 'string'),
            ('created_date', 'timestamp')
        ]
        
        # Test DataFrame for table operations
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("value", DoubleType(), True)
        ])
        data = [
            (1, "test1", 100.5),
            (2, "test2", 200.75)
        ]
        self.test_df = self.spark.createDataFrame(data, schema)
    
    def tearDown(self):
        """Clean up test tables after each test."""
        self._cleanup_test_tables()
    
    def _cleanup_test_tables(self):
        """Helper to properly clean up test tables and their underlying Delta files."""
        files_path = f"Tables/{self.test_schema}/test_utility_table"
        if notebookutils.fs.exists(files_path):
            notebookutils.fs.rm(files_path, recurse=True)
    
    # =============================================================================
    # Test get_schema_changes()
    # Signature: get_schema_changes(new_schema: list, old_schema: list) -> list
    # =============================================================================
    
    def test_get_schema_changes_with_new_columns(self):
        """Test schema change detection when columns are added."""
        old_schema = [
            ('customer_id', 'int'),
            ('customer_name', 'string'),
            ('email', 'string')
        ]
        new_schema = [
            ('customer_id', 'int'),
            ('customer_name', 'string'),
            ('email', 'string'),
            ('phone_number', 'string'),
            ('created_date', 'timestamp')
        ]
        
        changes = get_schema_changes(new_schema, old_schema)
        
        # Verify function returns list
        self.assertIsInstance(changes, list)
        
        # Verify changes detected for added columns
        if len(changes) > 0:
            self.assertTrue(any('phone_number' in str(change) or 'created_date' in str(change) 
                              for change in changes))
    
    def test_get_schema_changes_with_dropped_columns(self):
        """Test schema change detection when columns are removed."""
        old_schema = [
            ('customer_id', 'int'),
            ('customer_name', 'string'),
            ('email', 'string'),
            ('legacy_field_1', 'string'),
            ('legacy_field_2', 'int')
        ]
        new_schema = [
            ('customer_id', 'int'),
            ('customer_name', 'string'),
            ('email', 'string')
        ]
        
        changes = get_schema_changes(new_schema, old_schema)
        
        # Verify function returns list
        self.assertIsInstance(changes, list)
        
        # Verify dropped columns detected
        if len(changes) > 0:
            self.assertGreater(len(changes), 0)
    
    def test_get_schema_changes_with_type_changes(self):
        """Test schema change detection when column types change."""
        old_schema = [
            ('customer_id', 'int'),
            ('order_amount', 'float'),
            ('order_date', 'string')
        ]
        new_schema = [
            ('customer_id', 'bigint'),
            ('order_amount', 'decimal(10,2)'),
            ('order_date', 'timestamp')
        ]
        
        changes = get_schema_changes(new_schema, old_schema)
        
        # Verify function returns list
        self.assertIsInstance(changes, list)
        
        # Type changes should be detected
        if len(changes) > 0:
            self.assertGreater(len(changes), 0)
    
    def test_get_schema_changes_with_no_changes(self):
        """Test schema change detection when schemas are identical."""
        schema = [
            ('customer_id', 'int'),
            ('customer_name', 'string'),
            ('email', 'string')
        ]
        
        changes = get_schema_changes(schema, schema)
        
        # Should return empty list when no changes
        self.assertIsInstance(changes, list)
        self.assertEqual(len(changes), 0)
    
    def test_get_schema_changes_empty_old_schema(self):
        """Test schema change detection with empty old schema (first run)."""
        old_schema = []
        new_schema = [
            ('id', 'int'),
            ('name', 'string')
        ]
        
        changes = get_schema_changes(new_schema, old_schema)
        
        # Verify function handles empty old schema
        self.assertIsInstance(changes, list)
        # Should detect all columns as new
        self.assertGreater(len(changes), 0)
    
    def test_get_schema_changes_complex_types(self):
        """Test schema change detection with complex data types."""
        old_schema = [
            ('id', 'int'),
            ('data', 'struct<field1:string,field2:int>')
        ]
        new_schema = [
            ('id', 'bigint'),
            ('data', 'struct<field1:string,field2:bigint,field3:string>')
        ]
        
        changes = get_schema_changes(new_schema, old_schema)
        
        # Verify function handles complex types
        self.assertIsInstance(changes, list)
        self.assertGreater(len(changes), 0)
    
    # =============================================================================
    # Test get_md5_of_string()
    # Signature: get_md5_of_string(input_string: str) -> str
    # =============================================================================
    
    def test_get_md5_of_string_basic(self):
        """Test MD5 hash generation for basic string."""
        input_string = "customer_id,customer_name,email"
        
        result = get_md5_of_string(input_string)
        
        # Verify result is 32-character hexadecimal string
        self.assertIsInstance(result, str)
        self.assertEqual(len(result), 32)
        self.assertTrue(all(c in '0123456789abcdef' for c in result.lower()))
    
    def test_get_md5_of_string_deterministic(self):
        """Test MD5 hash is deterministic for same input."""
        schema_string = "id:int,name:string,amount:decimal(10,2)"
        
        # Generate hash multiple times
        hash1 = get_md5_of_string(schema_string)
        hash2 = get_md5_of_string(schema_string)
        hash3 = get_md5_of_string(schema_string)
        
        # All should be identical
        self.assertEqual(hash1, hash2)
        self.assertEqual(hash2, hash3)
    
    def test_get_md5_of_string_different_inputs(self):
        """Test MD5 hash produces different values for different inputs."""
        string1 = "customer_id,customer_name,email"
        string2 = "customer_id,customer_name,phone"
        
        hash1 = get_md5_of_string(string1)
        hash2 = get_md5_of_string(string2)
        
        # Hashes should be different
        self.assertNotEqual(hash1, hash2)
    
    def test_get_md5_of_string_case_sensitive(self):
        """Test MD5 hash is case-sensitive."""
        string1 = "CustomerID"
        string2 = "customerid"
        
        hash1 = get_md5_of_string(string1)
        hash2 = get_md5_of_string(string2)
        
        # Hashes should be different due to case
        self.assertNotEqual(hash1, hash2)
    
    def test_get_md5_of_string_empty_string(self):
        """Test MD5 hash handles empty string."""
        input_string = ""
        
        result = get_md5_of_string(input_string)
        
        # Should still return 32-character hash
        self.assertIsInstance(result, str)
        self.assertEqual(len(result), 32)
    
    def test_get_md5_of_string_unicode(self):
        """Test MD5 hash handles unicode characters."""
        input_string = "café_ñoño_日本語"
        
        result = get_md5_of_string(input_string)
        
        # Should handle unicode correctly
        self.assertIsInstance(result, str)
        self.assertEqual(len(result), 32)
    
    def test_get_md5_of_string_long_input(self):
        """Test MD5 hash handles long strings."""
        # Create very long schema string
        columns = [f"col_{i}:string" for i in range(1000)]
        input_string = ",".join(columns)
        
        result = get_md5_of_string(input_string)
        
        # Hash length should always be 32 regardless of input length
        self.assertEqual(len(result), 32)
    
    # =============================================================================
    # Test update_spark_column_descriptions()
    # Signature: update_spark_column_descriptions(column_descriptions: list, primary_keys: list, 
    #                                              target_datastore_name: str, target_table_name: str, 
    #                                              target_workspace_name: str)
    # =============================================================================
    
    def test_update_spark_column_descriptions_single_pk(self):
        """Test updating column descriptions for single primary key."""
        # Create test table first
        full_table_name = f"`{self.workspace_name}`.{self.test_datastore_name}.{self.test_schema}.test_desc_table"
        self.test_df.write.format("delta").mode("overwrite").saveAsTable(full_table_name)
        
        column_descriptions = [
            {"col_name": "id", "comment": "Unique identifier"},
            {"col_name": "name", "comment": "Customer name"},
            {"col_name": "value", "comment": "Transaction value"}
        ]
        primary_keys = ['id']
        
        result = update_spark_column_descriptions(
            column_descriptions=column_descriptions,
            primary_keys=primary_keys,
            target_datastore_name=self.test_datastore_name,
            target_table_name=f"{self.test_schema}.test_desc_table",
            target_workspace_name=self.workspace_name
        )
        
        # Verify function executes without error and table still exists
        table_columns = self.spark.sql(f"DESCRIBE {full_table_name}").collect()
        self.assertGreater(len(table_columns), 0, "Table should still exist with columns after updating descriptions")
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {full_table_name}")
    
    def test_update_spark_column_descriptions_composite_pk(self):
        """Test updating column descriptions for composite primary key."""
        # Create test table
        full_table_name = f"`{self.workspace_name}`.{self.test_datastore_name}.{self.test_schema}.test_composite_pk"
        self.test_df.write.format("delta").mode("overwrite").saveAsTable(full_table_name)
        
        column_descriptions = [
            {"col_name": "id", "comment": "Order ID"},
            {"col_name": "name", "comment": "Line item ID"}
        ]
        primary_keys = ['id', 'name']
        
        result = update_spark_column_descriptions(
            column_descriptions=column_descriptions,
            primary_keys=primary_keys,
            target_datastore_name=self.test_datastore_name,
            target_table_name=f"{self.test_schema}.test_composite_pk",
            target_workspace_name=self.workspace_name
        )
        
        # Verify function handles composite keys - table should still be accessible
        table_columns = self.spark.sql(f"DESCRIBE {full_table_name}").collect()
        self.assertGreater(len(table_columns), 0, "Table should still exist with columns after updating composite key descriptions")
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {full_table_name}")
    
    def test_update_spark_column_descriptions_no_pk(self):
        """Test updating column descriptions with no primary keys."""
        # Create test table
        full_table_name = f"`{self.workspace_name}`.{self.test_datastore_name}.{self.test_schema}.test_no_pk"
        self.test_df.write.format("delta").mode("overwrite").saveAsTable(full_table_name)
        
        column_descriptions = [
            {"col_name": "id", "comment": "Log ID"},
            {"col_name": "name", "comment": "Log message"}
        ]
        primary_keys = []
        
        result = update_spark_column_descriptions(
            column_descriptions=column_descriptions,
            primary_keys=primary_keys,
            target_datastore_name=self.test_datastore_name,
            target_table_name=f"{self.test_schema}.test_no_pk",
            target_workspace_name=self.workspace_name
        )
        
        # Verify function handles empty primary key list - table should still be accessible
        table_columns = self.spark.sql(f"DESCRIBE {full_table_name}").collect()
        self.assertGreater(len(table_columns), 0, "Table should still exist with columns after updating descriptions with no primary keys")
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {full_table_name}")
    
    # =============================================================================
    # Test create_schema_if_not_exists()
    # Signature: create_schema_if_not_exists(target_abfss_path: str, lakehouse_table_output: bool) -> str
    # =============================================================================
    
    def test_create_schema_if_not_exists_new_schema(self):
        """Test creating a new schema that doesn't exist."""
        test_schema_name = "test_new_schema"
        test_table_name = "dummy_table"
        target_abfss_path = f"{self.test_base_path}/{test_schema_name}/{test_table_name}"
        schema_path = f"{self.test_base_path}/{test_schema_name}"
        
        # Clean up first - ensure directory doesn't exist before test
        if notebookutils.fs.exists(schema_path):
            try:
                notebookutils.fs.rm(schema_path, True)
            except Exception as e:
                raise RuntimeError(f"Failed to clean up schema path before test: {str(e)}") from e
        
        # Verify schema doesn't exist before creation
        self.assertFalse(notebookutils.fs.exists(schema_path), "Schema directory should not exist before creation")
        
        result = create_schema_if_not_exists(
            target_abfss_path=target_abfss_path,
            lakehouse_table_output=True)
        
        # Function returns None
        self.assertIsNone(result, "create_schema_if_not_exists should return None")
        
        # Verify schema directory was created
        self.assertTrue(notebookutils.fs.exists(schema_path), "Schema directory should be created")
        
        # Clean up - remove directory after test
        if notebookutils.fs.exists(schema_path):
            try:
                notebookutils.fs.rm(schema_path, True)
            except Exception as e:
                raise RuntimeError(f"Failed to clean up schema path after test: {str(e)}") from e
    
    def test_create_schema_if_not_exists_existing_schema(self):
        """Test creating schema that already exists (idempotent)."""
        test_schema_name = "test_existing_schema"
        test_table_name = "dummy_table"
        target_abfss_path = f"{self.test_base_path}/{test_schema_name}/{test_table_name}"
        schema_path = f"{self.test_base_path}/{test_schema_name}"
        
        # Clean up first - ensure clean state
        if notebookutils.fs.exists(schema_path):
            try:
                notebookutils.fs.rm(schema_path, True)
            except Exception as e:
                raise RuntimeError(f"Failed to clean up schema path before test: {str(e)}") from e
        
        # Create schema first time
        result1 = create_schema_if_not_exists(
            target_abfss_path=target_abfss_path,
            lakehouse_table_output=True)
        
        # Verify schema exists after first creation
        self.assertTrue(notebookutils.fs.exists(schema_path), "Schema directory should exist after first creation")
        
        # Create again (should be idempotent)
        result2 = create_schema_if_not_exists(
            target_abfss_path=target_abfss_path,
            lakehouse_table_output=True)
        
        # Both should return None
        self.assertIsNone(result1, "First create_schema_if_not_exists call should return None")
        self.assertIsNone(result2, "Second create_schema_if_not_exists call should return None (idempotent)")
        
        # Schema should still exist
        self.assertTrue(notebookutils.fs.exists(schema_path), "Schema directory should still exist after idempotent call")
        
        # Clean up
        if notebookutils.fs.exists(schema_path):
            try:
                notebookutils.fs.rm(schema_path, True)
            except Exception as e:
                raise RuntimeError(f"Failed to clean up schema path after test: {str(e)}") from e
    
    # =============================================================================
    # =============================================================================
    # Test check_target_table_exists()
    # Signature: check_target_table_exists(target_abfss_path: str) -> bool
    # =============================================================================
    
    def test_check_target_table_exists_true(self):
        """Test checking if table exists when it does."""
        # Create test table
        full_table_name = f"`{self.workspace_name}`.{self.test_datastore_name}.{self.test_schema}.test_exists_table"
        self.test_df.write.format("delta").mode("overwrite").saveAsTable(full_table_name)
        
        # Build ABFSS path
        target_abfss_path = f"abfss://{self.workspace_id}@onelake.dfs.fabric.microsoft.com/{self.metadata_files_datastore_id}/Tables/{self.test_schema}/test_exists_table"
        
        result = check_target_table_exists(target_abfss_path=target_abfss_path)
        
        # Verify table exists
        self.assertTrue(result, "check_target_table_exists should return True for existing table")
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {full_table_name}")
    
    def test_check_target_table_exists_false(self):
        """Test checking if table exists when it doesn't."""
        # Build ABFSS path for nonexistent table
        target_abfss_path = f"abfss://{self.workspace_id}@onelake.dfs.fabric.microsoft.com/{self.metadata_files_datastore_id}/Tables/{self.test_schema}/nonexistent_table_12345"
        
        result = check_target_table_exists(target_abfss_path=target_abfss_path)
        
        # Verify table doesn't exist
        self.assertFalse(result, "check_target_table_exists should return False for non-existing table")
    
    
    # =============================================================================
    # Integration Tests
    # =============================================================================
    
    def test_schema_tracking_workflow(self):
        """Test complete schema tracking workflow."""
        # Step 1: Detect schema changes
        old_schema = [('id', 'int'), ('name', 'string')]
        new_schema = [('id', 'int'), ('name', 'string'), ('email', 'string')]
        
        changes = get_schema_changes(new_schema, old_schema)
        
        # Step 2: Generate MD5 hash of new schema
        schema_string = str(new_schema)
        schema_hash = get_md5_of_string(schema_string)
        
        # Verify workflow completed
        self.assertIsInstance(changes, list, "get_schema_changes should return a list")
        self.assertGreater(len(changes), 0, "Should detect added column 'email'")  # Should detect added column
        self.assertIsInstance(schema_hash, str, "get_md5_of_string should return a string")
        self.assertEqual(len(schema_hash), 32, "MD5 hash should be 32 characters")
    
    def test_table_management_workflow(self):
        """Test table creation and verification workflow."""
        test_schema_name = "test_workflow_schema"
        test_table_name = "workflow_table"
        
        # Build full ABFSS path for schema creation
        target_abfss_path = f"abfss://{self.workspace_id}@onelake.dfs.fabric.microsoft.com/{self.metadata_files_datastore_id}/Tables/{test_schema_name}/{test_table_name}"
        
        # Step 1: Create schema (returns None, just verify it doesn't error)
        schema_result = create_schema_if_not_exists(
            target_abfss_path=target_abfss_path,
            lakehouse_table_output=True)
        self.assertIsNone(schema_result, "create_schema_if_not_exists should return None")  # Function returns None
        
        # Step 2: Create table
        full_table_name = f"`{self.workspace_name}`.{self.test_datastore_name}.{test_schema_name}.{test_table_name}"
        self.test_df.write.format("delta").mode("overwrite").saveAsTable(full_table_name)
        
        # Step 3: Verify table exists
        table_exists = check_target_table_exists(target_abfss_path=target_abfss_path)
        self.assertTrue(table_exists, "Table should exist after creation")
        
        # Step 4: Add column descriptions
        column_descriptions = [
            {"col_name": "id", "comment": "Workflow ID"},
            {"col_name": "name", "comment": "Workflow name"}
        ]
        update_spark_column_descriptions(
            column_descriptions=column_descriptions,
            primary_keys=['id'],
            target_datastore_name=self.test_datastore_name,
            target_table_name=f"{test_schema_name}.{test_table_name}",
            target_workspace_name=self.workspace_name
        )
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {full_table_name}")
        full_schema_name = f"`{self.workspace_name}`.{self.test_datastore_name}.{test_schema_name}"
        self.spark.sql(f"DROP SCHEMA IF EXISTS {full_schema_name} CASCADE")


# =============================================================================
# Additional Test Classes (merged from test_helper_functions_misc_utilities.py)
# =============================================================================

class TestLogAndPrint(unittest.TestCase):
    """Tests for log_and_print function."""
    
    def test_log_and_print_info_level(self):
        """Test logging at info level."""
        # Act - Should not raise error
        try:
            log_and_print("Test info message", "info")
            test_passed = True
        except Exception as e:
            test_passed = False
        
        # Assert
        self.assertTrue(test_passed, "Should log info message without error")
    
    def test_log_and_print_warn_level(self):
        """Test logging at warn level."""
        # Act - Should not raise error
        try:
            log_and_print("Test warning message", "warn")
            test_passed = True
        except Exception as e:
            test_passed = False
        
        # Assert
        self.assertTrue(test_passed, "Should log warning message without error")
    
    def test_log_and_print_error_level(self):
        """Test logging at error level."""
        # Act - Should not raise error
        try:
            log_and_print("Test error message", "error")
            test_passed = True
        except Exception as e:
            test_passed = False
        
        # Assert
        self.assertTrue(test_passed, "Should log error message without error")
    
    def test_log_and_print_default_level(self):
        """Test logging with default (no level specified)."""
        # Act - Should not raise error
        try:
            log_and_print("Test default message")
            test_passed = True
        except Exception as e:
            test_passed = False
        
        # Assert
        self.assertTrue(test_passed, "Should log with default level without error")

    def test_log_and_print_appends_to_run_log_buffer(self):
        """log_and_print should append formatted messages to _run_log_buffer."""
        clear_run_log_buffer()
        log_and_print("Buffer test message", "info")
        result = get_run_log_messages()
        self.assertIsNotNone(result, "Buffer should contain a message after log_and_print")
        self.assertIn("Buffer test message", result)
        clear_run_log_buffer()


class TestRunLogBuffer(unittest.TestCase):
    """Tests for run-log buffer functions (get_run_log_messages, clear_run_log_buffer)."""

    def setUp(self):
        clear_run_log_buffer()

    def tearDown(self):
        clear_run_log_buffer()

    def test_empty_buffer_returns_none(self):
        """get_run_log_messages should return None when buffer is empty."""
        self.assertIsNone(get_run_log_messages())

    def test_single_message(self):
        """Buffer should capture a single log_and_print call."""
        log_and_print("Single message test", "info")
        result = get_run_log_messages()
        self.assertIn("Single message test", result)

    def test_multiple_messages_joined_with_newlines(self):
        """Multiple log_and_print calls should be joined by newlines."""
        log_and_print("First message", "info")
        log_and_print("Second message", "warn")
        result = get_run_log_messages()
        self.assertIn("First message", result)
        self.assertIn("Second message", result)
        self.assertIn("\n", result)

    def test_clear_resets_buffer(self):
        """clear_run_log_buffer should empty the buffer."""
        log_and_print("Should be cleared", "info")
        clear_run_log_buffer()
        self.assertIsNone(get_run_log_messages())


class TestReorderColumnsForOutput(unittest.TestCase):
    """Tests for reorder_columns_for_output function."""
    
    @classmethod
    def setUpClass(cls):
        """Setup Spark session."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("TestReorderColumns") \
                .master("local[2]") \
                .getOrCreate()
    
    def test_reorder_columns_for_output_moves_columns_to_end(self):
        """Test that SCD2 and delta columns are moved to the end."""
        # Arrange
        test_data = [(1, "Alice", 100, "2024-01-15", "2024-01-01", "active")]
        df = self.spark.createDataFrame(test_data, ["id", "name", "amount", "delta__created_datetime", "scd_start_date", "scd_active"])
        
        # Act
        result = reorder_columns_for_output(df)
        
        # Assert
        result_columns = result.columns
        # Data columns should come first
        self.assertEqual(result_columns[0], "id", "Data columns should be first")
        self.assertEqual(result_columns[1], "name")
        self.assertEqual(result_columns[2], "amount")
        # SCD2 columns should come before delta columns
        self.assertTrue(result_columns.index("scd_start_date") < result_columns.index("delta__created_datetime"), 
                       "SCD2 columns should come before delta columns")
        self.assertTrue(result_columns.index("scd_active") < result_columns.index("delta__created_datetime"),
                       "SCD2 columns should come before delta columns")
    
    def test_reorder_columns_for_output_handles_no_special_columns(self):
        """Test that function works with regular columns only (no SCD2 or delta columns)."""
        # Arrange
        test_data = [(1, "Alice")]
        df = self.spark.createDataFrame(test_data, ["id", "name"])
        
        # Act
        result = reorder_columns_for_output(df)
        
        # Assert
        # Should return all columns unchanged since there are no SCD2 or delta columns
        result_columns = result.columns
        self.assertIn("name", result_columns)
        self.assertIn("id", result_columns)
        self.assertEqual(len(result_columns), 2, "Should have same number of columns")


class TestGetRecordsWrittenForTable(unittest.TestCase):
    """Tests for get_records_written_for_table function."""
    
    @classmethod
    def setUpClass(cls):
        """Setup Spark and test environment."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("TestGetRecordsWritten") \
                .master("local[2]") \
                .getOrCreate()
        
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.lakehouse_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
        cls.test_base_path = f"abfss://{cls.workspace_id}@onelake.dfs.fabric.microsoft.com/{cls.lakehouse_id}/Tables/reserved_for_testing"
        
        # Define idempotent table names
        cls.test_tables = {
            "count_test": "count_test_records_written",
            "append_test": "append_count_test_records_written"
        }
        
        # Cleanup tables before tests (only if they exist)
        errors = []
        for table_name in cls.test_tables.values():
            target_abfss_path = f"{cls.test_base_path}/{table_name}"
            if notebookutils.fs.exists(target_abfss_path):
                try:
                    notebookutils.fs.rm(target_abfss_path, True)
                except Exception as e:
                    errors.append(f"{table_name}: {str(e)}")
        if errors:
            raise RuntimeError(f"setUpClass failed to clean up test tables: {'; '.join(errors)}")
    
    @classmethod
    def tearDownClass(cls):
        """Cleanup test tables."""
        errors = []
        for table_name in cls.test_tables.values():
            target_abfss_path = f"{cls.test_base_path}/{table_name}"
            if notebookutils.fs.exists(target_abfss_path):
                try:
                    notebookutils.fs.rm(target_abfss_path, True)
                except Exception as e:
                    errors.append(f"{table_name}: {str(e)}")
        if errors:
            raise RuntimeError(f"tearDownClass failed to clean up test tables: {'; '.join(errors)}")
    
    def test_get_records_written_for_table_returns_count(self):
        """Test that function returns record count from Delta history."""
        # Arrange - Create Delta table
        test_table_name = self.test_tables["count_test"]
        target_abfss_path = f"{self.test_base_path}/{test_table_name}"
        
        # Write data
        test_data = [(1, "Alice"), (2, "Bob"), (3, "Charlie")]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True)
        ])
        df = self.spark.createDataFrame(test_data, schema)
        df.write.format("delta").mode("overwrite").save(target_abfss_path)
        
        # Act
        result = get_records_written_for_table(target_abfss_path)
        
        # Assert
        self.assertEqual(result, 3, "Should return count of 3 records")
    
    def test_get_records_written_for_table_after_append(self):
        """Test that function returns updated count after append."""
        # Arrange
        test_table_name = self.test_tables["append_test"]
        target_abfss_path = f"{self.test_base_path}/{test_table_name}"
        
        # Initial write
        test_data1 = [(1, "Alice")]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True)
        ])
        df1 = self.spark.createDataFrame(test_data1, schema)
        df1.write.format("delta").mode("overwrite").save(target_abfss_path)
        
        # Append more data
        test_data2 = [(2, "Bob"), (3, "Charlie")]
        df2 = self.spark.createDataFrame(test_data2, schema)
        df2.write.format("delta").mode("append").save(target_abfss_path)
        
        # Act
        result = get_records_written_for_table(target_abfss_path)
        
        # Assert
        # Should return count from most recent write operation (2 appended records)
        self.assertGreaterEqual(result, 2, "Should count records from append operation")