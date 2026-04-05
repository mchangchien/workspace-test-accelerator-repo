"""
Unit Tests for NB_helper_functions SCD2 (Slowly Changing Dimensions Type 2)
===========================================================================

This module provides comprehensive input/output-focused unit tests for SCD2
dimension management functions in the NB_helper_functions module. Tests cover:
- SCD2 orchestration (scd_dimensions)
- Hash-based change detection
- New, changed, and deleted record processing
- Temporal versioning with start/end dates
- Surrogate key preservation across versions
- Date dimension creation with surrogate keys
- SCD2 post-processing for single-version records

All tests follow a no-mocks policy and use real Spark DataFrames and Delta tables
to ensure SCD2 logic works correctly in the actual Fabric environment.

Test Structure:
- Each test creates initial dimension data and new incoming data
- Applies SCD2 processing
- Validates temporal versioning, active flags, and data integrity
- Checks edge cases (deletes, resurrections, multiple changes)

Total Tests: 39 tests across 5 test classes
- TestSCD2Dimensions: 12 comprehensive SCD2 scenario tests
- TestSCD2EarlyReturnLogic: 9 early return condition tests for add_scd2_columns_for_dimensions
- TestSCD2PostProcessingConditionalLogic: 13 conditional execution tests for post_processing_scd2_update
- TestCreateDateDimension: 3 date dimension creation tests (migrated from scd2_utilities)
- TestPostProcessingScd2Update: 2 direct post-processing update tests (migrated from scd2_utilities)

Consolidation Note:
This file consolidates tests from test_helper_functions_scd2_utilities.py.
The following overlapping test classes were removed (already covered here):
- TestAddScd2ColumnsForDimensions (covered by TestSCD2EarlyReturnLogic)
- TestExecuteScd2PostProcessing (covered by TestSCD2PostProcessingConditionalLogic)
- TestAddScd2ColumnsForDimensionsConditional (covered by TestSCD2EarlyReturnLogic)
- TestExecuteScd2PostProcessingConditions (covered by TestSCD2PostProcessingConditionalLogic)

Author: Test Suite Generator
Date: 2025
"""

import unittest
import sys
from io import StringIO
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as f
from pyspark.sql.types import (
    StructType, 
    StructField, 
    StringType, 
    IntegerType, 
    DoubleType,
    DateType,
    TimestampType,
    BooleanType
)
from datetime import datetime, date, timedelta
from delta.tables import DeltaTable
import shutil
import os

# ==============================================================================
# TEST CLASS: SCD2 DIMENSIONS
# ==============================================================================

class TestSCD2Dimensions(unittest.TestCase):
    """Test suite for SCD2 (Slowly Changing Dimensions Type 2) operations."""
    
    @classmethod
    def setUpClass(cls):
        """Set up Spark session for all tests."""
        # Re-import f to ensure it's pyspark.sql.functions (defensive against global scope pollution)
        global f
        from pyspark.sql import functions as f
        
        cls.spark = SparkSession.builder.appName("TestSCD2Dimensions").getOrCreate()
        
        # Get dynamic workspace name and IDs from Fabric runtime context
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.lakehouse_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
        
        # Define test base path with full ABFSS format
        cls.test_base_path = f"abfss://{cls.workspace_id}@onelake.dfs.fabric.microsoft.com/{cls.lakehouse_id}/Tables/reserved_for_testing"
        
        # Create schema if not exists
        cls.spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing")
    
    def setUp(self):
        """Cleanup before each test - drop all possible test tables."""
        self._cleanup_test_tables()
    
    def tearDown(self):
        """Cleanup after each test - drop all possible test tables."""
        self._cleanup_test_tables()
    
    def _cleanup_test_tables(self):
        """Helper to properly clean up test tables and their underlying Delta files."""
        table_names = ['dim_customer', 'dim_sales']
        for table_name in table_names:
            files_path = f"Tables/reserved_for_testing/{table_name}"
            if notebookutils.fs.exists(files_path):
                notebookutils.fs.rm(files_path, recurse=True)
    
    def test_scd2_initial_load_all_new_records(self):
        """Test SCD2 with initial load - all records are new."""
        # Create initial empty dimension table
        initial_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True),
            StructField("scd_start_date", DateType(), True),
            StructField("scd_end_date", DateType(), True),
            StructField("scd_active", IntegerType(), True)
        ])
        
        initial_data = []
        initial_df = self.spark.createDataFrame(initial_data, initial_schema)
        
        # Write initial empty table
        target_path = f"{self.test_base_path}/dim_customer"
        initial_df.write.format("delta").mode("overwrite").save(target_path)
        
        # Create new incoming data (3 customers)
        new_data = [
            (1, "Alice", "Seattle", 1, date(2024, 1, 1)),
            (2, "Bob", "Portland", 2, date(2024, 1, 1)),
            (3, "Charlie", "Denver", 3, date(2024, 1, 1))
        ]
        new_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True)
        ])
        new_df = self.spark.createDataFrame(new_data, new_schema)
        
        # Execute SCD2
        scd_dimensions(
            new_data=new_df,
            target_abfss_path=target_path,
            primary_keys=["customer_id"],
            source_timestamp_column_name="load_date",
            column_to_mark_source_data_deletion=None,
            delete_rows_with_value="",
            dimension_table_key_column_name="customer_sk",
            watermark_column_name="load_date"
        )
        
        # Validate results
        result_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        
        # All 3 records should be active
        active_records = result_df.filter(f.col("scd_active") == 1)
        self.assertEqual(active_records.count(), 3, 
                        f"Should have 3 active records, got {active_records.count()}")
        
        # Verify each customer exists and has correct data
        alice = active_records.filter(f.col("customer_id") == 1).first()
        self.assertIsNotNone(alice, "Alice record should exist")
        self.assertEqual(alice.customer_name, "Alice", 
                        f"Expected 'Alice', got {alice.customer_name}")
        self.assertEqual(alice.city, "Seattle", 
                        f"Expected 'Seattle', got {alice.city}")
        self.assertEqual(alice.scd_start_date, date(2024, 1, 1), 
                        f"SCD start date should be 2024-01-01, got {alice.scd_start_date}")
        self.assertIsNone(alice.scd_end_date, 
                         "Active record scd_end_date should be None")
        self.assertEqual(alice.scd_active, 1, 
                        f"Alice should be active (scd_active=1), got {alice.scd_active}")
        
        # No inactive records
        inactive_records = result_df.filter(f.col("scd_active") == 0)
        self.assertEqual(inactive_records.count(), 0, 
                        f"Should have 0 inactive records on initial load, got {inactive_records.count()}")
    
    def test_scd2_detect_changed_record(self):
        """Test SCD2 detection of changed records (Type 2 change)."""
        # Create initial dimension table with 3 customers
        initial_data = [
            (1, "Alice", "Seattle", 1, date(2024, 1, 1), date(2024, 1, 1), None, 1),
            (2, "Bob", "Portland", 2, date(2024, 1, 1), date(2024, 1, 1), None, 1),
            (3, "Charlie", "Denver", 3, date(2024, 1, 1), date(2024, 1, 1), None, 1)
        ]
        initial_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True),
            StructField("scd_start_date", DateType(), True),
            StructField("scd_end_date", DateType(), True),
            StructField("scd_active", IntegerType(), True)
        ])
        initial_df = self.spark.createDataFrame(initial_data, initial_schema)
        
        target_path = f"{self.test_base_path}/dim_customer"
        initial_df.write.format("delta").mode("overwrite").save(target_path)
        
        # Create new data with Bob's city changed
        new_data = [
            (1, "Alice", "Seattle", 1, date(2024, 2, 1)),
            (2, "Bob", "San Francisco", 2, date(2024, 2, 1)),  # City changed!
            (3, "Charlie", "Denver", 3, date(2024, 2, 1))
        ]
        new_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True)
        ])
        new_df = self.spark.createDataFrame(new_data, new_schema)
        
        # Execute SCD2
        scd_dimensions(
            new_data=new_df,
            target_abfss_path=target_path,
            primary_keys=["customer_id"],
            source_timestamp_column_name="load_date",
            column_to_mark_source_data_deletion=None,
            delete_rows_with_value="",
            dimension_table_key_column_name="customer_sk",
            watermark_column_name="load_date"
        )
        
        # Validate results
        result_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        
        # Should have 4 total records (3 original + 1 new version for Bob)
        self.assertEqual(result_df.count(), 4, 
                        f"Should have 4 total records after SCD2 change, got {result_df.count()}")
        
        # 3 active records
        active_records = result_df.filter(f.col("scd_active") == 1)
        self.assertEqual(active_records.count(), 3, 
                        f"Should have 3 active records, got {active_records.count()}")
        
        # 1 inactive record (Bob's old version)
        inactive_records = result_df.filter(f.col("scd_active") == 0)
        self.assertEqual(inactive_records.count(), 1, 
                        f"Should have 1 inactive record, got {inactive_records.count()}")
        
        # Verify Bob's old version is inactive
        bob_old = inactive_records.filter(f.col("customer_id") == 2).first()
        self.assertIsNotNone(bob_old, "Bob's old version should exist")
        self.assertEqual(bob_old.city, "Portland", 
                        f"Bob's old city should be 'Portland', got {bob_old.city}")
        self.assertEqual(bob_old.scd_start_date, date(2024, 1, 1), 
                        f"Bob's old scd_start_date should be 2024-01-01, got {bob_old.scd_start_date}")
        self.assertEqual(bob_old.scd_end_date, date(2024, 2, 1), 
                        f"Bob's old scd_end_date should be 2024-02-01, got {bob_old.scd_end_date}")
        self.assertEqual(bob_old.scd_active, 0, 
                        f"Bob's old version should be inactive (scd_active=0), got {bob_old.scd_active}")
        
        # Verify Bob's new version is active
        bob_new = active_records.filter(f.col("customer_id") == 2).first()
        self.assertIsNotNone(bob_new, "Bob's new version should exist")
        self.assertEqual(bob_new.city, "San Francisco", 
                        f"Bob's new city should be 'San Francisco', got {bob_new.city}")
        self.assertEqual(bob_new.scd_start_date, date(2024, 2, 1), 
                        f"Bob's new scd_start_date should be 2024-02-01, got {bob_new.scd_start_date}")
        self.assertIsNone(bob_new.scd_end_date, 
                         "Bob's active version scd_end_date should be None")
        self.assertEqual(bob_new.scd_active, 1, 
                        f"Bob's new version should be active (scd_active=1), got {bob_new.scd_active}")
        
        # Alice and Charlie should remain unchanged (active with original dates)
        alice = active_records.filter(f.col("customer_id") == 1).first()
        self.assertIsNotNone(alice, "Alice should still exist")
        self.assertEqual(alice.scd_start_date, date(2024, 1, 1), 
                        f"Alice's scd_start_date should be unchanged at 2024-01-01, got {alice.scd_start_date}")
        self.assertIsNone(alice.scd_end_date, 
                         "Alice's scd_end_date should remain None")
    
    def test_scd2_detect_new_record(self):
        """Test SCD2 detection of completely new records."""
        # Create initial dimension table with 2 customers
        initial_data = [
            (1, "Alice", "Seattle", 1, date(2024, 1, 1), date(2024, 1, 1), None, 1),
            (2, "Bob", "Portland", 2, date(2024, 1, 1), date(2024, 1, 1), None, 1)
        ]
        initial_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True),
            StructField("scd_start_date", DateType(), True),
            StructField("scd_end_date", DateType(), True),
            StructField("scd_active", IntegerType(), True)
        ])
        initial_df = self.spark.createDataFrame(initial_data, initial_schema)
        
        target_path = f"{self.test_base_path}/dim_customer"
        initial_df.write.format("delta").mode("overwrite").save(target_path)
        
        # Create new data with a new customer (David)
        new_data = [
            (1, "Alice", "Seattle", 1, date(2024, 2, 1)),
            (2, "Bob", "Portland", 2, date(2024, 2, 1)),
            (4, "David", "Austin", 4, date(2024, 2, 1))  # New customer!
        ]
        new_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True)
        ])
        new_df = self.spark.createDataFrame(new_data, new_schema)
        
        # Execute SCD2
        scd_dimensions(
            new_data=new_df,
            target_abfss_path=target_path,
            primary_keys=["customer_id"],
            source_timestamp_column_name="load_date",
            column_to_mark_source_data_deletion=None,
            delete_rows_with_value="",
            dimension_table_key_column_name="customer_sk",
            watermark_column_name="load_date"
        )
        
        # Validate results
        result_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        
        # Should have 3 total active records
        active_records = result_df.filter(f.col("scd_active") == 1)
        self.assertEqual(active_records.count(), 3, 
                        f"Should have 3 active records after adding new customer, got {active_records.count()}")
        
        # Verify David is added as new active record
        david = active_records.filter(f.col("customer_id") == 4).first()
        self.assertIsNotNone(david, "David (new customer) should exist")
        self.assertEqual(david.customer_name, "David", 
                        f"Expected 'David', got {david.customer_name}")
        self.assertEqual(david.city, "Austin", 
                        f"Expected 'Austin', got {david.city}")
        self.assertEqual(david.scd_start_date, date(2024, 2, 1), 
                        f"David's scd_start_date should be 2024-02-01, got {david.scd_start_date}")
        self.assertIsNone(david.scd_end_date, 
                         "New active record scd_end_date should be None")
        self.assertEqual(david.scd_active, 1, 
                        f"David should be active (scd_active=1), got {david.scd_active}")
        
        # No inactive records
        inactive_records = result_df.filter(f.col("scd_active") == 0)
        self.assertEqual(inactive_records.count(), 0, 
                        f"Should have 0 inactive records when only new records added, got {inactive_records.count()}")
    
    def test_scd2_deleted_records_with_flag(self):
        """Test SCD2 deletion handling using deletion flag column."""
        # Create initial dimension table
        initial_data = [
            (1, "Alice", "Seattle", None, 1, date(2024, 1, 1), date(2024, 1, 1), None, 1),
            (2, "Bob", "Portland", None, 2, date(2024, 1, 1), date(2024, 1, 1), None, 1),
            (3, "Charlie", "Denver", None, 3, date(2024, 1, 1), date(2024, 1, 1), None, 1)
        ]
        initial_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("is_deleted", IntegerType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True),
            StructField("scd_start_date", DateType(), True),
            StructField("scd_end_date", DateType(), True),
            StructField("scd_active", IntegerType(), True)
        ])
        initial_df = self.spark.createDataFrame(initial_data, initial_schema)
        
        target_path = f"{self.test_base_path}/dim_customer"
        initial_df.write.format("delta").mode("overwrite").save(target_path)
        
        # Create new data with Charlie marked as deleted
        new_data = [
            (1, "Alice", "Seattle", None, 1, date(2024, 2, 1)),
            (2, "Bob", "Portland", None, 2, date(2024, 2, 1)),
            (3, "Charlie", "Denver", 1, 3, date(2024, 2, 1))  # is_deleted = 1
        ]
        new_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("is_deleted", IntegerType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True)
        ])
        new_df = self.spark.createDataFrame(new_data, new_schema)
        
        # Execute SCD2 with deletion flag
        scd_dimensions(
            new_data=new_df,
            target_abfss_path=target_path,
            primary_keys=["customer_id"],
            source_timestamp_column_name="load_date",
            column_to_mark_source_data_deletion="is_deleted",
            delete_rows_with_value="1",
            dimension_table_key_column_name="customer_sk",
            watermark_column_name="load_date"
        )
        
        # Validate results
        result_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        
        # Should have 2 active records (Alice and Bob)
        active_records = result_df.filter(f.col("scd_active") == 1)
        self.assertEqual(active_records.count(), 2, 
                        f"Should have 2 active records after deletion, got {active_records.count()}")
        
        # Verify Alice and Bob are still active
        alice = active_records.filter(f.col("customer_id") == 1).first()
        self.assertIsNotNone(alice, "Alice should still be active")
        self.assertEqual(alice.scd_active, 1, "Alice should be active")
        
        bob = active_records.filter(f.col("customer_id") == 2).first()
        self.assertIsNotNone(bob, "Bob should still be active")
        self.assertEqual(bob.scd_active, 1, "Bob should be active")
        
        # Charlie should be inactive (deleted)
        charlie = result_df.filter(f.col("customer_id") == 3).first()
        self.assertIsNotNone(charlie, "Charlie record should still exist")
        self.assertEqual(charlie.scd_active, 0, 
                        f"Charlie should be inactive (scd_active=0), got {charlie.scd_active}")
        self.assertEqual(charlie.scd_end_date, date(2024, 2, 1), 
                        f"Charlie's scd_end_date should be 2024-02-01, got {charlie.scd_end_date}")
        self.assertEqual(charlie.is_deleted, 1, 
                        f"Charlie's is_deleted flag should be 1, got {charlie.is_deleted}")
    
    def test_scd2_multiple_changes_same_load(self):
        """Test SCD2 with multiple records changing in same load."""
        # Create initial dimension table
        initial_data = [
            (1, "Alice", "Seattle", 1, date(2024, 1, 1), date(2024, 1, 1), None, 1),
            (2, "Bob", "Portland", 2, date(2024, 1, 1), date(2024, 1, 1), None, 1),
            (3, "Charlie", "Denver", 3, date(2024, 1, 1), date(2024, 1, 1), None, 1)
        ]
        initial_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True),
            StructField("scd_start_date", DateType(), True),
            StructField("scd_end_date", DateType(), True),
            StructField("scd_active", IntegerType(), True)
        ])
        initial_df = self.spark.createDataFrame(initial_data, initial_schema)
        
        target_path = f"{self.test_base_path}/dim_customer"
        initial_df.write.format("delta").mode("overwrite").save(target_path)
        
        # Create new data with ALL 3 customers changed
        new_data = [
            (1, "Alice", "Tacoma", 1, date(2024, 2, 1)),      # City changed
            (2, "Robert", "Portland", 2, date(2024, 2, 1)),   # Name changed
            (3, "Charlie", "Boulder", 3, date(2024, 2, 1))    # City changed
        ]
        new_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True)
        ])
        new_df = self.spark.createDataFrame(new_data, new_schema)
        
        # Execute SCD2
        scd_dimensions(
            new_data=new_df,
            target_abfss_path=target_path,
            primary_keys=["customer_id"],
            source_timestamp_column_name="load_date",
            column_to_mark_source_data_deletion=None,
            delete_rows_with_value="",
            dimension_table_key_column_name="customer_sk",
            watermark_column_name="load_date"
        )
        
        # Validate results
        result_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        
        # Should have 6 total records (3 old + 3 new versions)
        self.assertEqual(result_df.count(), 6, 
                        f"Should have 6 total records after multiple changes, got {result_df.count()}")
        
        # 3 active records
        active_records = result_df.filter(f.col("scd_active") == 1)
        self.assertEqual(active_records.count(), 3, 
                        f"Should have 3 active records, got {active_records.count()}")
        
        # 3 inactive records
        inactive_records = result_df.filter(f.col("scd_active") == 0)
        self.assertEqual(inactive_records.count(), 3, 
                        f"Should have 3 inactive records, got {inactive_records.count()}")
        
        # Verify all new active records have correct data
        alice_new = active_records.filter(f.col("customer_id") == 1).first()
        self.assertIsNotNone(alice_new, "Alice's new version should exist")
        self.assertEqual(alice_new.city, "Tacoma", 
                        f"Alice's new city should be 'Tacoma', got {alice_new.city}")
        self.assertEqual(alice_new.scd_start_date, date(2024, 2, 1), 
                        f"Alice's new scd_start_date should be 2024-02-01")
        
        bob_new = active_records.filter(f.col("customer_id") == 2).first()
        self.assertIsNotNone(bob_new, "Bob's new version should exist")
        self.assertEqual(bob_new.customer_name, "Robert", 
                        f"Bob's new name should be 'Robert', got {bob_new.customer_name}")
        
        charlie_new = active_records.filter(f.col("customer_id") == 3).first()
        self.assertIsNotNone(charlie_new, "Charlie's new version should exist")
        self.assertEqual(charlie_new.city, "Boulder", 
                        f"Charlie's new city should be 'Boulder', got {charlie_new.city}")
        
        # Verify old versions are inactive with correct end dates
        alice_old = inactive_records.filter(f.col("customer_id") == 1).first()
        self.assertIsNotNone(alice_old, "Alice's old version should exist")
        self.assertEqual(alice_old.city, "Seattle", 
                        f"Alice's old city should be 'Seattle', got {alice_old.city}")
        self.assertEqual(alice_old.scd_end_date, date(2024, 2, 1), 
                        f"Alice's old scd_end_date should be 2024-02-01")
    
    def test_scd2_no_changes_detected(self):
        """Test SCD2 when no changes are detected (no new versions created)."""
        # Create initial dimension table
        initial_data = [
            (1, "Alice", "Seattle", 1, date(2024, 1, 1), date(2024, 1, 1), None, 1),
            (2, "Bob", "Portland", 2, date(2024, 1, 1), date(2024, 1, 1), None, 1)
        ]
        initial_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True),
            StructField("scd_start_date", DateType(), True),
            StructField("scd_end_date", DateType(), True),
            StructField("scd_active", IntegerType(), True)
        ])
        initial_df = self.spark.createDataFrame(initial_data, initial_schema)
        
        target_path = f"{self.test_base_path}/dim_customer"
        initial_df.write.format("delta").mode("overwrite").save(target_path)
        
        # Create new data with NO changes (identical data)
        new_data = [
            (1, "Alice", "Seattle", 1, date(2024, 2, 1)),
            (2, "Bob", "Portland", 2, date(2024, 2, 1))
        ]
        new_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True)
        ])
        new_df = self.spark.createDataFrame(new_data, new_schema)
        
        # Execute SCD2
        scd_dimensions(
            new_data=new_df,
            target_abfss_path=target_path,
            primary_keys=["customer_id"],
            source_timestamp_column_name="load_date",
            column_to_mark_source_data_deletion=None,
            delete_rows_with_value="",
            dimension_table_key_column_name="customer_sk",
            watermark_column_name="load_date"
        )
        
        # Validate results
        result_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        
        # Should still have only 2 records (no new versions)
        self.assertEqual(result_df.count(), 2, 
                        f"Should have 2 records (no changes detected), got {result_df.count()}")
        
        # Both should still be active with original dates
        active_records = result_df.filter(f.col("scd_active") == 1)
        self.assertEqual(active_records.count(), 2, 
                        f"Both records should still be active, got {active_records.count()}")
        
        # Verify no inactive records were created
        inactive_records = result_df.filter(f.col("scd_active") == 0)
        self.assertEqual(inactive_records.count(), 0, 
                        f"Should have 0 inactive records when no changes, got {inactive_records.count()}")
        
        alice = active_records.filter(f.col("customer_id") == 1).first()
        self.assertIsNotNone(alice, "Alice should still exist")
        self.assertEqual(alice.scd_start_date, date(2024, 1, 1), 
                        f"Alice's scd_start_date should remain 2024-01-01, got {alice.scd_start_date}")
        self.assertIsNone(alice.scd_end_date, 
                         "Alice's scd_end_date should remain None")
        self.assertEqual(alice.city, "Seattle", 
                        f"Alice's city should remain 'Seattle', got {alice.city}")
    
    def test_scd2_composite_primary_key(self):
        """Test SCD2 with composite primary key (multiple columns)."""
        # Create initial sales dimension with composite key
        initial_data = [
            (1, "Q1", 2024, 100000.00, 1, date(2024, 1, 1), date(2024, 1, 1), None, 1),
            (2, "Q1", 2024, 150000.00, 2, date(2024, 1, 1), date(2024, 1, 1), None, 1)
        ]
        initial_schema = StructType([
            StructField("region_id", IntegerType(), False),
            StructField("quarter", StringType(), False),
            StructField("year", IntegerType(), False),
            StructField("sales_amount", DoubleType(), True),
            StructField("sales_sk", IntegerType(), True),
            StructField("load_date", DateType(), True),
            StructField("scd_start_date", DateType(), True),
            StructField("scd_end_date", DateType(), True),
            StructField("scd_active", IntegerType(), True)
        ])
        initial_df = self.spark.createDataFrame(initial_data, initial_schema)
        
        target_path = f"{self.test_base_path}/dim_sales"
        initial_df.write.format("delta").mode("overwrite").save(target_path)
        
        # Create new data with region 1 Q1 2024 changed
        new_data = [
            (1, "Q1", 2024, 110000.00, 1, date(2024, 2, 1)),  # Amount changed
            (2, "Q1", 2024, 150000.00, 2, date(2024, 2, 1))   # No change
        ]
        new_schema = StructType([
            StructField("region_id", IntegerType(), False),
            StructField("quarter", StringType(), False),
            StructField("year", IntegerType(), False),
            StructField("sales_amount", DoubleType(), True),
            StructField("sales_sk", IntegerType(), True),
            StructField("load_date", DateType(), True)
        ])
        new_df = self.spark.createDataFrame(new_data, new_schema)
        
        # Execute SCD2 with composite primary key
        scd_dimensions(
            new_data=new_df,
            target_abfss_path=target_path,
            primary_keys=["region_id", "quarter", "year"],
            source_timestamp_column_name="load_date",
            column_to_mark_source_data_deletion=None,
            delete_rows_with_value="",
            dimension_table_key_column_name="sales_sk",
            watermark_column_name="load_date"
        )
        
        # Validate results
        result_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        
        # Should have 3 records (2 original + 1 new version)
        self.assertEqual(result_df.count(), 3, 
                        f"Should have 3 records with composite key, got {result_df.count()}")
        
        # Region 1 Q1 2024 should have 2 versions
        region1_versions = result_df.filter(
            (f.col("region_id") == 1) & 
            (f.col("quarter") == "Q1") & 
            (f.col("year") == 2024)
        )
        self.assertEqual(region1_versions.count(), 2, 
                        f"Region 1 Q1 2024 should have 2 versions, got {region1_versions.count()}")
        
        # Verify old version is inactive
        old_version = region1_versions.filter(f.col("scd_active") == 0).first()
        self.assertIsNotNone(old_version, "Old version should exist and be inactive")
        self.assertEqual(old_version.sales_amount, 100000.00, 
                        f"Old version sales_amount should be 100000.00, got {old_version.sales_amount}")
        self.assertEqual(old_version.scd_end_date, date(2024, 2, 1), 
                        f"Old version scd_end_date should be 2024-02-01, got {old_version.scd_end_date}")
        
        # Verify new version is active
        new_version = region1_versions.filter(f.col("scd_active") == 1).first()
        self.assertIsNotNone(new_version, "New version should exist and be active")
        self.assertEqual(new_version.sales_amount, 110000.00, 
                        f"New version sales_amount should be 110000.00, got {new_version.sales_amount}")
        self.assertEqual(new_version.scd_start_date, date(2024, 2, 1), 
                        f"New version scd_start_date should be 2024-02-01, got {new_version.scd_start_date}")
        self.assertIsNone(new_version.scd_end_date, 
                         "Active version scd_end_date should be None")
    
    def test_scd2_resurrection_of_deleted_record(self):
        """Test SCD2 resurrection (deleted record comes back)."""
        # Create initial dimension with one deleted customer
        initial_data = [
            (1, "Alice", "Seattle", None, 1, date(2024, 1, 1), date(2024, 1, 1), None, 1),
            (2, "Bob", "Portland", 1, 2, date(2024, 1, 1), date(2024, 1, 1), date(2024, 1, 15), 0)  # Deleted
        ]
        initial_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("is_deleted", IntegerType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True),
            StructField("scd_start_date", DateType(), True),
            StructField("scd_end_date", DateType(), True),
            StructField("scd_active", IntegerType(), True)
        ])
        initial_df = self.spark.createDataFrame(initial_data, initial_schema)
        
        target_path = f"{self.test_base_path}/dim_customer"
        initial_df.write.format("delta").mode("overwrite").save(target_path)
        
        # Create new data with Bob resurrected (not deleted anymore)
        new_data = [
            (1, "Alice", "Seattle", None, 1, date(2024, 2, 1)),
            (2, "Bob", "Portland", None, 2, date(2024, 2, 1))  # is_deleted = None (resurrected)
        ]
        new_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("is_deleted", IntegerType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True)
        ])
        new_df = self.spark.createDataFrame(new_data, new_schema)
        
        # Execute SCD2
        scd_dimensions(
            new_data=new_df,
            target_abfss_path=target_path,
            primary_keys=["customer_id"],
            source_timestamp_column_name="load_date",
            column_to_mark_source_data_deletion="is_deleted",
            delete_rows_with_value="1",
            dimension_table_key_column_name="customer_sk",
            watermark_column_name="load_date"
        )
        
        # Validate results
        result_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        
        # Bob should have 2 versions: old deleted + new active
        bob_versions = result_df.filter(f.col("customer_id") == 2)
        self.assertEqual(bob_versions.count(), 2, 
                        f"Bob should have 2 versions after resurrection, got {bob_versions.count()}")
        
        # Verify Bob has an active version now
        bob_active = bob_versions.filter(f.col("scd_active") == 1).first()
        self.assertIsNotNone(bob_active, "Bob should have an active version after resurrection")
        self.assertIsNone(bob_active.is_deleted, 
                         "Bob's active version is_deleted should be None")
        self.assertEqual(bob_active.scd_start_date, date(2024, 2, 1), 
                        f"Bob's resurrected scd_start_date should be 2024-02-01, got {bob_active.scd_start_date}")
        self.assertIsNone(bob_active.scd_end_date, 
                         "Bob's active version scd_end_date should be None")
        self.assertEqual(bob_active.city, "Portland", 
                        f"Bob's city should be 'Portland', got {bob_active.city}")
        
        # Verify Bob's old deleted version is inactive
        bob_inactive = bob_versions.filter(f.col("scd_active") == 0).first()
        self.assertIsNotNone(bob_inactive, "Bob's old deleted version should exist")
        self.assertEqual(bob_inactive.is_deleted, 1, 
                        f"Bob's old version is_deleted should be 1, got {bob_inactive.is_deleted}")
    
    def test_scd2_temporal_query_point_in_time(self):
        """Test SCD2 temporal querying - get dimension state at specific date."""
        # Create dimension with multiple versions
        test_data = [
            # Alice - unchanged
            (1, "Alice", "Seattle", 1, date(2024, 1, 1), date(2024, 1, 1), None, 1),
            # Bob - 2 versions
            (2, "Bob", "Portland", 2, date(2024, 1, 1), date(2024, 1, 1), date(2024, 2, 1), 0),
            (2, "Bob", "San Francisco", 2, date(2024, 2, 1), date(2024, 2, 1), None, 1),
            # Charlie - 3 versions
            (3, "Charlie", "Denver", 3, date(2024, 1, 1), date(2024, 1, 1), date(2024, 1, 15), 0),
            (3, "Charlie", "Boulder", 3, date(2024, 1, 15), date(2024, 1, 15), date(2024, 2, 1), 0),
            (3, "Charlie", "Colorado Springs", 3, date(2024, 2, 1), date(2024, 2, 1), None, 1)
        ]
        test_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True),
            StructField("scd_start_date", DateType(), True),
            StructField("scd_end_date", DateType(), True),
            StructField("scd_active", IntegerType(), True)
        ])
        test_df = self.spark.createDataFrame(test_data, test_schema)
        
        target_path = f"{self.test_base_path}/dim_customer"
        test_df.write.format("delta").mode("overwrite").save(target_path)
        
        # Query dimension as of Jan 10, 2024
        result_df = self.spark.read.format("delta").load(target_path)
        point_in_time = date(2024, 1, 10)
        
        snapshot_df = result_df.filter(
            (f.col("scd_start_date") <= point_in_time) &
            ((f.col("scd_end_date").isNull()) | (f.col("scd_end_date") > point_in_time))
        )
        self.assertIsInstance(snapshot_df, DataFrame, 
                             "Snapshot should be a DataFrame")
        
        # Should have 3 customers as of Jan 10
        self.assertEqual(snapshot_df.count(), 3, 
                        f"Should have 3 customers as of Jan 10, got {snapshot_df.count()}")
        
        # Alice: Seattle (unchanged)
        alice = snapshot_df.filter(f.col("customer_id") == 1).first()
        self.assertIsNotNone(alice, "Alice should exist in snapshot")
        self.assertEqual(alice.city, "Seattle", 
                        f"Alice's city as of Jan 10 should be 'Seattle', got {alice.city}")
        
        # Bob: Portland (first version - not yet changed to San Francisco)
        bob = snapshot_df.filter(f.col("customer_id") == 2).first()
        self.assertIsNotNone(bob, "Bob should exist in snapshot")
        self.assertEqual(bob.city, "Portland", 
                        f"Bob's city as of Jan 10 should be 'Portland', got {bob.city}")
        
        # Charlie: Denver (first version - not yet moved to Boulder)
        charlie = snapshot_df.filter(f.col("customer_id") == 3).first()
        self.assertIsNotNone(charlie, "Charlie should exist in snapshot")
        self.assertEqual(charlie.city, "Denver", 
                        f"Charlie's city as of Jan 10 should be 'Denver', got {charlie.city}")
    
    def test_scd2_mixed_operations_new_changed_deleted(self):
        """Test SCD2 with mixed operations: new, changed, and deleted in one load."""
        # Create initial dimension
        initial_data = [
            (1, "Alice", "Seattle", None, 1, date(2024, 1, 1), date(2024, 1, 1), None, 1),
            (2, "Bob", "Portland", None, 2, date(2024, 1, 1), date(2024, 1, 1), None, 1),
            (3, "Charlie", "Denver", None, 3, date(2024, 1, 1), date(2024, 1, 1), None, 1)
        ]
        initial_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("is_deleted", IntegerType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True),
            StructField("scd_start_date", DateType(), True),
            StructField("scd_end_date", DateType(), True),
            StructField("scd_active", IntegerType(), True)
        ])
        initial_df = self.spark.createDataFrame(initial_data, initial_schema)
        
        target_path = f"{self.test_base_path}/dim_customer"
        initial_df.write.format("delta").mode("overwrite").save(target_path)
        
        # Create new data with mixed operations
        new_data = [
            (1, "Alice", "Tacoma", None, 1, date(2024, 2, 1)),    # Changed
            (2, "Bob", "Portland", 1, 2, date(2024, 2, 1)),       # Deleted
            (3, "Charlie", "Denver", None, 3, date(2024, 2, 1)),  # No change
            (4, "David", "Austin", None, 4, date(2024, 2, 1))     # New
        ]
        new_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("is_deleted", IntegerType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True)
        ])
        new_df = self.spark.createDataFrame(new_data, new_schema)
        
        # Execute SCD2
        scd_dimensions(
            new_data=new_df,
            target_abfss_path=target_path,
            primary_keys=["customer_id"],
            source_timestamp_column_name="load_date",
            column_to_mark_source_data_deletion="is_deleted",
            delete_rows_with_value="1",
            dimension_table_key_column_name="customer_sk",
            watermark_column_name="load_date"
        )
        
        # Validate results
        result_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        
        # Active records: Alice (new version), Charlie (unchanged), David (new)
        active_records = result_df.filter(f.col("scd_active") == 1)
        self.assertEqual(active_records.count(), 3, 
                        f"Should have 3 active records after mixed operations, got {active_records.count()}")
        
        # Verify Alice changed
        alice = active_records.filter(f.col("customer_id") == 1).first()
        self.assertIsNotNone(alice, "Alice's new version should exist")
        self.assertEqual(alice.city, "Tacoma", 
                        f"Alice's city should be 'Tacoma', got {alice.city}")
        self.assertEqual(alice.scd_start_date, date(2024, 2, 1), 
                        f"Alice's new scd_start_date should be 2024-02-01, got {alice.scd_start_date}")
        
        # Verify Charlie unchanged (still original version)
        charlie = active_records.filter(f.col("customer_id") == 3).first()
        self.assertIsNotNone(charlie, "Charlie should still exist")
        self.assertEqual(charlie.scd_start_date, date(2024, 1, 1), 
                        f"Charlie's scd_start_date should remain 2024-01-01 (unchanged), got {charlie.scd_start_date}")
        self.assertEqual(charlie.city, "Denver", 
                        f"Charlie's city should remain 'Denver', got {charlie.city}")
        
        # Verify David is new
        david = active_records.filter(f.col("customer_id") == 4).first()
        self.assertIsNotNone(david, "David (new customer) should exist")
        self.assertEqual(david.city, "Austin", 
                        f"David's city should be 'Austin', got {david.city}")
        self.assertEqual(david.scd_start_date, date(2024, 2, 1), 
                        f"David's scd_start_date should be 2024-02-01, got {david.scd_start_date}")
        
        # Verify Bob is deleted (inactive)
        bob = result_df.filter(f.col("customer_id") == 2).first()
        self.assertIsNotNone(bob, "Bob record should still exist (marked inactive)")
        self.assertEqual(bob.scd_active, 0, 
                        f"Bob should be inactive (scd_active=0), got {bob.scd_active}")
        self.assertEqual(bob.scd_end_date, date(2024, 2, 1), 
                        f"Bob's scd_end_date should be 2024-02-01, got {bob.scd_end_date}")
    
    def test_scd2_hash_comparison_detects_changes(self):
        """Test SCD2 hash-based comparison correctly detects changes."""
        # Create initial dimension
        initial_data = [
            (1, "Alice", "Seattle", "alice@email.com", 1, date(2024, 1, 1), date(2024, 1, 1), None, 1)
        ]
        initial_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("email", StringType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True),
            StructField("scd_start_date", DateType(), True),
            StructField("scd_end_date", DateType(), True),
            StructField("scd_active", IntegerType(), True)
        ])
        initial_df = self.spark.createDataFrame(initial_data, initial_schema)
        
        target_path = f"{self.test_base_path}/dim_customer"
        initial_df.write.format("delta").mode("overwrite").save(target_path)
        
        # Create new data with ONLY email changed (subtle change)
        new_data = [
            (1, "Alice", "Seattle", "alice.new@email.com", 1, date(2024, 2, 1))
        ]
        new_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("email", StringType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True)
        ])
        new_df = self.spark.createDataFrame(new_data, new_schema)
        
        # Execute SCD2
        scd_dimensions(
            new_data=new_df,
            target_abfss_path=target_path,
            primary_keys=["customer_id"],
            source_timestamp_column_name="load_date",
            column_to_mark_source_data_deletion=None,
            delete_rows_with_value="",
            dimension_table_key_column_name="customer_sk",
            watermark_column_name="load_date"
        )
        
        # Validate results
        result_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        
        # Should have 2 versions (change detected via hash)
        self.assertEqual(result_df.count(), 2, 
                        f"Should have 2 versions after subtle email change, got {result_df.count()}")
        
        # Verify old version has old email
        old_version = result_df.filter(f.col("scd_active") == 0).first()
        self.assertIsNotNone(old_version, "Old version should exist")
        self.assertEqual(old_version.email, "alice@email.com", 
                        f"Old version email should be 'alice@email.com', got {old_version.email}")
        self.assertEqual(old_version.scd_end_date, date(2024, 2, 1), 
                        f"Old version scd_end_date should be 2024-02-01, got {old_version.scd_end_date}")
        self.assertEqual(old_version.customer_name, "Alice", 
                        f"Old version name should be 'Alice', got {old_version.customer_name}")
        self.assertEqual(old_version.city, "Seattle", 
                        f"Old version city should be 'Seattle', got {old_version.city}")
        
        # Verify new version has new email
        new_version = result_df.filter(f.col("scd_active") == 1).first()
        self.assertIsNotNone(new_version, "New version should exist")
        self.assertEqual(new_version.email, "alice.new@email.com", 
                        f"New version email should be 'alice.new@email.com', got {new_version.email}")
        self.assertEqual(new_version.scd_start_date, date(2024, 2, 1), 
                        f"New version scd_start_date should be 2024-02-01, got {new_version.scd_start_date}")
        self.assertIsNone(new_version.scd_end_date, 
                         "Active version scd_end_date should be None")
    
    def test_scd2_preserves_surrogate_key_across_versions(self):
        """Test SCD2 preserves surrogate key across all versions of same record."""
        # Create initial dimension
        initial_data = [
            (1, "Alice", "Seattle", 100, date(2024, 1, 1), date(2024, 1, 1), None, 1)
        ]
        initial_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True),
            StructField("scd_start_date", DateType(), True),
            StructField("scd_end_date", DateType(), True),
            StructField("scd_active", IntegerType(), True)
        ])
        initial_df = self.spark.createDataFrame(initial_data, initial_schema)
        
        target_path = f"{self.test_base_path}/dim_customer"
        initial_df.write.format("delta").mode("overwrite").save(target_path)
        
        # First change
        new_data1 = [
            (1, "Alice", "Portland", 100, date(2024, 2, 1))
        ]
        new_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True)
        ])
        new_df1 = self.spark.createDataFrame(new_data1, new_schema)
        
        scd_dimensions(
            new_data=new_df1,
            target_abfss_path=target_path,
            primary_keys=["customer_id"],
            source_timestamp_column_name="load_date",
            column_to_mark_source_data_deletion=None,
            delete_rows_with_value="",
            dimension_table_key_column_name="customer_sk",
            watermark_column_name="load_date"
        )
        
        # Second change
        new_data2 = [
            (1, "Alice", "San Francisco", 100, date(2024, 3, 1))
        ]
        new_df2 = self.spark.createDataFrame(new_data2, new_schema)
        
        scd_dimensions(
            new_data=new_df2,
            target_abfss_path=target_path,
            primary_keys=["customer_id"],
            source_timestamp_column_name="load_date",
            column_to_mark_source_data_deletion=None,
            delete_rows_with_value="",
            dimension_table_key_column_name="customer_sk",
            watermark_column_name="load_date"
        )
        
        # Validate results
        result_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        
        # Should have 3 versions
        alice_versions = result_df.filter(f.col("customer_id") == 1)
        self.assertEqual(alice_versions.count(), 3, 
                        f"Alice should have 3 versions after 2 changes, got {alice_versions.count()}")
        
        # All versions should have SAME surrogate key
        sks = [row.customer_sk for row in alice_versions.collect()]
        self.assertEqual(len(set(sks)), 1, 
                        f"All versions should have same SK, but got unique values: {set(sks)}")
        self.assertEqual(sks[0], 100, 
                        f"All versions should have customer_sk=100, got {sks[0]}")
        
        # Verify each version has correct city progression
        cities = {row.city: row for row in alice_versions.collect()}
        self.assertIn("Seattle", cities, "Seattle version should exist")
        self.assertIn("Portland", cities, "Portland version should exist")
        self.assertIn("San Francisco", cities, "San Francisco version should exist")
        
        # Verify active version is the latest (San Francisco)
        active_version = alice_versions.filter(f.col("scd_active") == 1).first()
        self.assertIsNotNone(active_version, "Should have one active version")
        self.assertEqual(active_version.city, "San Francisco", 
                        f"Active version should be 'San Francisco', got {active_version.city}")
        self.assertEqual(active_version.scd_start_date, date(2024, 3, 1), 
                        f"Active version scd_start_date should be 2024-03-01")
        
        # Verify inactive versions count
        inactive_versions = alice_versions.filter(f.col("scd_active") == 0)
        self.assertEqual(inactive_versions.count(), 2, 
                        f"Should have 2 inactive versions, got {inactive_versions.count()}")


# ==============================================================================
# TEST CLASS: SCD2 EARLY RETURN LOGIC
# ==============================================================================

class TestSCD2EarlyReturnLogic(unittest.TestCase):
    """Test suite for add_scd2_columns_for_dimensions early return logic (lines 1836-1837).
    
    Tests the conditional logic that determines whether SCD2 columns should be added:
        if not lakehouse_table_output or not first_run or merge_type != "scd2":
            return new_data
    
    This OR logic means the function returns early (without adding SCD2 columns) when:
    - lakehouse_table_output is False (writing to files, not Delta tables)
    - first_run is False (target table already exists with data)
    - merge_type != "scd2" (SCD2 not enabled via merge type)
    
    Only when ALL three conditions are True should SCD2 columns be added.
    """
    
    @classmethod
    def setUpClass(cls):
        """Set up Spark session for all tests."""
        cls.spark = SparkSession.builder.appName("TestSCD2EarlyReturn").getOrCreate()
    
    def setUp(self):
        """Create test DataFrame for each test."""
        # Simple test data without SCD2 columns
        self.test_data = [
            (1, "Alice", "Seattle"),
            (2, "Bob", "Portland"),
            (3, "Charlie", "Denver")
        ]
        self.test_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True)
        ])
        self.test_df = self.spark.createDataFrame(self.test_data, self.test_schema)
        
        # SCD2 column names to check for
        self.scd2_columns = ["scd_start_date", "scd_end_date", "scd_active"]
    
    def _assert_no_scd2_columns(self, result_df: DataFrame):
        """Helper to verify DataFrame does NOT have SCD2 columns."""
        result_columns = result_df.columns
        for scd2_col in self.scd2_columns:
            self.assertNotIn(scd2_col, result_columns, 
                           f"Expected {scd2_col} NOT to be in DataFrame columns")
    
    def _assert_has_scd2_columns(self, result_df: DataFrame):
        """Helper to verify DataFrame DOES have SCD2 columns."""
        result_columns = result_df.columns
        for scd2_col in self.scd2_columns:
            self.assertIn(scd2_col, result_columns, 
                        f"Expected {scd2_col} to be in DataFrame columns")
    
    def _assert_dataframes_equal(self, df1: DataFrame, df2: DataFrame):
        """Helper to verify two DataFrames are identical."""
        # Compare schemas
        self.assertEqual(df1.schema, df2.schema, "DataFrame schemas do not match")
        
        # Compare row counts
        self.assertEqual(df1.count(), df2.count(), "DataFrame row counts do not match")
        
        # Compare data (sorting to ensure consistent order)
        df1_sorted = df1.orderBy(*df1.columns).collect()
        df2_sorted = df2.orderBy(*df2.columns).collect()
        self.assertEqual(df1_sorted, df2_sorted, "DataFrame data does not match")
    
    # ==========================================================================
    # Test 1: lakehouse_table_output = False (should return early)
    # ==========================================================================
    
    def test_early_return_when_lakehouse_table_output_false_all_other_true(self):
        """Test early return when lakehouse_table_output=False (even when other params are True).
        
        Scenario: Writing to files, not Delta tables (lakehouse_table_output=False)
        Expected: Return unchanged data without adding SCD2 columns
        Rationale: SCD2 only makes sense for Delta tables, not file outputs
        """
        result_df = add_scd2_columns_for_dimensions(
            new_data=self.test_df,
            column_to_mark_source_data_deletion=None,
            delete_rows_with_value="",
            source_timestamp_column_name="load_date",
            lakehouse_table_output=False,  # ← This False triggers early return
            first_run=True,
            merge_type='scd2'
        )
        
        # Verify data is unchanged (no SCD2 columns added)
        self._assert_no_scd2_columns(result_df)
        self._assert_dataframes_equal(result_df, self.test_df)
    
    # ==========================================================================
    # Test 2: first_run = False (should return early)
    # ==========================================================================
    
    def test_early_return_when_first_run_false_all_other_true(self):
        """Test early return when first_run=False (even when other params are True).
        
        Scenario: Target table already exists with data (first_run=False)
        Expected: Return unchanged data without adding SCD2 columns
        Rationale: SCD2 columns should only be added on first write when table is created
        """
        result_df = add_scd2_columns_for_dimensions(
            new_data=self.test_df,
            column_to_mark_source_data_deletion=None,
            delete_rows_with_value="",
            source_timestamp_column_name="load_date",
            lakehouse_table_output=True,
            first_run=False,  # ← This False triggers early return
            merge_type='scd2'
        )
        
        # Verify data is unchanged (no SCD2 columns added)
        self._assert_no_scd2_columns(result_df)
        self._assert_dataframes_equal(result_df, self.test_df)
    
    # ==========================================================================
    # Test 3: merge_type != 'scd2' (should return early)
    # ==========================================================================
    
    def test_early_return_when_enable_scd2_false_all_other_true(self):
        """Test early return when merge_type != 'scd2' (even when other params are True).
        
        Scenario: SCD2 not enabled via merge type (merge_type='append')
        Expected: Return unchanged data without adding SCD2 columns
        Rationale: User did not set merge_type to 'scd2' in metadata config
        """
        result_df = add_scd2_columns_for_dimensions(
            new_data=self.test_df,
            column_to_mark_source_data_deletion=None,
            delete_rows_with_value="",
            source_timestamp_column_name="load_date",
            lakehouse_table_output=True,
            first_run=True,
            merge_type='append'  # ← This non-scd2 merge_type triggers early return
        )
        
        # Verify data is unchanged (no SCD2 columns added)
        self._assert_no_scd2_columns(result_df)
        self._assert_dataframes_equal(result_df, self.test_df)
    
    # ==========================================================================
    # Test 4: All False (should return early)
    # ==========================================================================
    
    def test_early_return_when_all_conditions_false(self):
        """Test early return when ALL three conditions are False.
        
        Scenario: No lakehouse table, not first run, and SCD2 disabled
        Expected: Return unchanged data without adding SCD2 columns
        Rationale: Multiple reasons to skip SCD2 processing
        """
        result_df = add_scd2_columns_for_dimensions(
            new_data=self.test_df,
            column_to_mark_source_data_deletion=None,
            delete_rows_with_value="",
            source_timestamp_column_name="load_date",
            lakehouse_table_output=False,  # ← False
            first_run=False,  # ← False
            merge_type='append'  # ← not scd2
        )
        
        # Verify data is unchanged (no SCD2 columns added)
        self._assert_no_scd2_columns(result_df)
        self._assert_dataframes_equal(result_df, self.test_df)
    
    # ==========================================================================
    # Test 5-7: Various two-False combinations (should return early)
    # ==========================================================================
    
    def test_early_return_when_lakehouse_false_first_run_false(self):
        """Test early return when lakehouse_table_output=False and first_run=False.
        
        Scenario: Writing to files and not first run (merge_type='scd2' doesn't matter)
        Expected: Return unchanged data without adding SCD2 columns
        """
        result_df = add_scd2_columns_for_dimensions(
            new_data=self.test_df,
            column_to_mark_source_data_deletion=None,
            delete_rows_with_value="",
            source_timestamp_column_name="load_date",
            lakehouse_table_output=False,  # ← False
            first_run=False,  # ← False
            merge_type='scd2'  # True doesn't prevent early return
        )
        
        self._assert_no_scd2_columns(result_df)
        self._assert_dataframes_equal(result_df, self.test_df)
    
    def test_early_return_when_lakehouse_false_scd2_false(self):
        """Test early return when lakehouse_table_output=False and merge_type != 'scd2'.
        
        Scenario: Writing to files and SCD2 disabled (first_run=True doesn't matter)
        Expected: Return unchanged data without adding SCD2 columns
        """
        result_df = add_scd2_columns_for_dimensions(
            new_data=self.test_df,
            column_to_mark_source_data_deletion=None,
            delete_rows_with_value="",
            source_timestamp_column_name="load_date",
            lakehouse_table_output=False,  # ← False
            first_run=True,  # True doesn't prevent early return
            merge_type='append'  # ← not scd2
        )
        
        self._assert_no_scd2_columns(result_df)
        self._assert_dataframes_equal(result_df, self.test_df)
    
    def test_early_return_when_first_run_false_scd2_false(self):
        """Test early return when first_run=False and merge_type != 'scd2'.
        
        Scenario: Not first run and SCD2 disabled (lakehouse_table_output=True doesn't matter)
        Expected: Return unchanged data without adding SCD2 columns
        """
        result_df = add_scd2_columns_for_dimensions(
            new_data=self.test_df,
            column_to_mark_source_data_deletion=None,
            delete_rows_with_value="",
            source_timestamp_column_name="load_date",
            lakehouse_table_output=True,  # True doesn't prevent early return
            first_run=False,  # ← False
            merge_type='append'  # ← not scd2
        )
        
        self._assert_no_scd2_columns(result_df)
        self._assert_dataframes_equal(result_df, self.test_df)
    
    # ==========================================================================
    # Test 8: All True (should NOT return early - should add SCD2 columns)
    # ==========================================================================
    
    def test_no_early_return_when_all_conditions_true_without_deletion_tracking(self):
        """Test NO early return when ALL three conditions are True (without deletion tracking).
        
        Scenario: Writing to Delta table, first run, SCD2 enabled
        Expected: Process normally and ADD SCD2 columns (scd_start_date, scd_end_date, scd_active)
        Rationale: All preconditions met for SCD2 column addition
        """
        # Create test data with a watermark column
        test_data_with_watermark = [
            (1, "Alice", "Seattle", date(2024, 1, 1)),
            (2, "Bob", "Portland", date(2024, 1, 1)),
            (3, "Charlie", "Denver", date(2024, 1, 1))
        ]
        test_schema_with_watermark = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("load_date", DateType(), True)
        ])
        test_df_with_watermark = self.spark.createDataFrame(
            test_data_with_watermark, 
            test_schema_with_watermark
        )
        
        result_df = add_scd2_columns_for_dimensions(
            new_data=test_df_with_watermark,
            column_to_mark_source_data_deletion=None,
            delete_rows_with_value="",
            source_timestamp_column_name="load_date",
            lakehouse_table_output=True,  # ← All True
            first_run=True,  # ← All True
            merge_type='scd2'  # ← All True
        )
        
        # Verify SCD2 columns WERE added
        self._assert_has_scd2_columns(result_df)
        
        # Verify SCD2 column values are correct
        result_data = result_df.collect()
        for row in result_data:
            # scd_start_date should be set to the watermark date
            self.assertEqual(row.scd_start_date, date(2024, 1, 1))
            
            # scd_end_date should be NULL (active records)
            self.assertIsNone(row.scd_end_date)
            
            # scd_active should be 1 (all new records are active)
            self.assertEqual(row.scd_active, 1)
        
        # Verify original columns are preserved
        self.assertIn("customer_id", result_df.columns)
        self.assertIn("customer_name", result_df.columns)
        self.assertIn("city", result_df.columns)
        self.assertIn("load_date", result_df.columns)
    
    def test_no_early_return_when_all_conditions_true_with_deletion_tracking(self):
        """Test NO early return when ALL conditions True WITH deletion tracking enabled.
        
        Scenario: Writing to Delta table, first run, SCD2 enabled, with deletion marker column
        Expected: Process normally and ADD SCD2 columns with deletion tracking logic
        Rationale: All preconditions met for SCD2 with deletion tracking
        """
        # Create test data with watermark and deletion marker columns
        test_data_with_deletion = [
            (1, "Alice", "Seattle", None, date(2024, 1, 1)),
            (2, "Bob", "Portland", None, date(2024, 1, 1)),
            (3, "Charlie", "Denver", 1, date(2024, 1, 1))  # Marked for deletion
        ]
        test_schema_with_deletion = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("is_deleted", IntegerType(), True),
            StructField("load_date", DateType(), True)
        ])
        test_df_with_deletion = self.spark.createDataFrame(
            test_data_with_deletion, 
            test_schema_with_deletion
        )
        
        result_df = add_scd2_columns_for_dimensions(
            new_data=test_df_with_deletion,
            column_to_mark_source_data_deletion="is_deleted",
            delete_rows_with_value="1",
            source_timestamp_column_name="load_date",
            lakehouse_table_output=True,  # ← All True
            first_run=True,  # ← All True
            merge_type='scd2'  # ← All True
        )
        
        # Verify SCD2 columns WERE added
        self._assert_has_scd2_columns(result_df)
        
        # Verify deletion logic was applied
        result_data = result_df.collect()
        
        # Alice and Bob (not deleted) should be active
        alice = next(r for r in result_data if r.customer_id == 1)
        self.assertEqual(alice.scd_start_date, date(2024, 1, 1))
        self.assertIsNone(alice.scd_end_date)
        self.assertEqual(alice.scd_active, 1)
        
        bob = next(r for r in result_data if r.customer_id == 2)
        self.assertEqual(bob.scd_start_date, date(2024, 1, 1))
        self.assertIsNone(bob.scd_end_date)
        self.assertEqual(bob.scd_active, 1)
        
        # Charlie (deleted) should be inactive with end date set
        charlie = next(r for r in result_data if r.customer_id == 3)
        self.assertEqual(charlie.scd_start_date, date(2024, 1, 1))
        # Convert datetime to date for comparison if needed
        charlie_end_date = charlie.scd_end_date.date() if hasattr(charlie.scd_end_date, 'date') else charlie.scd_end_date
        self.assertEqual(charlie_end_date, date(2024, 1, 1))  # End date = watermark for deleted
        self.assertEqual(charlie.scd_active, 0)


# ==============================================================================
# TEST CLASS: SCD2 POST-PROCESSING CONDITIONAL LOGIC
# ==============================================================================

class TestSCD2PostProcessingConditionalLogic(unittest.TestCase):
    """Test suite for post_processing_scd2_update conditional logic.
    
    Tests the AND conditional logic that determines whether SCD2 post-processing runs:
        if not (lakehouse_table_output and merge_type == "scd2" and total_records_processed > 0):
            return
        # Run post-processing
    
    This AND logic means post-processing ONLY runs when ALL three conditions are True:
    - lakehouse_table_output is True (writing to Delta tables, not files)
    - merge_type == "scd2" (SCD2 enabled via merge type)
    - total_records_processed > 0 (at least one record was processed)
    
    If ANY condition is False, post-processing is skipped.
    """
    
    @classmethod
    def setUpClass(cls):
        """Set up Spark session for all tests."""
        cls.spark = SparkSession.builder.appName("TestSCD2PostProcessing").getOrCreate()
        
        # Get workspace context
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.lakehouse_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
        
        # Define test base path
        cls.test_base_path = f"abfss://{cls.workspace_id}@onelake.dfs.fabric.microsoft.com/{cls.lakehouse_id}/Tables/reserved_for_testing"
    
    def setUp(self):
        """Create test dimension table before each test."""
        # Clean up any leftover Delta table from previous runs to avoid version conflicts
        self._cleanup_delta_table()
        
        # Create a dimension table with multiple versions for testing
        self.test_data = [
            # Customer 1: Single version (should get start date adjusted to 1900-01-01)
            (1, "Alice", "Seattle", 1, date(2024, 1, 1), date(2024, 1, 1), None, 1),
            # Customer 2: Two versions (inactive old version should not be modified)
            (2, "Bob", "Portland", 2, date(2024, 1, 1), date(2024, 1, 1), date(2024, 2, 1), 0),
            (2, "Bob", "San Francisco", 2, date(2024, 2, 1), date(2024, 2, 1), None, 1)
        ]
        self.test_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("customer_sk", IntegerType(), True),
            StructField("load_date", DateType(), True),
            StructField("scd_start_date", DateType(), True),
            StructField("scd_end_date", DateType(), True),
            StructField("scd_active", IntegerType(), True)
        ])
        self.test_df = self.spark.createDataFrame(self.test_data, self.test_schema)
        
        # Write test table
        self.target_path = f"{self.test_base_path}/dim_customer_postproc"
        self.test_df.write.format("delta").mode("overwrite").save(self.target_path)
        
        # Store original data for comparison
        self.original_data = self.spark.read.format("delta").load(self.target_path).collect()
    
    def tearDown(self):
        """Cleanup test table after each test."""
        self._cleanup_delta_table()
    
    def _cleanup_delta_table(self):
        """Helper to properly clean up the Delta table and its files."""
        files_path = "Tables/reserved_for_testing/dim_customer_postproc"
        if notebookutils.fs.exists(files_path):
            notebookutils.fs.rm(files_path, recurse=True)
    
    def _assert_table_unchanged(self):
        """Helper to verify table data was not modified."""
        current_data = self.spark.read.format("delta").load(self.target_path).collect()
        
        # Sort both datasets for comparison
        original_sorted = sorted(self.original_data, key=lambda r: (r.customer_id, r.scd_start_date))
        current_sorted = sorted(current_data, key=lambda r: (r.customer_id, r.scd_start_date))
        
        self.assertEqual(len(original_sorted), len(current_sorted), 
                        "Row count changed - table was modified")
        
        for orig, curr in zip(original_sorted, current_sorted):
            self.assertEqual(orig.scd_start_date, curr.scd_start_date,
                           f"scd_start_date changed for customer_id {orig.customer_id}")
            self.assertEqual(orig.scd_end_date, curr.scd_end_date,
                           f"scd_end_date changed for customer_id {orig.customer_id}")
    
    def _assert_single_version_updated(self):
        """Helper to verify single-version records got start date adjusted to 1900-01-01."""
        result_data = self.spark.read.format("delta").load(self.target_path).collect()
        
        # Find Alice (customer_id=1) who has only one version
        alice_records = [r for r in result_data if r.customer_id == 1]
        self.assertEqual(len(alice_records), 1, "Alice should have exactly one version")
        
        alice = alice_records[0]
        self.assertEqual(alice.scd_start_date, date(1900, 1, 1),
                        "Single-version record should have start date of 1900-01-01")
        self.assertIsNone(alice.scd_end_date,
                         "Active record should have NULL end date")
        self.assertEqual(alice.scd_active, 1,
                        "Record should remain active")
        
        # Verify Bob's records (multi-version) were NOT modified
        bob_records = [r for r in result_data if r.customer_id == 2]
        self.assertEqual(len(bob_records), 2, "Bob should have two versions")
        
        bob_old = next(r for r in bob_records if r.scd_active == 0)
        self.assertEqual(bob_old.scd_start_date, date(2024, 1, 1),
                        "Multi-version old record should not have start date changed")
        
        bob_new = next(r for r in bob_records if r.scd_active == 1)
        self.assertEqual(bob_new.scd_start_date, date(2024, 2, 1),
                        "Multi-version current record should not have start date changed")
    
    # ==========================================================================
    # Test 1: lakehouse_table_output = False (should skip post-processing)
    # ==========================================================================
    
    def test_skip_postprocessing_when_lakehouse_table_output_false(self):
        """Test post-processing skipped when lakehouse_table_output=False.
        
        Scenario: Writing to files, not Delta tables (lakehouse_table_output=False)
        Expected: Post-processing skipped, table unchanged
        Rationale: SCD2 post-processing only applies to lakehouse Delta tables
        """
        post_processing_scd2_update(
            primary_keys=['customer_id'],
            target_abfss_path=self.target_path,
            lakehouse_table_output=False,  # ← This False prevents post-processing
            merge_type='scd2',
            total_records_processed=3
        )
        
        # Verify table was NOT modified
        self._assert_table_unchanged()
    
    # ==========================================================================
    # Test 2: merge_type != 'scd2' (should skip post-processing)
    # ==========================================================================
    
    def test_skip_postprocessing_when_enable_scd2_false(self):
        """Test post-processing skipped when merge_type != 'scd2'.
        
        Scenario: SCD2 not enabled via merge type (merge_type='append')
        Expected: Post-processing skipped, table unchanged
        Rationale: If merge_type isn't 'scd2', no SCD2 maintenance needed
        """
        post_processing_scd2_update(
            primary_keys=['customer_id'],
            target_abfss_path=self.target_path,
            lakehouse_table_output=True,
            merge_type='append',  # ← This non-scd2 merge_type prevents post-processing
            total_records_processed=3
        )
        
        # Verify table was NOT modified
        self._assert_table_unchanged()
    
    # ==========================================================================
    # Test 3: total_records_processed = 0 (should skip post-processing)
    # ==========================================================================
    
    def test_skip_postprocessing_when_total_records_zero(self):
        """Test post-processing skipped when total_records_processed=0.
        
        Scenario: No records were processed in this batch (total_records_processed=0)
        Expected: Post-processing skipped, table unchanged
        Rationale: No point in post-processing if no data was added/updated
        """
        post_processing_scd2_update(
            primary_keys=['customer_id'],
            target_abfss_path=self.target_path,
            lakehouse_table_output=True,
            merge_type='scd2',
            total_records_processed=0  # ← This zero prevents post-processing
        )
        
        # Verify table was NOT modified
        self._assert_table_unchanged()
    
    # ==========================================================================
    # Test 4: total_records_processed < 0 (should skip post-processing)
    # ==========================================================================
    
    def test_skip_postprocessing_when_total_records_negative(self):
        """Test post-processing skipped when total_records_processed is negative.
        
        Scenario: Negative record count (edge case, shouldn't happen but test boundary)
        Expected: Post-processing skipped, table unchanged
        Rationale: Condition requires > 0, so negative values should skip
        """
        post_processing_scd2_update(
            primary_keys=['customer_id'],
            target_abfss_path=self.target_path,
            lakehouse_table_output=True,
            merge_type='scd2',
            total_records_processed=-5  # ← Negative value prevents post-processing
        )
        
        # Verify table was NOT modified
        self._assert_table_unchanged()
    
    # ==========================================================================
    # Test 5: All False (should skip post-processing)
    # ==========================================================================
    
    def test_skip_postprocessing_when_all_conditions_false(self):
        """Test post-processing skipped when ALL three conditions are False.
        
        Scenario: Not lakehouse, merge_type not scd2, and no records processed
        Expected: Post-processing skipped, table unchanged
        Rationale: Multiple reasons to skip post-processing
        """
        post_processing_scd2_update(
            primary_keys=['customer_id'],
            target_abfss_path=self.target_path,
            lakehouse_table_output=False,  # ← False
            merge_type='append',  # ← not scd2
            total_records_processed=0  # ← Zero (False condition)
        )
        
        # Verify table was NOT modified
        self._assert_table_unchanged()
    
    # ==========================================================================
    # Tests 6-10: Various two-False combinations (should skip post-processing)
    # ==========================================================================
    
    def test_skip_postprocessing_lakehouse_false_scd2_false(self):
        """Test skip when lakehouse_table_output=False AND merge_type != 'scd2'."""
        post_processing_scd2_update(
            primary_keys=['customer_id'],
            target_abfss_path=self.target_path,
            lakehouse_table_output=False,  # ← False
            merge_type='append',  # ← not scd2
            total_records_processed=5  # True doesn't prevent skip
        )
        self._assert_table_unchanged()
    
    def test_skip_postprocessing_lakehouse_false_records_zero(self):
        """Test skip when lakehouse_table_output=False AND total_records_processed=0."""
        post_processing_scd2_update(
            primary_keys=['customer_id'],
            target_abfss_path=self.target_path,
            lakehouse_table_output=False,  # ← False
            merge_type='scd2',  # True doesn't prevent skip
            total_records_processed=0  # ← Zero
        )
        self._assert_table_unchanged()
    
    def test_skip_postprocessing_scd2_false_records_zero(self):
        """Test skip when merge_type != 'scd2' AND total_records_processed=0."""
        post_processing_scd2_update(
            primary_keys=['customer_id'],
            target_abfss_path=self.target_path,
            lakehouse_table_output=True,  # True doesn't prevent skip
            merge_type='append',  # ← not scd2
            total_records_processed=0  # ← Zero
        )
        self._assert_table_unchanged()
    
    # ==========================================================================
    # Test 11: All True with records=1 (should run post-processing)
    # ==========================================================================
    
    def test_run_postprocessing_when_all_conditions_true_one_record(self):
        """Test post-processing RUNS when all conditions True with 1 record processed.
        
        Scenario: Lakehouse table, SCD2 enabled, 1 record processed
        Expected: Post-processing executes, single-version records get start date = 1900-01-01
        Rationale: All preconditions met, even with minimal records (> 0 is satisfied)
        """
        post_processing_scd2_update(
            primary_keys=['customer_id'],
            target_abfss_path=self.target_path,
            lakehouse_table_output=True,  # ← All True
            merge_type='scd2',  # ← All True
            total_records_processed=1  # ← > 0 (True condition)
        )
        
        # Verify post-processing executed correctly
        self._assert_single_version_updated()
    
    # ==========================================================================
    # Test 12: All True with multiple records (should run post-processing)
    # ==========================================================================
    
    def test_run_postprocessing_when_all_conditions_true_multiple_records(self):
        """Test post-processing RUNS when all conditions True with multiple records.
        
        Scenario: Lakehouse table, SCD2 enabled, 100 records processed
        Expected: Post-processing executes, single-version records adjusted to 1900-01-01
        Rationale: All preconditions met with typical batch size
        """
        post_processing_scd2_update(
            primary_keys=['customer_id'],
            target_abfss_path=self.target_path,
            lakehouse_table_output=True,  # ← All True
            merge_type='scd2',  # ← All True
            total_records_processed=100  # ← > 0 (True condition)
        )
        
        # Verify post-processing executed correctly
        self._assert_single_version_updated()
    
    # ==========================================================================
    # Test 13: Verify post-processing logic correctness
    # ==========================================================================
    
    def test_postprocessing_only_updates_single_version_records(self):
        """Test that post-processing only modifies records with exactly one version.
        
        Scenario: Table has both single-version and multi-version dimension records
        Expected: Only single-version records get scd_start_date adjusted to 1900-01-01
        Rationale: Multi-version records should maintain their actual start dates
        """
        post_processing_scd2_update(
            primary_keys=['customer_id'],
            target_abfss_path=self.target_path,
            lakehouse_table_output=True,
            merge_type='scd2',
            total_records_processed=3
        )
        
        result_data = self.spark.read.format("delta").load(self.target_path).collect()
        
        # Alice (single version) should have 1900-01-01 start date
        alice = next(r for r in result_data if r.customer_id == 1)
        self.assertEqual(alice.scd_start_date, date(1900, 1, 1),
                        "Single-version record must have start date of 1900-01-01")
        
        # Bob (two versions) should keep original dates
        bob_records = [r for r in result_data if r.customer_id == 2]
        self.assertEqual(len(bob_records), 2, "Bob should still have two versions")
        
        bob_old = next(r for r in bob_records if r.scd_active == 0)
        self.assertEqual(bob_old.scd_start_date, date(2024, 1, 1),
                        "Multi-version old record should keep original start date")
        self.assertEqual(bob_old.scd_end_date, date(2024, 2, 1),
                        "Multi-version old record should keep end date")
        
        bob_new = next(r for r in bob_records if r.scd_active == 1)
        self.assertEqual(bob_new.scd_start_date, date(2024, 2, 1),
                        "Multi-version current record should keep original start date")
        self.assertIsNone(bob_new.scd_end_date,
                         "Active record should have NULL end date")


# ==============================================================================
# TEST CLASS: CREATE DATE DIMENSION
# (Migrated from test_helper_functions_scd2_utilities.py)
# ==============================================================================

class TestCreateDateDimension(unittest.TestCase):
    """Tests for create_date_dimension function.
    
    Tests the date dimension table creation that generates a full date range
    (1950-2050) with surrogate keys and date attributes.
    """
    
    @classmethod
    def setUpClass(cls):
        """Setup Spark and test environment."""
        cls.spark = SparkSession.getActiveSession()
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.lakehouse_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
        cls.test_base_path = f"abfss://{cls.workspace_id}@onelake.dfs.fabric.microsoft.com/{cls.lakehouse_id}/Tables/reserved_for_testing"
        cls.spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing")
        
        # Define idempotent table names
        cls.test_tables = {
            "with_sk": "dim_date_test_with_surrogate_keys",
            "without_sk": "dim_date_test_without_surrogate_keys",
            "validation": "dim_date_test_validation"
        }
        
        # Drop tables before tests
        for table_name in cls.test_tables.values():
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}")
    
    @classmethod
    def tearDownClass(cls):
        """Cleanup test tables."""
        for table_name in cls.test_tables.values():
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}")
    
    def test_create_date_dimension_with_surrogate_keys(self):
        """Test date dimension creation with surrogate keys enabled."""
        # Arrange
        test_table_name = self.test_tables["with_sk"]
        target_abfss_path = f"{self.test_base_path}/{test_table_name}"
        
        # Act
        create_date_dimension(
            fact_table_data_load=True,
            target_datastore_workspace_id=self.workspace_id,
            target_datastore_id=self.lakehouse_id,
            date_table_schema_name='reserved_for_testing',
            date_table_name=test_table_name,
            date_dimension_table_key_column_name='DateKey'
        )
        
        # Assert
        result_df = self.spark.read.format("delta").load(target_abfss_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        
        # Check table was created with records
        self.assertGreater(result_df.count(), 0, 
                          "Date dimension table should contain records")
        
        # Check expected columns exist
        expected_columns = ['DateKey', 'Date', 'Year', 'Month', 'Day', 'Quarter']
        for col in expected_columns:
            self.assertIn(col, result_df.columns, 
                        f"Column '{col}' should exist in date dimension")
        
        # Check date range (1950-2050, approximately 36,500 days + 1 null row)
        date_count = result_df.filter(f.col('DateKey') != -1).count()
        self.assertGreaterEqual(date_count, 36500, 
                               f"Should have at least 36500 records for ~100 years, got {date_count}")
        self.assertLessEqual(date_count, 36900, 
                            f"Should not exceed 36900 records, got {date_count}")
        
        # Check null row exists with DateKey = -1
        null_row = result_df.filter(f.col('DateKey') == -1).collect()
        self.assertEqual(len(null_row), 1, 
                        f"Should have exactly one null row with DateKey=-1, got {len(null_row)}")
        
        # Check DateKey format (should be YYYYMMDD as integer for non-null rows)
        sample_date_keys = result_df.filter(f.col('DateKey') != -1).select('DateKey').limit(5).collect()
        for row in sample_date_keys:
            date_key = row['DateKey']
            self.assertIsInstance(date_key, int, 
                                f"DateKey should be an integer, got {type(date_key)}")
            self.assertGreaterEqual(date_key, 19500101, 
                                   f"DateKey should be >= 19500101, got {date_key}")
            self.assertLessEqual(date_key, 20501231, 
                                f"DateKey should be <= 20501231, got {date_key}")
    
    def test_create_date_dimension_idempotent_behavior(self):
        """Test that create_date_dimension skips if table already exists."""
        # Arrange
        test_table_name = self.test_tables["without_sk"]
        target_abfss_path = f"{self.test_base_path}/{test_table_name}"
        
        # Act - Create dimension first time
        create_date_dimension(
            fact_table_data_load=True,
            target_datastore_workspace_id=self.workspace_id,
            target_datastore_id=self.lakehouse_id,
            date_table_schema_name='reserved_for_testing',
            date_table_name=test_table_name,
            date_dimension_table_key_column_name='DateKey'
        )
        
        initial_count = self.spark.read.format("delta").load(target_abfss_path).count()
        self.assertGreater(initial_count, 0, 
                          f"Initial count should be > 0, got {initial_count}")
        
        # Act - Call again (should skip creation)
        create_date_dimension(
            fact_table_data_load=True,
            target_datastore_workspace_id=self.workspace_id,
            target_datastore_id=self.lakehouse_id,
            date_table_schema_name='reserved_for_testing',
            date_table_name=test_table_name,
            date_dimension_table_key_column_name='DateKey'
        )
        
        # Assert
        final_count = self.spark.read.format("delta").load(target_abfss_path).count()
        self.assertEqual(initial_count, final_count, 
                        f"Record count should remain unchanged on second call: initial={initial_count}, final={final_count}")
    
    def test_create_date_dimension_skips_when_no_surrogate_keys(self):
        """Test that function exits early when no date dimension config exists."""
        # Arrange
        test_table_name = self.test_tables["validation"]
        target_abfss_path = f"{self.test_base_path}/{test_table_name}"
        
        # Act
        create_date_dimension(
            fact_table_data_load=False,
            target_datastore_workspace_id=self.workspace_id,
            target_datastore_id=self.lakehouse_id,
            date_table_schema_name='reserved_for_testing',
            date_table_name=test_table_name,
            date_dimension_table_key_column_name='DateKey'
        )
        
        # Assert - Table should not be created
        # When fact_table_data_load is empty, the function should skip table creation
        # So reading the table should raise an error (table doesn't exist)
        with self.assertRaises(Exception) as context:
            self.spark.read.format("delta").load(target_abfss_path)
        
        # Verify it's a file-not-found error or similar, not some other error
        self.assertIsNotNone(context.exception, "Exception should be raised")
        error_msg = str(context.exception).lower()
        self.assertTrue(
            "not found" in error_msg or "does not exist" in error_msg or "path" in error_msg,
            f"Expected a 'not found' error but got: {context.exception}"
        )


# ==============================================================================
# TEST CLASS: POST-PROCESSING SCD2 UPDATE
# (Migrated from test_helper_functions_scd2_utilities.py)
# ==============================================================================

class TestPostProcessingScd2Update(unittest.TestCase):
    """Tests for post_processing_scd2_update function.
    
    Tests the SCD2 post-processing that adjusts single-version records
    to have a start date of 1900-01-01 for consistency.
    """
    
    @classmethod
    def setUpClass(cls):
        """Setup Spark and test environment."""
        cls.spark = SparkSession.getActiveSession()
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.lakehouse_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
        cls.test_base_path = f"abfss://{cls.workspace_id}@onelake.dfs.fabric.microsoft.com/{cls.lakehouse_id}/Tables/reserved_for_testing"
        cls.spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing")
        
        # Define idempotent table names
        cls.test_tables = {
            "customer": "dim_customer_test_post_processing_direct",
            "product": "dim_product_test_composite_keys_direct"
        }
        
        # Drop tables before tests
        for table_name in cls.test_tables.values():
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}")
    
    @classmethod
    def tearDownClass(cls):
        """Cleanup test tables."""
        for table_name in cls.test_tables.values():
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}")
    
    def test_post_processing_single_version_records(self):
        """Test that single-version records get start date set to 1900-01-01."""
        # Arrange - Create test dimension table with single-version records
        test_table_name = self.test_tables["customer"]
        target_abfss_path = f"{self.test_base_path}/{test_table_name}"
        
        test_data = [
            (1, "Alice", "2024-01-15", None, 1),      # Single version
            (2, "Bob", "2024-01-10", None, 1),        # Has two versions (current)
            (2, "Bob", "2024-01-01", "2024-01-10", 0) # Has two versions (historical)
        ]
        schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("scd_start_date", StringType(), True),
            StructField("scd_end_date", StringType(), True),
            StructField("scd_active", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(test_data, schema)
        df = df.withColumn("scd_start_date", f.to_date("scd_start_date"))
        df = df.withColumn("scd_end_date", f.to_date("scd_end_date"))
        
        df.write.format("delta").mode("overwrite").save(target_abfss_path)
        
        # Act
        post_processing_scd2_update(
            primary_keys=["customer_id"],
            target_abfss_path=target_abfss_path,
            lakehouse_table_output=True,
            merge_type='scd2',
            total_records_processed=3
        )
        
        # Assert
        result_df = self.spark.read.format("delta").load(target_abfss_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        
        # Check single-version record (customer_id = 1) has start date = 1900-01-01
        alice_records = result_df.filter(f.col("customer_id") == 1).collect()
        self.assertEqual(len(alice_records), 1, 
                        f"Alice should have exactly 1 record, got {len(alice_records)}")
        alice_record = alice_records[0]
        expected_date = date(1900, 1, 1)
        self.assertEqual(
            alice_record["scd_start_date"], 
            expected_date,
            f"Single-version records should have scd_start_date = 1900-01-01, got {alice_record['scd_start_date']}"
        )
        self.assertEqual(alice_record["name"], "Alice", 
                        f"Alice's name should be 'Alice', got {alice_record['name']}")
        
        # Check multi-version records (customer_id = 2) remain unchanged
        bob_records = result_df.filter(f.col("customer_id") == 2).orderBy("scd_start_date").collect()
        self.assertEqual(len(bob_records), 2, 
                        f"Should have 2 versions of Bob, got {len(bob_records)}")
        self.assertNotEqual(
            bob_records[0]["scd_start_date"],
            expected_date,
            f"Multi-version records should retain original start dates, got {bob_records[0]['scd_start_date']}"
        )
        # Verify Bob's original dates are preserved
        self.assertEqual(bob_records[0]["scd_start_date"], date(2024, 1, 1), 
                        f"Bob's first version scd_start_date should be 2024-01-01, got {bob_records[0]['scd_start_date']}")
        self.assertEqual(bob_records[1]["scd_start_date"], date(2024, 1, 10), 
                        f"Bob's second version scd_start_date should be 2024-01-10, got {bob_records[1]['scd_start_date']}")
    
    def test_post_processing_composite_primary_keys(self):
        """Test post-processing with composite primary keys."""
        # Arrange
        test_table_name = self.test_tables["product"]
        target_abfss_path = f"{self.test_base_path}/{test_table_name}"
        
        test_data = [
            (1, "A", "Product 1A", "2024-01-15", None, 1),  # Single version
            (2, "B", "Product 2B", "2024-01-10", None, 1),  # Two versions (current)
            (2, "B", "Product 2B Old", "2024-01-01", "2024-01-10", 0)  # Two versions (historical)
        ]
        schema = StructType([
            StructField("product_id", IntegerType(), False),
            StructField("category_id", StringType(), False),
            StructField("name", StringType(), True),
            StructField("scd_start_date", StringType(), True),
            StructField("scd_end_date", StringType(), True),
            StructField("scd_active", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(test_data, schema)
        df = df.withColumn("scd_start_date", f.to_date("scd_start_date"))
        df = df.withColumn("scd_end_date", f.to_date("scd_end_date"))
        
        df.write.format("delta").mode("overwrite").save(target_abfss_path)
        
        # Act
        post_processing_scd2_update(
            primary_keys=["product_id", "category_id"],
            target_abfss_path=target_abfss_path,
            lakehouse_table_output=True,
            merge_type='scd2',
            total_records_processed=3
        )
        
        # Assert
        result_df = self.spark.read.format("delta").load(target_abfss_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        
        # Single-version record should be updated
        single_version = result_df.filter(
            (f.col("product_id") == 1) & (f.col("category_id") == "A")
        ).collect()
        self.assertEqual(len(single_version), 1, 
                        f"Product 1A should have 1 record, got {len(single_version)}")
        self.assertEqual(single_version[0]["scd_start_date"], date(1900, 1, 1), 
                        f"Single-version record should have scd_start_date = 1900-01-01, got {single_version[0]['scd_start_date']}")
        self.assertEqual(single_version[0]["name"], "Product 1A", 
                        f"Product name should be 'Product 1A', got {single_version[0]['name']}")
        
        # Multi-version records should NOT be updated
        multi_version = result_df.filter(
            (f.col("product_id") == 2) & (f.col("category_id") == "B")
        ).orderBy("scd_start_date").collect()
        self.assertEqual(len(multi_version), 2, 
                        f"Product 2B should have 2 records, got {len(multi_version)}")
        
        # First version should keep original date (not 1900-01-01)
        self.assertEqual(multi_version[0]["scd_start_date"], date(2024, 1, 1), 
                        f"Multi-version record should retain original start date 2024-01-01, got {multi_version[0]['scd_start_date']}")
        self.assertNotEqual(multi_version[0]["scd_start_date"], date(1900, 1, 1), 
                           "Multi-version records should NOT be updated to 1900-01-01")



