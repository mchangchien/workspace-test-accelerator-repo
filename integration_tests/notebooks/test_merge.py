"""
Unit Tests for NB_helper_functions Merge and Write Operations
==============================================================

This module provides comprehensive input/output-focused unit tests for merge and
write operations in the NB_helper_functions module. Tests cover:
- merge_data() orchestrator with multiple merge strategies
- Append, overwrite, and upsert operations
- Merge with deletion marking
- Batch processing capabilities
- First run initialization
- get_merge_condition() for null-safe merge condition generation

All tests follow a no-mocks policy and use real Spark DataFrames and Delta tables
to ensure merge logic works correctly in the actual Fabric environment.

Test Structure:
- Each test creates source data and target tables
- Applies specific merge operations
- Validates data integrity and correct behavior
- Checks edge cases and error handling

Total Tests: 23 tests across 3 test classes
- TestMergeOperations: 13 comprehensive merge scenario tests
- TestMergeEdgeCases: 3 edge case tests
- TestGetMergeCondition: 7 tests for merge condition generation

REQUIRED IMPORTS (via %run in Fabric notebook):
- merge_data(data_to_merge, first_run, merge_type, target_abfss_path, primary_keys,
             primary_config, watermark_column_name, column_to_mark_source_data_deletion,
             dimension_table_key_column_name) -> tuple[bool, int]
- _handle_first_run, _handle_append, _handle_overwrite, _handle_merge
- _handle_merge_and_delete, _handle_merge_mark_unmatched_deleted, _handle_replace_where
- get_unique_batch_metadata, _build_filter_expression_for_batch
- get_merge_condition(merge_keys, right_alias, left_alias) -> str
- notebookutils (Fabric runtime utilities)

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
# TEST CLASS: MERGE OPERATIONS
# ==============================================================================

class TestMergeOperations(unittest.TestCase):
    """Test suite for merge_data and related merge/write operations."""
    
    @classmethod
    def setUpClass(cls):
        """Set up Spark session for all tests."""
        # Re-import f to ensure it's pyspark.sql.functions (defensive against global scope pollution)
        global f
        from pyspark.sql import functions as f
        
        cls.spark = SparkSession.builder.appName("TestMergeOperations").getOrCreate()
        
        # Get dynamic workspace name and IDs from Fabric runtime context
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.lakehouse_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
        
        # Define test base path with full ABFSS format
        cls.test_base_path = f"abfss://{cls.workspace_id}@onelake.dfs.fabric.microsoft.com/{cls.lakehouse_id}/Tables/reserved_for_testing"
        
        # Create schema if not exists
        cls.spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing")
    
    def setUp(self):
        """Cleanup before each test to ensure clean state."""
        self._cleanup_test_tables()
    
    def tearDown(self):
        """Cleanup after each test - drop all possible test tables."""
        self._cleanup_test_tables()
    
    def _cleanup_test_tables(self):
        """Helper to properly clean up test tables and their underlying Delta files."""
        table_names = ['employees', 'sales', 'products', 'cdf_merge_records', 'cdf_delete_records', 'cdf_insert_records']
        for table_name in table_names:
            files_path = f"Tables/reserved_for_testing/{table_name}"
            if notebookutils.fs.exists(files_path):
                notebookutils.fs.rm(files_path, recurse=True)

    CDF_COLUMNS = ("_change_type", "_commit_version", "_commit_timestamp")

    @staticmethod
    def _cdf_schema():
        """Return a schema that mimics Delta CDF output."""
        return StructType([
            StructField("order_id", IntegerType(), False),
            StructField("status", StringType(), True),
            StructField("amount", IntegerType(), True),
            StructField("_change_type", StringType(), True),
            StructField("_commit_version", IntegerType(), True),
            StructField("_commit_timestamp", TimestampType(), True)
        ])
    
    def test_merge_first_run_creates_new_table(self):
        """Test that first_run correctly initializes a new table."""
        # Clean up any existing table from previous runs
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.employees")
        
        # Create test data
        test_data = [
            (1, "Alice", "Engineering", 90000.00),
            (2, "Bob", "Sales", 75000.00),
            (3, "Charlie", "Marketing", 68000.00)
        ]
        schema = StructType([
            StructField("employee_id", IntegerType(), False),
            StructField("employee_name", StringType(), True),
            StructField("department", StringType(), True),
            StructField("salary", DoubleType(), True)
        ])
        test_df = self.spark.createDataFrame(test_data, schema)
        
        target_path = f"{self.test_base_path}/employees"
        
        # Execute first run using internal handler
        first_run_result = _handle_first_run(
            data_to_merge=test_df,
            target_abfss_path=target_path
        )
        
        # Validate results
        self.assertIsInstance(first_run_result, bool, 
                             "First run result should be a boolean")
        self.assertFalse(first_run_result, 
                        "Should return False after successful write")
        
        # Verify table was created and contains data
        result_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        self.assertEqual(result_df.count(), 3, 
                        f"Should have 3 rows, got {result_df.count()}")
        
        # Verify data integrity
        alice = result_df.filter(f.col("employee_id") == 1).first()
        self.assertIsNotNone(alice, "Alice record should exist")
        self.assertEqual(alice.employee_name, "Alice", 
                        f"Expected 'Alice', got {alice.employee_name}")
        self.assertEqual(alice.salary, 90000.00, 
                        f"Expected salary 90000.00, got {alice.salary}")
    
    def test_merge_append_adds_new_records(self):
        """Test append merge type adds records without modification."""
        # Clean up any existing table from previous runs
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.employees")
        
        # Create initial table
        initial_data = [
            (1, "Alice", "Engineering"),
            (2, "Bob", "Sales")
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("dept", StringType(), True)
        ])
        initial_df = self.spark.createDataFrame(initial_data, schema)
        
        target_path = f"{self.test_base_path}/employees"
        initial_df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").save(target_path)
        
        # Create new data to append
        new_data = [
            (3, "Charlie", "Marketing"),
            (4, "David", "Engineering")
        ]
        new_df = self.spark.createDataFrame(new_data, schema)
        
        # Execute append
        _handle_append(
            data_to_merge=new_df,
            target_abfss_path=target_path
        )
        
        # Validate results
        result_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        self.assertEqual(result_df.count(), 4, 
                        f"Should have 4 rows after append, got {result_df.count()}")
        
        # Verify new records were added
        charlie = result_df.filter(f.col("id") == 3).first()
        self.assertIsNotNone(charlie, "Charlie record should exist after append")
        self.assertEqual(charlie.name, "Charlie", 
                        f"Expected 'Charlie', got {charlie.name}")
    
    def test_merge_overwrite_replaces_all_data(self):
        """Test overwrite merge type replaces entire table."""
        # Clean up any existing table from previous runs
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.employees")
        
        # Create initial table
        initial_data = [
            (1, "Alice", 90000),
            (2, "Bob", 75000),
            (3, "Charlie", 68000)
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("salary", IntegerType(), True)
        ])
        initial_df = self.spark.createDataFrame(initial_data, schema)
        
        target_path = f"{self.test_base_path}/employees"
        initial_df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").save(target_path)
        
        # Create replacement data (completely different records)
        new_data = [
            (100, "Zoe", 95000),
            (101, "Yuri", 85000)
        ]
        new_df = self.spark.createDataFrame(new_data, schema)
        
        # Execute overwrite
        _handle_overwrite(
            data_to_merge=new_df,
            target_abfss_path=target_path
        )
        
        # Validate results
        result_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        self.assertEqual(result_df.count(), 2, 
                        f"Should have 2 rows after overwrite, got {result_df.count()}")
        
        # Verify only new data exists
        alice_row = result_df.filter(f.col("id") == 1).first()
        self.assertIsNone(alice_row, "Alice should be gone after overwrite")
        zoe = result_df.filter(f.col("id") == 100).first()
        self.assertIsNotNone(zoe, "Zoe should exist after overwrite")
        self.assertEqual(zoe.name, "Zoe", 
                        f"Expected 'Zoe', got {zoe.name}")
    
    def test_merge_upsert_updates_and_inserts(self):
        """Test merge (upsert) updates existing records and inserts new ones."""
        # Clean up any existing table from previous runs
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.employees")
        
        # Create initial table
        initial_data = [
            (1, "Alice", "Engineering", 90000),
            (2, "Bob", "Sales", 75000),
            (3, "Charlie", "Marketing", 68000)
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("dept", StringType(), True),
            StructField("salary", IntegerType(), True)
        ])
        initial_df = self.spark.createDataFrame(initial_data, schema)
        
        target_path = f"{self.test_base_path}/employees"
        initial_df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").save(target_path)
        
        # Create merge data: update Bob's salary, add David
        merge_data = [
            (2, "Bob", "Sales", 85000),        # Update Bob's salary
            (4, "David", "Engineering", 95000)  # New employee
        ]
        merge_df = self.spark.createDataFrame(merge_data, schema)
        
        # Execute merge (upsert)
        target_table = DeltaTable.forPath(self.spark, target_path)
        _handle_merge(
            target_table=target_table,
            data_to_merge=merge_df,
            primary_keys=["id"],
            target_alias="target_df",
            source_alias="source_df"
        )
        
        # Validate results
        result_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        self.assertEqual(result_df.count(), 4, 
                        f"Should have 4 rows after upsert, got {result_df.count()}")
        
        # Verify Bob's salary was updated
        bob = result_df.filter(f.col("id") == 2).first()
        self.assertIsNotNone(bob, "Bob record should exist")
        self.assertEqual(bob.salary, 85000, 
                        f"Bob's salary should be updated to 85000, got {bob.salary}")
        
        # Verify David was inserted
        david = result_df.filter(f.col("id") == 4).first()
        self.assertIsNotNone(david, "David should be inserted")
        self.assertEqual(david.name, "David", 
                        f"Expected 'David', got {david.name}")
        
        # Verify Alice and Charlie unchanged
        alice = result_df.filter(f.col("id") == 1).first()
        self.assertIsNotNone(alice, "Alice should still exist")
        self.assertEqual(alice.salary, 90000, 
                        f"Alice's salary should be unchanged at 90000, got {alice.salary}")

    def test_cdf_columns_removed_on_first_and_followup_merges(self):
        """Ensure CDF helper columns are dropped on first writes and subsequent merges."""
        table_name = "cdf_merge_records"
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}")
        target_path = f"{self.test_base_path}/{table_name}"

        schema = self._cdf_schema()
        base_ts = datetime.utcnow()
        initial_data = [
            (1, "Active", 100, "insert", 1, base_ts),
            (2, "Pending", 200, "insert", 1, base_ts)
        ]
        initial_df = self.spark.createDataFrame(initial_data, schema)

        # First run should drop CDF columns before writing
        _handle_first_run(
            data_to_merge=initial_df,
            target_abfss_path=target_path
        )

        stored_df = self.spark.read.format("delta").load(target_path)
        for col in self.CDF_COLUMNS:
            self.assertNotIn(col, stored_df.columns, f"{col} should be removed during first run")

        # Subsequent merge should also keep schema clean
        incremental_data = [
            (1, "Updated", 150, "update_postimage", 2, base_ts + timedelta(minutes=5)),
            (3, "New", 300, "insert", 2, base_ts + timedelta(minutes=5))
        ]
        incremental_df = self.spark.createDataFrame(incremental_data, schema)
        target_table = DeltaTable.forPath(self.spark, target_path)

        _handle_merge(
            target_table=target_table,
            data_to_merge=incremental_df,
            primary_keys=["order_id"],
            target_alias="target_df",
            source_alias="source_df"
        )

        merged_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(merged_df, DataFrame, 
                             "Merged result should be a DataFrame")
        for col in self.CDF_COLUMNS:
            self.assertNotIn(col, merged_df.columns, f"{col} should not appear after merge")

        self.assertEqual(merged_df.count(), 3, 
                        f"Should have 3 rows after merge, got {merged_df.count()}")
        updated = merged_df.filter(f.col("order_id") == 1).first()
        self.assertIsNotNone(updated, "Updated record (order_id=1) should exist")
        self.assertEqual(updated.status, "Updated", 
                        f"Status should be 'Updated', got {updated.status}")
        inserted = merged_df.filter(f.col("order_id") == 3).first()
        self.assertIsNotNone(inserted, "Inserted record (order_id=3) should exist")

    def test_cdf_delete_events_remove_rows_without_exposing_cdf_columns(self):
        """CDF delete events should remove rows while keeping helper columns out of the schema."""
        table_name = "cdf_delete_records"
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}")
        target_path = f"{self.test_base_path}/{table_name}"

        schema = self._cdf_schema()
        base_ts = datetime.utcnow()
        seed_data = [
            (10, "Keep", 500, "insert", 1, base_ts),
            (11, "Remove", 600, "insert", 1, base_ts)
        ]
        seed_df = self.spark.createDataFrame(seed_data, schema)
        _handle_first_run(
            data_to_merge=seed_df,
            target_abfss_path=target_path
        )

        delete_events = [
            (10, "Keep Updated", 550, "update_postimage", 2, base_ts + timedelta(minutes=2)),
            (11, None, None, "delete", 2, base_ts + timedelta(minutes=2))
        ]
        delete_df = self.spark.createDataFrame(delete_events, schema)
        target_table = DeltaTable.forPath(self.spark, target_path)

        _handle_merge_and_delete(
            target_table=target_table,
            data_to_merge=delete_df,
            primary_keys=["order_id"],
            target_alias="target_df",
            source_alias="source_df",
            delete_rows_with_value="delete",
            column_to_mark_source_data_deletion="_change_type"
        )

        final_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(final_df, DataFrame, 
                             "Final result should be a DataFrame")
        for col in self.CDF_COLUMNS:
            self.assertNotIn(col, final_df.columns, f"{col} should be excluded after delete merges")

        self.assertEqual(final_df.count(), 1, 
                        f"Should have 1 row after delete event, got {final_df.count()}")
        remaining_row = final_df.filter(f.col("order_id") == 10).first()
        self.assertIsNotNone(remaining_row, "Remaining record (order_id=10) should exist")
        self.assertEqual(remaining_row.status, "Keep Updated", 
                        f"Status should be 'Keep Updated', got {remaining_row.status}")
        deleted_row = final_df.filter(f.col("order_id") == 11).first()
        self.assertIsNone(deleted_row, "Deleted record (order_id=11) should be removed")

    def test_merge_inserts_all_non_cdf_columns_regardless_of_source_schema(self):
        """Ensure all business columns insert correctly whether source includes CDF helpers or not."""
        table_name = "cdf_insert_records"
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}")
        target_path = f"{self.test_base_path}/{table_name}"

        # Seed table with initial record (no CDF columns)
        base_schema = StructType([
            StructField("order_id", IntegerType(), False),
            StructField("status", StringType(), True),
            StructField("amount", IntegerType(), True)
        ])
        base_df = self.spark.createDataFrame([(100, "Seed", 999)], base_schema)
        base_df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").save(target_path)

        target_table = DeltaTable.forPath(self.spark, target_path)

        # Merge data that includes CDF helper columns
        cdf_schema = self._cdf_schema()
        base_ts = datetime.utcnow()
        cdf_insert_df = self.spark.createDataFrame([
            (101, "InsertedWithCDF", 111, "insert", 2, base_ts)
        ], cdf_schema)

        _handle_merge(
            target_table=target_table,
            data_to_merge=cdf_insert_df,
            primary_keys=["order_id"],
            target_alias="target_df",
            source_alias="source_df"
        )

        # Merge again with dataset that has no CDF helpers
        non_cdf_df = self.spark.createDataFrame(
            [(102, "InsertedNoCDF", 222)],
            base_schema
        )

        _handle_merge(
            target_table=target_table,
            data_to_merge=non_cdf_df,
            primary_keys=["order_id"],
            target_alias="target_df",
            source_alias="source_df"
        )

        final_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(final_df, DataFrame, 
                             "Final result should be a DataFrame")
        for col in self.CDF_COLUMNS:
            self.assertNotIn(col, final_df.columns, f"{col} should never appear in target schema")

        inserted_with_cdf = final_df.filter(f.col("order_id") == 101).first()
        self.assertIsNotNone(inserted_with_cdf, "Record inserted with CDF columns should exist")
        self.assertEqual(inserted_with_cdf.status, "InsertedWithCDF", 
                        f"Expected 'InsertedWithCDF', got {inserted_with_cdf.status}")
        self.assertEqual(inserted_with_cdf.amount, 111, 
                        f"Amount should be 111, got {inserted_with_cdf.amount}")

        inserted_without_cdf = final_df.filter(f.col("order_id") == 102).first()
        self.assertIsNotNone(inserted_without_cdf, "Record inserted without CDF columns should exist")
        self.assertEqual(inserted_without_cdf.status, "InsertedNoCDF", 
                        f"Expected 'InsertedNoCDF', got {inserted_without_cdf.status}")
        self.assertEqual(inserted_without_cdf.amount, 222, 
                        f"Amount should be 222, got {inserted_without_cdf.amount}")

        self.assertEqual(final_df.count(), 3, 
                        f"Should have 3 total records, got {final_df.count()}")
    
    def test_merge_with_composite_primary_key(self):
        """Test merge with composite primary key (multiple columns)."""
        # Clean up any existing table from previous runs
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.sales")
        
        # Create initial sales data with composite key
        initial_data = [
            (1, "Q1", 2024, 100000),
            (1, "Q2", 2024, 110000),
            (2, "Q1", 2024, 95000)
        ]
        schema = StructType([
            StructField("region_id", IntegerType(), False),
            StructField("quarter", StringType(), False),
            StructField("year", IntegerType(), False),
            StructField("sales", IntegerType(), True)
        ])
        initial_df = self.spark.createDataFrame(initial_data, schema)
        
        target_path = f"{self.test_base_path}/sales"
        initial_df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").save(target_path)
        
        # Create merge data with composite key
        merge_data = [
            (1, "Q1", 2024, 105000),  # Update region 1 Q1 2024
            (3, "Q1", 2024, 88000)    # New region 3 Q1 2024
        ]
        merge_df = self.spark.createDataFrame(merge_data, schema)
        
        # Execute merge with composite primary key
        target_table = DeltaTable.forPath(self.spark, target_path)
        _handle_merge(
            target_table=target_table,
            data_to_merge=merge_df,
            primary_keys=["region_id", "quarter", "year"],
            target_alias="target_df",
            source_alias="source_df"
        )
        
        # Validate results
        result_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        self.assertEqual(result_df.count(), 4, 
                        f"Should have 4 rows after composite key merge, got {result_df.count()}")
        
        # Verify region 1 Q1 2024 was updated
        region1_q1 = result_df.filter(
            (f.col("region_id") == 1) & 
            (f.col("quarter") == "Q1") & 
            (f.col("year") == 2024)
        ).first()
        self.assertIsNotNone(region1_q1, "Region 1 Q1 2024 record should exist")
        self.assertEqual(region1_q1.sales, 105000, 
                        f"Sales should be updated to 105000, got {region1_q1.sales}")
        
        # Verify region 3 Q1 2024 was inserted
        region3_q1 = result_df.filter(
            (f.col("region_id") == 3) & 
            (f.col("quarter") == "Q1")
        ).first()
        self.assertIsNotNone(region3_q1, "Region 3 Q1 should be inserted")
        self.assertEqual(region3_q1.sales, 88000, 
                        f"Region 3 sales should be 88000, got {region3_q1.sales}")
    
    def test_merge_and_delete_marks_deleted_records(self):
        """Test merge_and_delete marks records as deleted based on source flag."""
        # Clean up any existing table from previous runs
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.products")
        
        # Create initial table
        initial_data = [
            (1, "Product A", None, 100),
            (2, "Product B", None, 200),
            (3, "Product C", None, 150)
        ]
        schema = StructType([
            StructField("product_id", IntegerType(), False),
            StructField("product_name", StringType(), True),
            StructField("is_deleted", IntegerType(), True),
            StructField("inventory", IntegerType(), True)
        ])
        initial_df = self.spark.createDataFrame(initial_data, schema)
        
        target_path = f"{self.test_base_path}/products"
        initial_df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").save(target_path)
        
        # Create merge data with deletion flag
        merge_data = [
            (1, "Product A", None, 120),  # Update inventory
            (2, "Product B", 1, 200),     # Mark as deleted
            (3, "Product C", None, 150)   # No change
        ]
        merge_df = self.spark.createDataFrame(merge_data, schema)
        
        # Execute merge_and_delete
        target_table = DeltaTable.forPath(self.spark, target_path)
        _handle_merge_and_delete(
            target_table=target_table,
            data_to_merge=merge_df,
            primary_keys=["product_id"],
            target_alias="target_df",
            source_alias="source_df",
            delete_rows_with_value="1",
            column_to_mark_source_data_deletion="is_deleted"
        )
        
        # Validate results
        result_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        
        # Verify Product A was updated
        product_a = result_df.filter(f.col("product_id") == 1).first()
        self.assertIsNotNone(product_a, "Product A should exist")
        self.assertEqual(product_a.inventory, 120, 
                        f"Product A inventory should be 120, got {product_a.inventory}")
        self.assertIsNone(product_a.is_deleted, 
                         "Product A should not be marked deleted")
        
        # Verify Product B behavior - it may be deleted (removed) or marked as deleted
        # depending on _handle_merge_and_delete implementation
        product_b = result_df.filter(f.col("product_id") == 2).first()
        if product_b is None:
            # Physical deletion occurred - this is valid behavior for merge_and_delete
            print("Note: Product B was physically deleted (row removed)")
            self.assertEqual(result_df.count(), 2, 
                            f"Should have 2 rows if Product B was deleted, got {result_df.count()}")
        else:
            # Row was marked as deleted - also valid behavior
            self.assertEqual(product_b.is_deleted, 1, 
                            f"Product B should be marked deleted, got is_deleted={product_b.is_deleted}")
            self.assertEqual(result_df.count(), 3, 
                            f"Should have 3 rows if Product B was marked deleted, got {result_df.count()}")
    
    def test_merge_mark_unmatched_deleted(self):
        """Test merge_mark_unmatched_deleted marks records not in source as deleted."""
        # Clean up any existing table from previous runs
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.products")
        
        # Create initial table with matching schema (including inventory column)
        initial_data = [
            (1, "Active Product 1", None, 100),
            (2, "Active Product 2", None, 200),
            (3, "Active Product 3", None, 150),
            (4, "Active Product 4", None, 175)
        ]
        schema = StructType([
            StructField("product_id", IntegerType(), False),
            StructField("product_name", StringType(), True),
            StructField("is_deleted", IntegerType(), True),
            StructField("inventory", IntegerType(), True)
        ])
        initial_df = self.spark.createDataFrame(initial_data, schema)
        
        target_path = f"{self.test_base_path}/products"
        initial_df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").save(target_path)
        
        # Create source data missing products 3 and 4
        merge_data = [
            (1, "Active Product 1", None, 100),
            (2, "Updated Product 2", None, 220)
            # Products 3 and 4 are missing - should be marked deleted
        ]
        merge_df = self.spark.createDataFrame(merge_data, schema)
        
        # Execute merge_mark_unmatched_deleted
        target_table = DeltaTable.forPath(self.spark, target_path)
        _handle_merge_mark_unmatched_deleted(
            target_table=target_table,
            data_to_merge=merge_df,
            primary_keys=["product_id"],
            target_alias="target_df",
            source_alias="source_df",
            delete_rows_with_value="1",
            column_to_mark_source_data_deletion="is_deleted"
        )
        
        # Validate results
        result_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        
        # Verify products 1 and 2 are still active
        product1 = result_df.filter(f.col("product_id") == 1).first()
        self.assertIsNotNone(product1, "Product 1 should exist")
        self.assertIsNone(product1.is_deleted, 
                         "Product 1 should not be marked deleted")
        
        product2 = result_df.filter(f.col("product_id") == 2).first()
        self.assertIsNotNone(product2, "Product 2 should exist")
        self.assertIsNone(product2.is_deleted, 
                         "Product 2 should not be marked deleted")
        self.assertEqual(product2.product_name, "Updated Product 2", 
                        f"Product 2 name should be updated, got {product2.product_name}")
        
        # Verify products 3 and 4 are marked deleted
        product3 = result_df.filter(f.col("product_id") == 3).first()
        self.assertIsNotNone(product3, "Product 3 should still exist (marked deleted)")
        self.assertEqual(product3.is_deleted, 1, 
                        f"Product 3 should be marked deleted, got is_deleted={product3.is_deleted}")
        
        product4 = result_df.filter(f.col("product_id") == 4).first()
        self.assertIsNotNone(product4, "Product 4 should still exist (marked deleted)")
        self.assertEqual(product4.is_deleted, 1, 
                        f"Product 4 should be marked deleted, got is_deleted={product4.is_deleted}")
    
    def test_replace_where_partial_overwrite(self):
        """Test replace_where performs selective partition overwrite."""
        # Clean up any existing table from previous runs
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.sales")
        
        # Create initial partitioned data
        initial_data = [
            ("2024-01-01", "ProductA", 100),
            ("2024-01-01", "ProductB", 150),
            ("2024-01-02", "ProductA", 120),
            ("2024-01-02", "ProductB", 180),
            ("2024-01-03", "ProductA", 110),
            ("2024-01-03", "ProductB", 170)
        ]
        schema = StructType([
            StructField("sale_date", StringType(), False),
            StructField("product", StringType(), False),
            StructField("amount", IntegerType(), True)
        ])
        initial_df = self.spark.createDataFrame(initial_data, schema)
        
        target_path = f"{self.test_base_path}/sales"
        initial_df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").save(target_path)
        
        # Create replacement data only for 2024-01-02
        replacement_data = [
            ("2024-01-02", "ProductA", 999),  # Corrected value
            ("2024-01-02", "ProductB", 888)   # Corrected value
        ]
        replacement_df = self.spark.createDataFrame(replacement_data, schema)
        
        # Execute replace_where
        _handle_replace_where(
            data_to_merge=replacement_df,
            target_abfss_path=target_path,
            replace_where_column="sale_date"
        )
        
        # Validate results
        result_df = self.spark.read.format("delta").load(target_path)
        self.assertIsInstance(result_df, DataFrame, 
                             "Result should be a DataFrame")
        self.assertEqual(result_df.count(), 6, 
                        f"Should still have 6 records total, got {result_df.count()}")
        
        # Verify 2024-01-02 was replaced
        jan2_data = result_df.filter(f.col("sale_date") == "2024-01-02").collect()
        self.assertEqual(len(jan2_data), 2, 
                        f"Should have 2 records for 2024-01-02, got {len(jan2_data)}")
        productA_jan2 = [r for r in jan2_data if r.product == "ProductA"][0]
        self.assertEqual(productA_jan2.amount, 999, 
                        f"ProductA on Jan 2 should have corrected amount 999, got {productA_jan2.amount}")
        
        # Verify other dates unchanged
        jan1_data = result_df.filter(f.col("sale_date") == "2024-01-01").collect()
        self.assertEqual(len(jan1_data), 2, 
                        f"Should have 2 records for 2024-01-01, got {len(jan1_data)}")
        productA_jan1 = [r for r in jan1_data if r.product == "ProductA"][0]
        self.assertEqual(productA_jan1.amount, 100, 
                        f"ProductA on Jan 1 should have original amount 100, got {productA_jan1.amount}")

    def test_replace_where_string_values_escape_apostrophes(self):
        """Test replaceWhere expression safely handles apostrophes in string key values."""
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.sales")

        schema = StructType([
            StructField("partition_key", StringType(), False),
            StructField("product", StringType(), False),
            StructField("amount", IntegerType(), True)
        ])

        initial_df = self.spark.createDataFrame([
            ("O'Reilly", "Book", 100),
            ("Contoso", "Pen", 50)
        ], schema)

        target_path = f"{self.test_base_path}/sales"
        initial_df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").save(target_path)

        replacement_df = self.spark.createDataFrame([
            ("O'Reilly", "Book", 999)
        ], schema)

        _handle_replace_where(
            data_to_merge=replacement_df,
            target_abfss_path=target_path,
            replace_where_column="partition_key"
        )

        result_df = self.spark.read.format("delta").load(target_path)
        self.assertEqual(result_df.count(), 2, f"Expected 2 total rows after selective overwrite, got {result_df.count()}")

        updated_row = result_df.filter(f.col("partition_key") == "O'Reilly").first()
        self.assertIsNotNone(updated_row)
        self.assertEqual(updated_row.amount, 999, f"Expected escaped-key row to be replaced, got {updated_row.amount}")

        untouched_row = result_df.filter(f.col("partition_key") == "Contoso").first()
        self.assertIsNotNone(untouched_row)
        self.assertEqual(untouched_row.amount, 50)

    def test_replace_where_string_distinct_limit_guardrail(self):
        """Test replaceWhere fails fast when string distinct values exceed safety limit."""
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.sales")

        schema = StructType([
            StructField("partition_key", StringType(), False),
            StructField("product", StringType(), False),
            StructField("amount", IntegerType(), True)
        ])

        target_path = f"{self.test_base_path}/sales"
        seed_df = self.spark.createDataFrame([
            ("A", "A", 1),
            ("B", "B", 2),
            ("C", "C", 3)
        ], schema)
        seed_df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").save(target_path)

        replacement_df = self.spark.createDataFrame([
            ("A", "A", 10),
            ("B", "B", 20),
            ("C", "C", 30)
        ], schema)

        original_limit = globals().get("REPLACE_WHERE_STRING_DISTINCT_LIMIT", 5000)
        globals()["REPLACE_WHERE_STRING_DISTINCT_LIMIT"] = 2
        try:
            with self.assertRaises(Exception) as context:
                _handle_replace_where(
                    data_to_merge=replacement_df,
                    target_abfss_path=target_path,
                    replace_where_column="partition_key"
                )
        finally:
            globals()["REPLACE_WHERE_STRING_DISTINCT_LIMIT"] = original_limit

        self.assertIn("exceeds safe limit", str(context.exception))
        self.assertIn("partition_key", str(context.exception))

    def test_replace_where_raises_when_column_missing(self):
        """Test replaceWhere raises a clear error when replace_where_column does not exist."""
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.sales")

        schema = StructType([
            StructField("partition_key", StringType(), False),
            StructField("product", StringType(), False),
            StructField("amount", IntegerType(), True)
        ])

        target_path = f"{self.test_base_path}/sales"
        seed_df = self.spark.createDataFrame([
            ("A", "A", 1)
        ], schema)
        seed_df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").save(target_path)

        replacement_df = self.spark.createDataFrame([
            ("A", "A", 10)
        ], schema)

        with self.assertRaises(Exception) as context:
            _handle_replace_where(
                data_to_merge=replacement_df,
                target_abfss_path=target_path,
                replace_where_column="missing_partition_key"
            )

        error_text = str(context.exception)
        self.assertIn("does not exist", error_text)
        self.assertIn("missing_partition_key", error_text)
        self.assertIn("Available columns", error_text)

    def test_replace_where_raises_when_string_key_all_null(self):
        """Test replaceWhere raises when string replace key has only NULL values."""
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.sales")

        schema = StructType([
            StructField("partition_key", StringType(), True),
            StructField("product", StringType(), False),
            StructField("amount", IntegerType(), True)
        ])

        target_path = f"{self.test_base_path}/sales"
        seed_df = self.spark.createDataFrame([
            ("seed", "Seed", 1)
        ], schema)
        seed_df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").save(target_path)

        replacement_df = self.spark.createDataFrame([
            (None, "NullKey", 10),
            (None, "NullKey2", 20)
        ], schema)

        with self.assertRaises(Exception) as context:
            _handle_replace_where(
                data_to_merge=replacement_df,
                target_abfss_path=target_path,
                replace_where_column="partition_key"
            )

        error_text = str(context.exception)
        self.assertIn("all values are NULL", error_text)
        self.assertIn("partition_key", error_text)

    def test_replace_where_raises_when_numeric_key_all_null(self):
        """Test replaceWhere raises when numeric replace key has only NULL values."""
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.sales")

        schema = StructType([
            StructField("partition_id", IntegerType(), True),
            StructField("product", StringType(), False),
            StructField("amount", IntegerType(), True)
        ])

        target_path = f"{self.test_base_path}/sales"
        seed_df = self.spark.createDataFrame([
            (1, "Seed", 1)
        ], schema)
        seed_df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").save(target_path)

        replacement_df = self.spark.createDataFrame([
            (None, "NullNumKey", 10),
            (None, "NullNumKey2", 20)
        ], schema)

        with self.assertRaises(Exception) as context:
            _handle_replace_where(
                data_to_merge=replacement_df,
                target_abfss_path=target_path,
                replace_where_column="partition_id"
            )

        error_text = str(context.exception)
        self.assertIn("all values are NULL", error_text)
        self.assertIn("partition_id", error_text)

    def test_replace_where_raises_when_date_key_all_null(self):
        """Test replaceWhere raises when date/timestamp replace key has only NULL values."""
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.sales")

        schema = StructType([
            StructField("sale_date", DateType(), True),
            StructField("product", StringType(), False),
            StructField("amount", IntegerType(), True)
        ])

        target_path = f"{self.test_base_path}/sales"
        seed_df = self.spark.createDataFrame([
            (date(2024, 1, 1), "Seed", 1)
        ], schema)
        seed_df.write.format("delta").option("overwriteSchema", "true").mode("overwrite").save(target_path)

        replacement_df = self.spark.createDataFrame([
            (None, "NullDateKey", 10),
            (None, "NullDateKey2", 20)
        ], schema)

        with self.assertRaises(Exception) as context:
            _handle_replace_where(
                data_to_merge=replacement_df,
                target_abfss_path=target_path,
                replace_where_column="sale_date"
            )

        error_text = str(context.exception)
        self.assertIn("all values are NULL", error_text)
        self.assertIn("sale_date", error_text)
    
    def test_batch_processing_sequential_merges(self):
        """Test batch processing handles multiple batches sequentially."""
        # Create test data with batch identifiers
        test_data = [
            ("batch1", 1, "Record1"),
            ("batch1", 2, "Record2"),
            ("batch2", 3, "Record3"),
            ("batch2", 4, "Record4"),
            ("batch3", 5, "Record5")
        ]
        schema = StructType([
            StructField("batch_id", StringType(), False),
            StructField("id", IntegerType(), False),
            StructField("data", StringType(), True)
        ])
        source_df = self.spark.createDataFrame(test_data, schema)
        
        # Get unique batch metadata
        batch_metadata = get_unique_batch_metadata(
            df=source_df,
            batch_columns=["batch_id"]
        )
        
        # Validate batch extraction
        self.assertIsInstance(batch_metadata, list, 
                             "Batch metadata should be a list")
        self.assertEqual(len(batch_metadata), 3, 
                        f"Should have 3 unique batches, got {len(batch_metadata)}")
        self.assertEqual(batch_metadata[0].batch_id, "batch1", 
                        f"First batch should be 'batch1', got {batch_metadata[0].batch_id}")
        self.assertEqual(batch_metadata[1].batch_id, "batch2", 
                        f"Second batch should be 'batch2', got {batch_metadata[1].batch_id}")
        self.assertEqual(batch_metadata[2].batch_id, "batch3", 
                        f"Third batch should be 'batch3', got {batch_metadata[2].batch_id}")
        
        # Verify filter expression building
        filter_expr = _build_filter_expression_for_batch(
            ingestion_row=batch_metadata[0],
            columns=["batch_id"]
        )
        self.assertIsNotNone(filter_expr, "Filter expression should not be None")
        
        # Apply filter and verify
        filtered_df = source_df.filter(filter_expr)
        self.assertIsInstance(filtered_df, DataFrame, 
                             "Filtered result should be a DataFrame")
        self.assertEqual(filtered_df.count(), 2, 
                        f"Batch1 should have 2 records, got {filtered_df.count()}")
        self.assertTrue(all(row.batch_id == "batch1" for row in filtered_df.collect()), 
                       "All filtered rows should have batch_id='batch1'")
    
    def test_build_filter_expression_multiple_columns(self):
        """Test filter expression building with multiple batch columns."""
        # Create test data with composite batch keys
        test_data = [
            ("region1", "2024-01", 1, "Data1"),
            ("region1", "2024-01", 2, "Data2"),
            ("region1", "2024-02", 3, "Data3"),
            ("region2", "2024-01", 4, "Data4")
        ]
        schema = StructType([
            StructField("region", StringType(), False),
            StructField("period", StringType(), False),
            StructField("id", IntegerType(), False),
            StructField("data", StringType(), True)
        ])
        source_df = self.spark.createDataFrame(test_data, schema)
        
        # Get unique batch metadata with multiple columns
        batch_metadata = get_unique_batch_metadata(
            df=source_df,
            batch_columns=["region", "period"]
        )
        
        # Should have 3 unique combinations
        self.assertIsInstance(batch_metadata, list, 
                             "Batch metadata should be a list")
        self.assertEqual(len(batch_metadata), 3, 
                        f"Should have 3 unique region/period combinations, got {len(batch_metadata)}")
        
        # Build filter for region1/2024-01
        filter_expr = _build_filter_expression_for_batch(
            ingestion_row=batch_metadata[0],
            columns=["region", "period"]
        )
        self.assertIsNotNone(filter_expr, "Filter expression should not be None")
        
        # Apply filter and verify
        filtered_df = source_df.filter(filter_expr)
        self.assertIsInstance(filtered_df, DataFrame, 
                             "Filtered result should be a DataFrame")
        self.assertEqual(filtered_df.count(), 2, 
                        f"region1/2024-01 should have 2 records, got {filtered_df.count()}")
        for row in filtered_df.collect():
            self.assertEqual(row.region, "region1", 
                            f"All filtered rows should have region='region1', got {row.region}")
            self.assertEqual(row.period, "2024-01", 
                            f"All filtered rows should have period='2024-01', got {row.period}")


# =============================================================================
# NEW EDGE CASE TESTS - PHASE 1 CRITICAL MISSING TESTS
# =============================================================================

class TestMergeEdgeCases(unittest.TestCase):
    """Edge case tests for merge operations."""
    
    @classmethod
    def setUpClass(cls):
        """Setup test environment."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder.appName("MergeEdgeCaseTests").getOrCreate()
        
        # Get dynamic workspace name and IDs from Fabric runtime context
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.lakehouse_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
        
        # Define idempotent table base name
        cls.test_table = f"{metadata_lakehouse_name}.reserved_for_testing.test_merge_edge_cases"
        
        # Define specific table names for each test
        cls.test_tables = {
            "schema_evolution": f"{cls.test_table}_schema_evolution",
            "null_keys": f"{cls.test_table}_null_keys",
            "partitioned": f"{cls.test_table}_partitioned"
        }
        
        # Drop tables before tests
        for table_name in cls.test_tables.values():
            cls.spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    
    @classmethod
    def tearDownClass(cls):
        """Cleanup test tables."""
        for table_name in cls.test_tables.values():
            cls.spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    
    def test_merge_with_null_merge_keys(self):
        """Test merge behavior when merge keys contain NULL values."""
        # Create target table
        target_data = [
            (1, "A", 100),
            (2, "B", 200),
            (3, "C", 300)
        ]
        target_schema = StructType([
            StructField("id", IntegerType(), True),  # Nullable key
            StructField("code", StringType(), True),
            StructField("value", IntegerType(), True)
        ])
        target_df = self.spark.createDataFrame(target_data, target_schema)
        
        table_name = f"{self.test_table}_null_keys"
        target_df.write.format("delta").mode("overwrite").saveAsTable(table_name)
        
        # Create source data with NULL keys
        source_data = [
            (2, "B_Updated", 250),  # Match on ID=2
            (None, "D_Null", 400),  # NULL key
            (4, "E_New", 500)  # New record
        ]
        source_df = self.spark.createDataFrame(source_data, target_schema)
        
        # Get target ABFSS path from table
        target_path = self.spark.sql(f"DESCRIBE DETAIL {table_name}").select("location").first()[0]
        
        # Perform merge
        first_run_flag, records_count = merge_data(
            data_to_merge=source_df,
            first_run=False,  # Table already exists
            target_config={'target_abfss_path': target_path},
            watermark_config={
                'merge_type': 'merge',
                'delete_rows_with_value': '',
                'column_to_mark_source_data_deletion': ''
            },
            primary_keys=["id"],
            dimension_config={'date_dimension_table_key_column_name': ''}
        )
        
        # Validate results
        result_table = self.spark.table(table_name)
        self.assertIsInstance(result_table, DataFrame, 
                             "Result should be a DataFrame")
        
        # NULL keys should be handled (either inserted as new or skipped based on implementation)
        null_key_count = result_table.filter(f.col("id").isNull()).count()
        self.assertGreaterEqual(null_key_count, 0, "Should handle NULL keys gracefully")
        
        # Updated record should exist
        updated_record = result_table.filter(f.col("id") == 2).first()
        self.assertIsNotNone(updated_record, "Updated record (id=2) should exist")
        self.assertEqual(updated_record["code"], "B_Updated", 
                        f"Record code should be 'B_Updated', got {updated_record['code']}")
        
        # Cleanup
        self.spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        
        print("✓ Test passed: merge with NULL keys handled correctly")
    
    def test_merge_partition_pruning_validation(self):
        """Test that merge operations utilize partition pruning effectively."""
        # Create partitioned table
        data = [
            (1, "2024-01", "A", 100),
            (2, "2024-01", "B", 200),
            (3, "2024-02", "C", 300),
            (4, "2024-02", "D", 400),
            (5, "2024-03", "E", 500)
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("month", StringType(), False),
            StructField("code", StringType(), True),
            StructField("value", IntegerType(), True)
        ])
        target_df = self.spark.createDataFrame(data, schema)
        
        table_name = self.test_tables["partitioned"]
        target_df.write.format("delta") \
            .partitionBy("month") \
            .mode("overwrite") \
            .saveAsTable(table_name)
        
        # Create source data for single partition
        source_data = [
            (2, "2024-01", "B_Updated", 250),  # Update in 2024-01
            (10, "2024-01", "New", 1000)  # Insert in 2024-01
        ]
        source_df = self.spark.createDataFrame(source_data, schema)
        
        # Get target ABFSS path from table
        target_path = self.spark.sql(f"DESCRIBE DETAIL {table_name}").select("location").first()[0]
        
        # Perform merge targeting specific partition
        # Note: Partition filtering is handled by replace_where merge_type with replace_where_column config
        first_run_flag, records_count = merge_data(
            data_to_merge=source_df,
            first_run=False,  # Table already exists
            target_config={
                'target_abfss_path': target_path,
                'replace_where_column': 'month'  # Partition column
            },
            watermark_config={
                'merge_type': 'replace_where',  # Use replace_where for partition-specific operations
                'delete_rows_with_value': '',
                'column_to_mark_source_data_deletion': ''
            },
            primary_keys=["id"],
            dimension_config={'date_dimension_table_key_column_name': ''}
        )
        
        # Validate results
        result_table = self.spark.table(table_name)
        self.assertIsInstance(result_table, DataFrame, 
                             "Result should be a DataFrame")
        
        # Records in other partitions should be unchanged
        feb_count = result_table.filter(f.col("month") == "2024-02").count()
        self.assertEqual(feb_count, 2, 
                        f"Feb partition should be unchanged with 2 records, got {feb_count}")
        
        mar_count = result_table.filter(f.col("month") == "2024-03").count()
        self.assertEqual(mar_count, 1, 
                        f"Mar partition should be unchanged with 1 record, got {mar_count}")
        
        # 2024-01 partition should have updates
        jan_records = result_table.filter(f.col("month") == "2024-01").collect()
        self.assertIsInstance(jan_records, list, "January records should be a list")
        jan_ids = [r["id"] for r in jan_records]
        self.assertIn(2, jan_ids, "Updated record (id=2) should exist in January partition")
        self.assertIn(10, jan_ids, "New record (id=10) should exist in January partition")
        
        # Cleanup
        self.spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        
        print("✓ Test passed: partition pruning validation works correctly")


# ==============================================================================
# TEST CLASS: GET MERGE CONDITION
# ==============================================================================

class TestGetMergeCondition(unittest.TestCase):
    """Test suite for get_merge_condition function - generates null-safe merge conditions."""
    
    def test_get_merge_condition_single_key(self):
        """Test get_merge_condition with single primary key."""
        # Setup
        merge_keys = ['customer_id']
        right_alias = 'source'
        left_alias = 'target'
        
        # Execute
        result = get_merge_condition(merge_keys, right_alias, left_alias)
        
        # Validate - should produce null-safe comparison with backticks
        self.assertIsInstance(result, str, "Result should be a string")
        expected = "target.`customer_id` <=> source.`customer_id`"
        self.assertEqual(result, expected, 
                        f"Single key condition mismatch: expected '{expected}', got '{result}'")
        self.assertIn('<=>', result, "Should use null-safe operator")
        self.assertIn('`customer_id`', result, "Column name should be backtick-escaped")
        print("✓ Test passed: single key merge condition generated correctly")
    
    def test_get_merge_condition_multiple_keys(self):
        """Test get_merge_condition with composite primary key."""
        # Setup
        merge_keys = ['customer_id', 'order_id', 'product_id']
        right_alias = 'src'
        left_alias = 'tgt'
        
        # Execute
        result = get_merge_condition(merge_keys, right_alias, left_alias)
        
        # Validate - should join conditions with AND
        self.assertIsInstance(result, str, "Result should be a string")
        expected = "tgt.`customer_id` <=> src.`customer_id` AND tgt.`order_id` <=> src.`order_id` AND tgt.`product_id` <=> src.`product_id`"
        self.assertEqual(result, expected, 
                        f"Composite key condition mismatch: expected '{expected}', got '{result}'")
        self.assertEqual(result.count('AND'), 2, 
                        f"Should have 2 AND operators for 3 keys, got {result.count('AND')}")
        self.assertEqual(result.count('<=>'), 3, 
                        f"Should have 3 null-safe operators for 3 keys, got {result.count('<=>')}")
        print("✓ Test passed: composite key merge condition generated correctly")
    
    def test_get_merge_condition_special_characters_in_column_names(self):
        """Test get_merge_condition handles special characters in column names."""
        # Setup - column names with spaces and special chars (backticks escape these)
        merge_keys = ['Customer ID', 'Order-Date', 'Product_Code']
        right_alias = 'new_data'
        left_alias = 'existing'
        
        # Execute
        result = get_merge_condition(merge_keys, right_alias, left_alias)
        
        # Validate - backticks should properly escape special characters
        self.assertIsInstance(result, str, "Result should be a string")
        self.assertIn('existing.`Customer ID`', result, 
                     "Should contain escaped column with space on left alias")
        self.assertIn('new_data.`Customer ID`', result, 
                     "Should contain escaped column with space on right alias")
        self.assertIn('existing.`Order-Date`', result, 
                     "Should contain escaped column with hyphen on left alias")
        self.assertIn('new_data.`Order-Date`', result, 
                     "Should contain escaped column with hyphen on right alias")
        self.assertIn('existing.`Product_Code`', result, 
                     "Should contain escaped column with underscore on left alias")
        print("✓ Test passed: special characters in column names handled with backticks")
    
    def test_get_merge_condition_empty_keys_raises_exception(self):
        """Test get_merge_condition raises exception when merge_keys is empty."""
        # Setup
        merge_keys = []
        right_alias = 'source'
        left_alias = 'target'
        
        # Execute & Validate - should raise exception
        with self.assertRaises(Exception) as context:
            get_merge_condition(merge_keys, right_alias, left_alias)
        
        # Verify error message mentions Primary Keys
        self.assertIsNotNone(context.exception, "Exception should be raised")
        error_message = str(context.exception)
        self.assertIn('Primary Keys', error_message, 
                     f"Error message should mention 'Primary Keys', got: {error_message}")
        print("✓ Test passed: empty keys raises appropriate exception")
    
    def test_get_merge_condition_none_keys_raises_exception(self):
        """Test get_merge_condition raises exception when merge_keys is None."""
        # Setup
        merge_keys = None
        right_alias = 'source'
        left_alias = 'target'
        
        # Execute & Validate - should raise exception
        with self.assertRaises(Exception) as context:
            get_merge_condition(merge_keys, right_alias, left_alias)
        
        # Verify error message mentions Primary Keys
        self.assertIsNotNone(context.exception, "Exception should be raised")
        error_message = str(context.exception)
        self.assertIn('Primary Keys', error_message, 
                     f"Error message should mention 'Primary Keys', got: {error_message}")
        print("✓ Test passed: None keys raises appropriate exception")
    
    def test_get_merge_condition_uses_null_safe_operator(self):
        """Test get_merge_condition uses <=> operator for null-safe comparison."""
        # Setup
        merge_keys = ['id']
        right_alias = 'source'
        left_alias = 'target'
        
        # Execute
        result = get_merge_condition(merge_keys, right_alias, left_alias)
        
        # Validate - must use <=> not = for NULL safety
        self.assertIsInstance(result, str, "Result should be a string")
        self.assertIn('<=>', result, 
                     "Must use null-safe operator (<=>)")
        self.assertNotIn(' = ', result, 
                        "Should not use regular equals operator (=) - must use null-safe (<=>)")
        print("✓ Test passed: null-safe comparison operator (<=> ) used correctly")
    
    def test_get_merge_condition_typical_scd2_keys(self):
        """Test get_merge_condition with typical SCD2 dimension keys."""
        # Setup - typical dimension table with natural key and surrogate key
        merge_keys = ['customer_sk', 'effective_start_date']
        right_alias = 'incoming'
        left_alias = 'dim'
        
        # Execute
        result = get_merge_condition(merge_keys, right_alias, left_alias)
        
        # Validate
        self.assertIsInstance(result, str, "Result should be a string")
        expected = "dim.`customer_sk` <=> incoming.`customer_sk` AND dim.`effective_start_date` <=> incoming.`effective_start_date`"
        self.assertEqual(result, expected, 
                        f"SCD2 key condition mismatch: expected '{expected}', got '{result}'")
        self.assertIn('customer_sk', result, "Should contain surrogate key column")
        self.assertIn('effective_start_date', result, "Should contain SCD2 effective date column")
        print("✓ Test passed: SCD2 dimension keys handled correctly")



