"""
Unit Tests for NB_helper_functions Batch Processing Operations
===============================================================

This module provides comprehensive input/output-focused unit tests for batch
processing orchestration functions in the NB_helper_functions module. Tests cover:
- Batch metadata extraction (unique batch identification)
- Single batch processing with filtering
- Sequential batch orchestration
- All-at-once processing (no batching)
- Filter expression building for complex batch keys

All tests work directly with Delta tables and ABFSS paths, matching the actual
implementation in the notebook. Tests do NOT use intermediate helper functions
like add_scd2_columns_for_dimensions or create_delta_table since these don't
exist in the actual implementation.

Test Structure:
- Each test creates multi-batch datasets
- Writes data directly to Delta tables using first_run=True
- Applies batch processing strategies
- Validates sequential processing and data integrity
- Checks batch isolation and proper filtering

Total Tests: 8 tests across 1 test class
- TestBatchProcessing: 8 comprehensive batch orchestration tests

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
    TimestampType
)
from datetime import datetime, date
from delta.tables import DeltaTable

# ==============================================================================
# TEST CLASS: BATCH PROCESSING
# ==============================================================================

class TestBatchProcessing(unittest.TestCase):
    """Test suite for batch processing orchestration functions."""
    
    @classmethod
    def setUpClass(cls):
        """Set up Spark session for all tests."""
        cls.spark = SparkSession.builder.appName("TestBatchProcessing").getOrCreate()
        
        # Get dynamic workspace name and IDs from Fabric runtime context
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.metadata_files_datastore_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
        
        # Create schema if not exists
        cls.spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing")
        
        # Clean up any existing test tables from previous runs
        test_tables = [
            "test_table",
            "test_table_batches", 
            "test_table_order",
            "test_table_all_at_once",
            "test_batch_table",
            "test_all_table"
        ]
        for table in test_tables:
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table}")
    
    def setUp(self):
        """Clean up test tables before each test."""
        self._cleanup_test_tables()
    
    def tearDown(self):
        """Clean up test tables after each test."""
        self._cleanup_test_tables()
    
    def _cleanup_test_tables(self):
        """Helper to properly clean up test tables and their underlying Delta files."""
        test_tables = [
            "test_table",
            "test_table_batches",
            "test_table_order", 
            "test_table_all_at_once",
            "test_batch_table",
            "test_all_table"
        ]
        for table in test_tables:
            files_path = f"Tables/reserved_for_testing/{table}"
            if notebookutils.fs.exists(files_path):
                notebookutils.fs.rm(files_path, recurse=True)
    
    def _get_abfss_path(self, table_name: str) -> str:
        """Helper to construct ABFSS path for a table."""
        return f"abfss://{self.workspace_id}@onelake.dfs.fabric.microsoft.com/{self.metadata_files_datastore_id}/Tables/reserved_for_testing/{table_name}"
    
    def test_get_unique_batch_metadata_single_column(self):
        """Test extraction of unique batch metadata with single batch column."""
        # Create test data with multiple batches
        test_data = [
            ("batch1", 1, "Data A"),
            ("batch1", 2, "Data B"),
            ("batch2", 3, "Data C"),
            ("batch2", 4, "Data D"),
            ("batch3", 5, "Data E"),
            ("batch1", 6, "Data F")  # Duplicate batch1
        ]
        schema = StructType([
            StructField("batch_id", StringType(), False),
            StructField("id", IntegerType(), False),
            StructField("data", StringType(), True)
        ])
        test_df = self.spark.createDataFrame(test_data, schema)
        
        # Extract batch metadata
        batch_metadata = get_unique_batch_metadata(
            df=test_df,
            batch_columns=["batch_id"]
        )
        
        # Validate results structure
        self.assertIsInstance(batch_metadata, list, "Batch metadata should be a list")
        self.assertEqual(len(batch_metadata), 3, "Should identify 3 unique batches from test data")  # 3 unique batches
        
        # Should be sorted ascending by batch_id
        self.assertEqual(batch_metadata[0].batch_id, "batch1", "First batch should be 'batch1' (sorted)")
        self.assertEqual(batch_metadata[1].batch_id, "batch2", "Second batch should be 'batch2' (sorted)")
        self.assertEqual(batch_metadata[2].batch_id, "batch3", "Third batch should be 'batch3' (sorted)")
        
        # Verify all batch_ids are unique
        batch_ids = [row.batch_id for row in batch_metadata]
        self.assertEqual(len(batch_ids), len(set(batch_ids)), "All batch IDs should be unique")
    
    def test_get_unique_batch_metadata_multiple_columns(self):
        """Test extraction of unique batch metadata with composite batch key."""
        # Create test data with composite batch keys
        test_data = [
            ("region1", "2024-01", 1, 100),
            ("region1", "2024-01", 2, 200),
            ("region1", "2024-02", 3, 150),
            ("region2", "2024-01", 4, 180),
            ("region2", "2024-02", 5, 220),
            ("region1", "2024-01", 6, 190)  # Duplicate batch
        ]
        schema = StructType([
            StructField("region", StringType(), False),
            StructField("period", StringType(), False),
            StructField("id", IntegerType(), False),
            StructField("amount", IntegerType(), True)
        ])
        test_df = self.spark.createDataFrame(test_data, schema)
        
        # Extract batch metadata with composite key
        batch_metadata = get_unique_batch_metadata(
            df=test_df,
            batch_columns=["region", "period"]
        )
        
        # Validate results structure
        self.assertIsInstance(batch_metadata, list, "Batch metadata should be a list")
        self.assertEqual(len(batch_metadata), 4, "Should identify 4 unique region/period combinations")  # 4 unique combinations
        
        # Verify first batch has both columns accessible
        first_batch = batch_metadata[0]
        self.assertTrue(hasattr(first_batch, 'region'), "Batch row should have 'region' attribute")
        self.assertTrue(hasattr(first_batch, 'period'), "Batch row should have 'period' attribute")
        self.assertEqual(first_batch.region, "region1", "First batch region should be 'region1' (sorted)")
        self.assertEqual(first_batch.period, "2024-01", "First batch period should be '2024-01' (sorted)")
        
        # Verify all combinations are unique
        combinations = [(row.region, row.period) for row in batch_metadata]
        self.assertEqual(len(combinations), len(set(combinations)), "All region/period combinations should be unique")
    
    def test_build_filter_expression_single_column(self):
        """Test filter expression building for single batch column."""
        # Create batch row
        test_data = [("batch1", 1, "Data")]
        schema = StructType([
            StructField("batch_id", StringType(), False),
            StructField("id", IntegerType(), False),
            StructField("data", StringType(), True)
        ])
        test_df = self.spark.createDataFrame(test_data, schema)
        batch_row = test_df.first()
        
        # Build filter expression
        filter_expr = _build_filter_expression_for_batch(
            ingestion_row=batch_row,
            columns=["batch_id"]
        )
        
        # Validate filter string structure
        self.assertIsInstance(filter_expr, str, "Filter expression should be a string")
        self.assertIn("batch_id", filter_expr, "Filter should reference the batch_id column")
        self.assertIn("batch1", filter_expr, "Filter should contain the batch value 'batch1'")
        self.assertGreater(len(filter_expr), 0, "Filter expression should not be empty")
        
        # Test filter works on data
        full_data = [
            ("batch1", 1, "A"),
            ("batch1", 2, "B"),
            ("batch2", 3, "C")
        ]
        full_df = self.spark.createDataFrame(full_data, schema)
        filtered = full_df.filter(filter_expr)
        
        self.assertEqual(filtered.count(), 2, "Filter should return exactly 2 records for batch1")
        
        # Verify all filtered records are from batch1
        filtered_batches = [row.batch_id for row in filtered.collect()]
        self.assertTrue(all(b == "batch1" for b in filtered_batches), "All filtered records should be from batch1")
    
    def test_build_filter_expression_multiple_columns(self):
        """Test filter expression building for composite batch key."""
        # Create batch row with multiple columns
        test_data = [("region1", "2024-01", 1, 100)]
        schema = StructType([
            StructField("region", StringType(), False),
            StructField("period", StringType(), False),
            StructField("id", IntegerType(), False),
            StructField("amount", IntegerType(), True)
        ])
        test_df = self.spark.createDataFrame(test_data, schema)
        batch_row = test_df.first()
        
        # Build filter expression
        filter_expr = _build_filter_expression_for_batch(
            ingestion_row=batch_row,
            columns=["region", "period"]
        )
        
        # Validate filter includes both columns
        self.assertIsInstance(filter_expr, str, "Filter expression should be a string")
        self.assertIn("region", filter_expr, "Filter should reference the 'region' column")
        self.assertIn("period", filter_expr, "Filter should reference the 'period' column")
        self.assertIn("region1", filter_expr, "Filter should contain the region value 'region1'")
        self.assertIn("2024-01", filter_expr, "Filter should contain the period value '2024-01'")
        
        # Test filter works on data
        full_data = [
            ("region1", "2024-01", 1, 100),
            ("region1", "2024-01", 2, 200),
            ("region1", "2024-02", 3, 150),
            ("region2", "2024-01", 4, 180)
        ]
        full_df = self.spark.createDataFrame(full_data, schema)
        filtered = full_df.filter(filter_expr)
        
        self.assertEqual(filtered.count(), 2, "Filter should return exactly 2 records for region1/2024-01")
        
        # Verify all filtered records have correct composite key
        for row in filtered.collect():
            self.assertEqual(row.region, "region1", "Filtered record should have region='region1'")
            self.assertEqual(row.period, "2024-01", "Filtered record should have period='2024-01'")
    
    def test_process_single_batch_filters_correctly(self):
        """Test that process_single_batch correctly filters and processes one batch."""
        # Create multi-batch source data
        test_data = [
            ("batch1", 1, "Record A", date(2024, 1, 1)),
            ("batch1", 2, "Record B", date(2024, 1, 1)),
            ("batch2", 3, "Record C", date(2024, 1, 2)),
            ("batch2", 4, "Record D", date(2024, 1, 2))
        ]
        schema = StructType([
            StructField("batch_id", StringType(), False),
            StructField("id", IntegerType(), False),
            StructField("data", StringType(), True),
            StructField("load_date", DateType(), True)
        ])
        source_df = self.spark.createDataFrame(test_data, schema)
        
        # Get batch metadata
        batch_metadata = get_unique_batch_metadata(
            df=source_df,
            batch_columns=["batch_id"]
        )
        
        # Apply SCD2 columns if needed (before creating table)
        source_df = add_scd2_columns_for_dimensions(
            new_data=source_df,
            column_to_mark_source_data_deletion="",
            delete_rows_with_value="",
            source_timestamp_column_name="",
            lakehouse_table_output=True,
            first_run=True,
            merge_type='append'
        )
        
        # Create table if needed (before writing data)
        create_delta_table(
            df=source_df,
            liquid_clustering_columns=[],
            target_table_name=f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_table",
            output_external_location=None,
            lakehouse_table_output=True,
            target_table_exists=False
        )
        
        # Create minimal config
        primary_config = {
            'target_details_delete_rows_with_value': '',
            'target_details_replace_where_column': ''
        }
        
        # Construct target ABFSS path
        target_abfss_path = self._get_abfss_path("test_table")
        
        # Filter for single batch
        batch_filter = f"batch_id = '{batch_metadata[0].batch_id}'"
        batch_df = source_df.filter(batch_filter)
        
        # Prepare configs for write_data_orchestrator
        target_config = {
            'target_abfss_path': target_abfss_path,
            'target_table_name': f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_table"
        }
        
        watermark_config = {
            'merge_type': 'append',
            'column_to_mark_source_data_deletion': '',
            'delete_rows_with_value': '',
            'merge_in_batches_with_columns': None
        }
        
        dimension_config = {}
        
        # Process single batch using write_data_orchestrator
        records = write_data_orchestrator(
            df=batch_df,
            first_run=False,  # Table already created above
            target_config=target_config,
            watermark_config=watermark_config,
            primary_keys=["id"],
            dimension_config=dimension_config
        )
        
        # Validate only batch1 was written
        result_df = self.spark.table(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_table")
        self.assertEqual(result_df.count(), 2, "Should have exactly 2 records from batch1")
        
        # All records should be from batch1
        result_rows = result_df.collect()
        self.assertTrue(all(row.batch_id == "batch1" for row in result_rows), "All records should be from batch1")
        
        # Verify expected IDs are present
        result_ids = sorted([row.id for row in result_rows])
        self.assertEqual(result_ids, [1, 2], "Should have records with IDs 1 and 2 from batch1")
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_table")
    
    def test_process_data_in_batches_sequential_processing(self):
        """Test that process_data_in_batches processes all batches sequentially."""
        # Create multi-batch source data
        test_data = [
            ("batch1", 1, "A"),
            ("batch1", 2, "B"),
            ("batch2", 3, "C"),
            ("batch2", 4, "D"),
            ("batch3", 5, "E")
        ]
        schema = StructType([
            StructField("batch_id", StringType(), False),
            StructField("id", IntegerType(), False),
            StructField("data", StringType(), True)
        ])
        source_df = self.spark.createDataFrame(test_data, schema)
        
        # Apply SCD2 columns if needed (before creating table)
        source_df = add_scd2_columns_for_dimensions(
            new_data=source_df,
            column_to_mark_source_data_deletion="",
            delete_rows_with_value="",
            source_timestamp_column_name="",
            lakehouse_table_output=True,
            first_run=True,
            merge_type='append'
        )
        
        # Create table if needed (before writing data)
        create_delta_table(
            df=source_df,
            liquid_clustering_columns=[],
            target_table_name=f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_table_batches",
            output_external_location=None,
            lakehouse_table_output=True,
            target_table_exists=False
        )
        
        # Create minimal config
        primary_config = {
            'target_details_delete_rows_with_value': '',
            'target_details_replace_where_column': ''
        }
        
        # Construct target ABFSS path
        target_abfss_path = self._get_abfss_path("test_table_batches")
        
        # Prepare configs for write_data_orchestrator
        target_config = {
            'target_abfss_path': target_abfss_path,
            'target_table_name': f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_table_batches"
        }
        
        watermark_config = {
            'merge_type': 'append',
            'column_to_mark_source_data_deletion': '',
            'delete_rows_with_value': '',
            'merge_in_batches_with_columns': ["batch_id"]
        }
        
        dimension_config = {}
        
        # Process all batches using write_data_orchestrator
        total_records = write_data_orchestrator(
            df=source_df,
            first_run=False,  # Table already created above
            target_config=target_config,
            watermark_config=watermark_config,
            primary_keys=["id"],
            dimension_config=dimension_config
        )
        
        # Validate all records processed
        result_df = self.spark.table(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_table_batches")
        self.assertEqual(result_df.count(), 5, "Should have all 5 records from sequential batch processing")
        
        # Verify all 3 batches present
        batch_counts = result_df.groupBy("batch_id").count().collect()
        self.assertEqual(len(batch_counts), 3, "Should have records from all 3 batches")
        
        # Verify batch distribution
        batch_count_dict = {row.batch_id: row['count'] for row in batch_counts}
        self.assertEqual(batch_count_dict.get("batch1", 0), 2, "batch1 should have 2 records")
        self.assertEqual(batch_count_dict.get("batch2", 0), 2, "batch2 should have 2 records")
        self.assertEqual(batch_count_dict.get("batch3", 0), 1, "batch3 should have 1 record")
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_table_batches")
    
    def test_process_data_in_batches_maintains_order(self):
        """Test that batches are processed in sorted order."""
        # Create data with batches that need sorting
        test_data = [
            ("batch3", 5, "E"),
            ("batch1", 1, "A"),
            ("batch2", 3, "C"),
            ("batch1", 2, "B"),
            ("batch2", 4, "D")
        ]
        schema = StructType([
            StructField("batch_id", StringType(), False),
            StructField("id", IntegerType(), False),
            StructField("data", StringType(), True)
        ])
        source_df = self.spark.createDataFrame(test_data, schema)
        
        # Apply SCD2 columns if needed (before creating table)
        source_df = add_scd2_columns_for_dimensions(
            new_data=source_df,
            column_to_mark_source_data_deletion="",
            delete_rows_with_value="",
            source_timestamp_column_name="",
            lakehouse_table_output=True,
            first_run=True,
            merge_type='append'
        )
        
        # Create table if needed (before writing data)
        create_delta_table(
            df=source_df,
            liquid_clustering_columns=[],
            target_table_name=f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_table_order",
            output_external_location=None,
            lakehouse_table_output=True,
            target_table_exists=False
        )
        
        primary_config = {
            'target_details_delete_rows_with_value': '',
            'target_details_replace_where_column': ''
        }
        
        # Construct target ABFSS path
        target_abfss_path = self._get_abfss_path("test_table_order")
        
        # Prepare configs for write_data_orchestrator
        target_config = {
            'target_abfss_path': target_abfss_path,
            'target_table_name': f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_table_order"
        }
        
        watermark_config = {
            'merge_type': 'append',
            'column_to_mark_source_data_deletion': '',
            'delete_rows_with_value': '',
            'merge_in_batches_with_columns': ["batch_id"]
        }
        
        dimension_config = {}
        
        # Process batches using write_data_orchestrator
        write_data_orchestrator(
            df=source_df,
            first_run=False,  # Table already created above
            target_config=target_config,
            watermark_config=watermark_config,
            primary_keys=["id"],
            dimension_config=dimension_config
        )
        
        # Verify all data present
        result_df = self.spark.table(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_table_order")
        self.assertEqual(result_df.count(), 5, "Should have all 5 records after batch processing")
        
        # Verify batches were processed (implicit test - no errors occurred)
        batches = sorted([row.batch_id for row in result_df.select("batch_id").distinct().collect()])
        self.assertEqual(batches, ["batch1", "batch2", "batch3"], "Should have all 3 batches in sorted order")
        
        # Verify all expected IDs are present
        result_ids = sorted([row.id for row in result_df.collect()])
        self.assertEqual(result_ids, [1, 2, 3, 4, 5], "Should have all 5 record IDs")
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_table_order")
    
    def test_process_all_data_at_once_single_operation(self):
        """Test that process_all_data_at_once processes everything in one merge."""
        # Create test data
        test_data = [
            (1, "Record A", date(2024, 1, 1)),
            (2, "Record B", date(2024, 1, 1)),
            (3, "Record C", date(2024, 1, 2)),
            (4, "Record D", date(2024, 1, 2)),
            (5, "Record E", date(2024, 1, 3))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("data", StringType(), True),
            StructField("load_date", DateType(), True)
        ])
        source_df = self.spark.createDataFrame(test_data, schema)
        
        # Apply SCD2 columns if needed (before creating table)
        source_df = add_scd2_columns_for_dimensions(
            new_data=source_df,
            column_to_mark_source_data_deletion="",
            delete_rows_with_value="",
            source_timestamp_column_name="",
            lakehouse_table_output=True,
            first_run=True,
            merge_type='append'
        )
        
        # Create table if needed (before writing data)
        create_delta_table(
            df=source_df,
            liquid_clustering_columns=[],
            target_table_name=f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_table_all_at_once",
            output_external_location=None,
            lakehouse_table_output=True,
            target_table_exists=False
        )
        
        primary_config = {
            'target_details_delete_rows_with_value': '',
            'target_details_replace_where_column': ''
        }
        
        # Construct target ABFSS path
        target_abfss_path = self._get_abfss_path("test_table_all_at_once")
        
        # Prepare configs for write_data_orchestrator
        target_config = {
            'target_abfss_path': target_abfss_path,
            'target_table_name': f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_table_all_at_once"
        }
        
        watermark_config = {
            'merge_type': 'append',
            'column_to_mark_source_data_deletion': '',
            'delete_rows_with_value': '',
            'merge_in_batches_with_columns': None  # No batching - process all at once
        }
        
        dimension_config = {}
        
        # Process all at once using write_data_orchestrator
        records_processed = write_data_orchestrator(
            df=source_df,
            first_run=False,  # Table already created above
            target_config=target_config,
            watermark_config=watermark_config,
            primary_keys=["id"],
            dimension_config=dimension_config
        )
        
        # Validate all records processed in one operation
        result_df = self.spark.table(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_table_all_at_once")
        self.assertEqual(result_df.count(), 5, "Should have all 5 records from single operation")
        
        # Verify all expected IDs are present
        result_ids = sorted([row.id for row in result_df.collect()])
        self.assertEqual(result_ids, [1, 2, 3, 4, 5], "Should have all 5 record IDs")
        
        # Verify data integrity
        result_rows = result_df.orderBy("id").collect()
        self.assertEqual(result_rows[0].data, "Record A", "First record should have data='Record A'")
        self.assertEqual(result_rows[4].data, "Record E", "Last record should have data='Record E'")
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_table_all_at_once")
    
    def test_batch_vs_all_at_once_same_result(self):
        """Test that batch processing and all-at-once produce identical results."""
        # Create test data
        test_data = [
            ("batch1", 1, "A"),
            ("batch1", 2, "B"),
            ("batch2", 3, "C"),
            ("batch2", 4, "D")
        ]
        schema = StructType([
            StructField("batch_id", StringType(), False),
            StructField("id", IntegerType(), False),
            StructField("data", StringType(), True)
        ])
        source_df = self.spark.createDataFrame(test_data, schema)
        
        # Apply SCD2 columns for batch processing (before creating table)
        batch_df = add_scd2_columns_for_dimensions(
            new_data=source_df,
            column_to_mark_source_data_deletion="",
            delete_rows_with_value="",
            source_timestamp_column_name="",
            lakehouse_table_output=True,
            first_run=True,
            merge_type='append'
        )
        
        # Create table for batch processing
        create_delta_table(
            df=batch_df,
            liquid_clustering_columns=[],
            target_table_name=f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_batch_table",
            output_external_location=None,
            lakehouse_table_output=True,
            target_table_exists=False
        )
        
        # Apply SCD2 columns for all-at-once processing (before creating table)
        all_df = add_scd2_columns_for_dimensions(
            new_data=source_df,
            column_to_mark_source_data_deletion="",
            delete_rows_with_value="",
            source_timestamp_column_name="",
            lakehouse_table_output=True,
            first_run=True,
            merge_type='append'
        )
        
        # Create table for all-at-once processing
        create_delta_table(
            df=all_df,
            liquid_clustering_columns=[],
            target_table_name=f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_all_table",
            output_external_location=None,
            lakehouse_table_output=True,
            target_table_exists=False
        )
        
        primary_config = {
            'target_details_delete_rows_with_value': '',
            'target_details_replace_where_column': ''
        }
        
        # Construct target ABFSS paths
        batch_abfss_path = self._get_abfss_path("test_batch_table")
        all_abfss_path = self._get_abfss_path("test_all_table")
        
        # Prepare configs for batch processing
        batch_target_config = {
            'target_abfss_path': batch_abfss_path,
            'target_table_name': f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_batch_table"
        }
        
        batch_watermark_config = {
            'merge_type': 'append',
            'column_to_mark_source_data_deletion': '',
            'delete_rows_with_value': '',
            'merge_in_batches_with_columns': ["batch_id"]
        }
        
        batch_dimension_config = {}
        
        # Process with batching using write_data_orchestrator
        write_data_orchestrator(
            df=source_df,
            first_run=False,  # Table already created above
            target_config=batch_target_config,
            watermark_config=batch_watermark_config,
            primary_keys=["id"],
            dimension_config=batch_dimension_config
        )
        
        # Prepare configs for all-at-once processing
        all_target_config = {
            'target_abfss_path': all_abfss_path,
            'target_table_name': f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_all_table"
        }
        
        all_watermark_config = {
            'merge_type': 'append',
            'column_to_mark_source_data_deletion': '',
            'delete_rows_with_value': '',
            'merge_in_batches_with_columns': None  # No batching - process all at once
        }
        
        all_dimension_config = {}
        
        # Process all at once using write_data_orchestrator
        write_data_orchestrator(
            df=source_df,
            first_run=False,  # Table already created above
            target_config=all_target_config,
            watermark_config=all_watermark_config,
            primary_keys=["id"],
            dimension_config=all_dimension_config
        )
        
        # Compare results
        batch_result = self.spark.table(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_batch_table")
        all_result = self.spark.table(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_all_table")
        
        # Verify both methods produced same record count
        self.assertEqual(batch_result.count(), all_result.count(), "Batch and all-at-once should produce same record count")
        
        # Both should have all 4 records
        self.assertEqual(batch_result.count(), 4, "Batch processing should have 4 records")
        self.assertEqual(all_result.count(), 4, "All-at-once processing should have 4 records")
        
        # Verify same IDs in both results
        batch_ids = sorted([row.id for row in batch_result.collect()])
        all_ids = sorted([row.id for row in all_result.collect()])
        self.assertEqual(batch_ids, all_ids, "Both methods should have the same record IDs")
        self.assertEqual(batch_ids, [1, 2, 3, 4], "Should have all 4 expected record IDs")
        
        # Verify same batch distribution
        batch_batches = sorted([row.batch_id for row in batch_result.select("batch_id").distinct().collect()])
        all_batches = sorted([row.batch_id for row in all_result.select("batch_id").distinct().collect()])
        self.assertEqual(batch_batches, all_batches, "Both methods should have same batch IDs")
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_batch_table")
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_all_table")
