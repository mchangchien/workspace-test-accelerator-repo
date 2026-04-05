"""
Comprehensive Integration Tests for exit_gracefully_no_data Function

This module contains integration tests for the exit_gracefully_no_data function and
related no-data scenarios across all ingestion paths. The function handles no-data
scenarios by differentiating between first run (raises Exception) and subsequent runs
(raises NoDataFoundError).

CRITICAL SCENARIOS TESTED:
=========================

1. TestExitGracefullyNoData - Tests for exit_gracefully_no_data function:
   - First run with no data raises Exception with proper error message
   - Subsequent run raises NoDataFoundError with correct attributes
   - Error message contains source_details, context_message
   - NoDataFoundError carries watermark_value, source_details, lineage_info
   - Watermark value preserved on exception (datetime and string)

2. TestErrorMessageContent - Tests for error message content in various scenarios

3. TestExitContextDict - Tests for exit_context parameter bundling:
   - Verifies exit_context dict is properly unpacked
   - All 4 required keys present: first_run, lineage_info, watermark_value, source_details
   - first_run=True raises Exception; first_run=False raises NoDataFoundError

4. TestLineageInfoVariations - Tests for different lineage_info configurations:
   - NoDataFoundError carries correct lineage_info for all layer combinations

5. TestWatermarkValueHandling - Tests for watermark value handling:
   - Empty string, timestamp string, integer string, datetime objects
   - All preserved on NoDataFoundError.watermark_value attribute

6. TestFirstRunDetection - Tests verifying first_run parameter is properly respected

7. TestFileIngestionNoDataIntegration - Integration tests with file ingestion functions

8. TestEdgeCases - Tests for edge cases and boundary conditions

SETUP INSTRUCTIONS:
==================
1. Run this in a Microsoft Fabric notebook
2. First cell: %run path/to/NB_Helper_Functions_1
3. Second cell: %run path/to/NB_Helper_Functions_2
4. Third cell: %run path/to/this/test/file

NO NOTEBOOK.EXIT CALLS — The refactored exit_gracefully_no_data raises
NoDataFoundError on subsequent runs (instead of calling notebook.exit),
so tests verify exception raising and attribute values directly.

Author: Test Suite
Date: March 2026
Version: 2.0
"""

import unittest
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


class TestExitGracefullyFunctions(unittest.TestCase):
    """
    Comprehensive integration tests for exit_gracefully_no_data function.
    
    These tests validate proper behavior when no data is found during ingestion,
    ensuring first runs raise exceptions and subsequent runs raise NoDataFoundError.
    """
    
    @classmethod
    def setUpClass(cls):
        """Setup SparkSession and test environment for all tests."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("ExitGracefullyTests") \
                .config("spark.sql.adaptive.enabled", "false") \
                .getOrCreate()
        
        # Get dynamic workspace name and IDs from Fabric runtime context
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.lakehouse_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
        
        # Define test file paths in Lakehouse
        cls.test_folder = f"abfss://{cls.workspace_id}@onelake.dfs.fabric.microsoft.com/{cls.lakehouse_id}/Files/test_exit_gracefully"
        
        # Create test folder
        notebookutils.fs.mkdirs(cls.test_folder)
        
        # Standard lineage_info for tests
        cls.test_lineage_info = {
            'source_medallion_layer': 'Bronze',
            'source_type': 'Files',
            'target_medallion_layer': 'Bronze',
            'target_type': 'Table'
        }
        
        # Track created files for cleanup
        cls.created_files = []

    @classmethod
    def tearDownClass(cls):
        """Cleanup test files and folder after all tests."""
        for file_path in cls.created_files:
            if notebookutils.fs.exists(file_path):
                notebookutils.fs.rm(file_path, True)
        
        if notebookutils.fs.exists(cls.test_folder):
            notebookutils.fs.rm(cls.test_folder, True)
    
    def create_empty_csv_file(self, file_path: str) -> str:
        """Create an empty CSV file (header only, no data rows)."""
        # Create a DataFrame with schema but no rows
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True)
        ])
        empty_df = self.spark.createDataFrame([], schema)
        
        # Write to CSV (will create file with header but no data)
        empty_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(file_path)
        self.created_files.append(file_path)
        return file_path


# =============================================================================
# TEST exit_gracefully_no_data FUNCTION DIRECTLY
# =============================================================================

class TestExitGracefullyNoData(TestExitGracefullyFunctions):
    """Tests for exit_gracefully_no_data function behavior."""
    
    def test_first_run_no_data_raises_exception(self):
        """
        Test that first_run=True raises exception with proper error message.
        
        When no data is found on the first run, this indicates a configuration
        problem (wrong path, empty source, etc.) and should raise an exception.
        """
        with self.assertRaises(Exception) as context:
            exit_gracefully_no_data(
                source_details="/test/path/to/data",
                watermark_value="",
                lineage_info=self.test_lineage_info,
                first_run=True,
                context_message="No files found in staging folder."
            )
        
        # Verify error message contains expected components
        error_msg = str(context.exception)
        self.assertIn("FIRST RUN FAILURE", error_msg, 
                     "Error should indicate first run failure")
        self.assertIn("No data was found during initial load", error_msg,
                     "Error should mention no data found")
        self.assertIn("/test/path/to/data", error_msg,
                     "Error should include source_details")
        self.assertIn("No files found in staging folder", error_msg,
                     "Error should include context_message")
        self.assertIn("configuration problem", error_msg,
                     "Error should suggest configuration issue")
    
    def test_first_run_no_data_error_message_format(self):
        """
        Test exact format of error message for first run failure.
        
        Error message should follow format:
        FIRST RUN FAILURE: No data was found during initial load.
        Context: {context_message}
        Source: {source_details}
        This likely indicates a configuration problem...
        """
        with self.assertRaises(Exception) as context:
            exit_gracefully_no_data(
                source_details="abfss://workspace@onelake.dfs.fabric.microsoft.com/lakehouse/Files/staging",
                watermark_value="",
                lineage_info=self.test_lineage_info,
                first_run=True,
                context_message="Files were found but contained no data."
            )
        
        error_msg = str(context.exception)
        
        # Verify structured format
        self.assertTrue(error_msg.startswith("FIRST RUN FAILURE:"),
                       f"Error should start with 'FIRST RUN FAILURE:', got: {error_msg[:50]}")
        self.assertIn("Context: Files were found but contained no data.", error_msg,
                     "Error should have Context line")
        self.assertIn("Source: abfss://", error_msg,
                     "Error should have Source line")
    
    def test_first_run_no_data_with_empty_context_message(self):
        """Test first run failure with empty context_message."""
        with self.assertRaises(Exception) as context:
            exit_gracefully_no_data(
                source_details="/some/path",
                watermark_value="",
                lineage_info=self.test_lineage_info,
                first_run=True,
                context_message=""
            )
        
        error_msg = str(context.exception)
        self.assertIn("FIRST RUN FAILURE", error_msg)
        self.assertIn("Context:", error_msg,  # Context line should still be present
                     "Error should include Context line even if empty")
    
    def test_subsequent_run_no_data_raises_no_data_found_error(self):
        """
        Test that first_run=False raises NoDataFoundError (not a plain Exception).
        
        When no new data exists after the watermark on a subsequent run,
        this is normal behavior and should raise NoDataFoundError so the calling
        notebook can log a Processed/0-record event and stop execution.
        """
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details="/test/path/to/data",
                watermark_value="20240115",
                lineage_info=self.test_lineage_info,
                first_run=False,
                context_message="No new data since last data load."
            )
        
        error = ctx.exception
        self.assertEqual(error.source_details, "/test/path/to/data")
        self.assertEqual(error.watermark_value, "20240115")
        self.assertIsInstance(error.lineage_info, dict)
    
    def test_subsequent_run_exception_carries_all_required_fields(self):
        """
        Test that NoDataFoundError carries all required attributes.
        
        NoDataFoundError must include:
        - source_details
        - watermark_value
        - lineage_info dict with all 4 lineage keys
        """
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details="/test/path",
                watermark_value="20240115120000",
                lineage_info=self.test_lineage_info,
                first_run=False,
                context_message=""
            )
        
        error = ctx.exception
        
        # Verify required attributes
        self.assertEqual(error.source_details, "/test/path",
                        "Exception should include source_details")
        self.assertEqual(error.watermark_value, "20240115120000",
                        "Exception should include watermark_value")
        
        # Verify lineage_info dict fields
        self.assertEqual(error.lineage_info["source_medallion_layer"], "Bronze",
                        "lineage_info should include source_medallion_layer")
        self.assertEqual(error.lineage_info["source_type"], "Files",
                        "lineage_info should include source_type")
        self.assertEqual(error.lineage_info["target_medallion_layer"], "Bronze",
                        "lineage_info should include target_medallion_layer")
        self.assertEqual(error.lineage_info["target_type"], "Table",
                        "lineage_info should include target_type")
    
    def test_subsequent_run_watermark_value_preserved(self):
        """Test that watermark value is preserved on the NoDataFoundError."""
        test_watermark = "2024-01-15 12:00:00.0000000"
        
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details="/test/path",
                watermark_value=test_watermark,
                lineage_info=self.test_lineage_info,
                first_run=False,
                context_message=""
            )
        
        self.assertEqual(ctx.exception.watermark_value, test_watermark,
                        "Exception should preserve watermark value")
    
    def test_subsequent_run_datetime_watermark_preserved(self):
        """Test that datetime watermark values are preserved as-is on the exception."""
        datetime_watermark = datetime(2024, 1, 15, 12, 30, 45)
        
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details="/test/path",
                watermark_value=datetime_watermark,
                lineage_info=self.test_lineage_info,
                first_run=False,
                context_message=""
            )
        
        # Watermark is preserved as-is on the exception (conversion to string
        # happens later in log_no_data_and_cleanup, not in exit_gracefully)
        self.assertEqual(ctx.exception.watermark_value, datetime_watermark,
                        "Datetime watermark should be preserved on exception")


# =============================================================================
# TEST ERROR MESSAGE CONTENT VARIATIONS
# =============================================================================

class TestErrorMessageContent(TestExitGracefullyFunctions):
    """Tests for error message content in various scenarios."""
    
    def test_error_message_with_staging_folder_context(self):
        """Test error message when staging folder is empty."""
        with self.assertRaises(Exception) as context:
            exit_gracefully_no_data(
                source_details="/lakehouse/Files/staging/customer_data",
                watermark_value="",
                lineage_info=self.test_lineage_info,
                first_run=True,
                context_message="No new data exists in staging path since last data load."
            )
        
        error_msg = str(context.exception)
        self.assertIn("staging", error_msg.lower(),
                     "Error should reference staging in context")
    
    def test_error_message_with_wildcard_path_context(self):
        """Test error message when wildcard pattern matches no files."""
        with self.assertRaises(Exception) as context:
            exit_gracefully_no_data(
                source_details="/lakehouse/Files/data/*/sales_*.csv",
                watermark_value="",
                lineage_info=self.test_lineage_info,
                first_run=True,
                context_message="No new files match wildcard pattern since last data load."
            )
        
        error_msg = str(context.exception)
        self.assertIn("wildcard", error_msg.lower(),
                     "Error should reference wildcard in context")
    
    def test_error_message_with_empty_files_context(self):
        """Test error message when files exist but contain no data."""
        with self.assertRaises(Exception) as context:
            exit_gracefully_no_data(
                source_details="/lakehouse/Files/staging/batch_001.csv",
                watermark_value="",
                lineage_info=self.test_lineage_info,
                first_run=True,
                context_message="Files were found but contained no data."
            )
        
        error_msg = str(context.exception)
        self.assertIn("Files were found but contained no data", error_msg,
                     "Error should mention files found but empty")
    
    def test_error_message_with_fabric_table_context(self):
        """Test error message for Fabric table ingestion."""
        with self.assertRaises(Exception) as context:
            exit_gracefully_no_data(
                source_details="mywarehouse.dbo.customer_table",
                watermark_value="",
                lineage_info={
                    'source_medallion_layer': 'External',
                    'source_type': 'Table',
                    'target_medallion_layer': 'Bronze',
                    'target_type': 'Table'
                },
                first_run=True,
                context_message="Source table returned no rows."
            )
        
        error_msg = str(context.exception)
        self.assertIn("Source table returned no rows", error_msg,
                     "Error should reference table context")
        self.assertIn("mywarehouse.dbo.customer_table", error_msg,
                     "Error should include table name")


# =============================================================================
# TEST EXIT CONTEXT DICT HANDLING
# =============================================================================

class TestExitContextDict(TestExitGracefullyFunctions):
    """Tests for exit_context dictionary parameter handling in read_all_files_in_paths."""
    
    def test_exit_context_with_all_required_keys(self):
        """
        Verify exit_context dict contains all required keys.
        
        exit_context must contain:
        - first_run: bool
        - lineage_info: dict
        - watermark_value: str
        - source_details: str
        """
        exit_context = {
            'first_run': True,
            'lineage_info': self.test_lineage_info,
            'watermark_value': '',
            'source_details': '/test/path'
        }
        
        # Verify all keys present
        required_keys = ['first_run', 'lineage_info', 'watermark_value', 'source_details']
        for key in required_keys:
            self.assertIn(key, exit_context,
                         f"exit_context must contain '{key}' key")
    
    def test_exit_context_first_run_true_causes_exception(self):
        """Test that exit_context with first_run=True raises exception when no data."""
        # Create empty folder
        empty_folder = f"{self.test_folder}/empty_test_folder"
        notebookutils.fs.mkdirs(empty_folder)
        self.created_files.append(empty_folder)
        
        # Create empty CSV file (header only)
        empty_file_path = self.create_empty_csv_file(f"{empty_folder}/empty.csv")
        
        # Get actual file path (Spark writes to folder, need specific file)
        files = notebookutils.fs.ls(empty_file_path)
        csv_files = [f.path for f in files if f.path.endswith('.csv')]
        
        if csv_files:
            exit_context = {
                'first_run': True,
                'lineage_info': self.test_lineage_info,
                'watermark_value': '',
                'source_details': empty_file_path
            }
            
            file_config = extract_file_configuration(
                primary_config={},
                fail_on_new_schema=False
            )
            
            with self.assertRaises(Exception) as context:
                read_all_files_in_paths(
                    new_paths=csv_files,
                    file_extension="csv",
                    all_metadata={},
                    custom_file_ingestion_function="",
                    custom_file_ingestion_function_notebook="",
                    file_config=file_config,
                    file_staging_path="",
                    exit_context=exit_context
                )
            
            error_msg = str(context.exception)
            self.assertIn("FIRST RUN FAILURE", error_msg,
                         "Should raise first run failure exception")
    
    def test_exit_context_first_run_false_raises_no_data_found_error(self):
        """Test that exit_context with first_run=False raises NoDataFoundError when no data."""
        # This test verifies that the exit_context dict is properly unpacked
        # and passed to exit_gracefully_no_data, which raises NoDataFoundError.
        
        # Create empty CSV file
        empty_folder = f"{self.test_folder}/empty_test_folder_2"
        notebookutils.fs.mkdirs(empty_folder)
        self.created_files.append(empty_folder)
        
        empty_file_path = self.create_empty_csv_file(f"{empty_folder}/empty2.csv")
        
        files = notebookutils.fs.ls(empty_file_path)
        csv_files = [f.path for f in files if f.path.endswith('.csv')]
        
        if csv_files:
            exit_context = {
                'first_run': False,
                'lineage_info': self.test_lineage_info,
                'watermark_value': '20240115',
                'source_details': empty_file_path
            }
            
            file_config = extract_file_configuration(
                primary_config={},
                fail_on_new_schema=False
            )
            
            # This should raise NoDataFoundError (not call notebook.exit)
            with self.assertRaises(NoDataFoundError) as ctx:
                read_all_files_in_paths(
                    new_paths=csv_files,
                    file_extension="csv",
                    all_metadata={},
                    custom_file_ingestion_function="",
                    custom_file_ingestion_function_notebook="",
                    file_config=file_config,
                    file_staging_path="",
                    exit_context=exit_context
                )
            
            # Verify exception attributes
            error = ctx.exception
            self.assertEqual(error.source_details, empty_file_path)
            self.assertEqual(error.watermark_value, '20240115')


# =============================================================================
# TEST LINEAGE INFO VARIATIONS
# =============================================================================

class TestLineageInfoVariations(TestExitGracefullyFunctions):
    """Tests for different lineage_info configurations."""
    
    def test_exit_with_bronze_files_lineage(self):
        """Test NoDataFoundError with Bronze Files lineage."""
        lineage = {
            'source_medallion_layer': 'Bronze',
            'source_type': 'Files',
            'target_medallion_layer': 'Bronze',
            'target_type': 'Table'
        }
        
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details="/path",
                watermark_value="",
                lineage_info=lineage,
                first_run=False,
                context_message=""
            )
        
        self.assertEqual(ctx.exception.lineage_info["source_medallion_layer"], "Bronze")
        self.assertEqual(ctx.exception.lineage_info["source_type"], "Files")
        self.assertEqual(ctx.exception.lineage_info["target_medallion_layer"], "Bronze")
        self.assertEqual(ctx.exception.lineage_info["target_type"], "Table")
    
    def test_exit_with_bronze_table_lineage(self):
        """Test NoDataFoundError with Bronze Table to Silver lineage."""
        lineage = {
            'source_medallion_layer': 'Bronze',
            'source_type': 'Table',
            'target_medallion_layer': 'Silver',
            'target_type': 'Table'
        }
        
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details="bronze.customer_raw",
                watermark_value="2024-01-15 12:00:00",
                lineage_info=lineage,
                first_run=False,
                context_message=""
            )
        
        self.assertEqual(ctx.exception.lineage_info["source_medallion_layer"], "Bronze")
        self.assertEqual(ctx.exception.lineage_info["source_type"], "Table")
        self.assertEqual(ctx.exception.lineage_info["target_medallion_layer"], "Silver")
        self.assertEqual(ctx.exception.lineage_info["target_type"], "Table")
    
    def test_exit_with_external_table_lineage(self):
        """Test NoDataFoundError with External Table lineage."""
        lineage = {
            'source_medallion_layer': 'External',
            'source_type': 'Table',
            'target_medallion_layer': 'Bronze',
            'target_type': 'Table'
        }
        
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details="warehouse.dbo.customers",
                watermark_value="",
                lineage_info=lineage,
                first_run=False,
                context_message=""
            )
        
        self.assertEqual(ctx.exception.lineage_info["source_medallion_layer"], "External")
        self.assertEqual(ctx.exception.lineage_info["source_type"], "Table")


# =============================================================================
# TEST WATERMARK VALUE HANDLING
# =============================================================================

class TestWatermarkValueHandling(TestExitGracefullyFunctions):
    """Tests for watermark value handling in NoDataFoundError scenarios."""
    
    def test_empty_string_watermark(self):
        """Test NoDataFoundError with empty string watermark (first load scenario)."""
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details="/path",
                watermark_value="",
                lineage_info=self.test_lineage_info,
                first_run=False,
                context_message=""
            )
        
        self.assertEqual(ctx.exception.watermark_value, "",
                        "Empty watermark should be preserved on exception")
    
    def test_timestamp_string_watermark(self):
        """Test NoDataFoundError with timestamp string watermark."""
        watermark = "2024-01-15 12:30:45.1234567"
        
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details="/path",
                watermark_value=watermark,
                lineage_info=self.test_lineage_info,
                first_run=False,
                context_message=""
            )
        
        self.assertEqual(ctx.exception.watermark_value, watermark,
                        "Timestamp string watermark should be preserved on exception")
    
    def test_integer_string_watermark(self):
        """Test NoDataFoundError with integer string watermark (folder timestamp)."""
        watermark = "20240115120000"
        
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details="/path",
                watermark_value=watermark,
                lineage_info=self.test_lineage_info,
                first_run=False,
                context_message=""
            )
        
        self.assertEqual(ctx.exception.watermark_value, watermark,
                        "Integer string watermark should be preserved on exception")
    
    def test_datetime_object_watermark_preserved(self):
        """Test NoDataFoundError with datetime object watermark (preserved as-is)."""
        watermark = datetime(2024, 1, 15, 12, 30, 45, 123456)
        
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details="/path",
                watermark_value=watermark,
                lineage_info=self.test_lineage_info,
                first_run=False,
                context_message=""
            )
        
        # Datetime watermark is preserved as-is on the exception; conversion
        # to string happens later in log_no_data_and_cleanup.
        self.assertEqual(ctx.exception.watermark_value, watermark,
                        "Datetime watermark should be preserved on exception")


# =============================================================================
# TEST FIRST RUN DETECTION SCENARIOS
# =============================================================================

class TestFirstRunDetection(TestExitGracefullyFunctions):
    """Tests verifying first_run parameter is properly respected."""
    
    def test_first_run_true_always_raises(self):
        """Test that first_run=True ALWAYS raises, regardless of watermark."""
        # Even with watermark value, first_run=True should raise
        with self.assertRaises(Exception) as context:
            exit_gracefully_no_data(
                source_details="/path",
                watermark_value="20240115",  # Has watermark but still first_run
                lineage_info=self.test_lineage_info,
                first_run=True,
                context_message="Test"
            )
        
        self.assertIn("FIRST RUN FAILURE", str(context.exception))
    
    def test_first_run_false_always_raises_no_data_found_error(self):
        """Test that first_run=False ALWAYS raises NoDataFoundError, even with empty watermark."""
        # Even without watermark, first_run=False should raise NoDataFoundError
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details="/path",
                watermark_value="",  # No watermark but not first_run
                lineage_info=self.test_lineage_info,
                first_run=False,
                context_message="Test"
            )
        
        self.assertEqual(ctx.exception.source_details, "/path")
        self.assertEqual(ctx.exception.watermark_value, "")
    
    def test_first_run_none_treated_as_falsy(self):
        """Test that first_run=None is treated as falsy (raises NoDataFoundError)."""
        # Note: This documents current behavior - None is falsy in Python,
        # so it takes the NoDataFoundError path (not the first-run Exception path).
        with self.assertRaises(NoDataFoundError):
            exit_gracefully_no_data(
                source_details="/path",
                watermark_value="",
                lineage_info=self.test_lineage_info,
                first_run=None,  # None is falsy
                context_message=""
            )


# =============================================================================
# TEST INTEGRATION WITH FILE INGESTION FUNCTIONS
# =============================================================================

class TestFileIngestionNoDataIntegration(TestExitGracefullyFunctions):
    """
    Integration tests verifying exit behavior in file ingestion functions.
    
    These tests verify that ingest_raw_files_with_base_path and
    ingest_raw_files_with_wildcard_path properly call exit_gracefully_no_data.
    """
    
    def test_base_path_ingestion_first_run_no_folders_raises(self):
        """
        Test ingest_raw_files_with_base_path raises on first run with no folders.
        
        When staging_folder_path exists but has no new folders since watermark,
        and first_run=True, should raise FIRST RUN FAILURE exception.
        """
        # Create empty staging folder (no subfolders)
        empty_staging = f"{self.test_folder}/empty_staging"
        notebookutils.fs.mkdirs(empty_staging)
        self.created_files.append(empty_staging)
        
        source_config = {
            'staging_folder_path': 'empty_staging',
            'file_extension': 'csv',
            'custom_file_ingestion_function': '',
            'custom_file_ingestion_function_notebook': ''
        }
        
        watermark_config = {
            'watermark_value': ''  # No watermark on first run
        }
        
        custom_paths = {
            'source_files_lakehouse_path': self.test_folder,
            'file_staging_path': ''
        }
        
        file_config = extract_file_configuration(
            primary_config={},
            fail_on_new_schema=False
        )
        
        with self.assertRaises(Exception) as context:
            ingest_raw_files_with_base_path(
                source_config=source_config,
                watermark_config=watermark_config,
                custom_paths=custom_paths,
                file_config=file_config,
                all_metadata={},
                first_run=True,
                lineage_info=self.test_lineage_info
            )
        
        error_msg = str(context.exception)
        self.assertIn("FIRST RUN FAILURE", error_msg,
                     "Should raise FIRST RUN FAILURE for empty staging on first run")
    
    # Note: Subsequent run (first_run=False) no-data behavior is verified in
    # TestExitGracefullyNoData — it raises NoDataFoundError (not notebook.exit),
    # so NB_Batch_Processing can log a Processed/0-record event.


# =============================================================================
# TEST EDGE CASES
# =============================================================================

class TestEdgeCases(TestExitGracefullyFunctions):
    """Tests for edge cases and boundary conditions."""
    
    def test_special_characters_in_source_details(self):
        """Test handling of special characters in source_details."""
        with self.assertRaises(Exception) as context:
            exit_gracefully_no_data(
                source_details="/path/with spaces/and-dashes/file[1].csv",
                watermark_value="",
                lineage_info=self.test_lineage_info,
                first_run=True,
                context_message="Test"
            )
        
        error_msg = str(context.exception)
        self.assertIn("/path/with spaces/and-dashes/file[1].csv", error_msg,
                     "Special characters should be preserved in error message")
    
    def test_unicode_in_context_message(self):
        """Test handling of unicode in context_message."""
        with self.assertRaises(Exception) as context:
            exit_gracefully_no_data(
                source_details="/path",
                watermark_value="",
                lineage_info=self.test_lineage_info,
                first_run=True,
                context_message="データがありません (No data exists)"
            )
        
        error_msg = str(context.exception)
        self.assertIn("データがありません", error_msg,
                     "Unicode should be preserved in error message")
    
    def test_very_long_source_details(self):
        """Test handling of very long source_details path."""
        long_path = "/very/deep/nested/folder/" + "/".join(["subfolder"] * 50) + "/file.csv"
        
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details=long_path,
                watermark_value="",
                lineage_info=self.test_lineage_info,
                first_run=False,
                context_message=""
            )
        
        self.assertEqual(ctx.exception.source_details, long_path,
                        "Long path should be preserved on exception")
    
    def test_null_watermark_value(self):
        """Test handling of None watermark_value."""
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details="/path",
                watermark_value=None,
                lineage_info=self.test_lineage_info,
                first_run=False,
                context_message=""
            )
        
        # Should raise NoDataFoundError with None watermark preserved
        self.assertIsNone(ctx.exception.watermark_value,
                         "None watermark should be preserved on exception")


# =============================================================================
# TEST SUMMARY AND RUNNER
# =============================================================================

def run_exit_gracefully_tests():
    """Run all exit_gracefully_no_data tests and return results."""
    
    # Create test suite
    loader = unittest.TestLoader()
    suite = unittest.TestSuite()
    
    # Add all test classes
    test_classes = [
        TestExitGracefullyNoData,
        TestErrorMessageContent,
        TestExitContextDict,
        TestLineageInfoVariations,
        TestWatermarkValueHandling,
        TestFirstRunDetection,
        TestFileIngestionNoDataIntegration,
        TestEdgeCases,
    ]
    
    for test_class in test_classes:
        tests = loader.loadTestsFromTestCase(test_class)
        suite.addTests(tests)
    
    # Run tests
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    
    # Print summary
    print("\n" + "=" * 70)
    print("EXIT GRACEFULLY TESTS SUMMARY")
    print("=" * 70)
    print(f"Tests run: {result.testsRun}")
    print(f"Failures: {len(result.failures)}")
    print(f"Errors: {len(result.errors)}")
    print(f"Skipped: {len(result.skipped)}")
    
    if result.failures:
        print("\nFailed tests:")
        for test, traceback in result.failures:
            print(f"  - {test}")
    
    if result.errors:
        print("\nError tests:")
        for test, traceback in result.errors:
            print(f"  - {test}")
    
    return result


# Run tests when this file is executed
if __name__ == "__main__":
    run_exit_gracefully_tests()
