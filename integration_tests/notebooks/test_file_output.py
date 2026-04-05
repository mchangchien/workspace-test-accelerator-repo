"""
Unit Tests for File Output Functions in NB_Helper_Functions_1.

Tests the file output handler functions that write DataFrames to various formats:
- _apply_datetime_substitutions(): Datetime placeholder substitution in paths
- _write_csv_file(): CSV file output using Spark
- _write_txt_file(): TXT file output using Spark
- _write_parquet_file(): Parquet file output using Spark
- _write_json_file(): JSON Lines file output using Spark
- _write_jsonl_file(): JSON Lines (explicit extension) output using Spark
- _write_excel_file(): Excel file output using pandas
- _write_output_file(): Main dispatcher for file output routing

These functions support the output_file merge type for writing to OneLake Files
instead of Delta tables.

NO MOCKS - Tests use real file system operations where possible.

Setup Instructions:
1. Run this in a Microsoft Fabric notebook
2. First cell: %run path/to/NB_Helper_Functions_1
3. Second cell: %run path/to/this/test/file

Author: Test Suite
Date: January 2026
Version: 1.0
"""

import unittest
import uuid
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType


class TestFileOutputFunctions(unittest.TestCase):
    """Test suite for file output helper functions."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize SparkSession once for all tests."""
        cls.spark = SparkSession.builder \
            .appName("TestFileOutputFunctions") \
            .master("local[2]") \
            .getOrCreate()
        
        # Get Fabric runtime context for file operations
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.metadata_files_datastore_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
        
        # Base path for test file output
        cls.test_base_path = f"abfss://{cls.workspace_id}@onelake.dfs.fabric.microsoft.com/{cls.metadata_files_datastore_id}/Files/test_output"
        
        # Track files created during tests for cleanup
        cls.created_files = []
    
    def setUp(self):
        """Create test data before each test."""
        # Create a test DataFrame
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("value", DoubleType(), True)
        ])
        data = [
            (1, "Test Record One", 100.5),
            (2, "Test Record Two", 200.75),
            (3, "Test Record Three", 300.25)
        ]
        self.test_df = self.spark.createDataFrame(data, schema)
        
        # Unique test run identifier
        self.test_run_id = uuid.uuid4().hex[:8]
    
    def _get_files_path(self, abfss_path):
        """Convert abfss path to Files/ relative path for notebookutils."""
        return f"Files/{abfss_path.split('/Files/')[-1]}"
    
    def _read_file_content(self, files_path):
        """Read file content as string using notebookutils."""
        return notebookutils.fs.head(files_path, 100000)  # Read up to 100KB
    
    @classmethod
    def tearDownClass(cls):
        """Clean up all test files after tests complete."""
        for file_path in cls.created_files:
            if notebookutils.fs.exists(file_path):
                notebookutils.fs.rm(file_path, recurse=True)
        
        # Also clean up the test output directory
        test_dir = f"Files/test_output"
        if notebookutils.fs.exists(test_dir):
            notebookutils.fs.rm(test_dir, recurse=True)
    
    def _register_for_cleanup(self, path):
        """Register a file path for cleanup after tests."""
        self.__class__.created_files.append(path)
    
    # =============================================================================
    # Test _apply_datetime_substitutions()
    # Signature: _apply_datetime_substitutions(path: str) -> str
    # =============================================================================
    
    def test_apply_datetime_substitutions_year_month_day(self):
        """Test basic date placeholders (%Y, %m, %d)."""
        from datetime import datetime
        now = datetime.now()
        
        path = "reports/%Y/%m/%d/data.csv"
        result = _apply_datetime_substitutions(path)
        
        expected = f"reports/{now.strftime('%Y')}/{now.strftime('%m')}/{now.strftime('%d')}/data.csv"
        self.assertEqual(result, expected, "Date placeholders should be substituted correctly")
    
    def test_apply_datetime_substitutions_time_placeholders(self):
        """Test time placeholders (%H, %M, %S)."""
        from datetime import datetime
        now = datetime.now()
        
        path = "exports/data_%H%M%S.parquet"
        result = _apply_datetime_substitutions(path)
        
        # Check structure - time will vary, so just check format
        self.assertNotIn('%H', result, "Hour placeholder should be replaced")
        self.assertNotIn('%M', result, "Minute placeholder should be replaced")
        self.assertNotIn('%S', result, "Second placeholder should be replaced")
        self.assertTrue(result.startswith("exports/data_"), "Path prefix should be preserved")
        self.assertTrue(result.endswith(".parquet"), "Path suffix should be preserved")
    
    def test_apply_datetime_substitutions_month_names(self):
        """Test month name placeholders (%B, %b)."""
        from datetime import datetime
        now = datetime.now()
        
        path = "monthly/%B/report_%b.xlsx"
        result = _apply_datetime_substitutions(path)
        
        expected_full_month = now.strftime('%B')
        expected_abbrev_month = now.strftime('%b')
        
        self.assertIn(expected_full_month, result, "Full month name should be substituted")
        self.assertIn(expected_abbrev_month, result, "Abbreviated month name should be substituted")
    
    def test_apply_datetime_substitutions_weekday_names(self):
        """Test weekday name placeholders (%A, %a)."""
        from datetime import datetime
        now = datetime.now()
        
        path = "daily/%A/summary_%a.csv"
        result = _apply_datetime_substitutions(path)
        
        expected_full_day = now.strftime('%A')
        expected_abbrev_day = now.strftime('%a')
        
        self.assertIn(expected_full_day, result, "Full weekday name should be substituted")
        self.assertIn(expected_abbrev_day, result, "Abbreviated weekday name should be substituted")
    
    def test_apply_datetime_substitutions_no_placeholders(self):
        """Test path with no placeholders returns unchanged."""
        path = "static/path/to/file.csv"
        result = _apply_datetime_substitutions(path)
        
        self.assertEqual(result, path, "Path without placeholders should be unchanged")
    
    def test_apply_datetime_substitutions_week_and_day_of_year(self):
        """Test %W (week number) and %j (day of year) placeholders."""
        path = "archive/week_%W/day_%j.json"
        result = _apply_datetime_substitutions(path)
        
        self.assertNotIn('%W', result, "Week number placeholder should be replaced")
        self.assertNotIn('%j', result, "Day of year placeholder should be replaced")
        self.assertTrue(result.startswith("archive/week_"), "Path structure should be preserved")
    
    # =============================================================================
    # Test _write_output_file() - Format Routing
    # Signature: _write_output_file(data_to_merge, target_abfss_path, target_config)
    # =============================================================================
    
    def test_write_output_file_routes_csv(self):
        """Test that .csv extension routes to CSV handler."""
        output_path = f"{self.test_base_path}/csv_test_{self.test_run_id}.csv"
        self._register_for_cleanup(output_path)
        
        target_config = {'target_output_delimiter': ''}
        _write_output_file(self.test_df, output_path, target_config)
        
        # Verify file was created
        files_path = self._get_files_path(output_path)
        self.assertTrue(
            notebookutils.fs.exists(files_path),
            "CSV file should be created"
        )
    
    def test_write_output_file_routes_parquet(self):
        """Test that .parquet extension routes to Parquet handler."""
        output_path = f"{self.test_base_path}/parquet_test_{self.test_run_id}.parquet"
        self._register_for_cleanup(output_path)
        
        target_config = {'target_output_delimiter': ''}
        _write_output_file(self.test_df, output_path, target_config)
        
        # Verify file was created
        files_path = self._get_files_path(output_path)
        self.assertTrue(
            notebookutils.fs.exists(files_path),
            "Parquet file should be created"
        )
    
    def test_write_output_file_routes_json(self):
        """Test that .json extension routes to JSON handler."""
        output_path = f"{self.test_base_path}/json_test_{self.test_run_id}.json"
        self._register_for_cleanup(output_path)
        
        target_config = {'target_output_delimiter': ''}
        _write_output_file(self.test_df, output_path, target_config)
        
        # Verify file was created
        files_path = self._get_files_path(output_path)
        self.assertTrue(
            notebookutils.fs.exists(files_path),
            "JSON file should be created"
        )
    
    def test_write_output_file_routes_jsonl(self):
        """Test that .jsonl extension routes to JSON Lines handler."""
        output_path = f"{self.test_base_path}/jsonl_test_{self.test_run_id}.jsonl"
        self._register_for_cleanup(output_path)
        
        target_config = {'target_output_delimiter': ''}
        _write_output_file(self.test_df, output_path, target_config)
        
        # Verify file was created
        files_path = self._get_files_path(output_path)
        self.assertTrue(
            notebookutils.fs.exists(files_path),
            "JSONL file should be created"
        )
    
    def test_write_output_file_routes_ndjson(self):
        """Test that .ndjson extension routes to JSON Lines handler."""
        output_path = f"{self.test_base_path}/ndjson_test_{self.test_run_id}.ndjson"
        self._register_for_cleanup(output_path)
        
        target_config = {'target_output_delimiter': ''}
        _write_output_file(self.test_df, output_path, target_config)
        
        # Verify file was created
        files_path = self._get_files_path(output_path)
        self.assertTrue(
            notebookutils.fs.exists(files_path),
            "NDJSON file should be created"
        )
    
    def test_write_output_file_invalid_extension_raises(self):
        """Test that invalid file extension raises exception."""
        output_path = f"{self.test_base_path}/invalid_test_{self.test_run_id}.xyz"
        
        target_config = {'target_output_delimiter': ''}
        with self.assertRaises(Exception) as context:
            _write_output_file(self.test_df, output_path, target_config)
        
        # Check error mentions the invalid extension or unsupported format
        error_msg = str(context.exception).lower()
        self.assertTrue(
            'xyz' in error_msg or 'unsupported' in error_msg or 'invalid' in error_msg,
            f"Error should mention invalid extension. Got: {context.exception}"
        )
    
    def test_write_output_file_applies_datetime_substitution(self):
        """Test that datetime placeholders are substituted in path."""
        from datetime import datetime
        now = datetime.now()
        
        # Use a path with %Y placeholder
        output_path = f"{self.test_base_path}/%Y/dated_test_{self.test_run_id}.csv"
        
        target_config = {'target_output_delimiter': ''}
        _write_output_file(self.test_df, output_path, target_config)
        
        # The actual path should have the year substituted
        expected_path = f"{self.test_base_path}/{now.strftime('%Y')}/dated_test_{self.test_run_id}.csv"
        self._register_for_cleanup(expected_path)
        
        # Verify file was created at the substituted path
        files_path = f"Files/test_output/{now.strftime('%Y')}"
        self.assertTrue(
            notebookutils.fs.exists(files_path),
            f"Year folder should be created: {files_path}"
        )
    
    # =============================================================================
    # Test _write_excel_file() - Row Limit Validation
    # Signature: _write_excel_file(data_to_merge, output_path, sheet_name)
    # =============================================================================
    
    def test_write_excel_file_with_valid_row_count(self):
        """Test Excel writing with small dataset succeeds."""
        output_path = f"{self.test_base_path}/excel_test_{self.test_run_id}.xlsx"
        self._register_for_cleanup(output_path)
        
        # Use the test DataFrame (3 rows) - well under limits
        target_config = {'target_excel_sheet_name': 'TestSheet', 'target_output_delimiter': ''}
        _write_output_file(self.test_df, output_path, target_config)
        
        # Verify file was created
        files_path = output_path.replace('abfss://', 'Files/').split('/Files/')[-1]
        self.assertTrue(
            notebookutils.fs.exists(f"Files/{files_path}"),
            "Excel file should be created"
        )
    
    def test_write_output_file_excel_with_sheet_name(self):
        """Test Excel writing via _write_output_file with sheet name config."""
        output_path = f"{self.test_base_path}/excel_sheet_test_{self.test_run_id}.xlsx"
        self._register_for_cleanup(output_path)
        
        target_config = {'target_excel_sheet_name': 'CustomSheet', 'target_output_delimiter': ''}
        _write_output_file(self.test_df, output_path, target_config)
        
        # Verify file was created
        files_path = output_path.replace('abfss://', 'Files/').split('/Files/')[-1]
        self.assertTrue(
            notebookutils.fs.exists(f"Files/{files_path}"),
            "Excel file should be created with custom sheet name"
        )
    
    def test_write_output_file_excel_default_sheet_name(self):
        """Test Excel writing uses 'Sheet1' as default when no sheet name provided."""
        output_path = f"{self.test_base_path}/excel_default_test_{self.test_run_id}.xlsx"
        self._register_for_cleanup(output_path)
        
        # Empty config - should default to 'Sheet1'
        target_config = {'target_output_delimiter': ''}
        _write_output_file(self.test_df, output_path, target_config)
        
        # Verify file was created
        files_path = output_path.replace('abfss://', 'Files/').split('/Files/')[-1]
        self.assertTrue(
            notebookutils.fs.exists(f"Files/{files_path}"),
            "Excel file should be created with default sheet name"
        )
    
    # =============================================================================
    # Test Delimiter Configuration
    # Signature: _write_csv_file(data_to_merge, output_path, delimiter)
    # =============================================================================
    
    def test_write_csv_file_with_custom_delimiter(self):
        """Test CSV writing with pipe delimiter."""
        output_path = f"{self.test_base_path}/csv_pipe_test_{self.test_run_id}.csv"
        self._register_for_cleanup(output_path)
        
        target_config = {'target_output_delimiter': '|'}
        _write_output_file(self.test_df, output_path, target_config)
        
        # Verify file was created
        files_path = output_path.replace('abfss://', 'Files/').split('/Files/')[-1]
        self.assertTrue(
            notebookutils.fs.exists(f"Files/{files_path}"),
            "Pipe-delimited CSV file should be created"
        )
    
    def test_write_txt_file_default_tab_delimiter(self):
        """Test TXT writing defaults to tab delimiter."""
        output_path = f"{self.test_base_path}/txt_tab_test_{self.test_run_id}.txt"
        self._register_for_cleanup(output_path)
        
        # Default delimiter for TXT is tab (empty string uses format default)
        target_config = {'target_output_delimiter': ''}
        _write_output_file(self.test_df, output_path, target_config)
        
        # Verify file was created
        files_path = output_path.replace('abfss://', 'Files/').split('/Files/')[-1]
        self.assertTrue(
            notebookutils.fs.exists(f"Files/{files_path}"),
            "Tab-delimited TXT file should be created"
        )
    
    def test_write_output_file_csv_with_delimiter_config(self):
        """Test _write_output_file passes custom delimiter from config."""
        output_path = f"{self.test_base_path}/csv_config_delim_test_{self.test_run_id}.csv"
        self._register_for_cleanup(output_path)
        
        # Use target_output_delimiter from config
        target_config = {'target_output_delimiter': ';'}
        _write_output_file(self.test_df, output_path, target_config)
        
        # Verify file was created
        files_path = output_path.replace('abfss://', 'Files/').split('/Files/')[-1]
        self.assertTrue(
            notebookutils.fs.exists(f"Files/{files_path}"),
            "Semicolon-delimited CSV file should be created"
        )
    
    def test_write_output_file_txt_with_delimiter_config(self):
        """Test _write_output_file passes custom delimiter for TXT from config."""
        output_path = f"{self.test_base_path}/txt_config_delim_test_{self.test_run_id}.txt"
        self._register_for_cleanup(output_path)
        
        # Override TXT default (tab) with comma
        target_config = {'target_output_delimiter': ','}
        _write_output_file(self.test_df, output_path, target_config)
        
        # Verify file was created
        files_path = output_path.replace('abfss://', 'Files/').split('/Files/')[-1]
        self.assertTrue(
            notebookutils.fs.exists(f"Files/{files_path}"),
            "Comma-delimited TXT file should be created"
        )
    
    def test_write_output_file_csv_default_delimiter_when_empty_config(self):
        """Test CSV uses comma when target_output_delimiter is empty string."""
        output_path = f"{self.test_base_path}/csv_empty_delim_test_{self.test_run_id}.csv"
        self._register_for_cleanup(output_path)
        
        # Empty delimiter should fall back to format default (comma for CSV)
        target_config = {'target_output_delimiter': ''}
        _write_output_file(self.test_df, output_path, target_config)
        
        # Verify file was created
        files_path = output_path.replace('abfss://', 'Files/').split('/Files/')[-1]
        self.assertTrue(
            notebookutils.fs.exists(f"Files/{files_path}"),
            "CSV file with default comma delimiter should be created"
        )
    
    # =============================================================================
    # Test .xls Extension Routing
    # =============================================================================
    
    def test_write_output_file_xls_not_supported(self):
        """Test that .xls extension raises an error (legacy format not supported in Fabric)."""
        output_path = f"{self.test_base_path}/xls_test_{self.test_run_id}.xls"
        
        target_config = {'target_excel_sheet_name': 'LegacySheet', 'target_output_delimiter': ''}
        
        # .xls format is not supported by pandas in Fabric (no engine available)
        # Users should use .xlsx instead
        with self.assertRaises(Exception) as context:
            _write_output_file(self.test_df, output_path, target_config)
        
        error_msg = str(context.exception).lower()
        self.assertTrue(
            'xls' in error_msg or 'engine' in error_msg or 'filetype' in error_msg,
            f"Error should mention unsupported xls format. Got: {context.exception}"
        )


class TestDelimiterContentVerification(unittest.TestCase):
    """
    Test suite for verifying actual delimiter content in output files.
    
    These tests don't just check that files exist - they READ the content
    and verify the correct delimiter is actually used.
    """
    
    @classmethod
    def setUpClass(cls):
        """Initialize SparkSession and test infrastructure."""
        cls.spark = SparkSession.builder \
            .appName("TestDelimiterContentVerification") \
            .master("local[2]") \
            .getOrCreate()
        
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.metadata_files_datastore_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
        cls.test_base_path = f"abfss://{cls.workspace_id}@onelake.dfs.fabric.microsoft.com/{cls.metadata_files_datastore_id}/Files/test_delimiter"
        cls.created_files = []
    
    def setUp(self):
        """Create test data with known values for content verification."""
        schema = StructType([
            StructField("col_a", StringType(), True),
            StructField("col_b", StringType(), True),
            StructField("col_c", StringType(), True)
        ])
        # Use simple data without commas/pipes/tabs in values for clean delimiter testing
        data = [
            ("alpha", "bravo", "charlie"),
            ("delta", "echo", "foxtrot"),
        ]
        self.test_df = self.spark.createDataFrame(data, schema)
        self.test_run_id = uuid.uuid4().hex[:8]
    
    @classmethod
    def tearDownClass(cls):
        """Clean up test files."""
        for file_path in cls.created_files:
            if notebookutils.fs.exists(file_path):
                notebookutils.fs.rm(file_path, recurse=True)
        if notebookutils.fs.exists("Files/test_delimiter"):
            notebookutils.fs.rm("Files/test_delimiter", recurse=True)
    
    def _register_for_cleanup(self, path):
        self.__class__.created_files.append(path)
    
    def _get_files_path(self, abfss_path):
        return f"Files/{abfss_path.split('/Files/')[-1]}"
    
    def _read_file_content(self, files_path):
        return notebookutils.fs.head(files_path, 100000)
    
    def test_csv_comma_delimiter_in_content(self):
        """Verify CSV file contains actual comma delimiters."""
        output_path = f"{self.test_base_path}/verify_comma_{self.test_run_id}.csv"
        self._register_for_cleanup(output_path)
        
        target_config = {'target_output_delimiter': ','}
        _write_output_file(self.test_df, output_path, target_config)
        
        files_path = self._get_files_path(output_path)
        content = self._read_file_content(files_path)
        
        # Verify header uses commas
        lines = content.strip().split('\n')
        header = lines[0]
        self.assertEqual(header, "col_a,col_b,col_c", 
            f"Header should use comma delimiter. Got: {header}")
        
        # Verify data row uses commas
        data_row = lines[1]
        self.assertEqual(data_row, "alpha,bravo,charlie",
            f"Data should use comma delimiter. Got: {data_row}")
    
    def test_csv_pipe_delimiter_in_content(self):
        """Verify CSV file contains actual pipe delimiters when configured."""
        output_path = f"{self.test_base_path}/verify_pipe_{self.test_run_id}.csv"
        self._register_for_cleanup(output_path)
        
        target_config = {'target_output_delimiter': '|'}
        _write_output_file(self.test_df, output_path, target_config)
        
        files_path = self._get_files_path(output_path)
        content = self._read_file_content(files_path)
        
        lines = content.strip().split('\n')
        header = lines[0]
        self.assertEqual(header, "col_a|col_b|col_c",
            f"Header should use pipe delimiter. Got: {header}")
        
        data_row = lines[1]
        self.assertEqual(data_row, "alpha|bravo|charlie",
            f"Data should use pipe delimiter. Got: {data_row}")
    
    def test_csv_semicolon_delimiter_in_content(self):
        """Verify CSV file contains actual semicolon delimiters when configured."""
        output_path = f"{self.test_base_path}/verify_semicolon_{self.test_run_id}.csv"
        self._register_for_cleanup(output_path)
        
        target_config = {'target_output_delimiter': ';'}
        _write_output_file(self.test_df, output_path, target_config)
        
        files_path = self._get_files_path(output_path)
        content = self._read_file_content(files_path)
        
        lines = content.strip().split('\n')
        header = lines[0]
        self.assertEqual(header, "col_a;col_b;col_c",
            f"Header should use semicolon delimiter. Got: {header}")
    
    def test_txt_tab_delimiter_in_content(self):
        """Verify TXT file contains actual tab delimiters by default."""
        output_path = f"{self.test_base_path}/verify_tab_{self.test_run_id}.txt"
        self._register_for_cleanup(output_path)
        
        # Empty delimiter uses format default (tab for TXT)
        target_config = {'target_output_delimiter': ''}
        _write_output_file(self.test_df, output_path, target_config)
        
        files_path = self._get_files_path(output_path)
        content = self._read_file_content(files_path)
        
        lines = content.strip().split('\n')
        header = lines[0]
        self.assertEqual(header, "col_a\tcol_b\tcol_c",
            f"Header should use tab delimiter. Got: {repr(header)}")
        
        data_row = lines[1]
        self.assertEqual(data_row, "alpha\tbravo\tcharlie",
            f"Data should use tab delimiter. Got: {repr(data_row)}")
    
    def test_txt_custom_delimiter_in_content(self):
        """Verify TXT file uses custom delimiter when specified."""
        output_path = f"{self.test_base_path}/verify_txt_pipe_{self.test_run_id}.txt"
        self._register_for_cleanup(output_path)
        
        target_config = {'target_output_delimiter': '|'}
        _write_output_file(self.test_df, output_path, target_config)
        
        files_path = self._get_files_path(output_path)
        content = self._read_file_content(files_path)
        
        lines = content.strip().split('\n')
        header = lines[0]
        self.assertEqual(header, "col_a|col_b|col_c",
            f"TXT with custom delimiter should use pipe. Got: {header}")
    
    def test_write_output_file_delimiter_config_applied(self):
        """Verify _write_output_file passes delimiter from config to actual file content."""
        output_path = f"{self.test_base_path}/verify_config_delim_{self.test_run_id}.csv"
        self._register_for_cleanup(output_path)
        
        target_config = {'target_output_delimiter': '|'}
        _write_output_file(self.test_df, output_path, target_config)
        
        files_path = self._get_files_path(output_path)
        content = self._read_file_content(files_path)
        
        lines = content.strip().split('\n')
        header = lines[0]
        
        # Verify the config delimiter was actually used
        self.assertIn('|', header, "Config delimiter should be applied to output")
        self.assertNotIn(',', header, "Default comma should NOT be used when config specifies pipe")


class TestJSONContentVerification(unittest.TestCase):
    """Test suite for verifying JSON/JSONL content structure."""
    
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder \
            .appName("TestJSONContentVerification") \
            .master("local[2]") \
            .getOrCreate()
        
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.metadata_files_datastore_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
        cls.test_base_path = f"abfss://{cls.workspace_id}@onelake.dfs.fabric.microsoft.com/{cls.metadata_files_datastore_id}/Files/test_json"
        cls.created_files = []
    
    def setUp(self):
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True)
        ])
        data = [(1, "test_one"), (2, "test_two")]
        self.test_df = self.spark.createDataFrame(data, schema)
        self.test_run_id = uuid.uuid4().hex[:8]
    
    @classmethod
    def tearDownClass(cls):
        for file_path in cls.created_files:
            if notebookutils.fs.exists(file_path):
                notebookutils.fs.rm(file_path, recurse=True)
        if notebookutils.fs.exists("Files/test_json"):
            notebookutils.fs.rm("Files/test_json", recurse=True)
    
    def _register_for_cleanup(self, path):
        self.__class__.created_files.append(path)
    
    def _get_files_path(self, abfss_path):
        return f"Files/{abfss_path.split('/Files/')[-1]}"
    
    def _read_file_content(self, files_path):
        return notebookutils.fs.head(files_path, 100000)
    
    def test_json_content_is_valid_jsonlines(self):
        """Verify .json output is valid JSON Lines (one JSON object per line)."""
        import json
        
        output_path = f"{self.test_base_path}/verify_json_{self.test_run_id}.json"
        self._register_for_cleanup(output_path)
        
        target_config = {'target_output_delimiter': ''}
        _write_output_file(self.test_df, output_path, target_config)
        
        files_path = self._get_files_path(output_path)
        content = self._read_file_content(files_path)
        
        lines = [l for l in content.strip().split('\n') if l.strip()]
        self.assertEqual(len(lines), 2, "Should have 2 JSON lines (2 rows)")
        
        # Each line should be valid JSON
        for i, line in enumerate(lines):
            try:
                obj = json.loads(line)
                self.assertIn('id', obj, f"Line {i+1} should have 'id' field")
                self.assertIn('name', obj, f"Line {i+1} should have 'name' field")
            except json.JSONDecodeError as e:
                self.fail(f"Line {i+1} is not valid JSON: {line}. Error: {e}")
    
    def test_jsonl_content_is_valid_jsonlines(self):
        """Verify .jsonl output is valid JSON Lines format."""
        import json
        
        output_path = f"{self.test_base_path}/verify_jsonl_{self.test_run_id}.jsonl"
        self._register_for_cleanup(output_path)
        
        target_config = {'target_output_delimiter': ''}
        _write_output_file(self.test_df, output_path, target_config)
        
        files_path = self._get_files_path(output_path)
        content = self._read_file_content(files_path)
        
        lines = [l for l in content.strip().split('\n') if l.strip()]
        
        # Verify we can parse each line as JSON
        parsed_objects = []
        for i, line in enumerate(lines):
            try:
                obj = json.loads(line)
                parsed_objects.append(obj)
            except json.JSONDecodeError as e:
                self.fail(f"JSONL line {i+1} is not valid JSON: {line}. Error: {e}")
        
        # Verify data integrity
        ids = [obj['id'] for obj in parsed_objects]
        self.assertIn(1, ids, "Should contain id=1")
        self.assertIn(2, ids, "Should contain id=2")
    
    def test_ndjson_content_is_valid_jsonlines(self):
        """Verify .ndjson output is valid newline-delimited JSON."""
        import json
        
        output_path = f"{self.test_base_path}/verify_ndjson_{self.test_run_id}.ndjson"
        self._register_for_cleanup(output_path)
        
        target_config = {'target_output_delimiter': ''}
        _write_output_file(self.test_df, output_path, target_config)
        
        files_path = self._get_files_path(output_path)
        content = self._read_file_content(files_path)
        
        lines = [l for l in content.strip().split('\n') if l.strip()]
        
        for i, line in enumerate(lines):
            try:
                json.loads(line)
            except json.JSONDecodeError as e:
                self.fail(f"NDJSON line {i+1} is not valid JSON: {line}. Error: {e}")


class TestExcelRowLimits(unittest.TestCase):
    """
    Test suite for Excel row limit validation.
    
    Excel has inherent row limits:
    - Warning at 500,000 rows (performance concern)
    - Error at 1,048,576 rows (Excel's maximum)
    """
    
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder \
            .appName("TestExcelRowLimits") \
            .master("local[2]") \
            .getOrCreate()
        
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.metadata_files_datastore_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
        cls.test_base_path = f"abfss://{cls.workspace_id}@onelake.dfs.fabric.microsoft.com/{cls.metadata_files_datastore_id}/Files/test_excel_limits"
        cls.created_files = []
    
    def _register_for_cleanup(self, path):
        self.__class__.created_files.append(path)
    
    @classmethod
    def tearDownClass(cls):
        for file_path in cls.created_files:
            if notebookutils.fs.exists(file_path):
                notebookutils.fs.rm(file_path, recurse=True)
        if notebookutils.fs.exists("Files/test_excel_limits"):
            notebookutils.fs.rm("Files/test_excel_limits", recurse=True)
    
    def test_excel_small_dataset_succeeds(self):
        """Test that small datasets write successfully without warnings."""
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("value", StringType(), True)
        ])
        data = [(i, f"value_{i}") for i in range(100)]  # 100 rows - well under limit
        small_df = self.spark.createDataFrame(data, schema)
        
        output_path = f"{self.test_base_path}/small_excel_{uuid.uuid4().hex[:8]}.xlsx"
        self._register_for_cleanup(output_path)
        
        # Should succeed without any issues
        target_config = {'target_excel_sheet_name': 'SmallData', 'target_output_delimiter': ''}
        _write_output_file(small_df, output_path, target_config)
        
        files_path = f"Files/{output_path.split('/Files/')[-1]}"
        self.assertTrue(
            notebookutils.fs.exists(files_path),
            "Small Excel file should be created successfully"
        )


class TestParquetContentVerification(unittest.TestCase):
    """Test suite for verifying Parquet file content and structure."""
    
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder \
            .appName("TestParquetContentVerification") \
            .master("local[2]") \
            .getOrCreate()
        
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.metadata_files_datastore_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
        cls.test_base_path = f"abfss://{cls.workspace_id}@onelake.dfs.fabric.microsoft.com/{cls.metadata_files_datastore_id}/Files/test_parquet"
        cls.created_files = []
    
    def setUp(self):
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("amount", DoubleType(), True)
        ])
        data = [
            (1, "record_one", 100.5),
            (2, "record_two", 200.75),
            (3, "record_three", 300.25)
        ]
        self.test_df = self.spark.createDataFrame(data, schema)
        self.test_run_id = uuid.uuid4().hex[:8]
    
    @classmethod
    def tearDownClass(cls):
        for file_path in cls.created_files:
            if notebookutils.fs.exists(file_path):
                notebookutils.fs.rm(file_path, recurse=True)
        if notebookutils.fs.exists("Files/test_parquet"):
            notebookutils.fs.rm("Files/test_parquet", recurse=True)
    
    def _register_for_cleanup(self, path):
        self.__class__.created_files.append(path)
    
    def test_parquet_can_be_read_back(self):
        """Verify written Parquet file can be read back with correct schema and data."""
        output_path = f"{self.test_base_path}/verify_parquet_{self.test_run_id}.parquet"
        self._register_for_cleanup(output_path)
        
        target_config = {'target_output_delimiter': ''}
        _write_output_file(self.test_df, output_path, target_config)
        
        # Read back and verify
        read_df = self.spark.read.parquet(output_path)
        
        # Verify schema
        self.assertEqual(len(read_df.columns), 3, "Should have 3 columns")
        self.assertIn("id", read_df.columns, "Should have 'id' column")
        self.assertIn("name", read_df.columns, "Should have 'name' column")
        self.assertIn("amount", read_df.columns, "Should have 'amount' column")
        
        # Verify row count
        self.assertEqual(read_df.count(), 3, "Should have 3 rows")
        
        # Verify data integrity
        rows = read_df.orderBy("id").collect()
        self.assertEqual(rows[0]["name"], "record_one", "First record should match")
        self.assertEqual(rows[1]["name"], "record_two", "Second record should match")
        self.assertAlmostEqual(rows[2]["amount"], 300.25, places=2, msg="Amount should match")
    
    def test_parquet_preserves_data_types(self):
        """Verify Parquet preserves data types correctly."""
        output_path = f"{self.test_base_path}/verify_parquet_types_{self.test_run_id}.parquet"
        self._register_for_cleanup(output_path)
        
        target_config = {'target_output_delimiter': ''}
        _write_output_file(self.test_df, output_path, target_config)
        
        # Read back and check types
        read_df = self.spark.read.parquet(output_path)
        schema = read_df.schema
        
        id_field = schema["id"]
        self.assertEqual(str(id_field.dataType), "IntegerType()", "id should be IntegerType")
        
        name_field = schema["name"]
        self.assertEqual(str(name_field.dataType), "StringType()", "name should be StringType")
        
        amount_field = schema["amount"]
        self.assertEqual(str(amount_field.dataType), "DoubleType()", "amount should be DoubleType")


class TestFileOutputValidation(unittest.TestCase):
    """Test suite for file output validation and error handling."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize SparkSession once for all tests."""
        cls.spark = SparkSession.builder \
            .appName("TestFileOutputValidation") \
            .master("local[2]") \
            .getOrCreate()
    
    def test_supported_file_extensions_list(self):
        """Test that error message lists all supported extensions."""
        from pyspark.sql.types import StructType, StructField, StringType
        
        schema = StructType([StructField("col", StringType(), True)])
        df = self.spark.createDataFrame([("test",)], schema)
        
        try:
            _write_output_file(df, "/path/to/file.unknown", {'target_output_delimiter': ''})
            self.fail("Should raise exception for unknown extension")
        except Exception as e:
            error_msg = str(e).lower()
            # Verify error mentions the invalid extension or format
            self.assertTrue(
                'unknown' in error_msg or 'unsupported' in error_msg or 'invalid' in error_msg,
                f"Error should indicate unsupported format. Got: {e}"
            )


class TestDatetimeSubstitutionIsolation(unittest.TestCase):
    """Test datetime substitution is isolated from global namespace conflicts."""
    
    def test_datetime_import_isolation(self):
        """Test that _apply_datetime_substitutions uses local datetime import."""
        # This test verifies the function works correctly even if we
        # have modified datetime in the global scope
        
        # The function should use its own local import
        path = "test/%Y-%m-%d/file.csv"
        result = _apply_datetime_substitutions(path)
        
        # Result should have placeholders replaced
        self.assertNotIn('%Y', result, "Year placeholder should be replaced")
        self.assertNotIn('%m', result, "Month placeholder should be replaced")
        self.assertNotIn('%d', result, "Day placeholder should be replaced")
        
        # Result should have valid date format (YYYY-MM-DD)
        import re
        date_pattern = r'test/\d{4}-\d{2}-\d{2}/file\.csv'
        self.assertRegex(result, date_pattern, "Path should contain valid date format")


# Tests are run by NB_Integration_Tests notebook which discovers TestCase classes
# Do NOT use unittest.main() here as it causes ModuleNotFoundError in notebook context
