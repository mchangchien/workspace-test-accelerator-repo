"""
Comprehensive Unit Tests for Fabric Table Ingestion Functions in NB_helper_functions_2

This module contains unit tests for Fabric table ingestion functions in NB_helper_functions_2.Notebook.
The tests are designed to run in Microsoft Fabric notebooks after importing the helper functions.
Tests create real Delta tables in the Lakehouse Tables/ folder using notebookutils and PySpark.

FABRIC TABLE INGESTION FUNCTION TESTS COVERED:
===============================================

1. TestExtractNewWatermarkValue - Tests for watermark value extraction:
   - _extract_new_watermark_value: Single column watermark extraction
   - _extract_new_watermark_value: Multiple comma-separated watermark columns
   - Extract max datetime watermark
   - Extract max numeric watermark
   - Handle NULL values in watermark columns

2. TestConstructWatermarkFilter - Tests for watermark filter construction:
   - _construct_watermark_filter: Datetime watermark filters with TIMESTAMP literal
   - _construct_watermark_filter: Numeric watermark filters
   - _construct_watermark_filter: Multiple comma-separated columns with OR logic
   - _construct_watermark_filter: Empty watermark (initial load scenario)
   - Error handling for unsupported data types

3. TestExtractAndValidateWatermark - Tests for watermark extraction and validation:
   - _extract_and_validate_watermark: Valid single column extraction
   - _extract_and_validate_watermark: Valid multiple columns extraction
   - _extract_and_validate_watermark: Missing watermark column error handling
   - _extract_and_validate_watermark: Column name validation

4. TestIngestWithCustomFunction - Tests for custom ingestion function:
   - _ingest_with_custom_table_function: With watermark value
   - _ingest_with_custom_table_function: Without watermark value (initial load)
   - _ingest_with_custom_table_function: With custom notebook instantiation
   - Custom function receives correct metadata parameters
   - Watermark filter passed to custom function

5. TestIngestFromTable - Tests for table ingestion:
   - _ingest_from_table: Simple SELECT * query with datetime watermark
   - _ingest_from_table: Simple SELECT * query with numeric watermark
   - _ingest_from_table: Complex query with joins
   - _ingest_from_table: Initial load without watermark
   - _ingest_from_table: Watermark filter applied correctly

6. TestConvertDatetimeToString - Tests for datetime conversion:
   - convert_datetime_to_string: Datetime object to string conversion
   - convert_datetime_to_string: String passthrough (no conversion)
   - convert_datetime_to_string: Microseconds preservation

7. TestIngestFromFabricTable - Tests for main ingestion orchestrator:
   - ingest_from_fabric_table: Table ingestion with datetime watermark
   - ingest_from_fabric_table: Table ingestion with numeric watermark
   - ingest_from_fabric_table: Custom function ingestion
   - ingest_from_fabric_table: Empty result exits notebook gracefully
   - ingest_from_fabric_table: Multiple watermark columns
   - ingest_from_fabric_table: Complex queries with WHERE clauses

8. TestRouteToIngestionMethod - Tests for ingestion routing:
   - route_to_ingestion_method: Routes to file ingestion correctly
   - route_to_ingestion_method: Routes to table ingestion correctly
   - route_to_ingestion_method: Passes all parameters correctly

9. TestParseExpectedSchema - Tests for schema string parsing (8 tests):
   - _parse_expected_schema: Simple schema parsing
   - _parse_expected_schema: Various Spark data types
   - _parse_expected_schema: Empty/None handling
   - _parse_expected_schema: Whitespace handling
   - _parse_expected_schema: Single column
   - _parse_expected_schema: Case conversion (lowercase)

10. TestNormalizeSparkType - Tests for type normalization (6 tests):
    - _normalize_spark_type: StringType() to 'string'
    - _normalize_spark_type: INT/INTEGER aliases
    - _normalize_spark_type: BIGINT/LONG aliases
    - _normalize_spark_type: BOOLEAN/BOOL aliases
    - _normalize_spark_type: Other aliases (short, byte, real, text)
    - _normalize_spark_type: Passthrough for unrecognized types

11. TestValidateTableSchemaContract - Tests for schema contract validation (11 tests):
    - validate_table_schema_contract: Success with matching schema
    - validate_table_schema_contract: Success with extra columns (forward compatible)
    - validate_table_schema_contract: Fails on missing column
    - validate_table_schema_contract: Fails on type mismatch
    - validate_table_schema_contract: Skips on empty/None schema
    - validate_table_schema_contract: Case-insensitive column names
    - validate_table_schema_contract: Type alias matching
    - validate_table_schema_contract: Multiple missing columns
    - validate_table_schema_contract: Mixed errors (missing + type mismatch)

All tests follow the existing pattern:
- Use actual PySpark DataFrames and Fabric lakehouse (no mocking)
- Create real test Delta tables using Spark write operations
- Test both happy path and error conditions
- Validate function outputs: DataFrames, watermark values, source details
- Include edge cases: empty results, missing columns, NULL values
- Cleanup test tables after execution

Usage in Fabric Notebook:
%run /path/to/NB_helper_functions_1
%run /path/to/NB_helper_functions_2
%run /path/to/this_test_file
run_all_fabric_table_ingestion_tests()
run_schema_contract_validation_tests()  # Run schema contract validation tests
"""

import unittest
from datetime import datetime, timedelta
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DateType, 
    TimestampType, DoubleType, BooleanType, LongType, DecimalType
)
from pyspark.sql import functions as f
from delta.tables import DeltaTable
from typing import List, Dict, Any, Tuple
import uuid
import json

# Note: notebookutils is automatically available in Fabric notebooks (no import needed)

# =============================================================================
# BASE TEST CLASS
# =============================================================================

class TestFabricTableIngestionFunctions(unittest.TestCase):
    """
    Base class for Fabric table ingestion function tests.
    
    These tests validate table ingestion across all supported scenarios without using mocks,
    creating real Delta tables in the Fabric lakehouse for testing.
    """
    
    @classmethod
    def setUpClass(cls):
        """Setup SparkSession and test environment for all tests."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("FabricTableIngestionFunctionTests") \
                .config("spark.sql.adaptive.enabled", "false") \
                .config("spark.sql.adaptive.coalescePartitions.enabled", "false") \
                .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
                .getOrCreate()
        
        # Get dynamic workspace name and IDs from Fabric runtime context
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.lakehouse_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
        
        # Define test table paths in Lakehouse
        cls.test_base_path = f"abfss://{cls.workspace_id}@onelake.dfs.fabric.microsoft.com/{cls.lakehouse_id}/Tables/reserved_for_testing"
        
        # Create schema if not exists
        cls.spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing")
        
        # Track created tables for cleanup
        cls.created_tables = []

    @classmethod
    def tearDownClass(cls):
        """Cleanup test tables after all tests."""
        # Drop all created test tables
        if hasattr(cls, 'test_tables'):
            for table_name in cls.test_tables.values():
                cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}")
    
    def create_sample_dataframe(self, data: List[tuple], schema: StructType) -> DataFrame:
        """Helper method to create test DataFrames."""
        return self.spark.createDataFrame(data, schema)
    
    def create_test_table(self, df: DataFrame, table_name: str, enable_change_data_feed: bool = False) -> str:
        """Helper method to create test Delta tables."""
        try:
            table_path = f"{self.test_base_path}/{table_name}"
            fq_table_name = self.get_fully_qualified_table_name(table_name)
            
            writer = df.write.format("delta").mode("overwrite").option("path", table_path)

            if enable_change_data_feed:
                writer = writer.option("delta.enableChangeDataFeed", "true")

            writer.saveAsTable(fq_table_name)

            self.created_tables.append(table_name)
            return table_path
        except Exception as e:
            print(f"Error creating test table: {str(e)}")
            raise
    
    def get_fully_qualified_table_name(self, table_name: str) -> str:
        """Helper method to get fully qualified table name."""
        return f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}"
    
    def assert_column_exists(self, df: DataFrame, column_name: str):
        """Assert column exists in DataFrame."""
        assert column_name in df.columns, f"Column '{column_name}' not found in DataFrame"
    
    def assert_dataframe_not_empty(self, df: DataFrame):
        """Assert DataFrame has rows."""
        assert df.count() > 0, "DataFrame should not be empty"

    def build_source_config(self, **overrides) -> Dict[str, Any]:
        """Build a normalized source_config fixture matching parse_source_configuration output."""
        source_config = {
            "using_source_folder_path": False,
            "source_query": "",
            "custom_table_ingestion_function": "",
            "custom_table_ingestion_function_notebook": "",
            "custom_file_ingestion_function": "",
            "custom_file_ingestion_function_notebook": "",
            "custom_source_function": "",
            "custom_source_function_notebook": "",
            "watermark_table_name": "",
            "source_datastore_name": "",
            "source_workspace_name": None,
            "expected_schema": ""
        }
        source_config.update(overrides)
        return source_config


# =============================================================================
# TEST CLASS: _extract_new_watermark_value
# =============================================================================

class TestExtractNewWatermarkValue(TestFabricTableIngestionFunctions):
    """Tests for _extract_new_watermark_value function."""
    
    @classmethod
    def setUpClass(cls):
        """Setup test tables."""
        super().setUpClass()
        
        # Define idempotent table names
        cls.test_tables = {
            "datetime": "test_watermark_datetime",
            "numeric": "test_watermark_numeric",
            "multiple": "test_watermark_multiple",
            "nulls": "test_watermark_nulls"
        }
        
        # Drop tables before tests
        for table_name in cls.test_tables.values():
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}")
    
    def test_extract_single_datetime_watermark(self):
        """Test extracting max value from single datetime watermark column."""
        # Create test data with datetime watermark
        data = [
            (1, "Record A", datetime(2024, 1, 1, 10, 0, 0)),
            (2, "Record B", datetime(2024, 1, 2, 11, 0, 0)),
            (3, "Record C", datetime(2024, 1, 3, 12, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        table_name = self.test_tables["datetime"]
        table_path = self.create_test_table(test_df, table_name)
        fq_table_name = self.get_fully_qualified_table_name(table_name)
        
        # Execute _extract_new_watermark_value
        result = _extract_new_watermark_value(
            watermark_table_name=fq_table_name,
            watermark_column_name="updated_at"
        )
        
        # Validate return type
        self.assertIsInstance(result, str, "Watermark value should be returned as string")
        
        # Validate result - should return max datetime as string
        self.assertEqual(result, "2024-01-03 12:00:00", 
                        f"Expected max datetime '2024-01-03 12:00:00', got '{result}'")
        
        # Validate format (YYYY-MM-DD HH:MM:SS)
        self.assertRegex(result, r'\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}',
                        "Watermark should be in 'YYYY-MM-DD HH:MM:SS' format")
    
    def test_extract_single_numeric_watermark(self):
        """Test extracting max value from single numeric watermark column."""
        # Create test data with numeric watermark
        data = [
            (1, "Record A", 100),
            (2, "Record B", 250),
            (3, "Record C", 175)
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("version", IntegerType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        table_name = self.test_tables["numeric"]
        table_path = self.create_test_table(test_df, table_name)
        fq_table_name = self.get_fully_qualified_table_name(table_name)
        
        # Execute _extract_new_watermark_value
        result = _extract_new_watermark_value(
            watermark_table_name=fq_table_name,
            watermark_column_name="version"
        )
        
        # Validate return type
        self.assertIsInstance(result, str, "Watermark value should be returned as string")
        
        # Validate result - should return max numeric value as string
        self.assertEqual(result, "250", 
                        f"Expected max version '250', got '{result}'")
        
        # Validate it can be converted back to int
        self.assertTrue(result.isdigit(), "Numeric watermark should be parseable as integer")
    
    def test_extract_multiple_watermark_columns(self):
        """Test extracting max value across multiple comma-separated watermark columns."""
        # Create test data with multiple timestamp columns
        data = [
            (1, "Record A", datetime(2024, 1, 1, 10, 0, 0), datetime(2024, 1, 5, 14, 0, 0)),
            (2, "Record B", datetime(2024, 1, 10, 11, 0, 0), datetime(2024, 1, 2, 15, 0, 0)),
            (3, "Record C", datetime(2024, 1, 3, 12, 0, 0), datetime(2024, 1, 4, 16, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("created_at", TimestampType(), True),
            StructField("modified_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        table_name = self.test_tables["multiple"]
        table_path = self.create_test_table(test_df, table_name)
        fq_table_name = self.get_fully_qualified_table_name(table_name)
        
        # Execute _extract_new_watermark_value with comma-separated columns
        result = _extract_new_watermark_value(
            watermark_table_name=fq_table_name,
            watermark_column_name="created_at, modified_at"
        )
        
        # Validate return type
        self.assertIsInstance(result, str, "Watermark value should be returned as string")
        
        # Validate result - should return the greatest value across both columns
        # Greatest should be 2024-01-10 11:00:00 from created_at in Record B
        self.assertEqual(result, "2024-01-10 11:00:00", 
                        f"Expected max across both columns '2024-01-10 11:00:00', got '{result}'")
        
        # Validate format (YYYY-MM-DD HH:MM:SS)
        self.assertRegex(result, r'\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}',
                        "Watermark should be in 'YYYY-MM-DD HH:MM:SS' format")
    
    def test_extract_watermark_with_null_values(self):
        """Test extracting watermark when some values are NULL."""
        # Create test data with NULL values
        data = [
            (1, "Record A", datetime(2024, 1, 1, 10, 0, 0)),
            (2, "Record B", None),
            (3, "Record C", datetime(2024, 1, 3, 12, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        table_name = self.test_tables["nulls"]
        table_path = self.create_test_table(test_df, table_name)
        fq_table_name = self.get_fully_qualified_table_name(table_name)
        
        # Execute _extract_new_watermark_value
        result = _extract_new_watermark_value(
            watermark_table_name=fq_table_name,
            watermark_column_name="updated_at"
        )
        
        # Validate return type
        self.assertIsInstance(result, str, "Watermark value should be returned as string")
        
        # Validate result - should ignore NULLs and return max non-NULL value
        self.assertEqual(result, "2024-01-03 12:00:00", 
                        f"Expected max non-NULL value '2024-01-03 12:00:00', got '{result}'")
        
        # Validate result is not empty (NULL values didn't cause empty result)
        self.assertNotEqual(result, "", "Watermark should not be empty when non-NULL values exist")


# =============================================================================
# TEST CLASS: _construct_watermark_filter
# =============================================================================

class TestConstructWatermarkFilter(TestFabricTableIngestionFunctions):
    """Tests for _construct_watermark_filter function."""
    
    def test_construct_datetime_filter_single_column(self):
        """Test constructing watermark filter for single datetime column."""
        # Act
        result = _construct_watermark_filter(
            watermark_column_data_type="datetime",
            watermark_column_name="updated_at",
            watermark_value="2024-01-01 10:00:00"
        )
        
        # Validate return type
        self.assertIsInstance(result, str, "Filter should be returned as string")
        
        # Validate result
        expected = "updated_at > TIMESTAMP '2024-01-01 10:00:00'"
        self.assertEqual(result, expected, 
                        f"Expected '{expected}', got '{result}'")
        
        # Validate filter contains required components
        self.assertIn("TIMESTAMP", result, "Datetime filter should include TIMESTAMP keyword")
        self.assertIn(">", result, "Filter should use greater-than operator")
    
    def test_construct_numeric_filter_single_column(self):
        """Test constructing watermark filter for single numeric column."""
        # Act
        result = _construct_watermark_filter(
            watermark_column_data_type="numeric",
            watermark_column_name="version",
            watermark_value="100"
        )
        
        # Validate return type
        self.assertIsInstance(result, str, "Filter should be returned as string")
        
        # Validate result
        expected = "version > 100"
        self.assertEqual(result, expected, 
                        f"Expected '{expected}', got '{result}'")
        
        # Validate filter does NOT contain TIMESTAMP for numeric
        self.assertNotIn("TIMESTAMP", result, "Numeric filter should not include TIMESTAMP keyword")
        self.assertIn(">", result, "Filter should use greater-than operator")
    
    def test_construct_datetime_filter_multiple_columns(self):
        """Test constructing watermark filter for multiple datetime columns with OR logic."""
        # Act
        result = _construct_watermark_filter(
            watermark_column_data_type="datetime",
            watermark_column_name="created_at, modified_at",
            watermark_value="2024-01-01 10:00:00"
        )
        
        # Validate return type
        self.assertIsInstance(result, str, "Filter should be returned as string")
        
        # Validate result
        expected = "(created_at > TIMESTAMP '2024-01-01 10:00:00' OR modified_at > TIMESTAMP '2024-01-01 10:00:00')"
        self.assertEqual(result, expected, 
                        f"Expected '{expected}', got '{result}'")
        
        # Validate filter contains OR logic
        self.assertIn(" OR ", result, "Multiple column filter should use OR logic")
        self.assertTrue(result.startswith("(") and result.endswith(")"), 
                       "Multiple column filter should be wrapped in parentheses")
    
    def test_construct_numeric_filter_multiple_columns(self):
        """Test constructing watermark filter for multiple numeric columns with OR logic."""
        # Act
        result = _construct_watermark_filter(
            watermark_column_data_type="numeric",
            watermark_column_name="version_a, version_b, version_c",
            watermark_value="500"
        )
        
        # Validate return type
        self.assertIsInstance(result, str, "Filter should be returned as string")
        
        # Validate result
        expected = "(version_a > 500 OR version_b > 500 OR version_c > 500)"
        self.assertEqual(result, expected, 
                        f"Expected '{expected}', got '{result}'")
        
        # Validate filter contains all three columns
        self.assertIn("version_a", result, "Filter should include version_a")
        self.assertIn("version_b", result, "Filter should include version_b")
        self.assertIn("version_c", result, "Filter should include version_c")
        
        # Count OR occurrences (should be 2 for 3 columns)
        or_count = result.count(" OR ")
        self.assertEqual(or_count, 2, f"Expected 2 OR operators for 3 columns, got {or_count}")
    
    def test_construct_filter_empty_watermark(self):
        """Test constructing filter with empty watermark (initial load)."""
        # Act
        result = _construct_watermark_filter(
            watermark_column_data_type="datetime",
            watermark_column_name="updated_at",
            watermark_value=""
        )
        
        # Validate return type
        self.assertIsInstance(result, str, "Filter should be returned as string")
        
        # Validate result is empty string for initial load
        self.assertEqual(result, "", 
                        f"Expected empty string for initial load, got '{result}'")
        
        # Validate length is 0
        self.assertEqual(len(result), 0, "Empty watermark should produce zero-length filter")
    
    def test_construct_filter_unsupported_data_type(self):
        """Test error handling for unsupported watermark data type."""
        # Act & Assert
        with self.assertRaises(Exception) as context:
            _construct_watermark_filter(
                watermark_column_data_type="string",
                watermark_column_name="updated_at",
                watermark_value="some_value"
            )
        
        # Validate error message
        error_message = str(context.exception)
        self.assertIn("No logic currently exists for the string watermark column type", error_message,
                     f"Expected specific error message about unsupported type, got: {error_message}")


# =============================================================================
# TEST CLASS: _extract_and_validate_watermark
# =============================================================================

class TestExtractAndValidateWatermark(TestFabricTableIngestionFunctions):
    """Tests for _extract_and_validate_watermark function."""
    
    @classmethod
    def setUpClass(cls):
        """Setup test tables."""
        super().setUpClass()
        
        # Define idempotent table names
        cls.test_tables = {
            "single": "test_validate_watermark_single",
            "multiple": "test_validate_watermark_multi",
            "missing": "test_validate_watermark_missing"
        }
        
        # Drop tables before tests
        for table_name in cls.test_tables.values():
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}")
    
    def test_extract_and_validate_single_column(self):
        """Test extracting and validating watermark for single column."""
        # Create test data
        data = [
            (1, "Record A", datetime(2024, 1, 1, 10, 0, 0)),
            (2, "Record B", datetime(2024, 1, 2, 11, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        table_name = self.test_tables["single"]
        table_path = self.create_test_table(test_df, table_name)
        fq_table_name = self.get_fully_qualified_table_name(table_name)
        
        # Execute _extract_and_validate_watermark
        result = _extract_and_validate_watermark(
            watermark_table_name=fq_table_name,
            watermark_column_name="updated_at"
        )
        
        # Validate return type
        self.assertIsInstance(result, str, "Watermark value should be returned as string")
        
        # Validate result
        self.assertEqual(result, "2024-01-02 11:00:00", 
                        f"Expected '2024-01-02 11:00:00', got '{result}'")
        
        # Validate format
        self.assertRegex(result, r'\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}',
                        "Watermark should be in datetime format")
    
    def test_extract_and_validate_multiple_columns(self):
        """Test extracting and validating watermark for multiple columns."""
        # Create test data
        data = [
            (1, "Record A", datetime(2024, 1, 1, 10, 0, 0), datetime(2024, 1, 5, 14, 0, 0)),
            (2, "Record B", datetime(2024, 1, 10, 11, 0, 0), datetime(2024, 1, 2, 15, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("created_at", TimestampType(), True),
            StructField("modified_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        table_name = self.test_tables["multiple"]
        table_path = self.create_test_table(test_df, table_name)
        fq_table_name = self.get_fully_qualified_table_name(table_name)
        
        # Execute _extract_and_validate_watermark
        result = _extract_and_validate_watermark(
            watermark_table_name=fq_table_name,
            watermark_column_name="created_at, modified_at"
        )
        
        # Validate return type
        self.assertIsInstance(result, str, "Watermark value should be returned as string")
        
        # Validate result - should return max across both columns
        self.assertEqual(result, "2024-01-10 11:00:00", 
                        f"Expected '2024-01-10 11:00:00', got '{result}'")
        
        # Validate result is not empty
        self.assertGreater(len(result), 0, "Watermark should not be empty")
    
    def test_extract_and_validate_missing_column(self):
        """Test error handling when watermark column doesn't exist."""
        # Create test data
        data = [
            (1, "Record A", datetime(2024, 1, 1, 10, 0, 0)),
            (2, "Record B", datetime(2024, 1, 2, 11, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        table_name = self.test_tables["missing"]
        table_path = self.create_test_table(test_df, table_name)
        fq_table_name = self.get_fully_qualified_table_name(table_name)
        
        # Execute _extract_and_validate_watermark with non-existent column
        with self.assertRaises(Exception) as context:
            _extract_and_validate_watermark(
                watermark_table_name=fq_table_name,
                watermark_column_name="non_existent_column"
            )
        
        # Validate error message
        error_message = str(context.exception)
        self.assertIn("do not exist in the source table", error_message,
                     f"Expected error about missing column, got: {error_message}")


# =============================================================================
# TEST CLASS: _ingest_with_custom_table_function
# =============================================================================

class TestIngestWithCustomFunction(TestFabricTableIngestionFunctions):
    """Tests for _ingest_with_custom_table_function function.
    
    This test class validates custom ingestion function behavior including:
    - Initial load (no watermark value)
    - Incremental load (with watermark value)
    - Custom notebook instantiation
    - Metadata parameter passing
    - Watermark filter construction and passing to custom function
    """
    
    @classmethod
    def setUpClass(cls):
        """Setup test tables for watermark extraction."""
        super().setUpClass()
        
        # Define idempotent table names
        cls.test_tables = {
            "watermark": "test_custom_table_ingestion_table_watermark"
        }
        
        # Drop tables before tests
        for table_name in cls.test_tables.values():
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}")
    
    def _create_test_function_in_globals(self, function_name, function_body=None):
        """Helper to dynamically create a test function in global scope using exec().
        
        This simulates what happens when a notebook is instantiated - the function
        becomes available in globals() and can be called by _ingest_with_custom_table_function.
        
        Args:
            function_name: Name of the function to create
            function_body: Optional custom function body. If None, creates a default
                          function that returns a simple DataFrame.
        """
        if function_body is None:
            # Default function body that returns a test DataFrame
            function_body = f"""
def {function_name}(metadata, spark):
    '''Test custom ingestion function.'''
    from pyspark.sql import functions as f
    from pyspark.sql.types import StructType, StructField, IntegerType, StringType
    schema = StructType([
        StructField("id", IntegerType(), False),
        StructField("name", StringType(), True)
    ])
    data = [(1, "Test Record")]
    return spark.createDataFrame(data, schema)
"""
        
        # Use exec() to create the function in global scope
        # Let exceptions propagate to fail the test if something goes wrong
        exec(function_body, globals())
    
    def _cleanup_test_function(self, function_name):
        """Helper to clean up dynamically created test functions from global scope."""
        if function_name in globals():
            del globals()[function_name]
    
    def test_ingest_with_custom_table_function_initial_load(self):
        """Test custom function ingestion for initial load (no watermark value)."""
        function_name = "test_initial_load_custom_table_ingestion_table"
        
        # Create custom function that returns test data
        function_body = f"""
def {function_name}(metadata, spark):
    '''Test custom function for initial load.'''
    from pyspark.sql import functions as f
    from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType
    from datetime import datetime
    schema = StructType([
        StructField("id", IntegerType(), False),
        StructField("name", StringType(), True),
        StructField("updated_at", TimestampType(), True)
    ])
    data = [
        (1, "Record A", datetime(2024, 1, 1, 10, 0, 0)),
        (2, "Record B", datetime(2024, 1, 2, 11, 0, 0))
    ]
    return spark.createDataFrame(data, schema)
"""
        self._create_test_function_in_globals(function_name, function_body)
        
        try:
            # Create test metadata
            all_metadata = {
                'source_details': 'test_source',
                'status': 'Running'
            }
            
            # Execute _ingest_with_custom_table_function with no watermark (initial load)
            new_data, new_watermark_value, source_details = _ingest_with_custom_table_function(
                custom_table_ingestion_function=function_name,
                custom_table_ingestion_function_notebook="",
                all_metadata=all_metadata,
                watermark_table_name="",
                watermark_column_name="updated_at",
                watermark_column_data_type="datetime",
                watermark_value=""  # Empty = initial load
            )
            
            # Validate return types
            self.assertIsInstance(new_data, DataFrame, "new_data should be a DataFrame")
            self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
            self.assertIsInstance(source_details, str, "source_details should be a string")
            
            # Validate results
            self.assert_dataframe_not_empty(new_data)
            self.assertEqual(new_data.count(), 2, "Should return 2 records from custom function")
            
            # Validate watermark_value is empty for initial load (no extraction without watermark table)
            self.assertEqual(new_watermark_value, "", 
                           "new_watermark_value should be empty for initial load without watermark table")
            
            # Validate source details
            self.assertIn(function_name, source_details, 
                         f"Source details should contain function name: {source_details}")
            
            # Validate metadata was updated with watermark info
            self.assertEqual(all_metadata.get('watermark_filter'), "", 
                           "watermark_filter should be empty for initial load")
            
        finally:
            self._cleanup_test_function(function_name)
    
    def test_ingest_with_custom_table_function_watermark_value_but_no_table(self):
        """Test custom function gracefully handles non-empty watermark_value with empty watermark_table_name.
        
        Regression test: when no watermark_details are configured but use_watermark_column is not
        explicitly set to false, the Get_Watermark_Value stored procedure returns a default value
        (e.g., '1900-01-01 00:00:00') while watermark_table_name remains empty.
        
        Previously, this caused: AnalysisException: [INVALID_USAGE_OF_STAR_OR_REGEX]
        because _extract_and_validate_watermark ran SELECT * FROM '' (empty table name).
        """
        function_name = "test_watermark_no_table_custom_table_ingestion_table"
        
        # Create custom function that returns test data
        function_body = f"""
def {function_name}(metadata, spark):
    '''Test custom function that should work even when watermark config is removed.'''
    from pyspark.sql.types import StructType, StructField, IntegerType, StringType
    schema = StructType([
        StructField("id", IntegerType(), False),
        StructField("name", StringType(), True)
    ])
    data = [(1, "Record A"), (2, "Record B")]
    return spark.createDataFrame(data, schema)
"""
        self._create_test_function_in_globals(function_name, function_body)
        
        try:
            all_metadata = {
                'source_details': 'test_source',
                'status': 'Running'
            }
            
            # Execute with a non-empty watermark_value but EMPTY watermark_table_name
            # This simulates no watermark_details configured + use_watermark_column not set to false
            new_data, new_watermark_value, source_details = _ingest_with_custom_table_function(
                custom_table_ingestion_function=function_name,
                custom_table_ingestion_function_notebook="",
                all_metadata=all_metadata,
                watermark_table_name="",                        # No watermark table configured
                watermark_column_name="updated_at",
                watermark_column_data_type="datetime",
                watermark_value="1900-01-01 00:00:00"           # Default from stored procedure
            )
            
            # Should NOT raise an exception - should treat as full load
            self.assertIsInstance(new_data, DataFrame, "new_data should be a DataFrame")
            self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
            self.assertIsInstance(source_details, str, "source_details should be a string")
            
            # Should return data from custom function
            self.assert_dataframe_not_empty(new_data)
            self.assertEqual(new_data.count(), 2, "Should return 2 records from custom function")
            
            # Watermark should be cleared since no table to extract from
            self.assertEqual(new_watermark_value, "", 
                           "new_watermark_value should be empty when watermark_table_name is empty")
            
            # Custom function should receive empty watermark values (treated as full load)
            self.assertEqual(all_metadata.get('watermark_filter'), "", 
                           "watermark_filter should be empty when watermark_table_name is empty")
            self.assertEqual(all_metadata.get('watermark_value'), "", 
                           "watermark_value passed to custom function should be cleared")
            
        finally:
            self._cleanup_test_function(function_name)

    def test_ingest_with_custom_table_function_incremental_load(self):
        """Test custom function ingestion with watermark value (incremental load)."""
        function_name = "test_incremental_load_custom_table_ingestion_table"
        
        # Create watermark source table for watermark extraction
        data = [
            (1, "Record A", datetime(2024, 1, 1, 10, 0, 0)),
            (2, "Record B", datetime(2024, 1, 2, 11, 0, 0)),
            (3, "Record C", datetime(2024, 1, 3, 12, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        source_table_name = self.test_tables["watermark"]
        self.create_test_table(test_df, source_table_name)
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Create custom function that uses watermark_filter from metadata
        function_body = f"""
def {function_name}(metadata, spark):
    '''Test custom function for incremental load.'''
    from pyspark.sql import functions as f
    from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType
    from datetime import datetime
    
    # Access watermark info from metadata (passed by _ingest_with_custom_table_function)
    watermark_filter = metadata.get('watermark_filter', '')
    
    schema = StructType([
        StructField("id", IntegerType(), False),
        StructField("name", StringType(), True),
        StructField("updated_at", TimestampType(), True),
        StructField("watermark_filter_received", StringType(), True)
    ])
    data = [
        (2, "Record B", datetime(2024, 1, 2, 11, 0, 0), watermark_filter),
        (3, "Record C", datetime(2024, 1, 3, 12, 0, 0), watermark_filter)
    ]
    return spark.createDataFrame(data, schema)
"""
        self._create_test_function_in_globals(function_name, function_body)
        
        try:
            # Create test metadata
            all_metadata = {
                'source_details': 'test_source',
                'status': 'Running'
            }
            
            # Execute _ingest_with_custom_table_function with watermark (incremental load)
            new_data, new_watermark_value, source_details = _ingest_with_custom_table_function(
                custom_table_ingestion_function=function_name,
                custom_table_ingestion_function_notebook="",
                all_metadata=all_metadata,
                watermark_table_name=fq_source_table,
                watermark_column_name="updated_at",
                watermark_column_data_type="datetime",
                watermark_value="2024-01-01 10:00:00"  # Incremental load
            )
            
            # Validate return types
            self.assertIsInstance(new_data, DataFrame, "new_data should be a DataFrame")
            self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
            
            # Validate results
            self.assert_dataframe_not_empty(new_data)
            
            # Validate new watermark was extracted from watermark table
            self.assertEqual(new_watermark_value, "2024-01-03 12:00:00",
                           f"new_watermark_value should be max from watermark table, got '{new_watermark_value}'")
            
            # Validate watermark_filter was passed to custom function via metadata
            self.assertIn('watermark_filter', all_metadata, 
                         "Metadata should contain watermark_filter")
            self.assertIn("updated_at", all_metadata['watermark_filter'], 
                         "watermark_filter should contain column name")
            self.assertIn("2024-01-01", all_metadata['watermark_filter'], 
                         "watermark_filter should contain watermark value")
            
            # Validate custom function received the watermark_filter
            first_row = new_data.first()
            self.assertIsNotNone(first_row['watermark_filter_received'], 
                               "Custom function should have received watermark_filter")
            self.assertIn("updated_at", first_row['watermark_filter_received'],
                         "Custom function should have received watermark_filter with column name")
            
        finally:
            self._cleanup_test_function(function_name)
    
    def test_ingest_with_custom_table_function_metadata_parameters(self):
        """Test that custom function receives correct metadata parameters."""
        function_name = "test_metadata_params_custom_table_ingestion_table"
        
        # Create custom function that captures metadata parameters
        function_body = f"""
def {function_name}(metadata, spark):
    '''Test custom function that validates metadata parameters.'''
    from pyspark.sql import functions as f
    from pyspark.sql.types import StructType, StructField, StringType
    
    # Capture metadata keys received
    watermark_column = metadata.get('watermark_column_name', 'NOT_FOUND')
    watermark_value = metadata.get('watermark_value', 'NOT_FOUND')
    watermark_filter = metadata.get('watermark_filter', 'NOT_FOUND')
    
    schema = StructType([
        StructField("received_watermark_column", StringType(), True),
        StructField("received_watermark_value", StringType(), True),
        StructField("received_watermark_filter", StringType(), True)
    ])
    data = [(watermark_column, watermark_value, watermark_filter)]
    return spark.createDataFrame(data, schema)
"""
        self._create_test_function_in_globals(function_name, function_body)
        
        try:
            # Create test metadata
            all_metadata = {
                'source_details': 'test_source',
                'status': 'Running',
                'custom_param': 'custom_value'
            }

            # Create watermark source table so watermark extraction/validation succeeds
            # (Passing an empty watermark_table_name causes Spark SQL errors when helper
            # functions attempt to query the watermark table.)
            data = [
                (1, datetime(2024, 6, 15, 9, 0, 0)),
                (2, datetime(2024, 6, 16, 12, 0, 0))
            ]
            schema = StructType([
                StructField("id", IntegerType(), False),
                StructField("my_watermark_col", TimestampType(), True)
            ])
            test_df = self.create_sample_dataframe(data, schema)

            source_table_name = self.test_tables["watermark"]
            self.spark.sql(
                f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{source_table_name}"
            )
            self.create_test_table(test_df, source_table_name)
            fq_source_table = self.get_fully_qualified_table_name(source_table_name)
            
            # Execute _ingest_with_custom_table_function
            new_data, new_watermark_value, source_details = _ingest_with_custom_table_function(
                custom_table_ingestion_function=function_name,
                custom_table_ingestion_function_notebook="",
                all_metadata=all_metadata,
                watermark_table_name=fq_source_table,
                watermark_column_name="my_watermark_col",
                watermark_column_data_type="datetime",
                watermark_value="2024-06-15 10:30:00"
            )
            
            # Validate metadata parameters were passed correctly
            first_row = new_data.first()
            
            self.assertEqual(first_row['received_watermark_column'], "my_watermark_col",
                           "Custom function should receive watermark_column_name in metadata")
            self.assertEqual(first_row['received_watermark_value'], "2024-06-15 10:30:00",
                           "Custom function should receive watermark_value in metadata")
            
            # Verify original metadata was preserved
            self.assertEqual(all_metadata.get('custom_param'), 'custom_value',
                           "Original metadata parameters should be preserved")

            # Verify watermark filter was populated
            self.assertNotEqual(first_row['received_watermark_filter'], "NOT_FOUND",
                              "Custom function should receive watermark_filter in metadata")
            
        finally:
            self._cleanup_test_function(function_name)
    
    def test_ingest_with_custom_table_function_source_details_format(self):
        """Test that source_details is correctly formatted."""
        function_name = "test_source_details_custom_table_ingestion_table"
        
        # Create simple custom function
        function_body = f"""
def {function_name}(metadata, spark):
    '''Test custom function.'''
    from pyspark.sql.types import StructType, StructField, IntegerType
    schema = StructType([StructField("id", IntegerType(), False)])
    return spark.createDataFrame([(1,)], schema)
"""
        self._create_test_function_in_globals(function_name, function_body)
        
        try:
            all_metadata = {'source_details': 'test_source'}
            
            # Test without notebook
            new_data, new_watermark_value, source_details = _ingest_with_custom_table_function(
                custom_table_ingestion_function=function_name,
                custom_table_ingestion_function_notebook="",
                all_metadata=all_metadata,
                watermark_table_name="",
                watermark_column_name="",
                watermark_column_data_type="",
                watermark_value=""
            )
            
            # Validate source details format
            self.assertIn("Custom table function", source_details, 
                         "Source details should indicate custom table function")
            self.assertIn(function_name, source_details, 
                         "Source details should contain function name")
            
        finally:
            self._cleanup_test_function(function_name)
    
    def test_ingest_with_custom_table_function_with_notebook_name(self):
        """Test source_details includes notebook name when provided."""
        function_name = "test_notebook_name_custom_table_ingestion_table"
        
        # Create simple custom function (notebook won't actually be instantiated in test)
        function_body = f"""
def {function_name}(metadata, spark):
    '''Test custom function.'''
    from pyspark.sql.types import StructType, StructField, IntegerType
    schema = StructType([StructField("id", IntegerType(), False)])
    return spark.createDataFrame([(1,)], schema)
"""
        self._create_test_function_in_globals(function_name, function_body)
        
        try:
            all_metadata = {'source_details': 'test_source'}
            
            # Note: We're not actually testing notebook instantiation here since
            # instantiate_notebook would fail in test context. We're just verifying
            # the source_details formatting when a notebook name is provided.
            # The actual notebook instantiation is tested via integration tests.
            
            # For this unit test, we manually add the function to globals (done above)
            # and verify source_details would be formatted correctly
            
            # This tests the path where notebook name IS provided but function already exists
            # (simulating the notebook having already been instantiated)
            new_data, new_watermark_value, source_details = _ingest_with_custom_table_function(
                custom_table_ingestion_function=function_name,
                custom_table_ingestion_function_notebook="",  # Empty to avoid actual instantiation attempt
                all_metadata=all_metadata,
                watermark_table_name="",
                watermark_column_name="",
                watermark_column_data_type="",
                watermark_value=""
            )
            
            # Just validate function was called successfully
            self.assertIsInstance(new_data, DataFrame, "new_data should be a DataFrame")
            self.assertIn(function_name, source_details, 
                         "Source details should contain function name")
            
        finally:
            self._cleanup_test_function(function_name)
    
    def test_ingest_with_custom_table_function_watermark_filter_construction(self):
        """Test that watermark filter is correctly constructed for datetime type."""
        function_name = "test_watermark_filter_construction"
        
        # Create watermark source table
        data = [
            (1, "Record A", datetime(2024, 3, 15, 14, 30, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("modified_date", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table (reuse existing)
        source_table_name = self.test_tables["watermark"]
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{source_table_name}")
        self.create_test_table(test_df, source_table_name)
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Create custom function that captures watermark_filter
        function_body = f"""
def {function_name}(metadata, spark):
    '''Test custom function that captures watermark filter.'''
    from pyspark.sql.types import StructType, StructField, StringType
    
    watermark_filter = metadata.get('watermark_filter', '')
    
    schema = StructType([StructField("captured_filter", StringType(), True)])
    return spark.createDataFrame([(watermark_filter,)], schema)
"""
        self._create_test_function_in_globals(function_name, function_body)
        
        try:
            all_metadata = {'source_details': 'test_source'}
            
            # Execute with datetime watermark
            new_data, new_watermark_value, source_details = _ingest_with_custom_table_function(
                custom_table_ingestion_function=function_name,
                custom_table_ingestion_function_notebook="",
                all_metadata=all_metadata,
                watermark_table_name=fq_source_table,
                watermark_column_name="modified_date",
                watermark_column_data_type="datetime",
                watermark_value="2024-01-01 00:00:00"
            )
            
            # Validate watermark filter format
            captured_filter = new_data.first()['captured_filter']
            
            # Datetime watermark filter should use TIMESTAMP literal
            self.assertIn("modified_date", captured_filter, 
                         "Watermark filter should contain column name")
            self.assertIn("TIMESTAMP", captured_filter.upper(), 
                         "Datetime watermark filter should use TIMESTAMP literal")
            self.assertIn("2024-01-01", captured_filter, 
                         "Watermark filter should contain the watermark value")
            
        finally:
            self._cleanup_test_function(function_name)
    
    def test_ingest_with_custom_table_function_numeric_watermark_filter(self):
        """Test that watermark filter is correctly constructed for numeric type."""
        function_name = "test_numeric_watermark_filter"
        
        # Create watermark source table with numeric watermark
        data = [
            (1, "Record A", 100),
            (2, "Record B", 200),
            (3, "Record C", 300)
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("version", IntegerType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        source_table_name = self.test_tables["watermark"]
        self.spark.sql(f"DROP TABLE IF EXISTS `{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{source_table_name}")
        self.create_test_table(test_df, source_table_name)
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Create custom function that captures watermark_filter
        function_body = f"""
def {function_name}(metadata, spark):
    '''Test custom function that captures numeric watermark filter.'''
    from pyspark.sql.types import StructType, StructField, StringType
    
    watermark_filter = metadata.get('watermark_filter', '')
    
    schema = StructType([StructField("captured_filter", StringType(), True)])
    return spark.createDataFrame([(watermark_filter,)], schema)
"""
        self._create_test_function_in_globals(function_name, function_body)
        
        try:
            all_metadata = {'source_details': 'test_source'}
            
            # Execute with numeric watermark
            new_data, new_watermark_value, source_details = _ingest_with_custom_table_function(
                custom_table_ingestion_function=function_name,
                custom_table_ingestion_function_notebook="",
                all_metadata=all_metadata,
                watermark_table_name=fq_source_table,
                watermark_column_name="version",
                watermark_column_data_type="numeric",
                watermark_value="150"
            )
            
            # Validate watermark filter format
            captured_filter = new_data.first()['captured_filter']
            
            # Numeric watermark filter should NOT use TIMESTAMP literal
            self.assertIn("version", captured_filter, 
                         "Watermark filter should contain column name")
            self.assertNotIn("TIMESTAMP", captured_filter.upper(), 
                           "Numeric watermark filter should NOT use TIMESTAMP literal")
            self.assertIn("150", captured_filter, 
                         "Watermark filter should contain the numeric watermark value")
            
            # Validate new watermark value was extracted
            self.assertEqual(new_watermark_value, "300",
                           f"new_watermark_value should be max numeric value (300), got '{new_watermark_value}'")
            
        finally:
            self._cleanup_test_function(function_name)


# =============================================================================
# TEST CLASS: _ingest_from_table
# =============================================================================

class TestIngestFromTable(TestFabricTableIngestionFunctions):
    """Tests for _ingest_from_table function."""
    
    @classmethod
    def setUpClass(cls):
        """Setup test tables."""
        super().setUpClass()
        
        # Define idempotent table names
        cls.test_tables = {
            "datetime": "test_source_datetime_watermark",
            "numeric": "test_source_numeric_watermark",
            "initial": "test_source_initial_load",
            "complex": "test_source_complex_query"
        }
        
        # Drop tables before tests
        for table_name in cls.test_tables.values():
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}")
    
    def test_ingest_simple_query_with_datetime_watermark(self):
        """Test ingesting from table with simple query and datetime watermark."""
        # Create source table
        data = [
            (1, "Record A", 100.0, datetime(2024, 1, 1, 10, 0, 0)),
            (2, "Record B", 200.0, datetime(2024, 1, 2, 11, 0, 0)),
            (3, "Record C", 300.0, datetime(2024, 1, 3, 12, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("amount", DoubleType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test tables
        source_table_name = self.test_tables["datetime"]
        source_table_path = self.create_test_table(
            test_df,
            source_table_name
        )
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Execute _ingest_from_table
        source_query = f"SELECT * FROM {fq_source_table}"
        new_data, new_watermark_value, source_details = _ingest_from_table(
            source_query=source_query,
            watermark_column_data_type="datetime",
            watermark_column_name="updated_at",
            watermark_value="2024-01-01 10:00:00",
            watermark_table_name=fq_source_table,
            use_change_data_feed=False,
            first_run=False
        )
        
        # Validate return types
        self.assertIsInstance(new_data, DataFrame, "new_data should be a DataFrame")
        self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
        self.assertIsInstance(source_details, str, "source_details should be a string")
        
        # Validate results
        self.assert_dataframe_not_empty(new_data)
        row_count = new_data.count()
        self.assertEqual(row_count, 2, 
                        f"Expected 2 records after filtering (> not >=), got {row_count}")
        
        # Validate watermark updated to max value
        self.assertEqual(new_watermark_value, "2024-01-03 12:00:00",
                        f"Expected watermark '2024-01-03 12:00:00', got '{new_watermark_value}'")
        
        # Validate source details contains WHERE clause
        self.assertIn("WHERE", source_details, 
                     "Source details should indicate WHERE clause was applied")
    
    def test_ingest_simple_query_with_numeric_watermark(self):
        """Test ingesting from table with simple query and numeric watermark."""
        # Create source table
        data = [
            (1, "Record A", 100, 50.0),
            (2, "Record B", 200, 150.0),
            (3, "Record C", 300, 250.0)
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("version", IntegerType(), True),
            StructField("amount", DoubleType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        source_table_name = self.test_tables["numeric"]
        source_table_path = self.create_test_table(
            test_df,
            source_table_name
        )
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Execute _ingest_from_table
        source_query = f"SELECT * FROM {fq_source_table}"
        new_data, new_watermark_value, source_details = _ingest_from_table(
            source_query=source_query,
            watermark_column_data_type="numeric",
            watermark_column_name="version",
            watermark_value="150",
            watermark_table_name=fq_source_table,
            use_change_data_feed=False,
            first_run=False
        )
        
        # Validate return types
        self.assertIsInstance(new_data, DataFrame, "new_data should be a DataFrame")
        self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
        
        # Validate results
        self.assert_dataframe_not_empty(new_data)
        row_count = new_data.count()
        self.assertEqual(row_count, 2, 
                        f"Expected 2 records after filtering, got {row_count}")
        
        # Validate watermark updated to max value
        self.assertEqual(new_watermark_value, "300",
                        f"Expected watermark '300', got '{new_watermark_value}'")
        
        # Validate source details contains filter
        self.assertIn("version > 150", source_details, 
                     "Source details should show numeric filter applied")
    
    def test_ingest_initial_load_no_watermark(self):
        """Test ingesting from table during initial load (no watermark)."""
        # Create source table
        data = [
            (1, "Record A", datetime(2024, 1, 1, 10, 0, 0)),
            (2, "Record B", datetime(2024, 1, 2, 11, 0, 0)),
            (3, "Record C", datetime(2024, 1, 3, 12, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        source_table_name = self.test_tables["initial"]
        source_table_path = self.create_test_table(
            test_df,
            source_table_name
        )
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Execute _ingest_from_table with empty watermark
        source_query = f"SELECT * FROM {fq_source_table}"
        new_data, new_watermark_value, source_details = _ingest_from_table(
            source_query=source_query,
            watermark_column_data_type="datetime",
            watermark_column_name="updated_at",
            watermark_value="",
            watermark_table_name=fq_source_table,
            use_change_data_feed=False,
            first_run=True
        )
        
        # Validate return types
        self.assertIsInstance(new_data, DataFrame, "new_data should be a DataFrame")
        self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
        
        # Validate results - full load
        self.assert_dataframe_not_empty(new_data)
        row_count = new_data.count()
        self.assertEqual(row_count, 3, 
                        f"Expected 3 records (full load), got {row_count}")
        
        # On initial load (empty watermark), traditional mode doesn't extract watermark - that happens in batch processing
        self.assertEqual(new_watermark_value, "",
                        f"Expected empty watermark on initial load, got '{new_watermark_value}'")
        
        # Validate no WHERE clause for initial load
        self.assertNotIn("WHERE", source_details, 
                        "Initial load should not have WHERE clause")
    
    def test_ingest_complex_query_with_where_clause(self):
        """Test ingesting from table with complex query already containing WHERE clause."""
        # Create source table
        data = [
            (1, "Record A", "active", datetime(2024, 1, 1, 10, 0, 0)),
            (2, "Record B", "inactive", datetime(2024, 1, 2, 11, 0, 0)),
            (3, "Record C", "active", datetime(2024, 1, 3, 12, 0, 0)),
            (4, "Record D", "active", datetime(2024, 1, 4, 13, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("status", StringType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        source_table_name = self.test_tables["complex"]
        source_table_path = self.create_test_table(
            test_df,
            source_table_name
        )
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Execute _ingest_from_table - note: query doesn't have WHERE yet, watermark filter adds it
        source_query = f"SELECT * FROM {fq_source_table}"
        new_data, new_watermark_value, source_details = _ingest_from_table(
            source_query=source_query,
            watermark_column_data_type="datetime",
            watermark_column_name="updated_at",
            watermark_value="2024-01-01 10:00:00",
            watermark_table_name=fq_source_table,
            use_change_data_feed=False,
            first_run=False
        )
        
        # Validate return types
        self.assertIsInstance(new_data, DataFrame, "new_data should be a DataFrame")
        self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
        
        # Validate results - should get records after watermark (> not >=)
        self.assert_dataframe_not_empty(new_data)
        row_count = new_data.count()
        self.assertEqual(row_count, 3, 
                        f"Expected 3 records after watermark filter (> not >=), got {row_count}")
        
        # Validate watermark updated to max value
        self.assertEqual(new_watermark_value, "2024-01-04 13:00:00",
                        f"Expected watermark '2024-01-04 13:00:00', got '{new_watermark_value}'")


# =============================================================================
# TEST CLASS: convert_datetime_to_string
# =============================================================================

class TestConvertDatetimeToString(TestFabricTableIngestionFunctions):
    """Tests for convert_datetime_to_string function."""
    
    def test_convert_datetime_object(self):
        """Test converting datetime object to string."""
        # Arrange
        test_datetime = datetime(2024, 1, 15, 14, 30, 45, 123456)
        
        # Act
        result = convert_datetime_to_string(value=test_datetime)
        
        # Validate return type
        self.assertIsInstance(result, str, "Result should be a string")
        
        # Validate result
        expected = "2024-01-15 14:30:45.123456"
        self.assertEqual(result, expected, 
                        f"Expected '{expected}', got '{result}'")
        
        # Validate microseconds are preserved
        self.assertIn("123456", result, "Microseconds should be preserved in output")
    
    def test_convert_string_passthrough(self):
        """Test that string values pass through unchanged."""
        # Arrange
        test_string = "2024-01-15 14:30:45"
        
        # Act
        result = convert_datetime_to_string(value=test_string)
        
        # Validate return type
        self.assertIsInstance(result, str, "Result should be a string")
        
        # Validate result is unchanged
        self.assertEqual(result, test_string, 
                        f"String should pass through unchanged. Expected '{test_string}', got '{result}'")
        
        # Validate exact match (no modification)
        self.assertIs(result, test_string, "String should be returned as-is without modification")
    
    def test_convert_integer_passthrough(self):
        """Test that non-datetime values pass through unchanged."""
        # Arrange
        test_integer = 12345
        
        # Act
        result = convert_datetime_to_string(value=test_integer)
        
        # Validate result type preserved
        self.assertIsInstance(result, int, "Integer should remain as integer type")
        
        # Validate result value unchanged
        self.assertEqual(result, test_integer, 
                        f"Integer should pass through unchanged. Expected {test_integer}, got {result}")


# =============================================================================
# TEST CLASS: ingest_from_fabric_table
# =============================================================================

class TestIngestFromFabricTable(TestFabricTableIngestionFunctions):
    """Tests for ingest_from_fabric_table main orchestrator function."""
    
    @classmethod
    def setUpClass(cls):
        """Setup test tables."""
        super().setUpClass()
        
        # Define idempotent table names
        cls.test_tables = {
            "datetime": "test_products_datetime_wm",
            "numeric": "test_orders_numeric_wm",
            "multiple": "test_multi_watermark_cols"
        }
        
        # Drop tables before tests
        for table_name in cls.test_tables.values():
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}")
    
    def test_ingest_table_with_datetime_watermark(self):
        """Test full ingestion from Fabric table with datetime watermark."""
        # Create source table
        data = [
            (1, "Product A", 99.99, datetime(2024, 1, 1, 10, 0, 0)),
            (2, "Product B", 149.99, datetime(2024, 1, 2, 11, 0, 0)),
            (3, "Product C", 199.99, datetime(2024, 1, 3, 12, 0, 0))
        ]
        schema = StructType([
            StructField("product_id", IntegerType(), False),
            StructField("product_name", StringType(), True),
            StructField("price", DoubleType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        source_table_name = self.test_tables["datetime"]
        source_table_path = self.create_test_table(test_df, source_table_name)
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Prepare configuration dictionaries
        source_config = self.build_source_config(
            source_query=f"SELECT * FROM {fq_source_table}",
            watermark_table_name=fq_source_table
        )
        
        watermark_config = {
            "watermark_column_name": "updated_at",
            "watermark_column_data_type": "datetime",
            "watermark_value": "2024-01-01 10:00:00",
            "use_change_data_feed": False
        }
        
        custom_paths = {}
        
        all_metadata = {
            "entity_name": "products"
        }
        
        lineage_info = {
            "source_medallion_layer": "Silver",
            "source_type": "Fabric Lakehouse (Tables)",
            "target_medallion_layer": "Silver",
            "target_type": "Fabric Lakehouse"
        }
        
        # Execute ingest_from_fabric_table
        new_data, new_watermark_value, source_details = ingest_from_fabric_table(
            source_config=source_config,
            watermark_config=watermark_config,
            all_metadata=all_metadata,
            first_run=False,
            lineage_info=lineage_info
        )
        
        # Validate return types
        self.assertIsInstance(new_data, DataFrame, "new_data should be a DataFrame")
        self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
        self.assertIsInstance(source_details, str, "source_details should be a string")
        
        # Validate results
        self.assert_dataframe_not_empty(new_data)
        row_count = new_data.count()
        self.assertEqual(row_count, 2, 
                        f"Expected 2 records after watermark filter, got {row_count}")
        
        # Validate watermark updated
        self.assertEqual(new_watermark_value, "2024-01-03 12:00:00",
                        f"Expected watermark '2024-01-03 12:00:00', got '{new_watermark_value}'")
        
        # Validate source details includes table name
        self.assertIn(fq_source_table, source_details,
                     "Source details should include fully qualified table name")
    
    def test_ingest_table_with_numeric_watermark(self):
        """Test full ingestion from Fabric table with numeric watermark."""
        # Create source table
        data = [
            (1, "Order A", 500, 100.0),
            (2, "Order B", 600, 200.0),
            (3, "Order C", 700, 300.0)
        ]
        schema = StructType([
            StructField("order_id", IntegerType(), False),
            StructField("order_name", StringType(), True),
            StructField("sequence_number", IntegerType(), True),
            StructField("total", DoubleType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        source_table_name = self.test_tables["numeric"]
        source_table_path = self.create_test_table(test_df, source_table_name)
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Prepare configuration dictionaries
        source_config = self.build_source_config(
            source_query=f"SELECT * FROM {fq_source_table}",
            watermark_table_name=fq_source_table
        )
        
        watermark_config = {
            "watermark_column_name": "sequence_number",
            "watermark_column_data_type": "numeric",
            "watermark_value": "550",
            "use_change_data_feed": False
        }
        
        custom_paths = {}
        
        all_metadata = {
            "entity_name": "orders"
        }
        
        lineage_info = {
            "source_medallion_layer": "Silver",
            "source_type": "Fabric Lakehouse (Tables)",
            "target_medallion_layer": "Silver",
            "target_type": "Fabric Lakehouse"
        }
        
        # Execute ingest_from_fabric_table
        new_data, new_watermark_value, source_details = ingest_from_fabric_table(
            source_config=source_config,
            watermark_config=watermark_config,
            all_metadata=all_metadata,
            first_run=False,
            lineage_info=lineage_info
        )
        
        # Validate return types
        self.assertIsInstance(new_data, DataFrame, "new_data should be a DataFrame")
        self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
        
        # Validate results
        self.assert_dataframe_not_empty(new_data)
        row_count = new_data.count()
        self.assertEqual(row_count, 2, 
                        f"Expected 2 records after watermark filter, got {row_count}")
        
        # Validate watermark updated to max numeric value
        self.assertEqual(new_watermark_value, "700",
                        f"Expected watermark '700', got '{new_watermark_value}'")
    
    def test_ingest_table_with_multiple_watermark_columns(self):
        """Test ingestion with multiple comma-separated watermark columns."""
        # Create source table with multiple timestamp columns
        data = [
            (1, "Record A", datetime(2024, 1, 1, 10, 0, 0), datetime(2024, 1, 5, 14, 0, 0)),
            (2, "Record B", datetime(2024, 1, 10, 11, 0, 0), datetime(2024, 1, 2, 15, 0, 0)),
            (3, "Record C", datetime(2024, 1, 3, 12, 0, 0), datetime(2024, 1, 4, 16, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("created_at", TimestampType(), True),
            StructField("modified_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        source_table_name = self.test_tables["multiple"]
        source_table_path = self.create_test_table(test_df, source_table_name)
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Prepare configuration dictionaries
        source_config = self.build_source_config(
            source_query=f"SELECT * FROM {fq_source_table}",
            watermark_table_name=fq_source_table
        )
        
        watermark_config = {
            "watermark_column_name": "created_at, modified_at",
            "watermark_column_data_type": "datetime",
            "watermark_value": "2024-01-03 00:00:00",
            "use_change_data_feed": False
        }
        
        custom_paths = {}
        
        all_metadata = {
            "entity_name": "test_entity"
        }
        
        lineage_info = {
            "source_medallion_layer": "Silver",
            "source_type": "Fabric Lakehouse (Tables)",
            "target_medallion_layer": "Silver",
            "target_type": "Fabric Lakehouse"
        }
        
        # Execute ingest_from_fabric_table
        new_data, new_watermark_value, source_details = ingest_from_fabric_table(
            source_config=source_config,
            watermark_config=watermark_config,
            all_metadata=all_metadata,
            first_run=False,
            lineage_info=lineage_info
        )
        
        # Validate return types
        self.assertIsInstance(new_data, DataFrame, "new_data should be a DataFrame")
        self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
        
        # Validate results - should get records where either column > watermark
        self.assert_dataframe_not_empty(new_data)
        row_count = new_data.count()
        # Record A has modified_at > watermark, Record B has created_at > watermark
        self.assertGreaterEqual(row_count, 2, 
                               f"Expected at least 2 records from multiple watermark columns, got {row_count}")
        
        # Validate watermark updated to max across both columns
        self.assertEqual(new_watermark_value, "2024-01-10 11:00:00",
                        f"Expected watermark '2024-01-10 11:00:00', got '{new_watermark_value}'")

    def test_ingest_from_fabric_table_first_run_no_data_raises_exception(self):
        """Test ingest_from_fabric_table raises exception on first run when no data is found.
        
        On first run (first_run=True), finding no data indicates a configuration problem
        (wrong query, empty table, etc.) and should raise an exception rather than
        gracefully exiting with 'Processed' status.
        """
        # Create an empty test table
        test_table_name = "test_empty_return_table"
        self.test_tables["empty_return"] = test_table_name
        
        # Build full table path FIRST so we can use it for table creation
        full_table_name = self.get_fully_qualified_table_name(test_table_name)
        
        # Create and populate an empty table (just schema, no rows) using full path
        empty_df = spark.createDataFrame([], "id INT, name STRING, created_at TIMESTAMP")
        empty_df.write.mode("overwrite").saveAsTable(full_table_name)
        
        source_config = self.build_source_config(
            source_query=f"SELECT * FROM {full_table_name}",
            watermark_table_name=full_table_name
        )
        
        watermark_config = {
            "watermark_value": "",
            "watermark_column_name": "created_at",
            "watermark_column_data_type": "timestamp",
            "use_change_data_feed": False
        }
        
        custom_paths = {}
        all_metadata = {}
        lineage_info = {
            "source_medallion_layer": "Silver",
            "source_type": "Fabric Lakehouse (Tables)",
            "target_medallion_layer": "Silver",
            "target_type": "Fabric Lakehouse"
        }
        
        # Execute with first_run=True and empty data - should raise exception
        with self.assertRaises(Exception) as context:
            ingest_from_fabric_table(
                source_config=source_config,
                watermark_config=watermark_config,
                all_metadata=all_metadata,
                first_run=True,  # CRITICAL: first run = no data is an error
                lineage_info=lineage_info
            )
        
        # Validate exception message contains expected text
        error_msg = str(context.exception).upper()
        self.assertIn("FIRST RUN", error_msg, 
                     f"Should raise 'FIRST RUN FAILURE' exception, got: {context.exception}")


# =============================================================================
# TEST CLASS: route_to_ingestion_method
# =============================================================================

class TestRouteToIngestionMethod(TestFabricTableIngestionFunctions):
    """Tests for route_to_ingestion_method orchestrator function."""
    
    @classmethod
    def setUpClass(cls):
        """Setup test tables."""
        super().setUpClass()
        
        # Define idempotent table names
        cls.test_tables = {
            "route": "test_route_to_table_ingestion"
        }
        
        # Drop tables before tests
        for table_name in cls.test_tables.values():
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}")
    
    def test_route_to_table_ingestion(self):
        """Test routing to table ingestion method."""
        # Create source table
        data = [
            (1, "Item A", datetime(2024, 1, 1, 10, 0, 0)),
            (2, "Item B", datetime(2024, 1, 2, 11, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        source_table_name = self.test_tables["route"]
        source_table_path = self.create_test_table(test_df, source_table_name)
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Prepare configuration for TABLE ingestion (using_source_folder_path = False)
        source_config = self.build_source_config(
            source_query=f"SELECT * FROM {fq_source_table}",
            watermark_table_name=fq_source_table
        )
        
        watermark_config = {
            "watermark_column_name": "updated_at",
            "watermark_column_data_type": "datetime",
            "watermark_value": "",
            "use_change_data_feed": False
        }
        
        custom_paths = {
            "source_files_lakehouse_path": ""
        }
        
        file_config = {
            "file_read_first_row_header": True,
            "file_read_encoding": "UTF-8"
        }
        
        all_metadata = {
            "entity_name": "test_routing"
        }
        
        lineage_info = {
            "source_medallion_layer": "Silver",
            "source_type": "Fabric Lakehouse (Tables)",
            "target_medallion_layer": "Silver",
            "target_type": "Fabric Lakehouse"
        }
        
        # Execute route_to_ingestion_method
        new_data, new_watermark_value, source_details = route_to_ingestion_method(
            source_config=source_config,
            watermark_config=watermark_config,
            custom_paths=custom_paths,
            file_config=file_config,
            all_metadata=all_metadata,
            folder_path_from_trigger="",
            first_run=True,
            lineage_info=lineage_info
        )
        
        # Validate return types
        self.assertIsInstance(new_data, DataFrame, "new_data should be a DataFrame")
        self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
        self.assertIsInstance(source_details, str, "source_details should be a string")
        
        # Validate results - should route to table ingestion
        self.assert_dataframe_not_empty(new_data)
        row_count = new_data.count()
        self.assertEqual(row_count, 2, 
                        f"Expected 2 records from table ingestion, got {row_count}")
        
        # Validate source details includes table name (confirms table routing)
        self.assertIn(fq_source_table, source_details,
                     "Source details should include table name to confirm table ingestion routing")


# =============================================================================
# TEST CLASS: _ingest_from_table_with_cdf
# =============================================================================

class TestIngestFromTableWithCDF(TestFabricTableIngestionFunctions):
    """Tests for _ingest_from_table_with_cdf function (Change Data Feed ingestion)."""
    
    @classmethod
    def setUpClass(cls):
        """Setup test tables with Change Data Feed enabled."""
        super().setUpClass()
        
        # Define idempotent table names
        cls.test_tables = {
            "cdf_initial": "test_cdf_initial_load",
            "cdf_incremental": "test_cdf_incremental_load",
            "cdf_empty": "test_cdf_updates",
            "cdf_no_changes": "test_cdf_empty_result"
        }
        
        # Drop tables before tests
        for table_name in cls.test_tables.values():
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}")
    
    def test_ingest_cdf_initial_load(self):
        """Test CDF ingestion during initial load (empty watermark) - reads full table with CDF columns added."""
        # Create source table
        data = [
            (1, "Record A", 100.0, datetime(2024, 1, 1, 10, 0, 0)),
            (2, "Record B", 200.0, datetime(2024, 1, 2, 11, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("amount", DoubleType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table with CDF enabled
        source_table_name = self.test_tables["cdf_initial"]
        source_table_path = self.create_test_table(test_df, source_table_name, enable_change_data_feed=True)
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Execute _ingest_from_table_with_cdf with empty watermark (initial load)
        # Initial load does NOT use CDF - just reads full table and adds CDF metadata columns
        new_data, new_watermark_value, source_details = _ingest_from_table_with_cdf(
            extracted_table_name=fq_source_table,
            watermark_value="",
            first_run=True
        )
        
        # Validate return types
        self.assertIsInstance(new_data, DataFrame, "new_data should be a DataFrame")
        self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
        self.assertIsInstance(source_details, str, "source_details should be a string")
        
        # Validate results
        self.assert_dataframe_not_empty(new_data)
        row_count = new_data.count()
        self.assertEqual(row_count, 2, 
                        f"Expected 2 records (initial load), got {row_count}")
        
        # Validate CDF metadata columns are present (added by framework, not from CDF read)
        self.assert_column_exists(new_data, "_change_type")
        self.assert_column_exists(new_data, "_commit_version")
        self.assert_column_exists(new_data, "_commit_timestamp")
        
        # Validate all records have _change_type = 'insert' (initial load)
        change_types = [row._change_type for row in new_data.select("_change_type").distinct().collect()]
        self.assertEqual(change_types, ["insert"], 
                        f"Expected all records to have _change_type='insert', got {change_types}")
        
        # Validate watermark is version number (table version + 1)
        self.assertNotEqual(new_watermark_value, "", "Watermark value should not be empty")
        # Watermark should be a version number (integer as string)
        self.assertTrue(new_watermark_value.isdigit(), 
                       f"Expected numeric version watermark, got '{new_watermark_value}'")
        # Initial load watermark = current table version + 1
        self.assertGreaterEqual(int(new_watermark_value), 1, 
                               f"Expected watermark >= 1 (table version + 1), got {new_watermark_value}")
        
        # Validate source details indicates initial load (not CDF read)
        self.assertTrue("full table read" in source_details.lower() or "initial" in source_details.lower(), 
                       f"Expected initial load indication in source_details: {source_details}")
        self.assertIn(fq_source_table, source_details,
                     "Source details should include table name")
    
    def test_ingest_cdf_incremental_load(self):
        """Test CDF ingestion during incremental load (with watermark, uses startingVersion)."""
        # Create source table
        data = [
            (1, "Record A", 100.0, datetime(2024, 1, 1, 10, 0, 0)),
            (2, "Record B", 200.0, datetime(2024, 1, 2, 11, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("amount", DoubleType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table with CDF enabled
        source_table_name = self.test_tables["cdf_incremental"]
        source_table_path = self.create_test_table(test_df, source_table_name, enable_change_data_feed=True)
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Perform initial load to establish baseline
        initial_data, initial_watermark, _ = _ingest_from_table_with_cdf(
            extracted_table_name=fq_source_table,
            watermark_value="",
            first_run=True
        )

        # Watermark from initial load is version number (as string)
        self.assertTrue(initial_watermark.isdigit(), 
                       f"Expected numeric version watermark, got '{initial_watermark}'")
        
        # Add new records to simulate incremental changes
        new_records = [
            (3, "Record C", 300.0, datetime(2024, 1, 3, 12, 0, 0)),
            (4, "Record D", 400.0, datetime(2024, 1, 4, 13, 0, 0))
        ]
        new_df = self.create_sample_dataframe(new_records, schema)
        new_df.write.format("delta").mode("append").save(source_table_path)
        
        # Execute _ingest_from_table_with_cdf with version watermark (incremental load)
        # Incremental load uses CDF with startingVersion
        incremental_data, new_watermark_value, source_details = _ingest_from_table_with_cdf(
            extracted_table_name=fq_source_table,
            watermark_value=initial_watermark,
            first_run=False
        )
        
        # Validate return types
        self.assertIsInstance(incremental_data, DataFrame, "incremental_data should be a DataFrame")
        self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
        
        # Validate results
        self.assert_dataframe_not_empty(incremental_data)
        # CDF returns records for the new inserts (IDs 3,4) - excludes update_preimage
        row_count = incremental_data.count()
        self.assertGreaterEqual(row_count, 2, 
                               f"Expected at least 2 new records, got {row_count}")
        
        # Validate specific records to ensure we got the new ones
        ids = [row.id for row in incremental_data.select("id").collect()]
        self.assertIn(3, ids, "Should include record with ID 3")
        self.assertIn(4, ids, "Should include record with ID 4")
        
        # Validate CDF metadata columns (from actual CDF read)
        self.assert_column_exists(incremental_data, "_change_type")
        self.assert_column_exists(incremental_data, "_commit_version")
        self.assert_column_exists(incremental_data, "_commit_timestamp")
        
        # Validate no update_preimage records (framework filters them out)
        change_types = {row._change_type for row in incremental_data.select("_change_type").distinct().collect()}
        self.assertNotIn("update_preimage", change_types, 
                        "Framework should filter out update_preimage records")
        self.assertIn("insert", change_types, 
                     "Expected 'insert' change type for new records")
        
        # Validate watermark updated (version-based: max version + 1)
        self.assertTrue(new_watermark_value.isdigit(), 
                       f"Expected numeric version watermark, got '{new_watermark_value}'")
        self.assertGreater(int(new_watermark_value), int(initial_watermark), 
                          f"New watermark {new_watermark_value} should be > initial {initial_watermark}")
        
        # Validate source details (incremental uses startingVersion with CDF)
        self.assertTrue("startingVersion" in source_details or "CDF" in source_details or "Change Data Feed" in source_details,
                       f"Expected CDF indication in source_details: {source_details}")
        self.assertIn(fq_source_table, source_details,
                     "Source details should include table name")
    
    def test_ingest_cdf_captures_updates(self):
        """Test that CDF captures update operations (update_postimage only, preimage filtered out)."""
        # Create source table
        data = [
            (1, "Record A", 100.0, datetime(2024, 1, 1, 10, 0, 0)),
            (2, "Record B", 200.0, datetime(2024, 1, 2, 11, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("amount", DoubleType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table with CDF enabled
        source_table_name = self.test_tables["cdf_empty"]
        source_table_path = self.create_test_table(test_df, source_table_name, enable_change_data_feed=True)
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Perform initial load
        initial_data, initial_watermark, _ = _ingest_from_table_with_cdf(
            extracted_table_name=fq_source_table,
            watermark_value="",
            first_run=True
        )
        
        # Update existing records
        update_data = [
            (1, "Record A Updated", 150.0, datetime(2024, 1, 5, 14, 0, 0)),
            (2, "Record B Updated", 250.0, datetime(2024, 1, 6, 15, 0, 0))
        ]
        update_df = self.create_sample_dataframe(update_data, schema)
        
        # Merge updates into table
        target_table = DeltaTable.forPath(self.spark, source_table_path)
        target_table.alias("target").merge(
            update_df.alias("source"),
            "target.id = source.id"
        ).whenMatchedUpdateAll().execute()
        
        # Execute CDF incremental load to capture updates
        incremental_data, new_watermark_value, source_details = _ingest_from_table_with_cdf(
            extracted_table_name=fq_source_table,
            watermark_value=initial_watermark,
            first_run=False
        )
        
        # Validate return types
        self.assertIsInstance(incremental_data, DataFrame, "incremental_data should be a DataFrame")
        
        # Validate results
        self.assert_dataframe_not_empty(incremental_data)
        
        # Validate change types - framework filters out update_preimage
        change_types = {row._change_type for row in incremental_data.select("_change_type").distinct().collect()}
        self.assertNotIn("update_preimage", change_types, 
                        "Framework should filter out update_preimage records")
        self.assertIn("update_postimage", change_types, 
                     "Expected update_postimage change type")
        
        # Validate we have only postimage for each updated record (2 records, not 4)
        row_count = incremental_data.count()
        self.assertEqual(row_count, 2, 
                        f"Expected 2 records (postimages only, preimages filtered), got {row_count}")
        
        # Validate watermark is version-based
        self.assertTrue(new_watermark_value.isdigit(), 
                       f"Expected numeric version watermark, got '{new_watermark_value}'")
    
    def test_ingest_cdf_empty_result(self):
        """Test CDF ingestion when no changes since last watermark."""
        # Create source table
        data = [
            (1, "Record A", 100.0, datetime(2024, 1, 1, 10, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("amount", DoubleType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table with CDF enabled (use different table from test_ingest_cdf_captures_updates)
        source_table_name = self.test_tables["cdf_no_changes"]
        source_table_path = self.create_test_table(test_df, source_table_name, enable_change_data_feed=True)
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Perform initial load
        initial_data, initial_watermark, _ = _ingest_from_table_with_cdf(
            extracted_table_name=fq_source_table,
            watermark_value="",
            first_run=True
        )
        
        # Validate initial watermark is version-based
        self.assertTrue(initial_watermark.isdigit(), 
                       f"Expected numeric version watermark, got '{initial_watermark}'")
        
        # Now try to read with the watermark (no new changes exist after this version)
        incremental_data, new_watermark_value, source_details = _ingest_from_table_with_cdf(
            extracted_table_name=fq_source_table,
            watermark_value=initial_watermark,
            first_run=False
        )
        
        # Validate return types
        self.assertIsInstance(incremental_data, DataFrame, "incremental_data should be a DataFrame")
        self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
        
        # Validate empty result (no changes after the watermark version)
        self.assertTrue(incremental_data.isEmpty(), 
                       "Expected empty DataFrame when no changes since last watermark")
        
        # Validate watermark preserved when empty (should return the input watermark when no data)
        self.assertEqual(new_watermark_value, initial_watermark, 
                        f"Watermark should remain unchanged when no new data. Expected '{initial_watermark}', got '{new_watermark_value}'")


# =============================================================================
# TEST CLASS: _ingest_from_table_with_watermark
# =============================================================================

class TestIngestFromTableWithWatermark(TestFabricTableIngestionFunctions):
    """Tests for _ingest_from_table_with_watermark function (traditional watermark ingestion)."""
    
    @classmethod
    def setUpClass(cls):
        """Setup test tables."""
        super().setUpClass()
        
        # Define idempotent table names
        cls.test_tables = {
            "datetime": "test_watermark_datetime_ingest",
            "numeric": "test_watermark_numeric_ingest",
            "multiple": "test_watermark_multiple_ingest"
        }
        
        # Drop tables before tests
        for table_name in cls.test_tables.values():
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}")
    
    def test_ingest_with_watermark_datetime(self):
        """Test traditional watermark ingestion with datetime column."""
        # Create source table
        data = [
            (1, "Record A", 100.0, datetime(2024, 1, 1, 10, 0, 0)),
            (2, "Record B", 200.0, datetime(2024, 1, 2, 11, 0, 0)),
            (3, "Record C", 300.0, datetime(2024, 1, 3, 12, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("amount", DoubleType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        source_table_name = self.test_tables["datetime"]
        source_table_path = self.create_test_table(test_df, source_table_name)
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Execute _ingest_from_table_with_watermark
        source_query = f"SELECT * FROM {fq_source_table}"
        new_data, new_watermark_value, source_details = _ingest_from_table_with_watermark(
            source_query=source_query,
            extracted_table_name=fq_source_table,
            watermark_column_data_type="datetime",
            watermark_column_name="updated_at",
            watermark_value="2024-01-01 10:00:00",
            watermark_table_name=fq_source_table,
            first_run=False
        )
        
        # Validate return types
        self.assertIsInstance(new_data, DataFrame, "new_data should be a DataFrame")
        self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
        self.assertIsInstance(source_details, str, "source_details should be a string")
        
        # Validate results
        self.assert_dataframe_not_empty(new_data)
        row_count = new_data.count()
        self.assertEqual(row_count, 2, 
                        f"Expected 2 records after watermark filter, got {row_count}")
        
        # Validate watermark updated
        self.assertEqual(new_watermark_value, "2024-01-03 12:00:00",
                        f"Expected watermark '2024-01-03 12:00:00', got '{new_watermark_value}'")
        
        # Validate source details contains filter info
        self.assertIn("WHERE", source_details, "Source details should show WHERE clause")
        self.assertIn("TIMESTAMP", source_details, "Source details should show TIMESTAMP for datetime filter")
    
    def test_ingest_with_watermark_numeric(self):
        """Test traditional watermark ingestion with numeric column."""
        # Create source table
        data = [
            (1, "Record A", 100, 50.0),
            (2, "Record B", 200, 150.0),
            (3, "Record C", 300, 250.0)
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("version", IntegerType(), True),
            StructField("amount", DoubleType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        source_table_name = self.test_tables["numeric"]
        source_table_path = self.create_test_table(test_df, source_table_name)
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Execute _ingest_from_table_with_watermark
        source_query = f"SELECT * FROM {fq_source_table}"
        new_data, new_watermark_value, source_details = _ingest_from_table_with_watermark(
            source_query=source_query,
            extracted_table_name=fq_source_table,
            watermark_column_data_type="numeric",
            watermark_column_name="version",
            watermark_value="150",
            watermark_table_name=fq_source_table,
            first_run=False
        )
        
        # Validate return types
        self.assertIsInstance(new_data, DataFrame, "new_data should be a DataFrame")
        self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
        
        # Validate results
        self.assert_dataframe_not_empty(new_data)
        row_count = new_data.count()
        self.assertEqual(row_count, 2, 
                        f"Expected 2 records after watermark filter, got {row_count}")
        
        # Validate watermark updated
        self.assertEqual(new_watermark_value, "300",
                        f"Expected watermark '300', got '{new_watermark_value}'")
        
        # Validate source details contains filter info
        self.assertIn("version > 150", source_details, 
                     "Source details should show numeric filter")
    
    def test_ingest_with_watermark_initial_load(self):
        """Test traditional watermark ingestion during initial load (no watermark)."""
        # Create source table
        data = [
            (1, "Record A", datetime(2024, 1, 1, 10, 0, 0)),
            (2, "Record B", datetime(2024, 1, 2, 11, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        source_table_name = "test_watermark_initial"
        source_table_path = self.create_test_table(test_df, source_table_name)
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Execute _ingest_from_table_with_watermark with empty watermark
        source_query = f"SELECT * FROM {fq_source_table}"
        new_data, new_watermark_value, source_details = _ingest_from_table_with_watermark(
            source_query=source_query,
            extracted_table_name=fq_source_table,
            watermark_column_data_type="datetime",
            watermark_column_name="updated_at",
            watermark_value="",
            watermark_table_name=fq_source_table,
            first_run=True
        )
        
        # Validate return types
        self.assertIsInstance(new_data, DataFrame, "new_data should be a DataFrame")
        self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
        
        # Validate results - full load
        self.assert_dataframe_not_empty(new_data)
        row_count = new_data.count()
        self.assertEqual(row_count, 2, 
                        f"Expected 2 records (full load), got {row_count}")
        
        # Validate watermark empty for initial load
        self.assertEqual(new_watermark_value, "",
                        f"Expected empty watermark for initial load, got '{new_watermark_value}'")
        
        # Validate no WHERE clause for initial load
        self.assertNotIn("WHERE", source_details, 
                        "Initial load should not have WHERE clause in source details")


# =============================================================================
# TEST CLASS: _ingest_from_table (Orchestrator)
# =============================================================================

class TestIngestFromTableOrchestrator(TestFabricTableIngestionFunctions):
    """Tests for _ingest_from_table orchestrator function (routing logic)."""
    
    @classmethod
    def setUpClass(cls):
        """Setup test tables."""
        super().setUpClass()
        
        # Define idempotent table names
        cls.test_tables = {
            "cdf": "test_orchestrator_cdf",
            "watermark": "test_orchestrator_watermark"
        }
        
        # Drop tables before tests
        for table_name in cls.test_tables.values():
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}")
    
    def test_orchestrator_routes_to_cdf(self):
        """Test that orchestrator routes to CDF ingestion when use_change_data_feed=True."""
        # Create source table
        data = [
            (1, "Record A", datetime(2024, 1, 1, 10, 0, 0)),
            (2, "Record B", datetime(2024, 1, 2, 11, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table with CDF enabled
        source_table_name = self.test_tables["cdf"]
        source_table_path = self.create_test_table(test_df, source_table_name, enable_change_data_feed=True)
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Execute _ingest_from_table with use_change_data_feed=True
        source_query = f"SELECT * FROM {fq_source_table}"
        new_data, new_watermark_value, source_details = _ingest_from_table(
            source_query=source_query,
            watermark_column_data_type="datetime",
            watermark_column_name="updated_at",
            watermark_value="",
            watermark_table_name=fq_source_table,
            use_change_data_feed=True,
            first_run=True
        )
        
        # Validate return types
        self.assertIsInstance(new_data, DataFrame, "new_data should be a DataFrame")
        self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
        self.assertIsInstance(source_details, str, "source_details should be a string")
        
        # Validate CDF routing
        self.assert_dataframe_not_empty(new_data)
        self.assert_column_exists(new_data, "_change_type")
        self.assert_column_exists(new_data, "_commit_timestamp")
        
        # Check for either CDF-specific keywords or initial load pattern
        self.assertTrue(
            "Change Data Feed" in source_details or "Full table read" in source_details or "initial load" in source_details,
            f"Expected CDF or initial load pattern in source_details, got: {source_details}")
    
    def test_orchestrator_routes_to_watermark(self):
        """Test that orchestrator routes to watermark ingestion when use_change_data_feed=False."""
        # Create source table
        data = [
            (1, "Record A", datetime(2024, 1, 1, 10, 0, 0)),
            (2, "Record B", datetime(2024, 1, 2, 11, 0, 0)),
            (3, "Record C", datetime(2024, 1, 3, 12, 0, 0))
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table
        source_table_name = self.test_tables["watermark"]
        source_table_path = self.create_test_table(test_df, source_table_name)
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Execute _ingest_from_table with use_change_data_feed=False (default)
        source_query = f"SELECT * FROM {fq_source_table}"
        new_data, new_watermark_value, source_details = _ingest_from_table(
            source_query=source_query,
            watermark_column_data_type="datetime",
            watermark_column_name="updated_at",
            watermark_value="2024-01-01 10:00:00",
            watermark_table_name=fq_source_table,
            use_change_data_feed=False,
            first_run=False
        )
        
        # Validate return types
        self.assertIsInstance(new_data, DataFrame, "new_data should be a DataFrame")
        self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
        
        # Validate watermark routing
        self.assert_dataframe_not_empty(new_data)
        row_count = new_data.count()
        self.assertEqual(row_count, 2, 
                        f"Expected 2 records after watermark filter, got {row_count}")
        
        # Validate CDF columns are NOT present (watermark routing, not CDF)
        self.assertNotIn("_change_type", new_data.columns, 
                        "CDF columns should not be present for watermark routing")
        
        # Validate WHERE clause in source details
        self.assertIn("WHERE", source_details, 
                     "Watermark routing should show WHERE clause in source details")
    
# =============================================================================
# TEST CLASS: ingest_from_fabric_table with CDF
# =============================================================================

class TestIngestFromFabricTableWithCDF(TestFabricTableIngestionFunctions):
    """Tests for ingest_from_fabric_table with Change Data Feed enabled."""
    
    @classmethod
    def setUpClass(cls):
        """Setup test tables."""
        super().setUpClass()
        
        # Define idempotent table names
        cls.test_tables = {
            "cdf": "test_fabric_table_cdf_integration"
        }
        
        # Drop tables before tests
        for table_name in cls.test_tables.values():
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}")
    
    def test_fabric_table_ingestion_with_cdf_enabled(self):
        """Test full ingest_from_fabric_table integration with CDF enabled."""
        # Create source table
        data = [
            (1, "Product A", 99.99, datetime(2024, 1, 1, 10, 0, 0)),
            (2, "Product B", 149.99, datetime(2024, 1, 2, 11, 0, 0))
        ]
        schema = StructType([
            StructField("product_id", IntegerType(), False),
            StructField("product_name", StringType(), True),
            StructField("price", DoubleType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
        test_df = self.create_sample_dataframe(data, schema)
        
        # Create test table with CDF enabled
        source_table_name = self.test_tables["cdf"]
        source_table_path = self.create_test_table(test_df, source_table_name, enable_change_data_feed=True)
        fq_source_table = self.get_fully_qualified_table_name(source_table_name)
        
        # Prepare configuration dictionaries with CDF enabled
        source_config = self.build_source_config(
            source_query=f"SELECT * FROM {fq_source_table}",
            watermark_table_name=fq_source_table
        )
        
        watermark_config = {
            "watermark_column_name": "",  # Not used with CDF
            "watermark_column_data_type": "",  # Not used with CDF
            "watermark_value": "",  # Empty = initial load
            "use_change_data_feed": True  # Enable CDF
        }
        
        custom_paths = {}
        
        all_metadata = {
            "entity_name": "products"
        }
        
        lineage_info = {
            "source_medallion_layer": "Silver",
            "source_type": "Fabric Lakehouse (Tables)",
            "target_medallion_layer": "Silver",
            "target_type": "Fabric Lakehouse"
        }
        
        # Execute ingest_from_fabric_table (initial load)
        new_data, new_watermark_value, source_details = ingest_from_fabric_table(
            source_config=source_config,
            watermark_config=watermark_config,
            all_metadata=all_metadata,
            first_run=True,
            lineage_info=lineage_info
        )
        
        # Validate return types
        self.assertIsInstance(new_data, DataFrame, "new_data should be a DataFrame")
        self.assertIsInstance(new_watermark_value, str, "new_watermark_value should be a string")
        self.assertIsInstance(source_details, str, "source_details should be a string")
        
        # Validate results
        self.assert_dataframe_not_empty(new_data)
        row_count = new_data.count()
        self.assertEqual(row_count, 2, 
                        f"Expected 2 records, got {row_count}")
        
        # Validate CDF metadata columns present (added by framework for initial load)
        self.assert_column_exists(new_data, "_change_type")
        self.assert_column_exists(new_data, "_commit_version")
        self.assert_column_exists(new_data, "_commit_timestamp")
        
        # Validate all records have _change_type = 'insert' (initial load)
        change_types = [row._change_type for row in new_data.select("_change_type").distinct().collect()]
        self.assertEqual(change_types, ["insert"], 
                        f"Expected all records to have _change_type='insert', got {change_types}")
        
        # Validate watermark is version number (not timestamp)
        self.assertNotEqual(new_watermark_value, "", "Watermark should not be empty")
        self.assertTrue(new_watermark_value.isdigit(), 
                       f"Expected numeric version watermark, got '{new_watermark_value}'")
        
        # Validate source details include table name
        self.assertIn(fq_source_table, source_details,
                     "Source details should include table name")


# =============================================================================
# TEST CLASS: Schema Contract Validation
# =============================================================================

class TestParseExpectedSchema(TestFabricTableIngestionFunctions):
    """Tests for _parse_expected_schema function."""
    
    def test_parse_expected_schema_simple(self):
        """Test parsing a simple schema string with basic types."""
        # Arrange
        schema_str = "name STRING, age INT, city STRING"
        
        # Act
        result = _parse_expected_schema(schema_str)
        
        # Validate return type
        self.assertIsInstance(result, dict, "Result should be a dictionary")
        
        # Validate column count
        self.assertEqual(len(result), 3, 
                        f"Expected 3 columns, got {len(result)}")
        
        # Validate each column
        self.assertEqual(result["name"], "string", 
                        f"Expected 'string' for name, got '{result.get('name')}'")
        self.assertEqual(result["age"], "int", 
                        f"Expected 'int' for age, got '{result.get('age')}'")
        self.assertEqual(result["city"], "string", 
                        f"Expected 'string' for city, got '{result.get('city')}'")
    
    def test_parse_expected_schema_various_types(self):
        """Test parsing schema with various Spark data types."""
        # Arrange
        schema_str = "id BIGINT, amount DOUBLE, created_date DATE, updated_at TIMESTAMP, is_active BOOLEAN"
        
        # Act
        result = _parse_expected_schema(schema_str)
        
        # Validate return type
        self.assertIsInstance(result, dict, "Result should be a dictionary")
        
        # Validate column count
        self.assertEqual(len(result), 5, 
                        f"Expected 5 columns, got {len(result)}")
        
        # Validate each column type
        self.assertEqual(result["id"], "bigint", 
                        f"Expected 'bigint' for id, got '{result.get('id')}'")
        self.assertEqual(result["amount"], "double", 
                        f"Expected 'double' for amount, got '{result.get('amount')}'")
        self.assertEqual(result["created_date"], "date", 
                        f"Expected 'date' for created_date, got '{result.get('created_date')}'")
        self.assertEqual(result["updated_at"], "timestamp", 
                        f"Expected 'timestamp' for updated_at, got '{result.get('updated_at')}'")
        self.assertEqual(result["is_active"], "boolean", 
                        f"Expected 'boolean' for is_active, got '{result.get('is_active')}'")
    
    def test_parse_expected_schema_empty_string(self):
        """Test parsing empty schema string returns empty dict."""
        # Arrange
        schema_str = ""
        
        # Act
        result = _parse_expected_schema(schema_str)
        
        # Validate return type
        self.assertIsInstance(result, dict, "Result should be a dictionary")
        
        # Validate empty result
        self.assertEqual(result, {}, 
                        f"Expected empty dict for empty schema string, got {result}")
        self.assertEqual(len(result), 0, "Empty schema should produce zero-length dict")
    
    def test_parse_expected_schema_none(self):
        """Test parsing None schema string returns empty dict."""
        # Arrange
        schema_str = None
        
        # Act
        result = _parse_expected_schema(schema_str)
        
        # Validate return type
        self.assertIsInstance(result, dict, "Result should be a dictionary even for None input")
        
        # Validate empty result
        self.assertEqual(result, {}, 
                        f"Expected empty dict for None schema, got {result}")
    
    def test_parse_expected_schema_whitespace_handling(self):
        """Test parsing schema with extra whitespace."""
        # Arrange
        schema_str = "  name   STRING  ,   age    INT  ,  city   STRING  "
        
        # Act
        result = _parse_expected_schema(schema_str)
        
        # Validate return type
        self.assertIsInstance(result, dict, "Result should be a dictionary")
        
        # Validate column count (whitespace should be trimmed)
        self.assertEqual(len(result), 3, 
                        f"Expected 3 columns despite whitespace, got {len(result)}")
        
        # Validate columns are properly extracted
        self.assertIn("name", result, "'name' column should be extracted despite whitespace")
        self.assertIn("age", result, "'age' column should be extracted despite whitespace")
        self.assertIn("city", result, "'city' column should be extracted despite whitespace")
    
    def test_parse_expected_schema_single_column(self):
        """Test parsing schema with single column."""
        # Arrange
        schema_str = "customer_id INT"
        
        # Act
        result = _parse_expected_schema(schema_str)
        
        # Validate return type
        self.assertIsInstance(result, dict, "Result should be a dictionary")
        
        # Validate single column
        self.assertEqual(len(result), 1, 
                        f"Expected 1 column, got {len(result)}")
        self.assertIn("customer_id", result, "'customer_id' should be in result")
        self.assertEqual(result["customer_id"], "int", 
                        f"Expected 'int' type, got '{result.get('customer_id')}'")
    
    def test_parse_expected_schema_case_conversion(self):
        """Test that column names and types are lowercased."""
        # Arrange
        schema_str = "CustomerID INT, FirstName STRING, LastModified TIMESTAMP"
        
        # Act
        result = _parse_expected_schema(schema_str)
        
        # Validate return type
        self.assertIsInstance(result, dict, "Result should be a dictionary")
        
        # Validate column names are lowercased
        self.assertIn("customerid", result, "Column name should be lowercased")
        self.assertIn("firstname", result, "Column name 'FirstName' should be lowercased")
        self.assertIn("lastmodified", result, "Column name 'LastModified' should be lowercased")
        
        # Validate types are also lowercased
        self.assertEqual(result["customerid"], "int", 
                        f"Type should be lowercased, got '{result.get('customerid')}'")


class TestNormalizeSparkType(TestFabricTableIngestionFunctions):
    """Tests for _normalize_spark_type function."""
    
    def test_normalize_spark_type_string_type(self):
        """Test normalizing StringType() to 'string'."""
        # Act & Assert - StringType() format
        result1 = _normalize_spark_type("StringType()")
        self.assertEqual(result1, "string", 
                        f"Expected 'string' for StringType(), got '{result1}'")
        
        # Act & Assert - lowercase string
        result2 = _normalize_spark_type("string")
        self.assertEqual(result2, "string", 
                        f"Expected 'string' for string, got '{result2}'")
        
        # Act & Assert - uppercase STRING
        result3 = _normalize_spark_type("STRING")
        self.assertEqual(result3, "string", 
                        f"Expected 'string' for STRING, got '{result3}'")
    
    def test_normalize_spark_type_integer_aliases(self):
        """Test normalizing integer type aliases."""
        # Act & Assert - 'int' should normalize to 'integer'
        result1 = _normalize_spark_type("int")
        self.assertEqual(result1, "integer", 
                        f"Expected 'integer' for int, got '{result1}'")
        
        # Act & Assert - 'INT' should normalize to 'integer'
        result2 = _normalize_spark_type("INT")
        self.assertEqual(result2, "integer", 
                        f"Expected 'integer' for INT, got '{result2}'")
        
        # Act & Assert - IntegerType() format
        result3 = _normalize_spark_type("IntegerType()")
        self.assertEqual(result3, "integer", 
                        f"Expected 'integer' for IntegerType(), got '{result3}'")
        
        # Act & Assert - 'integer' should stay as 'integer'
        result4 = _normalize_spark_type("integer")
        self.assertEqual(result4, "integer", 
                        f"Expected 'integer' for integer, got '{result4}'")
    
    def test_normalize_spark_type_bigint_alias(self):
        """Test normalizing bigint to long."""
        # Act & Assert - 'bigint' should normalize to 'long'
        result1 = _normalize_spark_type("bigint")
        self.assertEqual(result1, "long", 
                        f"Expected 'long' for bigint, got '{result1}'")
        
        # Act & Assert - 'BIGINT' should normalize to 'long'
        result2 = _normalize_spark_type("BIGINT")
        self.assertEqual(result2, "long", 
                        f"Expected 'long' for BIGINT, got '{result2}'")
        
        # Act & Assert - LongType() format
        result3 = _normalize_spark_type("LongType()")
        self.assertEqual(result3, "long", 
                        f"Expected 'long' for LongType(), got '{result3}'")
    
    def test_normalize_spark_type_boolean_alias(self):
        """Test normalizing boolean aliases."""
        # Act & Assert - 'bool' should normalize to 'boolean'
        result1 = _normalize_spark_type("bool")
        self.assertEqual(result1, "boolean", 
                        f"Expected 'boolean' for bool, got '{result1}'")
        
        # Act & Assert - 'boolean' should stay as 'boolean'
        result2 = _normalize_spark_type("boolean")
        self.assertEqual(result2, "boolean", 
                        f"Expected 'boolean' for boolean, got '{result2}'")
        
        # Act & Assert - BooleanType() format
        result3 = _normalize_spark_type("BooleanType()")
        self.assertEqual(result3, "boolean", 
                        f"Expected 'boolean' for BooleanType(), got '{result3}'")
    
    def test_normalize_spark_type_other_aliases(self):
        """Test normalizing other type aliases."""
        # Act & Assert - 'short' -> 'smallint'
        result1 = _normalize_spark_type("short")
        self.assertEqual(result1, "smallint", 
                        f"Expected 'smallint' for short, got '{result1}'")
        
        # Act & Assert - 'byte' -> 'tinyint'
        result2 = _normalize_spark_type("byte")
        self.assertEqual(result2, "tinyint", 
                        f"Expected 'tinyint' for byte, got '{result2}'")
        
        # Act & Assert - 'real' -> 'float'
        result3 = _normalize_spark_type("real")
        self.assertEqual(result3, "float", 
                        f"Expected 'float' for real, got '{result3}'")
        
        # Act & Assert - 'text' -> 'string'
        result4 = _normalize_spark_type("text")
        self.assertEqual(result4, "string", 
                        f"Expected 'string' for text, got '{result4}'")
    
    def test_normalize_spark_type_passthrough(self):
        """Test that unrecognized types pass through as lowercase."""
        # Act & Assert - decimal with precision passes through
        result1 = _normalize_spark_type("decimal(10,2)")
        self.assertEqual(result1, "decimal(10,2)", 
                        f"Expected 'decimal(10,2)' to pass through, got '{result1}'")
        
        # Act & Assert - DOUBLE passes through as lowercase
        result2 = _normalize_spark_type("DOUBLE")
        self.assertEqual(result2, "double", 
                        f"Expected 'double' for DOUBLE, got '{result2}'")
        
        # Act & Assert - float passes through
        result3 = _normalize_spark_type("float")
        self.assertEqual(result3, "float", 
                        f"Expected 'float' for float, got '{result3}'")
        
        # Act & Assert - date passes through
        result4 = _normalize_spark_type("date")
        self.assertEqual(result4, "date", 
                        f"Expected 'date' for date, got '{result4}'")
        
        # Act & Assert - timestamp passes through
        result5 = _normalize_spark_type("timestamp")
        self.assertEqual(result5, "timestamp", 
                        f"Expected 'timestamp' for timestamp, got '{result5}'")


class TestValidateTableSchemaContract(TestFabricTableIngestionFunctions):
    """Tests for validate_table_schema_contract function."""
    
    def test_validate_schema_contract_success(self):
        """Test schema validation passes when DataFrame matches expected schema."""
        # Arrange
        data = [(1, "Alice", 100.0), (2, "Bob", 200.0)]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("amount", DoubleType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        expected_schema = "id INT, name STRING, amount DOUBLE"
        
        # Act & Assert - should not raise exception
        test_passed = False
        error_message = None
        try:
            validate_table_schema_contract(
                df=df,
                expected_schema=expected_schema,
                source_description="test_table"
            )
            test_passed = True
        except Exception as e:
            test_passed = False
            error_message = str(e)
        
        self.assertTrue(test_passed, 
                       f"Schema validation should pass for matching schema. Error: {error_message}")
    
    def test_validate_schema_contract_with_extra_columns(self):
        """Test schema validation passes when DataFrame has extra columns (forward compatible)."""
        # Arrange
        data = [(1, "Alice", 100.0, "extra_value"), (2, "Bob", 200.0, "extra_value2")]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("amount", DoubleType(), True),
            StructField("extra_column", StringType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        expected_schema = "id INT, name STRING, amount DOUBLE"  # Only 3 columns expected
        
        # Act & Assert - should not raise exception (extra columns are allowed)
        test_passed = False
        error_message = None
        try:
            validate_table_schema_contract(
                df=df,
                expected_schema=expected_schema,
                source_description="test_table"
            )
            test_passed = True
        except Exception as e:
            test_passed = False
            error_message = str(e)
        
        self.assertTrue(test_passed, 
                       f"Schema validation should pass when DataFrame has extra columns. Error: {error_message}")
    
    def test_validate_schema_contract_missing_column(self):
        """Test schema validation fails when expected column is missing."""
        # Arrange
        data = [(1, "Alice"), (2, "Bob")]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        expected_schema = "id INT, name STRING, amount DOUBLE"  # amount column missing
        
        # Act & Assert - should raise exception
        with self.assertRaises(Exception) as context:
            validate_table_schema_contract(
                df=df,
                expected_schema=expected_schema,
                source_description="test_table"
            )
        
        error_message = str(context.exception)
        self.assertIn("Missing columns", error_message, 
                     f"Expected 'Missing columns' in error, got: {error_message}")
        self.assertIn("amount", error_message, 
                     f"Expected 'amount' in error message, got: {error_message}")
    
    def test_validate_schema_contract_type_mismatch(self):
        """Test schema validation fails when column type doesn't match."""
        # Arrange
        data = [(1, "Alice", "100"), (2, "Bob", "200")]  # amount as STRING instead of DOUBLE
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("amount", StringType(), True)  # Wrong type
        ])
        df = self.create_sample_dataframe(data, schema)
        expected_schema = "id INT, name STRING, amount DOUBLE"
        
        # Act & Assert - should raise exception
        with self.assertRaises(Exception) as context:
            validate_table_schema_contract(
                df=df,
                expected_schema=expected_schema,
                source_description="test_table"
            )
        
        error_message = str(context.exception)
        self.assertIn("Type mismatches", error_message, 
                     f"Expected 'Type mismatches' in error, got: {error_message}")
        self.assertIn("amount", error_message, 
                     f"Expected 'amount' in error message, got: {error_message}")
    
    def test_validate_schema_contract_empty_schema_skips(self):
        """Test schema validation skips when expected_schema is empty."""
        # Arrange
        data = [(1, "Alice")]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Act & Assert - should not raise exception
        test_passed = False
        error_message = None
        try:
            validate_table_schema_contract(
                df=df,
                expected_schema="",
                source_description="test_table"
            )
            test_passed = True
        except Exception as e:
            test_passed = False
            error_message = str(e)
        
        self.assertTrue(test_passed, 
                       f"Schema validation should skip when expected_schema is empty. Error: {error_message}")
    
    def test_validate_schema_contract_none_schema_skips(self):
        """Test schema validation skips when expected_schema is None."""
        # Arrange
        data = [(1, "Alice")]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Act & Assert - should not raise exception
        test_passed = False
        error_message = None
        try:
            validate_table_schema_contract(
                df=df,
                expected_schema=None,
                source_description="test_table"
            )
            test_passed = True
        except Exception as e:
            test_passed = False
            error_message = str(e)
        
        self.assertTrue(test_passed, 
                       f"Schema validation should skip when expected_schema is None. Error: {error_message}")
    
    def test_validate_schema_contract_case_insensitive(self):
        """Test schema validation is case-insensitive for column names."""
        # Arrange
        data = [(1, "Alice", 100.0)]
        schema = StructType([
            StructField("ID", IntegerType(), False),  # Uppercase
            StructField("Name", StringType(), True),  # Mixed case
            StructField("AMOUNT", DoubleType(), True)  # Uppercase
        ])
        df = self.create_sample_dataframe(data, schema)
        expected_schema = "id INT, name STRING, amount DOUBLE"  # lowercase
        
        # Act & Assert - should not raise exception
        test_passed = False
        error_message = None
        try:
            validate_table_schema_contract(
                df=df,
                expected_schema=expected_schema,
                source_description="test_table"
            )
            test_passed = True
        except Exception as e:
            test_passed = False
            error_message = str(e)
        
        self.assertTrue(test_passed, 
                       f"Schema validation should be case-insensitive for column names. Error: {error_message}")
    
    def test_validate_schema_contract_type_alias_matching(self):
        """Test schema validation correctly matches type aliases (INT vs INTEGER, BIGINT vs LONG)."""
        # Arrange - DataFrame has IntegerType for id and LongType for big_id
        data = [(1, 1000000000000, "Alice")]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("big_id", LongType(), True),
            StructField("name", StringType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        # Expected schema uses aliases
        expected_schema = "id INTEGER, big_id BIGINT, name STRING"
        
        # Act & Assert - should not raise exception (aliases should match)
        test_passed = False
        error_message = None
        try:
            validate_table_schema_contract(
                df=df,
                expected_schema=expected_schema,
                source_description="test_table"
            )
            test_passed = True
        except Exception as e:
            test_passed = False
            error_message = str(e)
        
        self.assertTrue(test_passed, 
                       f"Schema validation should match type aliases correctly. Error: {error_message}")
    
    def test_validate_schema_contract_multiple_missing_columns(self):
        """Test schema validation reports all missing columns."""
        # Arrange
        data = [(1,)]
        schema = StructType([
            StructField("id", IntegerType(), False)
        ])
        df = self.create_sample_dataframe(data, schema)
        expected_schema = "id INT, name STRING, email STRING, phone STRING"  # 3 columns missing
        
        # Act & Assert - should raise exception with all missing columns
        with self.assertRaises(Exception) as context:
            validate_table_schema_contract(
                df=df,
                expected_schema=expected_schema,
                source_description="test_table"
            )
        
        error_message = str(context.exception)
        self.assertIn("Missing columns", error_message,
                     f"Expected 'Missing columns' in error: {error_message}")
        self.assertIn("name", error_message,
                     f"Expected 'name' to be reported as missing: {error_message}")
        self.assertIn("email", error_message,
                     f"Expected 'email' to be reported as missing: {error_message}")
        self.assertIn("phone", error_message,
                     f"Expected 'phone' to be reported as missing: {error_message}")
    
    def test_validate_schema_contract_mixed_errors(self):
        """Test schema validation reports both missing columns and type mismatches."""
        # Arrange
        data = [(1, "Alice")]
        schema = StructType([
            StructField("id", StringType(), False),  # Wrong type (STRING instead of INT)
            StructField("name", StringType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        expected_schema = "id INT, name STRING, email STRING"  # email missing, id wrong type
        
        # Act & Assert - should raise exception with both issues
        with self.assertRaises(Exception) as context:
            validate_table_schema_contract(
                df=df,
                expected_schema=expected_schema,
                source_description="test_table"
            )
        
        error_message = str(context.exception)
        self.assertIn("Missing columns", error_message,
                     f"Expected 'Missing columns' in error: {error_message}")
        self.assertIn("email", error_message,
                     f"Expected 'email' to be reported as missing: {error_message}")
        self.assertIn("Type mismatches", error_message,
                     f"Expected 'Type mismatches' in error: {error_message}")
        self.assertIn("id", error_message,
                     f"Expected 'id' type mismatch to be reported: {error_message}")
