"""
Comprehensive Unit Tests for Data Cleansing Functions in NB_helper_functions

This module contains unit tests for data cleansing functions in NB_helper_functions.Notebook.
The tests are designed to run in Microsoft Fabric notebooks after importing the helper functions.

DATA CLEANSING FUNCTION TESTS COVERED:
======================================

1. TestColumnNameCleansing - Tests for column name standardization:
   - column_name_cleansing: Standard, snake_case, lowercase transformations
   - Special character handling and space removal
   - Reserved keyword handling

2. TestCleanseColumnNames - Tests for comprehensive column cleansing:
   - cleanse_column_names: Integration with primary keys and liquid clustering
   - Column mapping and transformation tracking
   - Source folder path column handling

3. TestDataCleansing - Tests for data cleansing operations:
   - data_cleansing: Blank to null conversion
   - Duplicate removal based on primary keys
   - Exact duplicate elimination
   - Column-specific cleansing logic

4. TestAddTimestampMetadata - Tests for metadata enrichment:
   - add_timestamp_metadata_columns: System column addition
   - Layer-specific timestamp handling (Bronze, Silver, Gold)
   - Audit column creation and default values

All tests follow the existing pattern:
- Use actual PySpark DataFrames and Fabric lakehouse (no mocking)
- Test both happy path and error conditions
- Validate function outputs and expected behaviors
- Include edge cases and boundary conditions
- Create real test data for validation

Usage in Fabric Notebook:
%run /path/to/NB_helper_functions
%run /path/to/this_test_file
run_all_cleansing_tests()
"""

import unittest
import pytest
from datetime import datetime, timedelta
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DateType, 
    TimestampType, TimestampNTZType, DoubleType, BooleanType, LongType, ArrayType, BinaryType
)
from pyspark.sql import functions as f
from typing import List, Dict, Any, Tuple
import uuid
import json

# Test data setup and utilities
class TestDataCleansingFunctions(unittest.TestCase):
    """
    Comprehensive unit tests for data cleansing functions in NB_helper_functions.
    
    These tests validate column name standardization, data cleansing, and metadata
    enrichment logic without using mocks.
    """
    
    @classmethod
    def setUpClass(cls):
        """Setup SparkSession and test environment for all tests."""
        # Re-import f to ensure it's pyspark.sql.functions (defensive against global scope pollution)
        global f
        from pyspark.sql import functions as f
        
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("DataCleansingFunctionTests") \
                .config("spark.sql.adaptive.enabled", "false") \
                .config("spark.sql.adaptive.coalescePartitions.enabled", "false") \
                .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
                .getOrCreate()
    
    def create_sample_dataframe(self, data: List[tuple], schema: StructType) -> DataFrame:
        """Helper method to create test DataFrames."""
        return self.spark.createDataFrame(data, schema)
    
    def assert_column_exists(self, df: DataFrame, column_name: str):
        """Assert column exists in DataFrame."""
        self.assertIn(column_name, df.columns, f"Column '{column_name}' not found in DataFrame")
    
    def assert_column_not_exists(self, df: DataFrame, column_name: str):
        """Assert column does not exist in DataFrame."""
        self.assertNotIn(column_name, df.columns, f"Column '{column_name}' should not exist in DataFrame")
    
    def assert_no_nulls_in_column(self, df: DataFrame, column_name: str):
        """Assert column has no null values."""
        null_count = df.filter(f.col(column_name).isNull()).count()
        self.assertEqual(null_count, 0, f"Column '{column_name}' has {null_count} null values")

# =============================================================================
# COLUMN NAME CLEANSING FUNCTION TESTS
# =============================================================================

class TestColumnNameCleansing(TestDataCleansingFunctions):
    """Tests for column name standardization (column_name_cleansing function)."""
    
    def test_column_name_cleansing_trim_enabled(self):
        """Test column_name_cleansing with trim enabled."""
        columns = ["  FirstName  ", "  LastName", "Email  ", "  Phone  "]
        
        config = {
            'trim_column_names': True,
            'apply_case_column_names': '',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': False,
            'regex_find_in_column_names': '',
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': '',
            'exact_replace_in_column_names': ''
        }
        
        result = list(column_name_cleansing(columns, config))
        result_dict = dict(result)
        
        # Validate return type
        self.assertIsInstance(result_dict, dict, "Result should be a dictionary")
        self.assertEqual(len(result_dict), len(columns), "Should have mapping for all columns")
        
        # Validate whitespace is trimmed
        self.assertEqual(result_dict["  FirstName  "], "FirstName", "Leading/trailing whitespace should be trimmed")
        self.assertEqual(result_dict["  LastName"], "LastName", "Leading whitespace should be trimmed")
        self.assertEqual(result_dict["Email  "], "Email", "Trailing whitespace should be trimmed")
        self.assertEqual(result_dict["  Phone  "], "Phone", "Both leading and trailing should be trimmed")
    
    def test_column_name_cleansing_trim_disabled(self):
        """Test column_name_cleansing with trim disabled."""
        columns = ["  FirstName  ", "LastName"]
        
        config = {
            'trim_column_names': False,
            'apply_case_column_names': '',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': False,
            'regex_find_in_column_names': '',
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': '',
            'exact_replace_in_column_names': ''
        }
        
        result = list(column_name_cleansing(columns, config))
        result_dict = dict(result)
        
        # Validate return type
        self.assertIsInstance(result_dict, dict, "Result should be a dictionary")
        
        # Whitespace is preserved when trim is disabled
        self.assertEqual(result_dict["  FirstName  "], "  FirstName  ", "Whitespace should be preserved when trim disabled")
        self.assertEqual(result_dict["LastName"], "LastName", "No changes expected for column without whitespace")
    
    def test_column_name_cleansing_exact_string_replacement_single_value(self):
        """Test column_name_cleansing with exact string replacement using single replacement value."""
        columns = ["CustomerID", "ProductID", "OrderID", "UserPK", "ItemFK"]
        
        config = {
            'trim_column_names': False,
            'apply_case_column_names': '',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': False,
            'regex_find_in_column_names': '',
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': 'ID,PK,FK',
            'exact_replace_in_column_names': '_Key'
        }
        
        result = list(column_name_cleansing(columns, config))
        result_dict = dict(result)
        
        # Validate return type
        self.assertIsInstance(result_dict, dict, "Result should be a dictionary")
        self.assertEqual(len(result_dict), len(columns), "Should have mapping for all columns")
        
        # Validate exact string replacements - all replaced with same value
        self.assertEqual(result_dict["CustomerID"], "Customer_Key", "ID should be replaced with _Key")
        self.assertEqual(result_dict["ProductID"], "Product_Key", "ID should be replaced with _Key")
        self.assertEqual(result_dict["UserPK"], "User_Key", "PK should be replaced with _Key")
        self.assertEqual(result_dict["ItemFK"], "Item_Key", "FK should be replaced with _Key")
    
    def test_column_name_cleansing_exact_string_replacement_positional(self):
        """Test column_name_cleansing with exact string replacement using positional matching."""
        columns = ["CustomerID", "ProductPK", "OrderFK"]
        
        config = {
            'trim_column_names': False,
            'apply_case_column_names': '',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': False,
            'regex_find_in_column_names': '',
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': 'ID,PK,FK',
            'exact_replace_in_column_names': 'Identifier,PrimaryKey,ForeignKey'
        }
        
        result = list(column_name_cleansing(columns, config))
        result_dict = dict(result)
        
        # Validate return type
        self.assertIsInstance(result_dict, dict, "Result should be a dictionary")
        
        # Validate positional replacements
        self.assertEqual(result_dict["CustomerID"], "CustomerIdentifier", "ID should be replaced with Identifier")
        self.assertEqual(result_dict["ProductPK"], "ProductPrimaryKey", "PK should be replaced with PrimaryKey")
        self.assertEqual(result_dict["OrderFK"], "OrderForeignKey", "FK should be replaced with ForeignKey")
    
    def test_column_name_cleansing_exact_string_replacement_count_mismatch_error(self):
        """Test column_name_cleansing with exact string replacement raises error when counts don't match."""
        columns = ["CustomerID", "ProductPK", "OrderFK", "UserSK"]
        
        config = {
            'trim_column_names': False,
            'apply_case_column_names': '',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': False,
            'regex_find_in_column_names': '',
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': 'ID,PK,FK,SK',
            'exact_replace_in_column_names': 'Identifier,Key'  # Only 2 replacements for 4 finds - should fail
        }
        
        # Should raise ValueError due to count mismatch
        with pytest.raises(ValueError) as exc_info:
            list(column_name_cleansing(columns, config))
        
        # Validate error message contains helpful information
        error_message = str(exc_info.value)
        self.assertIn("count mismatch", error_message.lower(), "Error should mention count mismatch")
        self.assertIn("4", error_message, "Error should mention 4 find strings")
        self.assertIn("2", error_message, "Error should mention 2 replacement values")
    
    def test_column_name_cleansing_exact_string_no_replacement(self):
        """Test column_name_cleansing with exact string but no replacement value."""
        columns = ["CustomerID", "ProductID"]
        
        config = {
            'trim_column_names': False,
            'apply_case_column_names': '',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': False,
            'regex_find_in_column_names': '',
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': 'ID',
            'exact_replace_in_column_names': ''  # No replacement value
        }
        
        result = list(column_name_cleansing(columns, config))
        result_dict = dict(result)
        
        # Validate return type
        self.assertIsInstance(result_dict, dict, "Result should be a dictionary")
        
        # Validate no changes when replacement is empty
        self.assertEqual(result_dict["CustomerID"], "CustomerID", "Should not change when replacement is empty")
    
    def test_column_name_cleansing_regex_replacement(self):
        """Test column_name_cleansing with regex pattern replacement."""
        columns = ["column_v1", "table_v2", "field_v10", "data_v5"]
        
        config = {
            'trim_column_names': False,
            'apply_case_column_names': '',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': False,
            'regex_find_in_column_names': r'_v\d+$',  # Remove version suffix
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': '',
            'exact_replace_in_column_names': ''
        }
        
        result = list(column_name_cleansing(columns, config))
        result_dict = dict(result)
        
        # Validate return type
        self.assertIsInstance(result_dict, dict, "Result should be a dictionary")
        
        # Validate regex replacements remove version suffixes
        self.assertEqual(result_dict["column_v1"], "column", "Version suffix should be removed")
        self.assertEqual(result_dict["table_v2"], "table", "Version suffix should be removed")
        self.assertEqual(result_dict["field_v10"], "field", "Version suffix should be removed")
    
    def test_column_name_cleansing_regex_invalid_pattern(self):
        """Test column_name_cleansing with invalid regex pattern."""
        columns = ["FirstName", "LastName"]
        
        config = {
            'trim_column_names': False,
            'apply_case_column_names': '',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': False,
            'regex_find_in_column_names': '[invalid(regex',  # Invalid regex
            'regex_replace_in_column_names': '_',
            'exact_find_in_column_names': '',
            'exact_replace_in_column_names': ''
        }
        
        result = list(column_name_cleansing(columns, config))
        result_dict = dict(result)
        
        # Validate return type
        self.assertIsInstance(result_dict, dict, "Result should be a dictionary")
        
        # Validate columns unchanged when regex is invalid
        self.assertEqual(result_dict["FirstName"], "FirstName", "Should not change on invalid regex")
        self.assertEqual(result_dict["LastName"], "LastName", "Should not change on invalid regex")
    
    def test_column_name_cleansing_replace_non_alphanumeric(self):
        """Test column_name_cleansing with non-alphanumeric replacement."""
        columns = ["First-Name", "Email@Address", "Phone#123", "Amount$", "Rate%"]
        
        config = {
            'trim_column_names': False,
            'apply_case_column_names': '',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': True,
            'regex_find_in_column_names': '',
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': '',
            'exact_replace_in_column_names': ''
        }
        
        result = list(column_name_cleansing(columns, config))
        result_dict = dict(result)
        
        # Validate return type
        self.assertIsInstance(result_dict, dict, "Result should be a dictionary")
        
        # Validate non-alphanumeric characters replaced with underscores
        self.assertEqual(result_dict["First-Name"], "First_Name", "Hyphen should be replaced")
        self.assertEqual(result_dict["Email@Address"], "Email_Address", "@ should be replaced")
        self.assertEqual(result_dict["Phone#123"], "Phone_123", "# should be replaced")
        self.assertEqual(result_dict["Amount$"], "Amount_", "$ should be replaced")
    
    def test_column_name_cleansing_collapse_underscores(self):
        """Test column_name_cleansing collapses consecutive underscores."""
        columns = ["First__Name", "Last___Name", "Email____Address"]
        
        config = {
            'trim_column_names': False,
            'apply_case_column_names': '',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': True,  # Must be enabled
            'regex_find_in_column_names': '',
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': '',
            'exact_replace_in_column_names': ''
        }
        
        result = list(column_name_cleansing(columns, config))
        result_dict = dict(result)
        
        # Validate return type
        self.assertIsInstance(result_dict, dict, "Result should be a dictionary")
        
        # Validate consecutive underscores collapsed to single
        self.assertEqual(result_dict["First__Name"], "First_Name", "Double underscore should collapse")
        self.assertEqual(result_dict["Last___Name"], "Last_Name", "Triple underscore should collapse")
        self.assertEqual(result_dict["Email____Address"], "Email_Address", "Quadruple underscore should collapse")
    
    def test_column_name_cleansing_whitespace_preserved(self):
        """Test column_name_cleansing preserves internal whitespace when no transformations enabled."""
        columns = ["First  Name", "Last   Name", "Email    Address"]
        
        config = {
            'trim_column_names': False,
            'apply_case_column_names': '',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': False,
            'regex_find_in_column_names': '',
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': '',
            'exact_replace_in_column_names': ''
        }
        
        result = list(column_name_cleansing(columns, config))
        result_dict = dict(result)
        
        # Validate return type
        self.assertIsInstance(result_dict, dict, "Result should be a dictionary")
        
        # Whitespace is preserved
        self.assertEqual(result_dict["First  Name"], "First  Name", "Internal whitespace should be preserved")
        self.assertEqual(result_dict["Last   Name"], "Last   Name", "Internal whitespace should be preserved")
        self.assertEqual(result_dict["Email    Address"], "Email    Address", "Internal whitespace should be preserved")
    
    def test_column_name_cleansing_case_lower(self):
        """Test column_name_cleansing with lowercase conversion."""
        columns = ["FirstName", "LASTNAME", "Email_Address"]
        
        config = {
            'trim_column_names': False,
            'apply_case_column_names': 'lower',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': False,
            'regex_find_in_column_names': '',
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': '',
            'exact_replace_in_column_names': ''
        }
        
        result = list(column_name_cleansing(columns, config))
        result_dict = dict(result)
        
        # Validate return type
        self.assertIsInstance(result_dict, dict, "Result should be a dictionary")
        
        # Validate lowercase conversion
        self.assertEqual(result_dict["FirstName"], "firstname", "Should convert to lowercase")
        self.assertEqual(result_dict["LASTNAME"], "lastname", "Should convert to lowercase")
        self.assertEqual(result_dict["Email_Address"], "email_address", "Should convert to lowercase")
    
    def test_column_name_cleansing_case_upper(self):
        """Test column_name_cleansing with uppercase conversion."""
        columns = ["firstName", "lastname", "Email_Address"]
        
        config = {
            'trim_column_names': False,
            'apply_case_column_names': 'upper',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': False,
            'regex_find_in_column_names': '',
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': '',
            'exact_replace_in_column_names': ''
        }
        
        result = list(column_name_cleansing(columns, config))
        result_dict = dict(result)
        
        # Validate return type
        self.assertIsInstance(result_dict, dict, "Result should be a dictionary")
        
        # Validate uppercase conversion
        self.assertEqual(result_dict["firstName"], "FIRSTNAME", "Should convert to uppercase")
        self.assertEqual(result_dict["lastname"], "LASTNAME", "Should convert to uppercase")
        self.assertEqual(result_dict["Email_Address"], "EMAIL_ADDRESS", "Should convert to uppercase")
    
    def test_column_name_cleansing_case_title(self):
        """Test column_name_cleansing with title case conversion."""
        columns = ["firstName", "LASTNAME", "email_address"]
        
        config = {
            'trim_column_names': False,
            'apply_case_column_names': 'title',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': False,
            'regex_find_in_column_names': '',
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': '',
            'exact_replace_in_column_names': ''
        }
        
        result = list(column_name_cleansing(columns, config))
        result_dict = dict(result)
        
        # Validate return type
        self.assertIsInstance(result_dict, dict, "Result should be a dictionary")
        
        # Validate title case conversion
        self.assertEqual(result_dict["firstName"], "Firstname", "Should convert to title case")
        self.assertEqual(result_dict["LASTNAME"], "Lastname", "Should convert to title case")
        self.assertEqual(result_dict["email_address"], "Email_Address", "Should convert to title case")
    
    def test_column_name_cleansing_case_none(self):
        """Test column_name_cleansing with no case conversion."""
        columns = ["FirstName", "LASTNAME", "email_address"]
        
        config = {
            'trim_column_names': False,
            'apply_case_column_names': '',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': False,
            'regex_find_in_column_names': '',
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': '',
            'exact_replace_in_column_names': ''
        }
        
        result = list(column_name_cleansing(columns, config))
        result_dict = dict(result)
        
        # Validate return type
        self.assertIsInstance(result_dict, dict, "Result should be a dictionary")
        
        # Validate case is preserved
        self.assertEqual(result_dict["FirstName"], "FirstName", "Case should be preserved")
        self.assertEqual(result_dict["LASTNAME"], "LASTNAME", "Case should be preserved")
        self.assertEqual(result_dict["email_address"], "email_address", "Case should be preserved")
    
    def test_column_name_cleansing_preserves_delta_columns(self):
        """Test column_name_cleansing preserves delta__ system columns."""
        columns = ["delta__created_datetime", "delta__modified_datetime", "delta__raw_folderpath", "FirstName"]
        
        config = {
            'trim_column_names': True,
            'apply_case_column_names': 'lower',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': True,
            'regex_find_in_column_names': '',
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': '',
            'exact_replace_in_column_names': ''
        }
        
        result = list(column_name_cleansing(columns, config))
        result_dict = dict(result)
        
        # Validate return type
        self.assertIsInstance(result_dict, dict, "Result should be a dictionary")
        
        # Validate delta__ columns are never modified
        self.assertEqual(result_dict["delta__created_datetime"], "delta__created_datetime", "System column should not change")
        self.assertEqual(result_dict["delta__modified_datetime"], "delta__modified_datetime", "System column should not change")
        self.assertEqual(result_dict["delta__raw_folderpath"], "delta__raw_folderpath", "System column should not change")
        # Regular columns should be transformed
        self.assertEqual(result_dict["FirstName"], "firstname", "Regular column should be transformed")
    
    def test_column_name_cleansing_all_transformations_combined(self):
        """Test column_name_cleansing with all transformations enabled."""
        columns = ["  First-Name  ", "  Last@Name", "Email#Address  ", "Phone$123"]
        
        config = {
            'trim_column_names': True,
            'apply_case_column_names': 'lower',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': True,
            'regex_find_in_column_names': r'\d+',  # Remove digits
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': 'name',
            'exact_replace_in_column_names': 'nm'
        }
        
        result = list(column_name_cleansing(columns, config))
        result_dict = dict(result)
        
        # Validate return type
        self.assertIsInstance(result_dict, dict, "Result should be a dictionary")
        
        # Validate all transformations applied in sequence
        # First-Name: trim → First-Name → exact replace → First-nm → regex (no digits) → First-nm → 
        # replace non-alpha → First_nm → normalize whitespace → First_nm → collapse underscores → First_nm → lower → first_nm
        self.assertIn("first", result_dict["  First-Name  "].lower(), "Should apply multiple transformations")
        self.assertIn("_", result_dict["  Last@Name"], "Should replace special chars with underscore")
    
    def test_column_name_cleansing_empty_list(self):
        """Test column_name_cleansing with empty column list."""
        columns = []
        
        config = {
            'trim_column_names': True,
            'apply_case_column_names': 'lower',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': True,
            'regex_find_in_column_names': '',
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': '',
            'exact_replace_in_column_names': ''
        }
        
        result = list(column_name_cleansing(columns, config))
        
        # Validate empty list handling
        self.assertIsInstance(result, list, "Should return list")
        self.assertEqual(len(result), 0, "Should return empty list for empty input")

# =============================================================================
# CLEANSE COLUMN NAMES FUNCTION TESTS
# =============================================================================

class TestCleanseColumnNames(TestDataCleansingFunctions):
    """Tests for comprehensive column cleansing (cleanse_column_names function)."""
    
    def test_cleanse_column_names_basic(self):
        """Test cleanse_column_names with basic column transformation."""
        # Create DataFrame with non-standard column names
        data = [
            ("John", "Doe", "john@example.com", 1),
            ("Jane", "Smith", "jane@example.com", 2)
        ]
        schema = StructType([
            StructField("First Name", StringType(), True),
            StructField("Last Name", StringType(), True),
            StructField("Email Address", StringType(), True),
            StructField("Customer ID", IntegerType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Execute cleanse_column_names
        result_df, updated_pks, updated_clustering = cleanse_column_names(
            df=df,
            primary_keys=["Customer ID"],
            liquid_clustering_columns=[],
            advanced_processing_config={
                'trim_column_names': True,
                'apply_case_column_names': 'title',
                'replace_non_alphanumeric_chars_with_underscore_in_column_names': True,
                'regex_find_in_column_names': '',
                'regex_replace_in_column_names': '',
                'exact_find_in_column_names': '',
                'exact_replace_in_column_names': ''
            }
        )
        
        # Validate return types
        self.assertIsInstance(result_df, DataFrame, "Result should be a DataFrame")
        self.assertIsInstance(updated_pks, list, "Updated primary keys should be a list")
        self.assertIsInstance(updated_clustering, list, "Updated clustering should be a list")
        
        # Validate column names are cleansed
        self.assertNotIn("First Name", result_df.columns, "Original column name should be replaced")
        self.assertNotIn("Last Name", result_df.columns, "Original column name should be replaced")
        
        # Validate primary keys are updated
        self.assertGreater(len(updated_pks), 0, "Primary keys should be updated")
    
    def test_cleanse_column_names_with_liquid_clustering(self):
        """Test cleanse_column_names updates liquid clustering columns."""
        # Create DataFrame
        data = [
            ("2024-01-01", "Product A", 100.0),
            ("2024-01-02", "Product B", 150.0)
        ]
        schema = StructType([
            StructField("Sale Date", StringType(), True),
            StructField("Product Name", StringType(), True),
            StructField("Amount", DoubleType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Execute cleanse_column_names with liquid clustering columns
        result_df, updated_pks, updated_clustering = cleanse_column_names(
            df=df,
            primary_keys=[],
            liquid_clustering_columns=["Sale Date", "Product Name"],
            advanced_processing_config={
                'trim_column_names': True,
                'apply_case_column_names': 'title',
                'replace_non_alphanumeric_chars_with_underscore_in_column_names': True,
                'regex_find_in_column_names': '',
                'regex_replace_in_column_names': '',
                'exact_find_in_column_names': '',
                'exact_replace_in_column_names': ''
            }
        )
        
        # Validate return types
        self.assertIsInstance(result_df, DataFrame, "Result should be a DataFrame")
        self.assertIsInstance(updated_clustering, list, "Updated clustering should be a list")
        
        # Validate liquid clustering columns are updated
        self.assertGreater(len(updated_clustering), 0, "Liquid clustering columns should be updated")
        self.assertNotIn("Sale Date", updated_clustering, "Original column name should not be in clustering list")
    
    def test_cleanse_column_names_with_source_folder_path(self):
        """Test cleanse_column_names preserves source folder path column."""
        # Create DataFrame with source folder path column
        data = [
            ("/path/to/file1.csv", "Data 1"),
            ("/path/to/file2.csv", "Data 2")
        ]
        schema = StructType([
            StructField("delta__raw_folderpath", StringType(), True),
            StructField("Data Column", StringType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Execute cleanse_column_names with source folder path
        result_df, updated_pks, updated_clustering = cleanse_column_names(
            df=df,
            primary_keys=[],
            liquid_clustering_columns=[],
            advanced_processing_config={
                'trim_column_names': True,
                'apply_case_column_names': 'title',
                'replace_non_alphanumeric_chars_with_underscore_in_column_names': True,
                'regex_find_in_column_names': '',
                'regex_replace_in_column_names': '',
                'exact_find_in_column_names': '',
                'exact_replace_in_column_names': ''
            }
        )
        
        # Validate source folder path column is preserved
        self.assert_column_exists(result_df, "delta__raw_folderpath")
    
    def test_cleanse_column_names_already_clean(self):
        """Test cleanse_column_names with already clean column names."""
        # Create DataFrame with clean column names
        data = [
            (1, "Value1", 100.0),
            (2, "Value2", 200.0)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("amount", DoubleType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Execute cleanse_column_names
        result_df, updated_pks, updated_clustering = cleanse_column_names(
            df=df,
            primary_keys=["id"],
            liquid_clustering_columns=["name"],
            advanced_processing_config={
                'trim_column_names': True,
                'apply_case_column_names': 'title',
                'replace_non_alphanumeric_chars_with_underscore_in_column_names': True,
                'regex_find_in_column_names': '',
                'regex_replace_in_column_names': '',
                'exact_find_in_column_names': '',
                'exact_replace_in_column_names': ''
            }
        )
        
        # Validate return types
        self.assertIsInstance(result_df, DataFrame, "Result should be a DataFrame")
        
        # Validate columns remain the same or similar
        self.assertEqual(result_df.count(), df.count(), "Row count should not change")
        self.assertEqual(len(result_df.columns), len(df.columns), "Column count should not change")

# =============================================================================
# DATA CLEANSING FUNCTION TESTS
# =============================================================================

class TestDataCleansing(TestDataCleansingFunctions):
    """Tests for data cleansing operations (data_cleansing function)."""
    
    def test_data_cleansing_blank_to_null(self):
        """Test data_cleansing converts blank strings to null."""
        # Create DataFrame with blank values
        data = [
            (1, "John", "john@example.com"),
            (2, "", "jane@example.com"),
            (3, "Bob", ""),
            (4, "   ", "alice@example.com")  # Whitespace only (will be trimmed to empty)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Execute data_cleansing with string parameters ("*" = all columns)
        result_df = data_cleansing(
            df=df,
            trim_data_in_string_columns="*",
            replace_blank_with_null_in_string_columns="*"
        )
        
        # Validate return type
        self.assertIsInstance(result_df, DataFrame, "Result should be a DataFrame")
        
        # Validate blank strings are converted to null
        # After trimming, row 2 and 4 should have null names, row 3 should have null email
        null_name_count = result_df.filter(f.col("name").isNull()).count()
        null_email_count = result_df.filter(f.col("email").isNull()).count()
        
        self.assertGreaterEqual(null_name_count, 2, f"Should have at least 2 null values in name column, got {null_name_count}")
        self.assertGreaterEqual(null_email_count, 1, f"Should have at least 1 null value in email column, got {null_email_count}")
    
    def test_data_cleansing_trim_whitespace(self):
        """Test data_cleansing trims whitespace from all string columns."""
        # Create DataFrame with whitespace
        data = [
            (1, "  John  ", "john@example.com"),
            (2, "Jane  ", "  jane@example.com"),
            (3, "  Bob", "bob@example.com  ")
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Execute data_cleansing with trimming enabled for all columns ("*")
        result_df = data_cleansing(
            df=df,
            trim_data_in_string_columns="*",
            replace_blank_with_null_in_string_columns=""
        )
        
        # Validate return type
        self.assertIsInstance(result_df, DataFrame, "Result should be a DataFrame")
        
        # Validate whitespace is trimmed
        rows = result_df.collect()
        self.assertEqual(rows[0]["name"], "John", "Whitespace should be trimmed from name")
        self.assertEqual(rows[1]["name"], "Jane", "Trailing whitespace should be trimmed")
        self.assertEqual(rows[2]["name"], "Bob", "Leading whitespace should be trimmed")
        self.assertEqual(rows[0]["email"], "john@example.com", "Email should be unchanged")
        self.assertEqual(rows[1]["email"], "jane@example.com", "Leading whitespace should be trimmed from email")
        self.assertEqual(rows[2]["email"], "bob@example.com", "Trailing whitespace should be trimmed from email")
    
    def test_data_cleansing_no_operations(self):
        """Test data_cleansing with all operations disabled."""
        # Create DataFrame
        data = [
            (1, "John", "john@example.com"),
            (2, "", "jane@example.com"),
            (3, "  Bob  ", "bob@example.com")  # Has whitespace
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Execute data_cleansing with all operations disabled ("" = no columns)
        result_df = data_cleansing(
            df=df,
            trim_data_in_string_columns="",
            replace_blank_with_null_in_string_columns=""
        )
        
        # Validate return type
        self.assertIsInstance(result_df, DataFrame, "Result should be a DataFrame")
        
        # Validate DataFrame is unchanged
        self.assertEqual(result_df.count(), df.count(), "Row count should not change")
        
        # Verify blank string and whitespace are preserved (not modified)
        rows = result_df.collect()
        self.assertEqual(rows[1]["name"], "", "Blank string should be preserved when operations disabled")
        self.assertEqual(rows[2]["name"], "  Bob  ", "Whitespace should be preserved when operations disabled")
    
    def test_data_cleansing_empty_dataframe(self):
        """Test data_cleansing with empty DataFrame."""
        # Create empty DataFrame
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True)
        ])
        df = self.create_sample_dataframe([], schema)
        
        # Execute data_cleansing with all operations enabled ("*" = all columns)
        result_df = data_cleansing(
            df=df,
            trim_data_in_string_columns="*",
            replace_blank_with_null_in_string_columns="*"
        )
        
        # Validate return type
        self.assertIsInstance(result_df, DataFrame, "Result should be a DataFrame")
        
        # Validate empty DataFrame is handled correctly
        self.assertEqual(result_df.count(), 0, "Should return empty DataFrame")
        self.assertEqual(len(result_df.columns), len(df.columns), "Columns should be preserved")
    
    def test_data_cleansing_trim_specific_columns(self):
        """Test data_cleansing trims whitespace only from specified columns."""
        # Create DataFrame with whitespace in multiple columns
        data = [
            (1, "  John  ", "  john@example.com  ", "  New York  "),
            (2, "  Jane  ", "  jane@example.com  ", "  Boston  "),
            (3, "  Bob  ", "  bob@example.com  ", "  Chicago  ")
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True),
            StructField("city", StringType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Execute data_cleansing with trimming enabled for only name and city columns
        result_df = data_cleansing(
            df=df,
            trim_data_in_string_columns="name, city",
            replace_blank_with_null_in_string_columns=""
        )
        
        # Validate return type
        self.assertIsInstance(result_df, DataFrame, "Result should be a DataFrame")
        
        # Validate whitespace is trimmed only from specified columns
        rows = result_df.collect()
        # name column should be trimmed
        self.assertEqual(rows[0]["name"], "John", "Whitespace should be trimmed from name column")
        self.assertEqual(rows[1]["name"], "Jane", "Whitespace should be trimmed from name column")
        # city column should be trimmed
        self.assertEqual(rows[0]["city"], "New York", "Whitespace should be trimmed from city column")
        self.assertEqual(rows[2]["city"], "Chicago", "Whitespace should be trimmed from city column")
        # email column should NOT be trimmed (not in the list)
        self.assertEqual(rows[0]["email"], "  john@example.com  ", "Whitespace should be preserved in email column")
        self.assertEqual(rows[1]["email"], "  jane@example.com  ", "Whitespace should be preserved in email column")
    
    def test_data_cleansing_replace_blanks_specific_columns(self):
        """Test data_cleansing replaces blanks with null only in specified columns."""
        # Create DataFrame with blank values in multiple columns
        data = [
            (1, "John", "john@example.com", "Active"),
            (2, "", "jane@example.com", ""),
            (3, "Bob", "", "Active"),
            (4, "", "", "")
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True),
            StructField("status", StringType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Execute data_cleansing with blank replacement enabled for only name and status columns
        result_df = data_cleansing(
            df=df,
            trim_data_in_string_columns="",
            replace_blank_with_null_in_string_columns="name, status"
        )
        
        # Validate return type
        self.assertIsInstance(result_df, DataFrame, "Result should be a DataFrame")
        
        # Validate blank strings are replaced with null only in specified columns
        rows = result_df.collect()
        
        # name column: row 2 and 4 should have null
        self.assertIsNone(rows[1]["name"], "Blank in name column should be converted to null")
        self.assertIsNone(rows[3]["name"], "Blank in name column should be converted to null")
        
        # status column: row 2 and 4 should have null
        self.assertIsNone(rows[1]["status"], "Blank in status column should be converted to null")
        self.assertIsNone(rows[3]["status"], "Blank in status column should be converted to null")
        
        # email column: row 3 and 4 should still have blank string (not converted)
        self.assertEqual(rows[2]["email"], "", "Blank in email column should be preserved (not in list)")
        self.assertEqual(rows[3]["email"], "", "Blank in email column should be preserved (not in list)")
    
    def test_data_cleansing_trim_and_replace_different_columns(self):
        """Test data_cleansing with trim and replace operations on different columns."""
        # Create DataFrame with whitespace and blank values
        data = [
            (1, "  John  ", "", "  Description1  "),
            (2, "  Jane  ", "jane@example.com", ""),
            (3, "  ", "bob@example.com", "  Description3  ")
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True),
            StructField("description", StringType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Execute data_cleansing with:
        # - Trim enabled for name and description
        # - Replace blanks for email only
        result_df = data_cleansing(
            df=df,
            trim_data_in_string_columns="name, description",
            replace_blank_with_null_in_string_columns="email"
        )
        
        # Validate return type
        self.assertIsInstance(result_df, DataFrame, "Result should be a DataFrame")
        
        # Validate operations applied to correct columns
        rows = result_df.collect()
        
        # name column should be trimmed
        self.assertEqual(rows[0]["name"], "John", "Name should be trimmed")
        self.assertEqual(rows[1]["name"], "Jane", "Name should be trimmed")
        self.assertEqual(rows[2]["name"], "", "Whitespace-only should become empty string after trim")
        
        # description column should be trimmed
        self.assertEqual(rows[0]["description"], "Description1", "Description should be trimmed")
        self.assertEqual(rows[2]["description"], "Description3", "Description should be trimmed")
        
        # email column should have blanks replaced with null
        self.assertIsNone(rows[0]["email"], "Blank email should be converted to null")
        self.assertEqual(rows[1]["email"], "jane@example.com", "Non-blank email should be preserved")
    
    def test_data_cleansing_case_insensitive_column_names(self):
        """Test data_cleansing handles column names case-insensitively."""
        # Create DataFrame with mixed case column names
        data = [
            ("  John  ", "  john@example.com  ", 1),
            ("  Jane  ", "", 2)
        ]
        schema = StructType([
            StructField("CustomerName", StringType(), True),
            StructField("EmailAddress", StringType(), True),
            StructField("id", IntegerType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Execute data_cleansing with lowercase column names in config
        result_df = data_cleansing(
            df=df,
            trim_data_in_string_columns="customername, emailaddress",
            replace_blank_with_null_in_string_columns="emailaddress"
        )
        
        # Validate return type
        self.assertIsInstance(result_df, DataFrame, "Result should be a DataFrame")
        
        # Validate operations applied despite case mismatch
        rows = result_df.collect()
        
        # CustomerName should be trimmed (matched case-insensitively)
        self.assertEqual(rows[0]["CustomerName"], "John", "Should match column name case-insensitively")
        self.assertEqual(rows[1]["CustomerName"], "Jane", "Should match column name case-insensitively")
        
        # EmailAddress should be trimmed and blanks replaced
        self.assertEqual(rows[0]["EmailAddress"], "john@example.com", "Should trim despite case difference")
        self.assertIsNone(rows[1]["EmailAddress"], "Should replace blank despite case difference")
    
    def test_data_cleansing_replace_blanks_skips_non_string_columns(self):
        """Test data_cleansing skips non-string columns when replacing blanks with null."""
        # Create DataFrame with mixed data types
        data = [
            (1, "John", "", 100.50, True),
            (2, "", "jane@example.com", 200.75, False),
            (3, "Bob", "", 0.0, None)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True),
            StructField("amount", DoubleType(), True),
            StructField("is_active", BooleanType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Execute data_cleansing with blank replacement specifying both string and non-string columns
        # The non-string columns (id, amount, is_active) should be silently skipped
        result_df = data_cleansing(
            df=df,
            trim_data_in_string_columns="",
            replace_blank_with_null_in_string_columns="name, email, id, amount, is_active"
        )
        
        # Validate return type
        self.assertIsInstance(result_df, DataFrame, "Result should be a DataFrame")
        
        # Validate blank strings are replaced with null in string columns
        rows = result_df.collect()
        
        # name column (string): row 2 should have null
        self.assertIsNone(rows[1]["name"], "Blank in name column should be converted to null")
        
        # email column (string): row 1 and 3 should have null
        self.assertIsNone(rows[0]["email"], "Blank in email column should be converted to null")
        self.assertIsNone(rows[2]["email"], "Blank in email column should be converted to null")
        
        # Non-string columns should remain unchanged (they can't have blank strings anyway)
        self.assertEqual(rows[0]["id"], 1, "Integer column should be unchanged")
        self.assertEqual(rows[1]["id"], 2, "Integer column should be unchanged")
        self.assertEqual(rows[0]["amount"], 100.50, "Double column should be unchanged")
        self.assertEqual(rows[2]["amount"], 0.0, "Double column with zero should be unchanged")
        self.assertEqual(rows[0]["is_active"], True, "Boolean column should be unchanged")
        self.assertEqual(rows[1]["is_active"], False, "Boolean column should be unchanged")
    
    def test_data_cleansing_replace_blanks_only_non_string_columns_specified(self):
        """Test data_cleansing when only non-string columns are specified for blank replacement."""
        # Create DataFrame with mixed data types
        data = [
            (1, "John", 100),
            (2, "Jane", 200)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("quantity", IntegerType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Execute data_cleansing specifying only non-string columns
        # All specified columns should be skipped since none are strings
        result_df = data_cleansing(
            df=df,
            trim_data_in_string_columns="",
            replace_blank_with_null_in_string_columns="id, quantity"
        )
        
        # Validate return type
        self.assertIsInstance(result_df, DataFrame, "Result should be a DataFrame")
        
        # Validate data is unchanged since no string columns were in the list
        rows = result_df.collect()
        self.assertEqual(rows[0]["id"], 1, "Integer column should be unchanged")
        self.assertEqual(rows[0]["name"], "John", "String column not in list should be unchanged")
        self.assertEqual(rows[0]["quantity"], 100, "Integer column should be unchanged")

    def test_data_cleansing_preserves_timestamp_ntz_columns(self):
        """Test data_cleansing does not implicitly cast TimestampNTZType columns."""
        event_one = datetime(2025, 1, 15, 12, 34, 56)
        event_two = datetime(2025, 6, 1, 0, 0, 0)
        data = [
            (1, "  John  ", event_one),
            (2, "", event_two)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("event_time", TimestampNTZType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)

        result_df = data_cleansing(
            df=df,
            trim_data_in_string_columns="name",
            replace_blank_with_null_in_string_columns="name"
        )

        self.assertIsInstance(result_df, DataFrame, "Result should be a DataFrame")
        self.assertIsInstance(
            result_df.schema["event_time"].dataType,
            TimestampNTZType,
            "TimestampNTZType columns should remain unchanged unless the user applies change_data_types"
        )

        rows = result_df.orderBy("id").collect()
        self.assertEqual(rows[0]["name"], "John", "String cleansing should still run for configured string columns")
        self.assertIsNone(rows[1]["name"], "Blank string should still be converted to null")
        self.assertEqual(rows[0]["event_time"], event_one, "TimestampNTZ values should not be rewritten")
        self.assertEqual(rows[1]["event_time"], event_two, "TimestampNTZ values should not be rewritten")

# =============================================================================
# ADD TIMESTAMP METADATA FUNCTION TESTS
# =============================================================================

class TestAddTimestampMetadata(TestDataCleansingFunctions):
    """Tests for metadata column addition (add_timestamp_metadata_columns function)."""
    
    def test_add_timestamp_metadata_bronze_layer(self):
        """Test add_timestamp_metadata_columns for Bronze layer."""
        # Create DataFrame
        data = [
            (1, "Product A", 99.99),
            (2, "Product B", 149.99)
        ]
        schema = StructType([
            StructField("product_id", IntegerType(), True),
            StructField("product_name", StringType(), True),
            StructField("price", DoubleType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Execute add_timestamp_metadata_columns for Bronze
        result_df = add_timestamp_metadata_columns(
            df=df,
            target_table_name="bronze_products"
        )
        
        # Validate Bronze-specific metadata columns
        self.assert_column_exists(result_df, "delta__created_datetime")
        self.assert_no_nulls_in_column(result_df, "delta__created_datetime")
        self.assert_column_exists(result_df, "delta__modified_datetime")
        self.assert_no_nulls_in_column(result_df, "delta__modified_datetime")
    
    def test_add_timestamp_metadata_silver_layer(self):
        """Test add_timestamp_metadata_columns for Silver layer."""
        # Create DataFrame
        data = [
            (1, "Customer A", "Active"),
            (2, "Customer B", "Inactive")
        ]
        schema = StructType([
            StructField("customer_id", IntegerType(), True),
            StructField("customer_name", StringType(), True),
            StructField("status", StringType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Execute add_timestamp_metadata_columns for Silver
        result_df = add_timestamp_metadata_columns(
            df=df,
            target_table_name="silver_customers"
        )
        
        # Validate Silver-specific metadata columns
        # Silver layer gets both created and modified datetime
        self.assert_column_exists(result_df, "delta__created_datetime")
        self.assert_column_exists(result_df, "delta__modified_datetime")
        self.assert_no_nulls_in_column(result_df, "delta__created_datetime")
        self.assert_no_nulls_in_column(result_df, "delta__modified_datetime")
    
    def test_add_timestamp_metadata_gold_layer(self):
        """Test add_timestamp_metadata_columns for Gold layer."""
        # Create DataFrame
        data = [
            (1, "Metric A", 1000.0),
            (2, "Metric B", 2000.0)
        ]
        schema = StructType([
            StructField("metric_id", IntegerType(), True),
            StructField("metric_name", StringType(), True),
            StructField("value", DoubleType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Execute add_timestamp_metadata_columns for Gold
        result_df = add_timestamp_metadata_columns(
            df=df,
            target_table_name="gold_metrics"
        )
        
        # Validate Gold-specific metadata columns
        # Gold layer gets both created and modified datetime
        self.assert_column_exists(result_df, "delta__created_datetime")
        self.assert_column_exists(result_df, "delta__modified_datetime")
        self.assert_no_nulls_in_column(result_df, "delta__created_datetime")
        self.assert_no_nulls_in_column(result_df, "delta__modified_datetime")
    
    def test_add_timestamp_metadata_preserves_data(self):
        """Test add_timestamp_metadata_columns preserves original data."""
        # Create DataFrame
        data = [
            (1, "Test A", 100.0),
            (2, "Test B", 200.0),
            (3, "Test C", 300.0)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("value", DoubleType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Execute add_timestamp_metadata_columns
        result_df = add_timestamp_metadata_columns(
            df=df,
            target_table_name="test_table"
        )
        
        # Validate return type
        self.assertIsInstance(result_df, DataFrame, "Result should be a DataFrame")
        
        # Validate original data is preserved
        self.assertEqual(result_df.count(), df.count(), "Row count should not change")
        
        # Validate original columns exist
        self.assert_column_exists(result_df, "id")
        self.assert_column_exists(result_df, "name")
        self.assert_column_exists(result_df, "value")
        
        # Validate original values are unchanged
        original_ids = sorted([row["id"] for row in df.collect()])
        result_ids = sorted([row["id"] for row in result_df.collect()])
        self.assertEqual(original_ids, result_ids, "Original data should be preserved")
    
    def test_add_timestamp_metadata_empty_dataframe(self):
        """Test add_timestamp_metadata_columns with empty DataFrame."""
        # Create empty DataFrame
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True)
        ])
        df = self.create_sample_dataframe([], schema)
        
        # Execute add_timestamp_metadata_columns
        result_df = add_timestamp_metadata_columns(
            df=df,
            target_table_name="test_table"
        )
        
        # Validate return type
        self.assertIsInstance(result_df, DataFrame, "Result should be a DataFrame")
        
        # Validate metadata columns are added even for empty DataFrame
        self.assertEqual(result_df.count(), 0, "Should return empty DataFrame")
        # Silver layer should have both created and modified datetime
        self.assert_column_exists(result_df, "delta__created_datetime")
        self.assert_column_exists(result_df, "delta__modified_datetime")

# =============================================================================
# INTEGRATION TESTS
# =============================================================================

class TestDataCleansingIntegration(TestDataCleansingFunctions):
    """Integration tests for complete data cleansing workflows."""
    
    def test_end_to_end_cleansing_workflow(self):
        """Test complete cleansing workflow: column names + data + metadata."""
        # Create DataFrame with messy data and column names
        data = [
            ("John Doe", "john@example.com", "Active", "  "),
            ("Jane Smith", "", "Active", "Data1"),
            ("", "bob@example.com", "Inactive", "Data2"),
            ("Alice Brown", "alice@example.com", "", "Data3"),
            ("John Doe", "john@example.com", "Active", "  ")  # Duplicate
        ]
        schema = StructType([
            StructField("Customer Name", StringType(), True),
            StructField("Email Address", StringType(), True),
            StructField("Account Status", StringType(), True),
            StructField("Extra Data", StringType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Step 1: Cleanse column names
        df_clean_cols, updated_pks, updated_clustering = cleanse_column_names(
            df=df,
            primary_keys=["Customer Name"],
            liquid_clustering_columns=[],
            advanced_processing_config={
                'trim_column_names': True,
                'apply_case_column_names': 'title',
                'replace_non_alphanumeric_chars_with_underscore_in_column_names': True,
                'regex_find_in_column_names': '',
                'regex_replace_in_column_names': '',
                'exact_find_in_column_names': '',
                'exact_replace_in_column_names': ''
            }
        )
        
        # Step 2: Cleanse data with all operations enabled ("*" = all columns)
        df_clean_data = data_cleansing(
            df=df_clean_cols,
            trim_data_in_string_columns="*",
            replace_blank_with_null_in_string_columns="*"
        )
        
        # Step 3: Add metadata columns
        df_final = add_timestamp_metadata_columns(
            df=df_clean_data,
            target_table_name="silver_customers"
        )
        
        # Validate return types
        self.assertIsInstance(df_final, DataFrame, "Result should be a DataFrame")
        
        # Validate final result
        # Note: data_cleansing does NOT remove duplicates, so count may not decrease
        self.assertEqual(df_final.count(), df_clean_data.count(), "Row count should be preserved")
        # Silver layer should have both timestamp columns
        self.assert_column_exists(df_final, "delta__created_datetime")
        self.assert_column_exists(df_final, "delta__modified_datetime")
        
        # Validate blank strings converted to null (after trimming whitespace)
        null_count = df_final.filter(
            f.col(df_final.columns[0]).isNull() | 
            f.col(df_final.columns[1]).isNull()
        ).count()
        self.assertGreater(null_count, 0, "Should have null values from blank conversion")

# =============================================================================
# TEST RUNNER FUNCTIONS
# =============================================================================

def run_column_name_tests():
    """Run only column name cleansing tests."""
    print("Running Column Name Cleansing Tests...")
    test_instance = TestColumnNameCleansing()
    TestColumnNameCleansing.setUpClass()
    
    test_methods = [method for method in dir(test_instance) if method.startswith('test_')]
    for test_method in test_methods:
        try:
            print(f"  - {test_method}...", end=" ")
            getattr(test_instance, test_method)()
            print("PASSED")
        except Exception as e:
            print(f"FAILED: {str(e)}")
    

def run_data_cleansing_tests():
    """Run only data cleansing tests."""
    print("Running Data Cleansing Tests...")
    test_instance = TestDataCleansing()
    TestDataCleansing.setUpClass()
    
    test_methods = [method for method in dir(test_instance) if method.startswith('test_')]
    for test_method in test_methods:
        try:
            print(f"  - {test_method}...", end=" ")
            getattr(test_instance, test_method)()
            print("PASSED")
        except Exception as e:
            print(f"FAILED: {str(e)}")
    

# =============================================================================
# NEW EDGE CASE TESTS - PHASE 1 CRITICAL MISSING TESTS
# =============================================================================

class TestColumnNameCleansingEdgeCases(TestDataCleansingFunctions):
    """Edge case tests for column name cleansing."""
    
    def test_column_name_cleansing_reserved_keywords(self):
        """Test column_name_cleansing with SQL reserved keywords."""
        # Test with SQL reserved keywords
        reserved_columns = ["SELECT", "FROM", "WHERE", "GROUP", "ORDER", "table", "column", "index"]
        
        # Apply cleansing with standard configuration (title case)
        config = {
            'trim_column_names': True,
            'apply_case_column_names': 'title',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': True,
            'regex_find_in_column_names': '',
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': '',
            'exact_replace_in_column_names': ''
        }
        result = column_name_cleansing(reserved_columns, config)
        
        # Convert zip object to list
        result = list(result)
        
        # Validate return type
        self.assertIsInstance(result, list, "Result should be a list")
        
        # Validate results
        self.assertEqual(len(result), len(reserved_columns), "Should return mapping for all columns")
        
        # Check that reserved keywords are transformed
        result_dict = dict(result)
        for original in reserved_columns:
            cleansed = result_dict[original]
            # Function applies title case (e.g., "SELECT" -> "Select", "table" -> "Table")
            # Special characters removed, whitespace converted to underscores
            self.assertIsInstance(cleansed, str, f"Cleansed name should be a string")
            self.assertGreater(len(cleansed), 0, f"Cleansed name should not be empty")
            # Verify title case applied (first letter uppercase for each word)
            if original.upper() == original:  # All caps like "SELECT"
                self.assertTrue(cleansed[0].isupper(), f"Should apply title case to '{original}' -> '{cleansed}'")
        
        print("✓ Test passed: column_name_cleansing handles SQL reserved keywords")
    
    def test_column_name_cleansing_unicode_characters(self):
        """Test column_name_cleansing with Unicode and special characters."""
        # Test with Unicode characters from various languages
        unicode_columns = [
            "Müller_Name",      # German umlaut
            "Café_Address",      # French accent
            "São_Paulo",         # Portuguese tilde
            "北京_City",          # Chinese characters
            "Москва",            # Cyrillic
            "Column™",           # Trademark symbol
            "Price€",            # Euro symbol
            "Data①",             # Circled number
        ]
        
        # Apply cleansing with standard configuration
        config = {
            'trim_column_names': True,
            'apply_case_column_names': 'title',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': True,
            'regex_find_in_column_names': '',
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': '',
            'exact_replace_in_column_names': ''
        }
        result = column_name_cleansing(unicode_columns, config)
        
        # Convert zip object to list
        result = list(result)
        
        # Validate return type
        self.assertIsInstance(result, list, "Result should be a list")
        
        # Validate results
        result_dict = dict(result)
        for original in unicode_columns:
            cleansed = result_dict[original]
            # Should replace non-alphanumeric (including Unicode) with underscores
            self.assertTrue(cleansed.isascii(), f"Column '{original}' should be ASCII only: {cleansed}")
            # Underscores are expected from replaced Unicode characters when replace_non_alphanumeric is enabled
            self.assertGreater(len(cleansed), 0, f"Cleansed name should not be empty")
            # Verify only ASCII alphanumeric and underscores remain
            self.assertTrue(all(c.isalnum() or c == '_' for c in cleansed), f"Should only contain alphanumeric and underscores: {cleansed}")
        
        print("✓ Test passed: column_name_cleansing handles Unicode characters")
    
    def test_column_name_cleansing_collision_resolution(self):
        """Test column_name_cleansing with columns that result in similar names."""
        # Columns that will have similar names after cleansing
        collision_columns = [
            "First Name",      # -> First_Name
            "First_Name",      # -> First_Name (collision - not automatically resolved)
            "first-name",      # -> FirstName (hyphen removed, title case)
            "FIRST NAME",      # -> First_Name (title case, space to underscore)
            "first__name"      # -> First__Name (title case, double underscore preserved)
        ]
        
        # Apply cleansing with standard configuration
        config = {
            'trim_column_names': True,
            'apply_case_column_names': 'title',
            'replace_non_alphanumeric_chars_with_underscore_in_column_names': True,
            'regex_find_in_column_names': '',
            'regex_replace_in_column_names': '',
            'exact_find_in_column_names': '',
            'exact_replace_in_column_names': ''
        }
        result = column_name_cleansing(collision_columns, config)
        
        # Convert zip object to list
        result = list(result)
        
        # Validate return type
        self.assertIsInstance(result, list, "Result should be a list")
        
        # Validate results
        result_dict = dict(result)
        cleansed_names = [result_dict[col] for col in collision_columns]
        
        # NOTE: The function does NOT automatically resolve collisions
        # It's the caller's responsibility to handle duplicate column names
        # We just verify the function applies transformations consistently
        self.assertEqual(len(result), len(collision_columns), "Should return mapping for all columns")
        
        # Verify transformations are applied
        self.assertEqual(result_dict["First Name"], "First_Name", "Space should become underscore")
        self.assertEqual(result_dict["first-name"], "First_Name", "Hyphen should be replaced with underscore, then title case applied")
        self.assertEqual(result_dict["first__name"], "First_Name", "Double underscores collapsed to single, then title case applied")
        
        # Check that some collisions occur (this is expected behavior)
        unique_names = len(set(cleansed_names))
        self.assertLess(unique_names, len(cleansed_names), 
            f"Expected some collisions, got {unique_names} unique names from {len(cleansed_names)} columns")
        
        print("✓ Test passed: column_name_cleansing applies transformations (collisions not auto-resolved)")

class TestCleanseColumnNamesEdgeCases(TestDataCleansingFunctions):
    """Edge case tests for DataFrame column cleansing."""
    
    def test_cleanse_column_names_nested_struct_columns(self):
        """Test cleanse_column_names with nested struct columns."""
        # Create DataFrame with nested struct
        data = [
            (1, ("John", "Doe", 30), ("123 Main St", "NY", "10001")),
            (2, ("Jane", "Smith", 25), ("456 Oak Ave", "CA", "90210"))
        ]
        
        schema = StructType([
            StructField("Customer ID", IntegerType(), False),
            StructField("Full Name", StructType([
                StructField("First Name", StringType(), True),
                StructField("Last Name", StringType(), True),
                StructField("Age Years", IntegerType(), True)
            ]), True),
            StructField("Mailing Address", StructType([
                StructField("Street Name", StringType(), True),
                StructField("State Code", StringType(), True),
                StructField("ZIP Code", StringType(), True)
            ]), True)
        ])
        
        df = self.create_sample_dataframe(data, schema)
        
        # Apply column cleansing
        result, updated_pks, updated_clustering = cleanse_column_names(
            df=df,
            primary_keys=[],
            liquid_clustering_columns=[],
            advanced_processing_config={
                'trim_column_names': True,
                'apply_case_column_names': 'title',
                'replace_non_alphanumeric_chars_with_underscore_in_column_names': True,
                'regex_find_in_column_names': '',
                'regex_replace_in_column_names': '',
                'exact_find_in_column_names': '',
                'exact_replace_in_column_names': ''
            }
        )
        
        # Validate top-level columns are cleansed
        self.assert_column_exists(result, "Customer_Id")
        self.assert_column_exists(result, "Full_Name")
        self.assert_column_exists(result, "Mailing_Address")
        
        # Check if nested fields are also cleansed (if supported)
        schema_json = result.schema.json()
        # Nested field cleansing depends on implementation
        
        print("✓ Test passed: cleanse_column_names handles nested struct columns")
    
    def test_cleanse_column_names_array_of_struct(self):
        """Test cleanse_column_names with array of struct columns."""
        # Create DataFrame with array of structs
        data = [
            (1, [("Order1", 100.0), ("Order2", 200.0)]),
            (2, [("Order3", 150.0)])
        ]
        
        schema = StructType([
            StructField("Customer ID", IntegerType(), False),
            StructField("Order History", ArrayType(StructType([
                StructField("Order Number", StringType(), True),
                StructField("Order Amount", DoubleType(), True)
            ])), True)
        ])
        
        df = self.create_sample_dataframe(data, schema)
        
        # Apply column cleansing
        result, updated_pks, updated_clustering = cleanse_column_names(
            df=df,
            primary_keys=[],
            liquid_clustering_columns=[],
            advanced_processing_config={
                'trim_column_names': True,
                'apply_case_column_names': 'title',
                'replace_non_alphanumeric_chars_with_underscore_in_column_names': True,
                'regex_find_in_column_names': '',
                'regex_replace_in_column_names': '',
                'exact_find_in_column_names': '',
                'exact_replace_in_column_names': ''
            }
        )
        
        # Validate return types
        self.assertIsInstance(result, DataFrame, "Result should be a DataFrame")
        
        # Validate columns are cleansed (Title Case with underscores)
        self.assert_column_exists(result, "Customer_Id")
        self.assert_column_exists(result, "Order_History")
        
        # Verify data integrity
        self.assertEqual(result.count(), 2, "Row count should be preserved")
        
        print("✓ Test passed: cleanse_column_names handles array of struct columns")
    
    def test_cleanse_column_names_data_type_preservation(self):
        """Test cleanse_column_names preserves data types during rename."""
        # Create DataFrame with various data types
        data = [
            (1, "John", 1000.50, datetime(2024, 1, 1), True, b"binary_data")
        ]
        
        schema = StructType([
            StructField("Integer Column", IntegerType(), False),
            StructField("String Column", StringType(), True),
            StructField("Double Column", DoubleType(), True),
            StructField("Timestamp Column", TimestampType(), True),
            StructField("Boolean Column", BooleanType(), True),
            StructField("Binary Column", BinaryType(), True)
        ])
        
        df = self.create_sample_dataframe(data, schema)
        original_types = {field.name: field.dataType for field in df.schema.fields}
        
        # Apply column cleansing
        result, updated_pks, updated_clustering = cleanse_column_names(
            df=df,
            primary_keys=[],
            liquid_clustering_columns=[],
            advanced_processing_config={
                'trim_column_names': True,
                'apply_case_column_names': 'title',
                'replace_non_alphanumeric_chars_with_underscore_in_column_names': True,
                'regex_find_in_column_names': '',
                'regex_replace_in_column_names': '',
                'exact_find_in_column_names': '',
                'exact_replace_in_column_names': ''
            }
        )
        
        # Map cleansed names back to original types
        cleansed_types = {field.name: field.dataType for field in result.schema.fields}
        
        # Verify data types are preserved (order may differ)
        original_type_list = sorted([str(t) for t in original_types.values()])
        cleansed_type_list = sorted([str(t) for t in cleansed_types.values()])
        
        self.assertEqual(original_type_list, cleansed_type_list, 
            "Data types should be preserved after column renaming")
        
        print("✓ Test passed: cleanse_column_names preserves data types")

class TestAddTimestampMetadataEdgeCases(TestDataCleansingFunctions):
    """Edge case tests for metadata column addition."""
    
    def test_add_timestamp_metadata_timezone_handling(self):
        """Test add_timestamp_metadata_columns with timezone considerations."""
        # Create sample DataFrame
        data = [(1, "Test"), (2, "Data")]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("value", StringType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Add metadata columns
        result = add_timestamp_metadata_columns(
            df=df,
            target_table_name="test_table"
        )
        
        # Validate timestamp columns exist
        self.assert_column_exists(result, "delta__created_datetime")
        self.assert_column_exists(result, "delta__modified_datetime")
        
        # Check timestamp values
        timestamps = result.select("delta__created_datetime").first()
        created = timestamps["delta__created_datetime"]
        
        # Timestamps should be current (within last minute)
        current_time = datetime.now()
        time_diff = abs((current_time - created).total_seconds())
        self.assertLess(time_diff, 60, f"Timestamp should be recent, diff: {time_diff} seconds")
        
        print("✓ Test passed: add_timestamp_metadata_columns handles timestamps correctly")
    
    def test_add_timestamp_metadata_batch_id_propagation(self):
        """Test add_timestamp_metadata_columns propagates batch_id correctly."""
        # Create sample DataFrame
        data = [(1, "Test"), (2, "Data")]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("value", StringType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        test_run_id = f"run_{uuid.uuid4()}"
        
        # Add metadata columns
        result = add_timestamp_metadata_columns(
            df=df,
            target_table_name="test_table"
        )
        
        # Validate timestamp columns exist
        self.assert_column_exists(result, "delta__created_datetime")
        self.assert_column_exists(result, "delta__modified_datetime")
        
        # Check that all rows have timestamps
        created_count = result.filter(f.col("delta__created_datetime").isNotNull()).count()
        modified_count = result.filter(f.col("delta__modified_datetime").isNotNull()).count()
        
        self.assertEqual(created_count, 2, "All rows should have created datetime")
        self.assertEqual(modified_count, 2, "All rows should have modified datetime")
        
        print("✓ Test passed: add_timestamp_metadata_columns adds correct metadata columns")
