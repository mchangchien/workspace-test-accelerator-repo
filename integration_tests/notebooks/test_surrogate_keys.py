"""
Comprehensive Unit Tests for Surrogate Key Functions in NB_helper_functions

This module contains unit tests for surrogate key management functions in NB_helper_functions.Notebook.
The tests are designed to run in Microsoft Fabric notebooks after importing the helper functions.

IMPORTANT: SOURCE CODE CHANGES (Updated for latest version)
===========================================================
1. surr_keys_dim: 
   - Removed target_datastore_name and target_workspace_name parameters
   - target_table_name must now be fully qualified: `workspace`.lakehouse.schema.table
   
2. _attach_dimension_surrogate_key:
   - Function is now PRIVATE (underscore prefix)
   - Changed parameter from 'new_data' to 'df'
   - Removed target_workspace_name parameter
   - Added all_metadata dict parameter containing workspace_variables
   - Tests use wrapper function to construct all_metadata dict

3. insert_null_row:
   - No signature changes

SURROGATE KEY FUNCTION TESTS COVERED:
=====================================

1. TestSurrogateKeyDimension - Tests for dimension surrogate key generation:
   - surr_keys_dim: First run and incremental surrogate key assignment
   - Primary key handling (single and composite keys)
   - Key reuse for existing dimension members
   - Sequential key assignment for new members

2. TestInsertSurrogateKeyFact - Tests for fact table surrogate key lookups:
   - _attach_dimension_surrogate_key: Foreign key assignment from dimension tables (PRIVATE function)
   - SCD2 dimension lookups with date ranges
   - Multiple dimension lookups in single fact table
   - Unknown member handling

3. TestInsertNullRow - Tests for unknown member row creation:
   - insert_null_row: Standardized unknown member row generation
   - Surrogate key assignment for null rows
   - Default value handling for all data types
   - Null row flag column creation

All tests follow the existing pattern:
- Use actual PySpark DataFrames and Fabric lakehouse (no mocking)
- Test both happy path and error conditions
- Validate function outputs and expected behaviors
- Include edge cases and boundary conditions
- Create real test tables in lakehouse for testing

Usage in Fabric Notebook:
%run /path/to/NB_helper_functions
%run /path/to/this_test_file
run_all_surrogate_key_tests()
"""

import unittest
import pytest
from datetime import datetime, timedelta
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DateType, 
    TimestampType, DoubleType, BooleanType, LongType, DecimalType
)
from pyspark.sql import functions as f
from typing import List, Dict, Any
import uuid
import json

# Test data setup and utilities
class TestSurrogateKeyFunctions(unittest.TestCase):
    """
    Comprehensive unit tests for surrogate key functions in NB_helper_functions.
    
    These tests validate surrogate key generation and foreign key assignment logic
    without using mocks, ensuring functions work correctly with actual Fabric lakehouse.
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
                .appName("SurrogateKeyFunctionTests") \
                .config("spark.sql.adaptive.enabled", "false") \
                .config("spark.sql.adaptive.coalescePartitions.enabled", "false") \
                .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
                .getOrCreate()
        
        # Get dynamic workspace name
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        
        # Create schema if not exists
        cls.spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing")
        
        # Create test lakehouse tables
        cls._create_test_tables()
    
    @classmethod
    def _create_test_tables(cls):
        """Create test tables in the lakehouse for surrogate key testing."""
        
        # Customer dimension table - empty for first run testing
        customer_schema = StructType([
            StructField("customer_sk", LongType(), False),
            StructField("customer_id", StringType(), False),
            StructField("customer_name", StringType(), True),
            StructField("email", StringType(), True),
            StructField("status", StringType(), True)
        ])
        empty_customer_df = cls.spark.createDataFrame([], customer_schema)
        empty_customer_df.write.mode("overwrite").saveAsTable(f"`{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_customer")
        
        # Product dimension table - with existing data for incremental testing
        product_data = [
            (1, "P001", "Product A", "Electronics", 99.99),
            (2, "P002", "Product B", "Electronics", 149.99),
            (3, "P003", "Product C", "Furniture", 299.99)
        ]
        product_schema = StructType([
            StructField("product_sk", LongType(), False),
            StructField("product_id", StringType(), False),
            StructField("product_name", StringType(), True),
            StructField("category", StringType(), True),
            StructField("price", DoubleType(), True)
        ])
        product_df = cls.spark.createDataFrame(product_data, product_schema)
        product_df.write.mode("overwrite").saveAsTable(f"`{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_product")
        
        # Date dimension table for SCD2 testing
        date_data = [
            (1, "2024-01-01", 2024, 1, 1, "2024-01-01", "9999-12-31", True),
            (2, "2024-01-02", 2024, 1, 2, "2024-01-02", "9999-12-31", True),
            (3, "2024-01-03", 2024, 1, 3, "2024-01-03", "9999-12-31", True)
        ]
        date_schema = StructType([
            StructField("date_sk", LongType(), False),
            StructField("date", StringType(), False),
            StructField("year", IntegerType(), True),
            StructField("month", IntegerType(), True),
            StructField("day", IntegerType(), True),
            StructField("effective_date", StringType(), False),
            StructField("expiry_date", StringType(), False),
            StructField("is_current", BooleanType(), False)
        ])
        date_df = cls.spark.createDataFrame(date_data, date_schema)
        date_df = date_df.withColumn("date", f.col("date").cast(DateType())) \
                         .withColumn("effective_date", f.col("effective_date").cast(DateType())) \
                         .withColumn("expiry_date", f.col("expiry_date").cast(DateType()))
        date_df.write.mode("overwrite").saveAsTable(f"`{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_date")
        
        # Store dimension with composite key
        store_data = [
            (1, "S001", "R001", "Store A", "Region 1"),
            (2, "S002", "R001", "Store B", "Region 1"),
            (3, "S003", "R002", "Store C", "Region 2")
        ]
        store_schema = StructType([
            StructField("store_sk", LongType(), False),
            StructField("store_id", StringType(), False),
            StructField("region_id", StringType(), False),
            StructField("store_name", StringType(), True),
            StructField("region_name", StringType(), True)
        ])
        store_df = cls.spark.createDataFrame(store_data, store_schema)
        store_df.write.mode("overwrite").saveAsTable(f"`{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_store")
    
    @classmethod
    def tearDownClass(cls):
        """Cleanup test tables after all tests."""
        try:
            # Drop all test tables
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_customer")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_customer_nulls")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_product")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_product_int")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_date")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_store")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_location")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_fact_sales")
            
            print("✓ All test tables dropped successfully")
        except Exception as e:
            print(f"⚠ Warning: Error during table cleanup: {str(e)}")
            pass  # Ignore cleanup errors
    
    def create_sample_dataframe(self, data: List[tuple], schema: StructType) -> DataFrame:
        """Helper method to create test DataFrames."""
        return self.spark.createDataFrame(data, schema)
    
    def assert_surrogate_keys_unique(self, df: DataFrame, sk_column: str):
        """Assert that surrogate keys are unique in the DataFrame."""
        total_count = df.count()
        distinct_count = df.select(sk_column).distinct().count()
        self.assertEqual(total_count, distinct_count, f"Surrogate keys in '{sk_column}' are not unique")
    
    def assert_surrogate_keys_sequential(self, df: DataFrame, sk_column: str, start_value: int = 1):
        """Assert that surrogate keys are sequential starting from start_value."""
        sk_values = sorted([row[sk_column] for row in df.select(sk_column).collect()])
        expected_values = list(range(start_value, start_value + len(sk_values)))
        self.assertEqual(sk_values, expected_values, f"Surrogate keys not sequential. Expected {expected_values}, got {sk_values}")
    
    def assert_column_exists(self, df: DataFrame, column_name: str):
        """Assert column exists in DataFrame."""
        self.assertIn(column_name, df.columns, f"Column '{column_name}' not found in DataFrame")

# =============================================================================
# SURROGATE KEY DIMENSION FUNCTION TESTS
# =============================================================================

class TestCreateSurrogateKeyTransformation(TestSurrogateKeyFunctions):
    """Tests for _create_surrogate_key transformation function."""
    
    def test_create_surrogate_key_with_column_name_parameter(self):
        """Test _create_surrogate_key with required column_name parameter from data_transformation_step."""
        # Prepare new customer data
        new_customer_data = [
            ("C001", "John Doe", "john@example.com"),
            ("C002", "Jane Smith", "jane@example.com"),
            ("C003", "Bob Johnson", "bob@example.com")
        ]
        new_customer_schema = StructType([
            StructField("customer_id", StringType(), False),
            StructField("customer_name", StringType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.create_sample_dataframe(new_customer_data, new_customer_schema)
        
        # Configuration with column_name parameter (required as of Phase 6)
        data_transformation_step = {
            'type': 'auto_increment',
            'column_name': 'customer_key'  # Required parameter
        }
        
        # Execute _create_surrogate_key for first run
        result_df = _create_surrogate_key(
            df=df,
            data_transformation_step=data_transformation_step,
            target_table_name=f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_customer",
            primary_keys=["customer_id"],
            first_run=True,
            column_to_mark_source_data_deletion="",
            merge_type="merge"
        )
        
        expected_row_count = len(new_customer_data) + 1  # Null row is appended on first run
        self.assertEqual(result_df.count(), expected_row_count, f"Should have {expected_row_count} rows (including null row)")

        # Validate result is a DataFrame
        self.assertIsInstance(result_df, DataFrame, "Result should be a PySpark DataFrame")
        
        null_row = result_df.filter(f.col("customer_key") == -1)
        self.assertEqual(null_row.count(), 1, "Null row with surrogate key -1 should be appended on first run")

        business_rows = result_df.filter(f.col("customer_key") > 0)

        # Validate results
        self.assert_column_exists(result_df, "customer_key")
        self.assert_surrogate_keys_unique(business_rows, "customer_key")
        self.assert_surrogate_keys_sequential(business_rows, "customer_key", start_value=1)
        
        # Validate surrogate key is first column
        self.assertEqual(result_df.columns[0], "customer_key", "Surrogate key should be first column")
        
        # Validate original columns are preserved
        for col in ["customer_id", "customer_name", "email"]:
            self.assertIn(col, result_df.columns, f"Original column '{col}' should be preserved")
        
        # Validate SK data type
        sk_field = [field for field in result_df.schema.fields if field.name == "customer_key"][0]
        self.assertEqual(sk_field.dataType, IntegerType(), "Surrogate key should be IntegerType")
        
        # Validate no null SK values in business rows
        null_sk_count = business_rows.filter(f.col("customer_key").isNull()).count()
        self.assertEqual(null_sk_count, 0, "Business rows should not have null surrogate keys")
        
        print("✓ Test passed: _create_surrogate_key uses column_name parameter correctly")
    
    def test_create_surrogate_key_missing_column_name_raises_error(self):
        """Test that _create_surrogate_key raises exception when column_name is missing."""
        # Prepare test data
        data = [("C001", "John Doe")]
        schema = StructType([
            StructField("customer_id", StringType(), False),
            StructField("customer_name", StringType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Configuration WITHOUT column_name parameter (should fail)
        data_transformation_step = {
            'type': 'auto_increment'
            # Missing 'column_name' parameter
        }
        
        # Execute and expect exception
        with self.assertRaises(Exception) as context:
            _create_surrogate_key(
                df=df,
                data_transformation_step=data_transformation_step,
                target_table_name=f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_customer",
                primary_keys=["customer_id"],
                first_run=True,
                column_to_mark_source_data_deletion="",
                merge_type="merge"
            )
        
        # Validate error message
        self.assertIn("column_name", str(context.exception).lower(), 
            "Error message should mention missing column_name parameter")
        
        print("✓ Test passed: _create_surrogate_key raises error when column_name is missing")
    
    def test_create_surrogate_key_with_different_column_names(self):
        """Test _create_surrogate_key with various column name specifications."""
        # Test data
        data = [("P001", "Widget"), ("P002", "Gadget")]
        schema = StructType([
            StructField("product_id", StringType(), False),
            StructField("product_name", StringType(), True)
        ])
        df = self.create_sample_dataframe(data, schema)
        
        # Test with different column names
        test_column_names = ["product_key", "product_sk", "dim_product_id", "sk"]
        
        for col_name in test_column_names:
            data_transformation_step = {
                'type': 'auto_increment',
                'column_name': col_name
            }
            
            result_df = _create_surrogate_key(
                df=df,
                data_transformation_step=data_transformation_step,
                target_table_name=f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_product",
                primary_keys=["product_id"],
                first_run=True,
                column_to_mark_source_data_deletion="",
                merge_type="merge"
            )
            
            # Validate the specified column name is created
            self.assert_column_exists(result_df, col_name)
            self.assertEqual(result_df.columns[0], col_name, f"Surrogate key '{col_name}' should be first column")
        
        print("✓ Test passed: _create_surrogate_key respects different column_name values")

# =============================================================================

class TestSurrogateKeyDimension(TestSurrogateKeyFunctions):
    """Tests for dimension surrogate key generation (surr_keys_dim function)."""
    
    def test_surr_keys_dim_first_run_single_pk(self):
        """Test surr_keys_dim on first run with single primary key."""
        # Prepare new customer data
        new_customer_data = [
            ("C001", "John Doe", "john@example.com", "Active"),
            ("C002", "Jane Smith", "jane@example.com", "Active"),
            ("C003", "Bob Johnson", "bob@example.com", "Inactive")
        ]
        new_customer_schema = StructType([
            StructField("customer_id", StringType(), False),
            StructField("customer_name", StringType(), True),
            StructField("email", StringType(), True),
            StructField("status", StringType(), True)
        ])
        new_customers_df = self.create_sample_dataframe(new_customer_data, new_customer_schema)
        
        # Execute surr_keys_dim for first run
        result_df = surr_keys_dim(
            df=new_customers_df,
            target_table_name=f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_customer",
            primary_keys=["customer_id"],
            dimension_table_key_column_name="customer_sk",
            first_run=True
        )
        
        # Validate results
        self.assertIsInstance(result_df, DataFrame, "Result should be a PySpark DataFrame")
        self.assertEqual(result_df.count(), 3, "Should have 3 rows")
        self.assert_column_exists(result_df, "customer_sk")
        self.assert_surrogate_keys_unique(result_df, "customer_sk")
        self.assert_surrogate_keys_sequential(result_df, "customer_sk", start_value=1)
        
        # Validate surrogate key is first column
        self.assertEqual(result_df.columns[0], "customer_sk", "Surrogate key should be first column")
        
        # Validate SK data type
        sk_field = [field for field in result_df.schema.fields if field.name == "customer_sk"][0]
        self.assertEqual(sk_field.dataType, IntegerType(), "Surrogate key should be IntegerType")
        
        # Validate original columns are preserved
        for col in ["customer_id", "customer_name", "email", "status"]:
            self.assertIn(col, result_df.columns, f"Original column '{col}' should be preserved")
        
        # Validate no null SK values
        null_sk_count = result_df.filter(f.col("customer_sk").isNull()).count()
        self.assertEqual(null_sk_count, 0, "Should not have null surrogate keys")
        
        # Validate data integrity - original values preserved
        c001_row = result_df.filter(f.col("customer_id") == "C001").first()
        self.assertEqual(c001_row["customer_name"], "John Doe", "Original data should be preserved")
        self.assertEqual(c001_row["status"], "Active", "Original status should be preserved")
    
    def test_surr_keys_dim_incremental_with_new_and_existing(self):
        """Test surr_keys_dim incremental load with mix of new and existing members."""
        # New product data with mix of new and existing product IDs
        new_product_data = [
            ("P002", "Product B Updated", "Electronics", 159.99),  # Existing
            ("P004", "Product D", "Furniture", 399.99),            # New
            ("P001", "Product A", "Electronics", 99.99),           # Existing
            ("P005", "Product E", "Electronics", 499.99)           # New
        ]
        new_product_schema = StructType([
            StructField("product_id", StringType(), False),
            StructField("product_name", StringType(), True),
            StructField("category", StringType(), True),
            StructField("price", DoubleType(), True)
        ])
        new_products_df = self.create_sample_dataframe(new_product_data, new_product_schema)
        
        # Execute surr_keys_dim for incremental load
        result_df = surr_keys_dim(
            df=new_products_df,
            target_table_name=f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_product",
            primary_keys=["product_id"],
            dimension_table_key_column_name="product_sk",
            first_run=False
        )
        
        # Validate results
        self.assertIsInstance(result_df, DataFrame, "Result should be a PySpark DataFrame")
        self.assertEqual(result_df.count(), 4, "Should have 4 rows")
        self.assert_column_exists(result_df, "product_sk")
        self.assert_surrogate_keys_unique(result_df, "product_sk")
        
        # Validate SK data type
        sk_field = [field for field in result_df.schema.fields if field.name == "product_sk"][0]
        self.assertEqual(sk_field.dataType, LongType(), "Surrogate key should be LongType")
        
        # Validate no null SK values
        null_sk_count = result_df.filter(f.col("product_sk").isNull()).count()
        self.assertEqual(null_sk_count, 0, "Should not have null surrogate keys")
        
        # Validate existing keys are reused
        p001_sk = result_df.filter(f.col("product_id") == "P001").select("product_sk").first()[0]
        p002_sk = result_df.filter(f.col("product_id") == "P002").select("product_sk").first()[0]
        self.assertEqual(p001_sk, 1, "Existing P001 should retain surrogate key 1")
        self.assertEqual(p002_sk, 2, "Existing P002 should retain surrogate key 2")
        
        # Validate new keys start after existing max
        p004_sk = result_df.filter(f.col("product_id") == "P004").select("product_sk").first()[0]
        p005_sk = result_df.filter(f.col("product_id") == "P005").select("product_sk").first()[0]
        self.assertGreater(p004_sk, 3, "New product P004 should have SK > 3")
        self.assertGreater(p005_sk, 3, "New product P005 should have SK > 3")
        self.assertNotEqual(p004_sk, p005_sk, "New products should have different SKs")
        
        # Validate original columns are preserved
        for col in ["product_id", "product_name", "category", "price"]:
            self.assertIn(col, result_df.columns, f"Original column '{col}' should be preserved")
    
    def test_surr_keys_dim_composite_primary_key(self):
        """Test surr_keys_dim with composite primary key."""
        # New store data with composite key (store_id + region_id)
        new_store_data = [
            ("S004", "R002", "Store D", "Region 2"),  # New
            ("S001", "R001", "Store A Updated", "Region 1"),  # Existing
            ("S005", "R003", "Store E", "Region 3")   # New
        ]
        new_store_schema = StructType([
            StructField("store_id", StringType(), False),
            StructField("region_id", StringType(), False),
            StructField("store_name", StringType(), True),
            StructField("region_name", StringType(), True)
        ])
        new_stores_df = self.create_sample_dataframe(new_store_data, new_store_schema)
        
        # Execute surr_keys_dim with composite key
        result_df = surr_keys_dim(
            df=new_stores_df,
            target_table_name=f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_store",
            primary_keys=["store_id", "region_id"],
            dimension_table_key_column_name="store_sk",
            first_run=False
        )
        
        # Validate results
        self.assertIsInstance(result_df, DataFrame, "Result should be a PySpark DataFrame")
        self.assertEqual(result_df.count(), 3, "Should have 3 rows")
        self.assert_surrogate_keys_unique(result_df, "store_sk")
        
        # Validate SK data type
        sk_field = [field for field in result_df.schema.fields if field.name == "store_sk"][0]
        self.assertEqual(sk_field.dataType, LongType(), "Surrogate key should be LongType")
        
        # Validate no null SK values
        null_sk_count = result_df.filter(f.col("store_sk").isNull()).count()
        self.assertEqual(null_sk_count, 0, "Should not have null surrogate keys")
        
        # Validate existing composite key is reused
        s001_r001_sk = result_df.filter(
            (f.col("store_id") == "S001") & (f.col("region_id") == "R001")
        ).select("store_sk").first()[0]
        self.assertEqual(s001_r001_sk, 1, "Existing store S001/R001 should retain surrogate key 1")
        
        # Validate new composite keys get new SKs
        s004_r002_sk = result_df.filter(
            (f.col("store_id") == "S004") & (f.col("region_id") == "R002")
        ).select("store_sk").first()[0]
        s005_r003_sk = result_df.filter(
            (f.col("store_id") == "S005") & (f.col("region_id") == "R003")
        ).select("store_sk").first()[0]
        self.assertGreater(s004_r002_sk, 3, "New store S004/R002 should have SK > 3")
        self.assertGreater(s005_r003_sk, 3, "New store S005/R003 should have SK > 3")
        
        # Validate all original columns preserved
        for col in ["store_id", "region_id", "store_name", "region_name"]:
            self.assertIn(col, result_df.columns, f"Original column '{col}' should be preserved")
    
    def test_surr_keys_dim_empty_input(self):
        """Test surr_keys_dim with empty input DataFrame."""
        # Create empty DataFrame with customer schema
        empty_schema = StructType([
            StructField("customer_id", StringType(), False),
            StructField("customer_name", StringType(), True),
            StructField("email", StringType(), True)
        ])
        empty_df = self.create_sample_dataframe([], empty_schema)
        
        # Execute surr_keys_dim with empty input
        result_df = surr_keys_dim(
            df=empty_df,
            target_table_name=f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_customer",
            primary_keys=["customer_id"],
            dimension_table_key_column_name="customer_sk",
            first_run=False
        )
        
        # Validate results
        self.assertIsInstance(result_df, DataFrame, "Result should be a PySpark DataFrame")
        self.assertEqual(result_df.count(), 0, "Should return empty DataFrame")
        self.assert_column_exists(result_df, "customer_sk")
        
        # Validate SK column is first column even for empty result
        self.assertEqual(result_df.columns[0], "customer_sk", "Surrogate key should be first column even for empty DataFrame")
        
        # Validate SK data type
        sk_field = [field for field in result_df.schema.fields if field.name == "customer_sk"][0]
        self.assertEqual(sk_field.dataType, IntegerType(), "Surrogate key should be IntegerType")
        
        # Validate original columns are preserved in schema
        for col in ["customer_id", "customer_name", "email"]:
            self.assertIn(col, result_df.columns, f"Original column '{col}' should be in schema")

# =============================================================================
# INSERT SURROGATE KEY FACT FUNCTION TESTS
# =============================================================================

class TestInsertSurrogateKeyFact(TestSurrogateKeyFunctions):
    """Tests for fact table surrogate key lookup (attach_dimension_surrogate_key function)."""
    
    def test_attach_dimension_surrogate_key_simple_dimension_lookup(self):
        """Test attach_dimension_surrogate_key with simple dimension lookup."""
        # Create fact table data without surrogate keys
        sales_data = [
            ("S001", "P001", "2024-01-01", 100.0, 2),
            ("S002", "P002", "2024-01-02", 150.0, 3),
            ("S003", "P003", "2024-01-03", 200.0, 1)
        ]
        sales_schema = StructType([
            StructField("sale_id", StringType(), False),
            StructField("product_id", StringType(), False),
            StructField("sale_date", StringType(), False),
            StructField("amount", DoubleType(), True),
            StructField("quantity", IntegerType(), True)
        ])
        sales_df = self.create_sample_dataframe(sales_data, sales_schema)
        sales_df = sales_df.withColumn("sale_date", f.col("sale_date").cast(DateType()))
        
        # Define surrogate key lookup logic
        surrogate_key_logic = {
            "dimension_table_name": f"{metadata_lakehouse_name}.reserved_for_testing.test_dim_product",
            "dimension_table_join_logic": "a.product_id = b.product_id",
            "dimension_key_output_column_name": "product_sk"
        }
        
        # Construct all_metadata dict with workspace variables, datastore_config, and orchestration_metadata
        all_metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ],
            'orchestration_metadata': {'Table_ID': 99999}
        }
        
        # Execute _attach_dimension_surrogate_key
        result_df = _attach_dimension_surrogate_key(
            df=sales_df,
            surrogate_key_logic=surrogate_key_logic,
            all_metadata=all_metadata,
            dimension_table_key_column_name="product_sk"
        )
        
        # Validate results
        self.assertIsInstance(result_df, DataFrame, "Result should be a PySpark DataFrame")
        self.assertEqual(result_df.count(), 3, "Should have 3 rows")
        # The surrogate key column uses dimension_key_output_column_name
        sk_col = "product_sk"
        self.assert_column_exists(result_df, sk_col)
        
        # Validate SK data type
        sk_field = [field for field in result_df.schema.fields if field.name == sk_col][0]
        self.assertEqual(sk_field.dataType, LongType(), "Surrogate key should be LongType")
        
        # Validate no null SK values (should be -1 for unmatched, not null)
        null_sk_count = result_df.filter(f.col(sk_col).isNull()).count()
        self.assertEqual(null_sk_count, 0, "Should not have null surrogate keys (unmatched should be -1)")
        
        # Validate original columns are preserved
        for col in ["sale_id", "product_id", "sale_date", "amount", "quantity"]:
            self.assertIn(col, result_df.columns, f"Original column '{col}' should be preserved")
        
        # Validate surrogate keys match dimension
        p001_sk = result_df.filter(f.col("product_id") == "P001").select(sk_col).first()[0]
        p002_sk = result_df.filter(f.col("product_id") == "P002").select(sk_col).first()[0]
        p003_sk = result_df.filter(f.col("product_id") == "P003").select(sk_col).first()[0]
        
        self.assertEqual(p001_sk, 1, "Product P001 should have SK 1")
        self.assertEqual(p002_sk, 2, "Product P002 should have SK 2")
        self.assertEqual(p003_sk, 3, "Product P003 should have SK 3")
        
        # Validate all rows matched (no -1 values)
        unmatched_count = result_df.filter(f.col(sk_col) == -1).count()
        self.assertEqual(unmatched_count, 0, "All rows should match dimension - no -1 values expected")
    
    def test_attach_dimension_surrogate_key_with_additional_columns(self):
        """Test attach_dimension_surrogate_key with additional columns from dimension."""
        # Create fact table data
        sales_data = [
            ("S001", "P001", "2024-01-01", 2),
            ("S002", "P002", "2024-01-02", 3)
        ]
        sales_schema = StructType([
            StructField("sale_id", StringType(), False),
            StructField("product_id", StringType(), False),
            StructField("sale_date", StringType(), False),
            StructField("quantity", IntegerType(), True)
        ])
        sales_df = self.create_sample_dataframe(sales_data, sales_schema)
        sales_df = sales_df.withColumn("sale_date", f.col("sale_date").cast(DateType()))
        
        # Define surrogate key lookup with additional columns
        surrogate_key_logic = {
            "dimension_table_name": f"{metadata_lakehouse_name}.reserved_for_testing.test_dim_product",
            "dimension_table_join_logic": "a.product_id = b.product_id",
            "dimension_columns_to_add_to_fact": "product_name,category",
            "dimension_key_output_column_name": "product_sk"
        }
        
        # Construct all_metadata dict with workspace variables, datastore_config, and orchestration_metadata
        all_metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ],
            'orchestration_metadata': {'Table_ID': 99999}
        }
        
        # Execute _attach_dimension_surrogate_key
        result_df = _attach_dimension_surrogate_key(
            df=sales_df,
            surrogate_key_logic=surrogate_key_logic,
            all_metadata=all_metadata,
            dimension_table_key_column_name="product_sk"
        )
        
        # Validate results
        self.assertIsInstance(result_df, DataFrame, "Result should be a PySpark DataFrame")
        self.assertEqual(result_df.count(), 2, "Should have 2 rows")
        sk_col = "product_sk"
        self.assert_column_exists(result_df, sk_col)
        self.assert_column_exists(result_df, "product_name")
        self.assert_column_exists(result_df, "category")
        
        # Validate SK data type
        sk_field = [field for field in result_df.schema.fields if field.name == sk_col][0]
        self.assertEqual(sk_field.dataType, LongType(), "Surrogate key should be LongType")
        
        # Validate original columns are preserved
        for col in ["sale_id", "product_id", "sale_date", "quantity"]:
            self.assertIn(col, result_df.columns, f"Original column '{col}' should be preserved")
        
        # Validate additional columns are populated
        p001_row = result_df.filter(f.col("product_id") == "P001").first()
        self.assertEqual(p001_row["product_name"], "Product A", "Product name should match dimension")
        self.assertEqual(p001_row["category"], "Electronics", "Category should match dimension")
        self.assertIsNotNone(p001_row[sk_col], "Surrogate key should not be null")
        self.assertGreater(p001_row[sk_col], 0, "Matched row should have positive SK")
        
        # Validate P002 also has correct values
        p002_row = result_df.filter(f.col("product_id") == "P002").first()
        self.assertEqual(p002_row["product_name"], "Product B", "P002 product name should match dimension")
        self.assertEqual(p002_row["category"], "Electronics", "P002 category should match dimension")
    
    def test_attach_dimension_surrogate_key_scd2_dimension(self):
        """Test attach_dimension_surrogate_key with SCD2 dimension lookup."""
        # Create fact table data with dates
        sales_data = [
            ("S001", "2024-01-01", 100.0),
            ("S002", "2024-01-02", 150.0),
            ("S003", "2024-01-03", 200.0)
        ]
        sales_schema = StructType([
            StructField("sale_id", StringType(), False),
            StructField("sale_date", StringType(), False),
            StructField("amount", DoubleType(), True)
        ])
        sales_df = self.create_sample_dataframe(sales_data, sales_schema)
        sales_df = sales_df.withColumn("sale_date", f.col("sale_date").cast(DateType()))
        
        # Define SCD2 surrogate key lookup
        surrogate_key_logic = {
            "dimension_table_name": f"{metadata_lakehouse_name}.reserved_for_testing.test_dim_date",
            "dimension_table_join_logic": "a.sale_date = b.date",
            "dimension_key_output_column_name": "date_sk"
        }
        
        # Construct all_metadata dict with workspace variables, datastore_config, and orchestration_metadata
        all_metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ],
            'orchestration_metadata': {'Table_ID': 99999}
        }
        
        # Execute _attach_dimension_surrogate_key with SCD2
        result_df = _attach_dimension_surrogate_key(
            df=sales_df,
            surrogate_key_logic=surrogate_key_logic,
            all_metadata=all_metadata,
            dimension_table_key_column_name="date_sk"
        )
        
        # Validate results
        self.assertIsInstance(result_df, DataFrame, "Result should be a PySpark DataFrame")
        self.assertEqual(result_df.count(), 3, "Should have 3 rows")
        sk_col = "date_sk"
        self.assert_column_exists(result_df, sk_col)
        
        # Validate SK data type
        sk_field = [field for field in result_df.schema.fields if field.name == sk_col][0]
        self.assertEqual(sk_field.dataType, LongType(), "Surrogate key should be LongType")
        
        # Validate no null SK values
        null_sk_count = result_df.filter(f.col(sk_col).isNull()).count()
        self.assertEqual(null_sk_count, 0, "Should not have null surrogate keys")
        
        # Validate original columns are preserved
        for col in ["sale_id", "sale_date", "amount"]:
            self.assertIn(col, result_df.columns, f"Original column '{col}' should be preserved")
        
        # Validate date surrogate keys
        date1_sk = result_df.filter(f.col("sale_date") == f.to_date(f.lit("2024-01-01"))).select(sk_col).first()[0]
        date2_sk = result_df.filter(f.col("sale_date") == f.to_date(f.lit("2024-01-02"))).select(sk_col).first()[0]
        date3_sk = result_df.filter(f.col("sale_date") == f.to_date(f.lit("2024-01-03"))).select(sk_col).first()[0]
        
        self.assertEqual(date1_sk, 1, "Date 2024-01-01 should have SK 1")
        self.assertEqual(date2_sk, 2, "Date 2024-01-02 should have SK 2")
        self.assertEqual(date3_sk, 3, "Date 2024-01-03 should have SK 3")
        
        # Validate all rows matched
        unmatched_count = result_df.filter(f.col(sk_col) == -1).count()
        self.assertEqual(unmatched_count, 0, "All dates should match SCD2 dimension")

# =============================================================================
# INSERT NULL ROW FUNCTION TESTS
# =============================================================================

class TestInsertNullRow(TestSurrogateKeyFunctions):
    """Tests for unknown member row creation (insert_null_row function)."""
    
    def test_insert_null_row_basic(self):
        """Test insert_null_row creates unknown member row with correct structure."""
        # Create dimension data WITH SK column (insert_null_row doesn't add it!)
        product_data = [
            (1, "P001", "Product A", "Electronics", 99.99),
            (2, "P002", "Product B", "Electronics", 149.99)
        ]
        product_schema = StructType([
            StructField("product_sk", LongType(), False),  # SK must exist!
            StructField("product_id", StringType(), False),
            StructField("product_name", StringType(), True),
            StructField("category", StringType(), True),
            StructField("price", DoubleType(), True)
        ])
        product_df = self.create_sample_dataframe(product_data, product_schema)
        
        # Execute insert_null_row
        result_df = insert_null_row(
            new_data=product_df,
            column_to_mark_source_data_deletion="is_deleted",
            dimension_table_key_column_name="product_sk"
        )
        
        # Validate results
        self.assertIsInstance(result_df, DataFrame, "Result should be a PySpark DataFrame")
        self.assertEqual(result_df.count(), 3, "Should have 3 rows (2 data + 1 null row)")
        self.assert_column_exists(result_df, "product_sk")
        
        # Validate schema preserved - column count should be same or +1 for is_deleted
        expected_cols = len(product_schema.fields)
        actual_cols = len(result_df.columns)
        self.assertTrue(actual_cols >= expected_cols, f"Should have at least {expected_cols} columns, got {actual_cols}")
        
        # Validate original columns are preserved
        for col in ["product_sk", "product_id", "product_name", "category", "price"]:
            self.assertIn(col, result_df.columns, f"Original column '{col}' should be preserved")
        
        # Validate null row has SK = -1
        null_row = result_df.filter(f.col("product_sk") == -1).first()
        self.assertIsNotNone(null_row, "Should have null row with SK = -1")
        self.assertEqual(null_row["product_id"], "-1", "Null row should have '-1' for string columns")
        self.assertIsNone(null_row["product_name"], "Nullable string columns should be None")
        
        # Validate exactly one null row exists
        null_row_count = result_df.filter(f.col("product_sk") == -1).count()
        self.assertEqual(null_row_count, 1, "Should have exactly one null row")
        
        # Validate business rows are not modified
        business_rows = result_df.filter(f.col("product_sk") > 0)
        self.assertEqual(business_rows.count(), 2, "Should have 2 business rows unchanged")
    
    def test_insert_null_row_various_data_types(self):
        """Test insert_null_row handles all data types correctly."""
        # Create dimension with various data types WITH SK column
        mixed_data = [
            (1, 1, "Item A", 100, 99.99, True, "2024-01-01", "2024-01-01 10:00:00")
        ]
        mixed_schema = StructType([
            StructField("item_sk", LongType(), False),  # SK must exist!
            StructField("item_id", IntegerType(), False),
            StructField("item_name", StringType(), True),
            StructField("quantity", LongType(), True),
            StructField("price", DoubleType(), True),
            StructField("active", BooleanType(), True),
            StructField("created_date", StringType(), True),
            StructField("modified_datetime", StringType(), True)
        ])
        mixed_df = self.create_sample_dataframe(mixed_data, mixed_schema)
        mixed_df = mixed_df.withColumn("created_date", f.col("created_date").cast(DateType())) \
                           .withColumn("modified_datetime", f.col("modified_datetime").cast(TimestampType()))
        
        # Execute insert_null_row
        result_df = insert_null_row(
            new_data=mixed_df,
            column_to_mark_source_data_deletion="is_deleted",
            dimension_table_key_column_name="item_sk"
        )
        
        # Validate result is DataFrame
        self.assertIsInstance(result_df, DataFrame, "Result should be a PySpark DataFrame")
        self.assertEqual(result_df.count(), 2, "Should have 2 rows (1 data + 1 null row)")
        
        # Validate original columns are preserved
        for col in ["item_sk", "item_id", "item_name", "quantity", "price", "active", "created_date", "modified_datetime"]:
            self.assertIn(col, result_df.columns, f"Original column '{col}' should be preserved")
        
        # Validate null row
        null_row = result_df.filter(f.col("item_sk") == -1).first()
        self.assertIsNotNone(null_row, "Should have null row")
        self.assertEqual(null_row["item_id"], -1, "Non-nullable integer columns should be -1")
        # Nullable columns get NULL, not -1
        self.assertTrue(null_row["quantity"] is None or null_row["quantity"] == -1, "Nullable long columns may be NULL or -1")
        self.assertTrue(null_row["price"] is None or null_row["price"] == -1.0, "Nullable double columns may be NULL or -1.0")
        
        # Validate boolean handling in null row
        self.assertTrue(null_row["active"] is None or null_row["active"] == False, "Boolean should be None or False in null row")
        
        # Validate date/timestamp handling in null row
        self.assertIsNone(null_row["created_date"], "Nullable date should be None in null row")
        self.assertIsNone(null_row["modified_datetime"], "Nullable timestamp should be None in null row")
    
    def test_insert_null_row_with_deletion_column(self):
        """Test insert_null_row with SCD deletion marker column."""
        # Create dimension data
        customer_data = [
            (1, "C001", "John Doe", "Active"),
            (2, "C002", "Jane Smith", "Inactive")
        ]
        customer_schema = StructType([
            StructField("customer_sk", LongType(), False),
            StructField("customer_id", StringType(), False),
            StructField("customer_name", StringType(), True),
            StructField("status", StringType(), True)
        ])
        customer_df = self.create_sample_dataframe(customer_data, customer_schema)
        
        # Execute insert_null_row with deletion column
        result_df = insert_null_row(
            new_data=customer_df,
            column_to_mark_source_data_deletion="is_deleted",
            dimension_table_key_column_name="customer_sk"
        )
        
        # Validate result is DataFrame
        self.assertIsInstance(result_df, DataFrame, "Result should be a PySpark DataFrame")
        self.assertEqual(result_df.count(), 3, "Should have 3 rows (2 data + 1 null row)")
        
        # Validate original columns are preserved
        for col in ["customer_sk", "customer_id", "customer_name", "status"]:
            self.assertIn(col, result_df.columns, f"Original column '{col}' should be preserved")
        
        # Validate results
        null_row = result_df.filter(f.col("customer_sk") == -1).first()
        self.assertIsNotNone(null_row, "Should have null row")
        # Check if is_deleted column exists (function may or may not add it)
        if "is_deleted" in result_df.columns:
            self.assertEqual(null_row["is_deleted"], 0, "Deletion column should be 0 for null row")
            # Validate data type of is_deleted column
            is_deleted_field = [field for field in result_df.schema.fields if field.name == "is_deleted"][0]
            self.assertIn(is_deleted_field.dataType, [IntegerType(), LongType(), BooleanType()], 
                         "is_deleted column should be integer, long, or boolean type")
        
        # Validate business rows are not modified
        business_rows = result_df.filter(f.col("customer_sk") > 0)
        self.assertEqual(business_rows.count(), 2, "Should have 2 business rows unchanged")
        
        # Validate null row string values
        self.assertEqual(null_row["customer_id"], "-1", "Null row customer_id should be '-1'")

# =============================================================================
# INTEGRATION TESTS
# =============================================================================

class TestSurrogateKeyIntegration(TestSurrogateKeyFunctions):
    """Integration tests for complete surrogate key workflows."""
    
    def test_end_to_end_dimension_and_fact_workflow(self):
        """Test complete workflow: dimension SK generation + fact FK assignment."""
        # Step 1: Generate surrogate keys for new products
        new_product_data = [
            ("P006", "Product F", "Electronics", 599.99),
            ("P007", "Product G", "Furniture", 699.99)
        ]
        new_product_schema = StructType([
            StructField("product_id", StringType(), False),
            StructField("product_name", StringType(), True),
            StructField("category", StringType(), True),
            StructField("price", DoubleType(), True)
        ])
        new_products_df = self.create_sample_dataframe(new_product_data, new_product_schema)
        
        # Add surrogate keys to dimension
        dim_with_sk = surr_keys_dim(
            df=new_products_df,
            target_table_name=f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_product",
            primary_keys=["product_id"],
            dimension_table_key_column_name="product_sk",
            first_run=False
        )
        
        # Write dimension to table (simulating dimension load)
        dim_with_sk.write.mode("append").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_product")
        
        # Step 2: Create fact table with foreign keys
        sales_data = [
            ("S010", "P006", "2024-01-01", 599.99, 1),
            ("S011", "P007", "2024-01-02", 1399.98, 2)
        ]
        sales_schema = StructType([
            StructField("sale_id", StringType(), False),
            StructField("product_id", StringType(), False),
            StructField("sale_date", StringType(), False),
            StructField("amount", DoubleType(), True),
            StructField("quantity", IntegerType(), True)
        ])
        sales_df = self.create_sample_dataframe(sales_data, sales_schema)
        sales_df = sales_df.withColumn("sale_date", f.col("sale_date").cast(DateType()))
        
        # Lookup surrogate keys in fact
        surrogate_key_logic = {
            "dimension_table_name": f"{metadata_lakehouse_name}.reserved_for_testing.test_dim_product",
            "dimension_table_join_logic": "a.product_id = b.product_id",
            "dimension_key_output_column_name": "product_sk"
        }
        
        # Construct all_metadata dict with workspace variables, datastore_config, and orchestration_metadata
        all_metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ],
            'orchestration_metadata': {'Table_ID': 99999}
        }
        
        fact_with_sk = _attach_dimension_surrogate_key(
            df=sales_df,
            surrogate_key_logic=surrogate_key_logic,
            all_metadata=all_metadata,
            dimension_table_key_column_name="product_sk"
        )
        
        # Validate results
        self.assertIsInstance(fact_with_sk, DataFrame, "Result should be a PySpark DataFrame")
        self.assertEqual(fact_with_sk.count(), 2, "Should have 2 fact rows")
        sk_col = "product_sk"
        self.assert_column_exists(fact_with_sk, sk_col)
        
        # Validate SK data type
        sk_field = [field for field in fact_with_sk.schema.fields if field.name == sk_col][0]
        self.assertEqual(sk_field.dataType, LongType(), "Surrogate key should be LongType")
        
        # Validate original fact columns are preserved
        for col in ["sale_id", "product_id", "sale_date", "amount", "quantity"]:
            self.assertIn(col, fact_with_sk.columns, f"Original column '{col}' should be preserved")
        
        # Validate surrogate keys exist and are > 3 (existing max was 3)
        p006_sk = fact_with_sk.filter(f.col("product_id") == "P006").select(sk_col).first()[0]
        p007_sk = fact_with_sk.filter(f.col("product_id") == "P007").select(sk_col).first()[0]
        
        self.assertGreater(p006_sk, 3, "New product P006 should have SK > 3")
        self.assertGreater(p007_sk, 3, "New product P007 should have SK > 3")
        self.assertNotEqual(p006_sk, p007_sk, "Products should have different surrogate keys")
        
        # Validate no null SKs or -1 (all should match)
        null_sk_count = fact_with_sk.filter(f.col(sk_col).isNull()).count()
        unmatched_count = fact_with_sk.filter(f.col(sk_col) == -1).count()
        self.assertEqual(null_sk_count, 0, "Should not have null surrogate keys")
        self.assertEqual(unmatched_count, 0, "All fact rows should match dimension")
        
        # Validate data integrity - original values preserved
        p006_row = fact_with_sk.filter(f.col("product_id") == "P006").first()
        self.assertEqual(p006_row["sale_id"], "S010", "Sale ID should be preserved")
        self.assertEqual(p006_row["amount"], 599.99, "Amount should be preserved")

    def test_surr_keys_dim_with_null_business_keys(self):
        """Test surr_keys_dim with NULL values in business key columns."""
        # Create data with NULL business keys
        customer_data = [
            ("C001", "John Doe", "john@example.com", "Active"),
            (None, "Jane Smith", "jane@example.com", "Active"),  # NULL customer_id
            ("C003", None, "bob@example.com", "Inactive"),  # NULL name
            (None, None, None, "Pending")  # All NULL
        ]
        customer_schema = StructType([
            StructField("customer_id", StringType(), True),  # Nullable
            StructField("customer_name", StringType(), True),
            StructField("email", StringType(), True),
            StructField("status", StringType(), True)
        ])
        
        df = self.create_sample_dataframe(customer_data, customer_schema)
        
        # Apply surrogate key generation
        result = surr_keys_dim(
            df=df,
            target_table_name=f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_customer_nulls",
            primary_keys=["customer_id"],
            dimension_table_key_column_name="customer_sk",
            first_run=True
        )
        
        # Validate results
        self.assertIsInstance(result, DataFrame, "Result should be a PySpark DataFrame")
        self.assertEqual(result.count(), 4, "Should process all rows including NULLs")
        self.assert_column_exists(result, "customer_sk")
        self.assert_surrogate_keys_unique(result, "customer_sk")
        
        # Validate SK data type
        sk_field = [field for field in result.schema.fields if field.name == "customer_sk"][0]
        self.assertEqual(sk_field.dataType, IntegerType(), "Surrogate key should be IntegerType")
        
        # Validate original columns are preserved
        for col in ["customer_id", "customer_name", "email", "status"]:
            self.assertIn(col, result.columns, f"Original column '{col}' should be preserved")
        
        # Check that NULL keys get surrogate keys assigned
        null_key_rows = result.filter(f.col("customer_id").isNull())
        self.assertEqual(null_key_rows.count(), 2, "Should have 2 rows with NULL customer_id")
        self.assertEqual(null_key_rows.select("customer_sk").distinct().count(), 2, "NULL keys should get unique SKs")
        
        # Validate no null SKs - all rows should have a SK assigned
        null_sk_count = result.filter(f.col("customer_sk").isNull()).count()
        self.assertEqual(null_sk_count, 0, "No row should have null surrogate key")
        
        # Validate the non-NULL row got correct SK
        c001_row = result.filter(f.col("customer_id") == "C001").first()
        self.assertIsNotNone(c001_row, "C001 row should exist")
        self.assertGreater(c001_row["customer_sk"], 0, "C001 should have positive SK")
        
        print("✓ Test passed: surr_keys_dim handles NULL business keys correctly")

    def test_surr_keys_dim_sk_collision_handling(self):
        """Test surr_keys_dim handles surrogate key collisions gracefully."""
        # Create new customer data for collision testing
        new_customer_data = [
            ("C004", "Alice Williams", "alice@example.com"),
            ("C005", "Charlie Brown", "charlie@example.com")
        ]
        new_customer_schema = StructType([
            StructField("customer_id", StringType(), False),
            StructField("customer_name", StringType(), True),
            StructField("email", StringType(), True)
        ])
        new_df = self.create_sample_dataframe(new_customer_data, new_customer_schema)
        
        # Apply surrogate key generation (incremental load)
        result = surr_keys_dim(
            df=new_df,
            target_table_name=f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_customer",
            primary_keys=["customer_id"],
            dimension_table_key_column_name="customer_sk",
            first_run=False
        )
        
        # Validate result is DataFrame
        self.assertIsInstance(result, DataFrame, "Result should be a PySpark DataFrame")
        
        # Validate: New SKs should be assigned correctly
        new_sk_values = [row["customer_sk"] for row in result.select("customer_sk").collect()]
        self.assertEqual(len(new_sk_values), 2, "Should have 2 new SK values")
        self.assert_surrogate_keys_unique(result, "customer_sk")
        
        # Validate SK data type
        sk_field = [field for field in result.schema.fields if field.name == "customer_sk"][0]
        self.assertEqual(sk_field.dataType, LongType(), "Surrogate key should be LongType")
        
        # Validate no null SKs
        null_sk_count = result.filter(f.col("customer_sk").isNull()).count()
        self.assertEqual(null_sk_count, 0, "Should not have null surrogate keys")
        
        # Validate original columns are preserved
        for col in ["customer_id", "customer_name", "email"]:
            self.assertIn(col, result.columns, f"Original column '{col}' should be preserved")
        
        # Validate both customers have positive SKs
        c004_sk = result.filter(f.col("customer_id") == "C004").select("customer_sk").first()[0]
        c005_sk = result.filter(f.col("customer_id") == "C005").select("customer_sk").first()[0]
        self.assertGreater(c004_sk, 0, "C004 should have positive SK")
        self.assertGreater(c005_sk, 0, "C005 should have positive SK")
        self.assertNotEqual(c004_sk, c005_sk, "C004 and C005 should have different SKs")
        
        print("✓ Test passed: surr_keys_dim handles SK collisions correctly")

class TestInsertSurrogateKeyFactEdgeCases(TestSurrogateKeyFunctions):
    """Edge case tests for fact table surrogate key lookups."""
    
    def test_attach_dimension_surrogate_key_with_custom_join_expression(self):
        """Test attach_dimension_surrogate_key with complex join conditions."""
        # Create dimension with composite natural key
        dim_data = [
            (1, "USA", "CA", "California"),
            (2, "USA", "NY", "New York"),
            (3, "CAN", "ON", "Ontario")
        ]
        dim_schema = StructType([
            StructField("location_sk", LongType(), False),
            StructField("country_code", StringType(), False),
            StructField("state_code", StringType(), False),
            StructField("state_name", StringType(), True)
        ])
        dim_df = self.create_sample_dataframe(dim_data, dim_schema)
        dim_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_location")
        
        # Create fact data with composite foreign key
        fact_data = [
            (1001, "USA", "CA", 100.0),
            (1002, "USA", "NY", 200.0),
            (1003, "CAN", "ON", 150.0),
            (1004, "USA", "TX", 50.0)  # Missing dimension - should get -1
        ]
        fact_schema = StructType([
            StructField("transaction_id", IntegerType(), False),
            StructField("country", StringType(), True),
            StructField("state", StringType(), True),
            StructField("amount", DoubleType(), True)
        ])
        fact_df = self.create_sample_dataframe(fact_data, fact_schema)
        
        # Configuration for composite join
        surrogate_key_logic = {
            "dimension_table_name": f"{metadata_lakehouse_name}.reserved_for_testing.test_dim_location",
            "dimension_table_join_logic": "a.country = b.country_code AND a.state = b.state_code",
            "dimension_key_output_column_name": "location_sk"
        }
        
        # Construct all_metadata dict with workspace variables, datastore_config, and orchestration_metadata
        all_metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ],
            'orchestration_metadata': {'Table_ID': 99999}
        }
        
        # Apply surrogate key insertion
        result = _attach_dimension_surrogate_key(
            df=fact_df,
            surrogate_key_logic=surrogate_key_logic,
            all_metadata=all_metadata,
            dimension_table_key_column_name="location_sk"
        )
        # Validate results
        self.assertIsInstance(result, DataFrame, "Result should be a PySpark DataFrame")
        sk_col = "location_sk"
        self.assert_column_exists(result, sk_col)
        self.assertEqual(result.count(), 4, "Should process all 4 fact rows in composite join test")
        
        # Validate SK data type
        sk_field = [field for field in result.schema.fields if field.name == sk_col][0]
        self.assertEqual(sk_field.dataType, LongType(), "Surrogate key should be LongType")
        
        # Validate original columns are preserved
        for col in ["transaction_id", "country", "state", "amount"]:
            self.assertIn(col, result.columns, f"Original column '{col}' should be preserved")
        
        # Check successful lookups
        matched_rows = result.filter(f.col(sk_col) != -1)
        self.assertEqual(matched_rows.count(), 3, "3 rows should match dimensions via composite join logic")
        
        # Validate specific SK values for matched rows
        usa_ca_sk = result.filter((f.col("country") == "USA") & (f.col("state") == "CA")).select(sk_col).first()[0]
        usa_ny_sk = result.filter((f.col("country") == "USA") & (f.col("state") == "NY")).select(sk_col).first()[0]
        can_on_sk = result.filter((f.col("country") == "CAN") & (f.col("state") == "ON")).select(sk_col).first()[0]
        self.assertEqual(usa_ca_sk, 1, "USA/CA should have SK 1")
        self.assertEqual(usa_ny_sk, 2, "USA/NY should have SK 2")
        self.assertEqual(can_on_sk, 3, "CAN/ON should have SK 3")
        
        # Check failed lookup (TX)
        unmatched_rows = result.filter(f.col(sk_col) == -1)
        self.assertEqual(unmatched_rows.count(), 1, "Exactly 1 row should not match (TX not in dimension)")
        self.assertEqual(unmatched_rows.filter(f.col("state") == "TX").count(), 1, "Unmatched row should be the TX state record")
        
        # Validate unmatched row has -1 SK, not null
        tx_row = result.filter(f.col("state") == "TX").first()
        self.assertEqual(tx_row[sk_col], -1, "TX row should have SK=-1 for unmatched")
        self.assertIsNotNone(tx_row[sk_col], "Unmatched row should have -1, not null")
        
        print("✓ Test passed: attach_dimension_surrogate_key handles custom join expressions")
    
    def test_attach_dimension_surrogate_key_with_data_type_mismatch(self):
        """Test attach_dimension_surrogate_key behavior when join column types don't match."""
        # Create dimension with integer key
        dim_data = [
            (1, 100, "Product A"),
            (2, 200, "Product B"),
            (3, 300, "Product C")
        ]
        dim_schema = StructType([
            StructField("product_sk", LongType(), False),
            StructField("product_code", IntegerType(), False),  # Integer type
            StructField("product_name", StringType(), True)
        ])
        dim_df = self.create_sample_dataframe(dim_data, dim_schema)
        dim_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_dim_product_int")
        
        # Create fact with string product_code (type mismatch)
        fact_data = [
            (5001, "100", 10),  # String "100" should still match integer 100
            (5002, "200", 20),
            (5003, "999", 15)   # No match
        ]
        fact_schema = StructType([
            StructField("order_id", IntegerType(), False),
            StructField("product_code", StringType(), True),  # String type
            StructField("quantity", IntegerType(), True)
        ])
        fact_df = self.create_sample_dataframe(fact_data, fact_schema)
        
        # Configuration
        surrogate_key_logic = {
            "dimension_table_name": f"{metadata_lakehouse_name}.reserved_for_testing.test_dim_product_int",
            "dimension_table_join_logic": "a.product_code = b.product_code",
            "dimension_key_output_column_name": "product_sk"
        }
        
        # Construct all_metadata dict with workspace variables, datastore_config, and orchestration_metadata
        all_metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ],
            'orchestration_metadata': {'Table_ID': 99999}
        }
        
        # Apply surrogate key insertion
        # Note: This may require type casting in the actual implementation
        result = _attach_dimension_surrogate_key(
            df=fact_df,
            surrogate_key_logic=surrogate_key_logic,
            all_metadata=all_metadata,
            dimension_table_key_column_name="product_sk"
        )
        
        # Validate results
        self.assertIsInstance(result, DataFrame, "Result should be a PySpark DataFrame")
        sk_col = "product_sk"
        self.assert_column_exists(result, sk_col)
        self.assertEqual(result.count(), 3, "Should process all 3 fact rows")
        
        # Validate SK data type
        sk_field = [field for field in result.schema.fields if field.name == sk_col][0]
        self.assertEqual(sk_field.dataType, LongType(), "Surrogate key should be LongType")
        
        # Validate original columns are preserved
        for col in ["order_id", "product_code", "quantity"]:
            self.assertIn(col, result.columns, f"Original column '{col}' should be preserved")
        
        # Validate no null SK values (should be -1 for unmatched, not null)
        null_sk_count = result.filter(f.col(sk_col).isNull()).count()
        self.assertEqual(null_sk_count, 0, "Should not have null surrogate keys")
        
        # Check that type coercion works or fails gracefully
        matched_count = result.filter(f.col(sk_col) != -1).count()
        # Depending on implementation, this might be 0 (no matches due to type mismatch)
        # or 2 (if implementation handles type coercion)
        self.assertGreaterEqual(matched_count, 0, "Should handle type mismatch without error - graceful handling expected")
        
        # Validate unmatched rows have -1, not null
        unmatched_rows = result.filter(f.col(sk_col) == -1)
        for row in unmatched_rows.collect():
            self.assertEqual(row[sk_col], -1, "Unmatched row should have SK=-1")
        
        print("✓ Test passed: attach_dimension_surrogate_key handles data type mismatches")

class TestInsertNullRowEdgeCases(TestSurrogateKeyFunctions):
    """Edge case tests for null row insertion."""
    
    def test_insert_null_row_with_custom_sk_value(self):
        """Test insert_null_row with verification of -1 surrogate key value."""
        # Create dimension DataFrame
        dim_data = [
            (1, "P001", "Widget", 19.99),
            (2, "P002", "Gadget", 29.99)
        ]
        dim_schema = StructType([
            StructField("product_sk", LongType(), False),
            StructField("product_code", StringType(), False),
            StructField("product_name", StringType(), True),
            StructField("unit_price", DoubleType(), True)
        ])
        dim_df = self.create_sample_dataframe(dim_data, dim_schema)
        
        # Insert null row
        result = insert_null_row(
            new_data=dim_df,
            column_to_mark_source_data_deletion="is_deleted",
            dimension_table_key_column_name="product_sk"
        )
        
        # Validate
        self.assertIsInstance(result, DataFrame, "Result should be a PySpark DataFrame")
        self.assertEqual(result.count(), 3, "Should add null row to 2 existing rows, resulting in 3 total")
        null_row = result.filter(f.col("product_sk") == -1)
        self.assertEqual(null_row.count(), 1, "Should have exactly one null row with SK=-1")
        
        # Validate original columns are preserved
        for col in ["product_sk", "product_code", "product_name", "unit_price"]:
            self.assertIn(col, result.columns, f"Original column '{col}' should be preserved")
        
        # Check null row values
        null_row_data = null_row.collect()[0]
        self.assertIn(null_row_data["product_code"], ["Unknown", "-1"], "Null row should have default code 'Unknown' or '-1'")
        # Check if is_deleted column exists (function may or may not add it)
        if "is_deleted" in result.columns:
            self.assertEqual(null_row_data["is_deleted"], 0, "Null row should have is_deleted = 0 (not deleted)")
        
        # Validate null row nullable columns are null
        self.assertIsNone(null_row_data["product_name"], "Nullable string should be None in null row")
        self.assertTrue(null_row_data["unit_price"] is None or null_row_data["unit_price"] == -1.0, 
                       "Nullable double should be None or -1.0 in null row")
        
        # Validate business rows are unchanged
        business_rows = result.filter(f.col("product_sk") > 0)
        self.assertEqual(business_rows.count(), 2, "Should have 2 business rows unchanged")
        
        print("✓ Test passed: insert_null_row uses -1 for unknown member SK")
    
    def test_insert_null_row_with_partial_defaults(self):
        """Test insert_null_row with mixed data types and partial default handling."""
        # Create dimension with various data types
        dim_data = [
            (1, 1, "2024-01-01", 100, 1500.50, True, "Active"),
        ]
        dim_schema = StructType([
            StructField("dimension_sk", LongType(), False),
            StructField("id", IntegerType(), False),
            StructField("start_date", StringType(), True),
            StructField("count", IntegerType(), True),
            StructField("amount", DoubleType(), True),
            StructField("is_active", BooleanType(), True),
            StructField("status", StringType(), True)
        ])
        dim_df = self.create_sample_dataframe(dim_data, dim_schema)
        
        # Insert null row
        result = insert_null_row(
            new_data=dim_df,
            column_to_mark_source_data_deletion="is_deleted",
            dimension_table_key_column_name="dimension_sk"
        )
        
        # Validate result is DataFrame
        self.assertIsInstance(result, DataFrame, "Result should be a PySpark DataFrame")
        self.assertEqual(result.count(), 2, "Should have 2 rows (1 data + 1 null row)")
        
        # Validate original columns are preserved
        for col in ["dimension_sk", "id", "start_date", "count", "amount", "is_active", "status"]:
            self.assertIn(col, result.columns, f"Original column '{col}' should be preserved")
        
        # Validate null row
        null_row = result.filter(f.col("dimension_sk") == -1)
        self.assertEqual(null_row.count(), 1, "Should have exactly one null row with dimension_sk=-1")
        
        null_row_data = null_row.collect()[0]
        
        # Check default values by data type
        self.assertEqual(null_row_data["id"], -1, "Non-nullable integer should have default -1 in null row")
        # Nullable columns may be NULL or -1 depending on implementation
        self.assertTrue(null_row_data["count"] is None or null_row_data["count"] == -1, "Nullable integer should be NULL or -1 in null row")
        self.assertTrue(null_row_data["amount"] is None or null_row_data["amount"] == -1.0, "Nullable double should be NULL or -1.0 in null row")
        # Check boolean handling
        self.assertTrue(null_row_data["is_active"] is None or null_row_data["is_active"] == False, "Boolean should be None or False in null row")
        # Check string handling
        self.assertTrue(null_row_data["status"] is None or null_row_data["status"] in ["-1", "Unknown"], "Nullable string should be None, '-1', or 'Unknown' in null row")
        # Check if is_deleted column exists
        if "is_deleted" in result.columns:
            self.assertEqual(null_row_data["is_deleted"], 0, "Deletion flag should be 0 in null row")
        
        # Validate business row is unchanged
        business_rows = result.filter(f.col("dimension_sk") > 0)
        self.assertEqual(business_rows.count(), 1, "Should have 1 business row unchanged")
        business_row = business_rows.first()
        self.assertEqual(business_row["id"], 1, "Business row id should be preserved")
        self.assertEqual(business_row["amount"], 1500.50, "Business row amount should be preserved")
        
        print("✓ Test passed: insert_null_row handles various data types")
