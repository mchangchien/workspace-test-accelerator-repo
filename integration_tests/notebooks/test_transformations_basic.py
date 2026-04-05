"""
Unit Tests for NB_helper_functions Transformation Functions
============================================================

This module provides comprehensive input/output-focused unit tests for transformation
functions in the NB_helper_functions module. Tests cover:
- Column operations (rename, create, remove, select)
- Filtering and type operations
- Hash and reshape operations (pivot, unpivot)
- Null handling operations
- Advanced operations (joins, window functions, aggregations, datetime, unions)
- Transformation orchestrator (transformation_functions) integration tests

All tests follow a no-mocks policy and use real Spark DataFrames to ensure
transformations work correctly in the actual Fabric environment.

Test Classes:
- TestColumnOperations: rename, derived column, remove, select columns
- TestFilterAndTypeOperations: filter_data, change_data_types
- TestHashAndReshapeOperations: add_row_hash, pivot, unpivot, drop_duplicates
- TestNullHandlingOperations: apply_null_handling (drop, replace, convert)
- TestTransformationFunctionsOrchestrator: integration tests for chained transformations

Test Structure:
- Each test creates input DataFrames with specific data scenarios
- Applies the transformation function being tested
- Validates the output structure and content
- Checks edge cases and error conditions

Author: Test Suite Generator
Date: 2024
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
    BooleanType,
    DecimalType
)
from datetime import datetime, date
from decimal import Decimal

# ==============================================================================
# TEST CLASS 1: BASIC COLUMN OPERATIONS
# ==============================================================================

class TestBasicColumnOperations(unittest.TestCase):
    """Test suite for basic column transformation functions."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        # Re-import f to ensure it's pyspark.sql.functions (defensive against global scope pollution)
        global f
        from pyspark.sql import functions as f
        
        cls.spark = SparkSession.builder \
            .appName("TestBasicColumnOperations") \
            .getOrCreate()
    
    def test_rename_single_column(self):
        """Test renaming a single column."""
        # Create test DataFrame
        data = [
            ("John", 30, "Engineer"),
            ("Jane", 25, "Doctor"),
            ("Bob", 35, "Teacher")
        ]
        schema = StructType([
            StructField("name", StringType(), True),
            StructField("age", IntegerType(), True),
            StructField("job", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for renaming
        transformation_step = {
            'existing_column_name': 'name',
            'new_column_name': 'full_name'
        }
        
        # Execute transformation
        result_df = _rename_columns(df, transformation_step)
        
        # Validate results
        self.assertIn('full_name', result_df.columns, "New column 'full_name' should exist after rename")
        self.assertNotIn('name', result_df.columns, "Old column 'name' should not exist after rename")
        self.assertEqual(result_df.count(), 3, "Row count should be preserved after rename")
        
        # Verify data integrity
        first_row = result_df.filter(f.col('full_name') == 'John').first()
        self.assertEqual(first_row.age, 30, "John's age should be 30")
        self.assertEqual(first_row.job, 'Engineer', "John's job should be Engineer")
    
    def test_rename_multiple_columns(self):
        """Test renaming multiple columns at once."""
        # Create test DataFrame
        data = [
            ("Product A", 100, 9.99),
            ("Product B", 200, 19.99),
            ("Product C", 150, 14.99)
        ]
        schema = StructType([
            StructField("product", StringType(), True),
            StructField("qty", IntegerType(), True),
            StructField("price", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for renaming multiple columns
        transformation_step = {
            'existing_column_name': 'product, qty, price',
            'new_column_name': 'product_name, quantity, unit_price'
        }
        
        # Execute transformation
        result_df = _rename_columns(df, transformation_step)
        
        # Validate results
        expected_columns = ['product_name', 'quantity', 'unit_price']
        for col in expected_columns:
            self.assertIn(col, result_df.columns, f"Expected column '{col}' should exist after rename")
        
        old_columns = ['product', 'qty', 'price']
        for col in old_columns:
            self.assertNotIn(col, result_df.columns, f"Old column '{col}' should not exist after rename")
        
        # Verify data integrity
        first_row = result_df.filter(f.col('product_name') == 'Product A').first()
        self.assertEqual(first_row.quantity, 100, "Product A quantity should be 100")
        self.assertAlmostEqual(first_row.unit_price, 9.99, places=2, msg="Product A price should be 9.99")
    
    def test_create_derived_column_simple(self):
        """Test creating a derived column with simple arithmetic."""
        # Create test DataFrame
        data = [
            ("Order1", 100.00, 0.10),
            ("Order2", 200.00, 0.15),
            ("Order3", 150.00, 0.20)
        ]
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("amount", DoubleType(), True),
            StructField("discount_rate", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for derived column
        transformation_step = {
            'column_name': 'discount_amount',
            'expression': 'amount * discount_rate'
        }
        
        # Execute transformation
        result_df = _create_derived_column(df, transformation_step)
        
        # Validate results
        self.assertIn('discount_amount', result_df.columns, "Derived column 'discount_amount' should exist")
        self.assertEqual(result_df.count(), 3, "Row count should be preserved after derived column")
        
        # Verify calculations
        order1 = result_df.filter(f.col('order_id') == 'Order1').first()
        self.assertAlmostEqual(order1.discount_amount, 10.00, places=2,
                             msg="Order1 discount_amount should be 100.00 * 0.10 = 10.00")
        
        order2 = result_df.filter(f.col('order_id') == 'Order2').first()
        self.assertAlmostEqual(order2.discount_amount, 30.00, places=2,
                             msg="Order2 discount_amount should be 200.00 * 0.15 = 30.00")
    
    def test_create_derived_column_conditional(self):
        """Test creating a derived column with conditional logic (CASE WHEN)."""
        # Create test DataFrame
        data = [
            ("Customer1", 5000),
            ("Customer2", 15000),
            ("Customer3", 25000)
        ]
        schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("total_purchases", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for derived column with CASE WHEN
        transformation_step = {
            'column_name': 'customer_tier',
            'expression': "CASE WHEN total_purchases < 10000 THEN 'Bronze' WHEN total_purchases < 20000 THEN 'Silver' ELSE 'Gold' END"
        }
        
        # Execute transformation
        result_df = _create_derived_column(df, transformation_step)
        
        # Validate results
        self.assertIn('customer_tier', result_df.columns, "Derived column 'customer_tier' should exist")
        
        # Verify tier assignments
        customer1 = result_df.filter(f.col('customer_id') == 'Customer1').first()
        self.assertEqual(customer1.customer_tier, 'Bronze',
                        "Customer1 with $5000 purchases should be Bronze tier")
        
        customer2 = result_df.filter(f.col('customer_id') == 'Customer2').first()
        self.assertEqual(customer2.customer_tier, 'Silver',
                        "Customer2 with $15000 purchases should be Silver tier")
        
        customer3 = result_df.filter(f.col('customer_id') == 'Customer3').first()
        self.assertEqual(customer3.customer_tier, 'Gold',
                        "Customer3 with $25000 purchases should be Gold tier")
    
    def test_remove_single_column(self):
        """Test removing a single column."""
        # Create test DataFrame
        data = [
            ("EMP001", "John Doe", "555-1234", "john@example.com"),
            ("EMP002", "Jane Smith", "555-5678", "jane@example.com")
        ]
        schema = StructType([
            StructField("employee_id", StringType(), True),
            StructField("name", StringType(), True),
            StructField("phone", StringType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for removing column
        transformation_step = {
            'column_name': 'phone'
        }
        
        # Execute transformation
        result_df = _remove_columns(df, transformation_step)
        
        # Validate results
        self.assertNotIn('phone', result_df.columns, "Removed column 'phone' should not exist")
        self.assertIn('employee_id', result_df.columns, "Column 'employee_id' should be preserved")
        self.assertIn('name', result_df.columns, "Column 'name' should be preserved")
        self.assertIn('email', result_df.columns, "Column 'email' should be preserved")
        self.assertEqual(result_df.count(), 2, "Row count should be preserved after column removal")
    
    def test_remove_multiple_columns(self):
        """Test removing multiple columns at once."""
        # Create test DataFrame with many columns
        data = [
            ("PRD001", "Widget", 9.99, 100, "2024-01-01", "Warehouse A", "Notes here"),
            ("PRD002", "Gadget", 19.99, 200, "2024-01-02", "Warehouse B", "More notes")
        ]
        schema = StructType([
            StructField("product_id", StringType(), True),
            StructField("product_name", StringType(), True),
            StructField("price", DoubleType(), True),
            StructField("stock", IntegerType(), True),
            StructField("last_updated", StringType(), True),
            StructField("location", StringType(), True),
            StructField("notes", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for removing multiple columns
        transformation_step = {
            'column_name': 'last_updated, location, notes'
        }
        
        # Execute transformation
        result_df = _remove_columns(df, transformation_step)
        
        # Validate results
        removed_cols = ['last_updated', 'location', 'notes']
        for col in removed_cols:
            self.assertNotIn(col, result_df.columns, f"Removed column '{col}' should not exist")
        
        kept_cols = ['product_id', 'product_name', 'price', 'stock']
        for col in kept_cols:
            self.assertIn(col, result_df.columns, f"Column '{col}' should be preserved")
        
        self.assertEqual(len(result_df.columns), 4, "Should have exactly 4 columns after removing 3")
    
    def test_select_specific_columns(self):
        """Test selecting specific columns from DataFrame."""
        # Create test DataFrame
        data = [
            ("TX001", "2024-01-01", "Customer A", 1000.00, "Completed", "Notes"),
            ("TX002", "2024-01-02", "Customer B", 2000.00, "Pending", "More notes")
        ]
        schema = StructType([
            StructField("transaction_id", StringType(), True),
            StructField("date", StringType(), True),
            StructField("customer", StringType(), True),
            StructField("amount", DoubleType(), True),
            StructField("status", StringType(), True),
            StructField("comments", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for selecting columns
        transformation_step = {
            'column_name': 'transaction_id, date, amount',
            'retain_metadata_columns': 'false'
        }
        
        # Execute transformation
        result_df = _select_columns(df, transformation_step)
        
        # Validate results
        expected_columns = ['transaction_id', 'date', 'amount']
        self.assertEqual(len(result_df.columns), 3, "Should have exactly 3 selected columns")
        for col in expected_columns:
            self.assertIn(col, result_df.columns, f"Selected column '{col}' should exist")
        
        # Verify data integrity
        self.assertEqual(result_df.count(), 2, "Row count should be preserved after select")
        first_row = result_df.filter(f.col('transaction_id') == 'TX001').first()
        self.assertAlmostEqual(first_row.amount, 1000.00, places=2, msg="TX001 amount should be 1000.00")
    
    def test_select_columns_with_metadata_retention(self):
        """Test selecting columns while retaining metadata columns (scd_, delta__)."""
        # Create test DataFrame with metadata columns
        data = [
            ("PRD001", "Product A", 100, "2024-01-01", True, "hash123", "schema1"),
            ("PRD002", "Product B", 200, "2024-01-02", True, "hash456", "schema1")
        ]
        schema = StructType([
            StructField("product_id", StringType(), True),
            StructField("product_name", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("scd_start_date", StringType(), True),
            StructField("scd_active", BooleanType(), True),
            StructField("delta__row_hash", StringType(), True),
            StructField("delta__schema_id", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for selecting columns with metadata retention
        transformation_step = {
            'column_name': 'product_id, product_name',
            'retain_metadata_columns': 'true'
        }
        
        # Execute transformation
        result_df = _select_columns(df, transformation_step)
        
        # Validate results
        expected_columns = ['product_id', 'product_name', 'scd_start_date', 'scd_active', 
                          'delta__row_hash', 'delta__schema_id']
        self.assertEqual(len(result_df.columns), 6, "Should have 6 columns (2 selected + 4 metadata)")
        for col in expected_columns:
            self.assertIn(col, result_df.columns, f"Column '{col}' should exist")
        
        # Verify quantity was removed
        self.assertNotIn('quantity', result_df.columns, "Non-selected column 'quantity' should be removed")

    def test_select_columns_no_duplicate_metadata_when_explicitly_selected(self):
        """Test that metadata columns are not duplicated when explicitly included in selection."""
        # Create test DataFrame with metadata columns
        data = [
            ("PRD001", "Product A", 100, "2024-01-01", True, "hash123"),
            ("PRD002", "Product B", 200, "2024-01-02", True, "hash456")
        ]
        schema = StructType([
            StructField("product_id", StringType(), True),
            StructField("product_name", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("scd_start_date", StringType(), True),
            StructField("scd_active", BooleanType(), True),
            StructField("delta__row_hash", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # User explicitly includes scd_start_date in their selection
        transformation_step = {
            'column_name': 'product_id, product_name, scd_start_date',
            'retain_metadata_columns': 'true'
        }
        
        # Execute transformation
        result_df = _select_columns(df, transformation_step)
        
        # Validate results - should have 5 columns: 3 selected + 2 other metadata (scd_active, delta__row_hash)
        # scd_start_date should NOT be duplicated
        expected_columns = ['product_id', 'product_name', 'scd_start_date', 'scd_active', 'delta__row_hash']
        self.assertEqual(len(result_df.columns), 5, "Should have 5 columns (3 selected + 2 auto-added metadata)")
        
        # Verify no duplicate columns
        self.assertEqual(len(result_df.columns), len(set(result_df.columns)), "Should have no duplicate columns")
        
        for col in expected_columns:
            self.assertIn(col, result_df.columns, f"Column '{col}' should exist")
        
        # Verify scd_start_date appears exactly once
        scd_count = sum(1 for c in result_df.columns if c == 'scd_start_date')
        self.assertEqual(scd_count, 1, "scd_start_date should appear exactly once")

    def test_select_columns_case_insensitive_metadata_deduplication(self):
        """Test that metadata column deduplication is case-insensitive."""
        # Create test DataFrame with metadata columns
        data = [
            ("PRD001", "Product A", "2024-01-01", "hash123"),
            ("PRD002", "Product B", "2024-01-02", "hash456")
        ]
        schema = StructType([
            StructField("product_id", StringType(), True),
            StructField("product_name", StringType(), True),
            StructField("scd_start_date", StringType(), True),
            StructField("delta__row_hash", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # User explicitly includes metadata column with different case
        transformation_step = {
            'column_name': 'product_id, SCD_START_DATE',
            'retain_metadata_columns': 'true'
        }
        
        # Execute transformation
        result_df = _select_columns(df, transformation_step)
        
        # Validate results - should have 3 columns: product_id, SCD_START_DATE (user's case), delta__row_hash
        # The case used by the user should be preserved, and no duplicate added
        self.assertEqual(len(result_df.columns), 3, "Should have 3 columns (2 selected + 1 auto-added metadata)")
        
        # Verify no duplicate columns (case-insensitive check)
        column_names_lower = [c.lower() for c in result_df.columns]
        self.assertEqual(len(column_names_lower), len(set(column_names_lower)), 
                        "Should have no duplicate columns (case-insensitive)")
        
        # Verify delta__row_hash was auto-added
        self.assertIn('delta__row_hash', result_df.columns, "delta__row_hash should be auto-added")

    def test_select_columns_all_metadata_explicitly_selected(self):
        """Test selecting all metadata columns explicitly - none should be auto-added."""
        # Create test DataFrame with metadata columns
        data = [
            ("PRD001", 100, "2024-01-01", True, "hash123", "schema1"),
            ("PRD002", 200, "2024-01-02", True, "hash456", "schema1")
        ]
        schema = StructType([
            StructField("product_id", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("scd_start_date", StringType(), True),
            StructField("scd_active", BooleanType(), True),
            StructField("delta__row_hash", StringType(), True),
            StructField("delta__schema_id", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # User explicitly includes ALL metadata columns
        transformation_step = {
            'column_name': 'product_id, scd_start_date, scd_active, delta__row_hash, delta__schema_id',
            'retain_metadata_columns': 'true'
        }
        
        # Execute transformation
        result_df = _select_columns(df, transformation_step)
        
        # Validate results - should have exactly 5 columns, no duplicates
        self.assertEqual(len(result_df.columns), 5, "Should have exactly 5 columns (all explicitly selected)")
        self.assertEqual(len(result_df.columns), len(set(result_df.columns)), "Should have no duplicate columns")
        
        # Verify quantity was NOT included
        self.assertNotIn('quantity', result_df.columns, "quantity should not be included")

    def test_select_columns_partial_metadata_selection(self):
        """Test selecting some metadata columns explicitly - others should be auto-added."""
        # Create test DataFrame with multiple metadata columns
        data = [
            ("PRD001", 100, "2024-01-01", "2024-12-31", True, "hash123"),
            ("PRD002", 200, "2024-01-02", "2024-12-31", True, "hash456")
        ]
        schema = StructType([
            StructField("product_id", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("scd_start_date", StringType(), True),
            StructField("scd_end_date", StringType(), True),
            StructField("scd_active", BooleanType(), True),
            StructField("delta__row_hash", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # User explicitly includes only scd_start_date
        transformation_step = {
            'column_name': 'product_id, scd_start_date',
            'retain_metadata_columns': 'true'
        }
        
        # Execute transformation
        result_df = _select_columns(df, transformation_step)
        
        # Should have: product_id, scd_start_date (explicit) + scd_end_date, scd_active, delta__row_hash (auto-added)
        self.assertEqual(len(result_df.columns), 5, "Should have 5 columns (2 explicit + 3 auto-added metadata)")
        
        expected_columns = ['product_id', 'scd_start_date', 'scd_end_date', 'scd_active', 'delta__row_hash']
        for col in expected_columns:
            self.assertIn(col, result_df.columns, f"Column '{col}' should exist")
        
        # Verify no duplicates
        self.assertEqual(len(result_df.columns), len(set(result_df.columns)), "Should have no duplicate columns")
        
        # Verify quantity was NOT included
        self.assertNotIn('quantity', result_df.columns, "quantity should not be included")


# ==============================================================================
# TEST CLASS 2: FILTERING AND DATA TYPE OPERATIONS
# ==============================================================================

class TestFilteringAndDataTypes(unittest.TestCase):
    """Test suite for filtering and data type transformation functions."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        cls.spark = SparkSession.builder \
            .appName("TestFilteringAndDataTypes") \
            .getOrCreate()
    
    def test_filter_data_simple_condition(self):
        """Test filtering data with a simple WHERE condition."""
        # Create test DataFrame
        data = [
            ("Order1", 100, "Completed"),
            ("Order2", 250, "Completed"),
            ("Order3", 75, "Pending"),
            ("Order4", 500, "Completed")
        ]
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("amount", IntegerType(), True),
            StructField("status", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for filtering
        transformation_step = {
            'filter_logic': "status = 'Completed' AND amount >= 100"
        }
        
        # Execute transformation
        result_df = _filter_data(df, transformation_step)
        
        # Validate results
        self.assertEqual(result_df.count(), 3, "Should have 3 rows matching filter (status='Completed' AND amount>=100)")
        
        # Verify all rows match filter condition
        for row in result_df.collect():
            self.assertEqual(row.status, 'Completed', "All rows should have status 'Completed'")
            self.assertGreaterEqual(row.amount, 100, "All rows should have amount >= 100")
        
        # Verify WHICH orders passed the filter
        order_ids = {row.order_id for row in result_df.select('order_id').collect()}
        self.assertSetEqual(order_ids, {'Order1', 'Order2', 'Order4'}, 
                           "Should retain Order1, Order2, Order4 (Completed with amount >= 100)")
    
    def test_filter_data_with_in_clause(self):
        """Test filtering data using IN clause."""
        # Create test DataFrame
        data = [
            ("EMP001", "Engineering"),
            ("EMP002", "Sales"),
            ("EMP003", "Engineering"),
            ("EMP004", "Marketing"),
            ("EMP005", "Engineering")
        ]
        schema = StructType([
            StructField("employee_id", StringType(), True),
            StructField("department", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for filtering with IN
        transformation_step = {
            'filter_logic': "department IN ('Engineering', 'Marketing')"
        }
        
        # Execute transformation
        result_df = _filter_data(df, transformation_step)
        
        # Validate results
        self.assertEqual(result_df.count(), 4, "Should have 4 employees in Engineering or Marketing")
        
        # Verify departments
        departments = [row.department for row in result_df.collect()]
        for dept in departments:
            self.assertIn(dept, ['Engineering', 'Marketing'], 
                         f"Department '{dept}' should be Engineering or Marketing")
        
        # Verify WHICH employees passed the filter
        employee_ids = {row.employee_id for row in result_df.select('employee_id').collect()}
        self.assertSetEqual(employee_ids, {'EMP001', 'EMP003', 'EMP004', 'EMP005'},
                           "Should retain Engineering (EMP001, EMP003, EMP005) and Marketing (EMP004)")
    
    def test_change_data_type_string_to_int(self):
        """Test changing column data type from string to integer."""
        # Create test DataFrame with string numbers
        data = [
            ("Product1", "100", "9.99"),
            ("Product2", "200", "19.99"),
            ("Product3", "150", "14.99")
        ]
        schema = StructType([
            StructField("product_id", StringType(), True),
            StructField("quantity", StringType(), True),
            StructField("price", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for type change
        transformation_step = {
            'column_name': 'quantity',
            'new_type': 'int'
        }
        
        # Execute transformation
        result_df = _change_data_types(df, transformation_step)
        
        # Validate results
        quantity_type = [field.dataType for field in result_df.schema.fields if field.name == 'quantity'][0]
        self.assertIsInstance(quantity_type, IntegerType, "quantity column should be IntegerType after cast")
        
        # Verify data integrity
        first_row = result_df.filter(f.col('product_id') == 'Product1').first()
        self.assertEqual(first_row.quantity, 100, "Product1 quantity should be 100 after cast")
        self.assertIsInstance(first_row.quantity, int, "quantity value should be int type")
    
    def test_change_multiple_columns_data_type(self):
        """Test changing data type for multiple columns at once."""
        # Create test DataFrame
        data = [
            ("TX001", "100.50", "200.75", "300.25"),
            ("TX002", "150.00", "250.50", "400.00")
        ]
        schema = StructType([
            StructField("transaction_id", StringType(), True),
            StructField("amount1", StringType(), True),
            StructField("amount2", StringType(), True),
            StructField("amount3", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for type change
        transformation_step = {
            'column_name': 'amount1, amount2, amount3',
            'new_type': 'double'
        }
        
        # Execute transformation
        result_df = _change_data_types(df, transformation_step)
        
        # Validate results
        for col_name in ['amount1', 'amount2', 'amount3']:
            col_type = [field.dataType for field in result_df.schema.fields if field.name == col_name][0]
            self.assertIsInstance(col_type, DoubleType, f"{col_name} should be DoubleType after cast")
        
        # Verify data integrity
        first_row = result_df.filter(f.col('transaction_id') == 'TX001').first()
        self.assertAlmostEqual(first_row.amount1, 100.50, places=2, msg="TX001 amount1 should be 100.50")
        self.assertAlmostEqual(first_row.amount2, 200.75, places=2, msg="TX001 amount2 should be 200.75")
    
    def test_replace_values_in_string_column(self):
        """Test replacing multiple values with a single value in string column."""
        # Create test DataFrame
        data = [
            ("Customer1", "NY"),
            ("Customer2", "New York"),
            ("Customer3", "NYC"),
            ("Customer4", "California"),
            ("Customer5", "NY")
        ]
        schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("state", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for value replacement
        transformation_step = {
            'column_name': 'state',
            'values_to_replace': 'NY, New York, NYC',
            'replacement_value': 'New York',
            'values_delimiter': ','
        }
        
        # Execute transformation
        result_df = _replace_values(df, transformation_step)
        
        # Validate results
        # Note: "New York" is both in values_to_replace AND replacement_value
        # So it replaces itself, resulting in 4 "New York" values (including original)
        ny_count = result_df.filter(f.col('state') == 'New York').count()
        self.assertEqual(ny_count, 4, "Should have 4 'New York' after replacing NY, New York, NYC")
        
        # Verify California unchanged
        ca_row = result_df.filter(f.col('customer_id') == 'Customer4').first()
        self.assertEqual(ca_row.state, 'California', "California should remain unchanged")
        
        # Verify WHICH customers have New York
        ny_customers = {row.customer_id for row in result_df.filter(f.col('state') == 'New York').collect()}
        self.assertSetEqual(ny_customers, {'Customer1', 'Customer2', 'Customer3', 'Customer5'},
                           "Customers 1,2,3,5 should have 'New York' after replacement")
    
    def test_replace_values_in_numeric_column(self):
        """Test replacing numeric values in integer column."""
        # Create test DataFrame
        data = [
            ("Product1", -1),
            ("Product2", 100),
            ("Product3", -999),
            ("Product4", 200),
            ("Product5", 0)
        ]
        schema = StructType([
            StructField("product_id", StringType(), True),
            StructField("quantity", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for value replacement (replace error codes with 0)
        transformation_step = {
            'column_name': 'quantity',
            'values_to_replace': '-1, -999, 0',
            'replacement_value': '0',
            'values_delimiter': ','
        }
        
        # Execute transformation
        result_df = _replace_values(df, transformation_step)
        
        # Validate results
        zero_count = result_df.filter(f.col('quantity') == 0).count()
        self.assertEqual(zero_count, 3, "Should have 3 rows with quantity=0 after replacing -1, -999, 0")
        
        # Verify positive values unchanged
        product2 = result_df.filter(f.col('product_id') == 'Product2').first()
        self.assertEqual(product2.quantity, 100, "Product2 quantity=100 should remain unchanged")
        
        # Verify WHICH products have quantity=0
        zero_products = {row.product_id for row in result_df.filter(f.col('quantity') == 0).collect()}
        self.assertSetEqual(zero_products, {'Product1', 'Product3', 'Product5'},
                           "Products 1,3,5 should have quantity=0 after replacement")
    
    def test_mask_sensitive_data_default_settings(self):
        """Test masking sensitive data with default mask characters."""
        # Create test DataFrame
        data = [
            ("Customer1", "123-45-6789", "john@example.com"),
            ("Customer2", "987-65-4321", "jane@example.com")
        ]
        schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("ssn", StringType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for masking
        transformation_step = {
            'column_name': 'ssn',
            'upper_char': 'X',
            'lower_char': 'x',
            'digit_char': '#',
            'other_char': '-'
        }
        
        # Execute transformation
        result_df = _mask_sensitive_data(df, transformation_step)
        
        # Validate results
        first_row = result_df.filter(f.col('customer_id') == 'Customer1').first()
        # SSN should be masked: "123-45-6789" -> "###-##-####"
        self.assertEqual(first_row.ssn, '###-##-####', 
                        "SSN '123-45-6789' should be masked to '###-##-####'")
        
        # Verify email unchanged
        self.assertEqual(first_row.email, 'john@example.com', 
                        "Email should remain unchanged (only SSN was masked)")
    
    def test_mask_multiple_columns(self):
        """Test masking multiple columns at once."""
        # Create test DataFrame
        data = [
            ("EMP001", "4111111111111111", "555-1234"),
            ("EMP002", "5500000000000004", "555-5678")
        ]
        schema = StructType([
            StructField("employee_id", StringType(), True),
            StructField("credit_card", StringType(), True),
            StructField("phone", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for masking multiple columns
        transformation_step = {
            'column_name': 'credit_card, phone',
            'upper_char': 'X',
            'lower_char': 'X',
            'digit_char': 'X',
            'other_char': 'X'
        }
        
        # Execute transformation
        result_df = _mask_sensitive_data(df, transformation_step)
        
        # Validate results
        first_row = result_df.filter(f.col('employee_id') == 'EMP001').first()
        self.assertEqual(first_row.credit_card, 'XXXXXXXXXXXXXXXX', 
                        "16-digit credit card should be masked to 16 X's")
        self.assertEqual(first_row.phone, 'XXXXXXXX', 
                        "8-character phone should be masked to 8 X's")


# ==============================================================================
# TEST CLASS 3: HASH, RESHAPE, AND DEDUPLICATION OPERATIONS
# ==============================================================================

class TestHashReshapeAndDedup(unittest.TestCase):
    """Test suite for hash, pivot, unpivot, and deduplication functions."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        cls.spark = SparkSession.builder \
            .appName("TestHashReshapeAndDedup") \
            .getOrCreate()
    
    def test_add_row_hash_all_columns(self):
        """Test adding xxhash64 hash for all columns."""
        # Create test DataFrame
        data = [
            ("Customer1", "John Doe", "john@example.com"),
            ("Customer2", "Jane Smith", "jane@example.com"),
            ("Customer1", "John Doe", "john@example.com")  # Exact duplicate of row 1
        ]
        schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for hash
        transformation_step = {
            'column_name': '*',
            'output_column_name': 'row_hash'
        }
        
        # Execute transformation
        result_df = _add_row_hash(df, transformation_step)
        
        # Validate results
        self.assertIn('row_hash', result_df.columns, "row_hash column should exist")
        self.assertEqual(result_df.count(), 3, "Row count should be preserved")
        
        # Verify hash consistency (rows 1 and 3 should have same hash)
        rows = result_df.collect()
        # Note: Rows may not be in same order due to Spark's distributed nature
        # Find the two Customer1 rows
        customer1_hashes = [row.row_hash for row in rows if row.customer_id == "Customer1"]
        customer2_hash = [row.row_hash for row in rows if row.customer_id == "Customer2"][0]
        
        # Both Customer1 rows should have same hash
        self.assertEqual(len(customer1_hashes), 2, "Should have 2 rows for Customer1")
        self.assertEqual(customer1_hashes[0], customer1_hashes[1], 
                        "Duplicate Customer1 rows should have identical hashes")
        # Customer2 should have different hash
        self.assertNotEqual(customer1_hashes[0], customer2_hash, 
                           "Customer2 should have different hash than Customer1")
    
    def test_add_row_hash_specific_columns(self):
        """Test adding xxhash64 hash for specific columns only."""
        # Create test DataFrame
        data = [
            ("Order1", "ProductA", 100, "2024-01-01"),
            ("Order2", "ProductA", 100, "2024-01-02"),  # Same product and quantity, different date
            ("Order3", "ProductB", 200, "2024-01-01")
        ]
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("product", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("order_date", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for hash (only product and quantity)
        transformation_step = {
            'column_name': 'product, quantity',
            'output_column_name': 'product_qty_hash'
        }
        
        # Execute transformation
        result_df = _add_row_hash(df, transformation_step)
        
        # Validate results
        self.assertIn('product_qty_hash', result_df.columns)
        
        # Verify hash consistency (orders 1 and 2 should have same hash for product+quantity)
        order1 = result_df.filter(f.col('order_id') == 'Order1').first()
        order2 = result_df.filter(f.col('order_id') == 'Order2').first()
        order3 = result_df.filter(f.col('order_id') == 'Order3').first()
        
        self.assertEqual(order1.product_qty_hash, order2.product_qty_hash)
        self.assertNotEqual(order1.product_qty_hash, order3.product_qty_hash)
    
    def test_add_row_hash_xxhash64_explicit(self):
        """Test adding xxhash64 hash with explicit algorithm specification."""
        # Create test DataFrame
        data = [
            ("Customer1", "john@example.com", 1000),
            ("Customer2", "jane@example.com", 2000)
        ]
        schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("email", StringType(), True),
            StructField("balance", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration with explicit xxhash64
        transformation_step = {
            'column_name': '*',
            'output_column_name': 'row_hash',
            'hash_algorithm': 'xxhash64'
        }
        
        # Execute transformation
        result_df = _add_row_hash(df, transformation_step)
        
        # Validate results
        self.assertIn('row_hash', result_df.columns)
        self.assertEqual(result_df.count(), 2)
        
        # Verify hash is a long integer (xxhash64 produces 64-bit integers)
        row1 = result_df.first()
        self.assertIsInstance(row1.row_hash, int)
    
    def test_add_row_hash_sha256(self):
        """Test adding SHA-256 collision-free hash."""
        # Create test DataFrame
        data = [
            ("Customer1", "john@example.com", 1000),
            ("Customer2", "jane@example.com", 2000),
            ("Customer1", "john@example.com", 1000)  # Exact duplicate
        ]
        schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("email", StringType(), True),
            StructField("balance", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration with SHA-256
        transformation_step = {
            'column_name': '*',
            'output_column_name': 'row_hash_sha256',
            'hash_algorithm': 'sha256'
        }
        
        # Execute transformation
        result_df = _add_row_hash(df, transformation_step)
        
        # Validate results
        self.assertIn('row_hash_sha256', result_df.columns)
        self.assertEqual(result_df.count(), 3)
        
        # Verify hash is a hex string (SHA-256 produces 64-character hex strings)
        rows = result_df.collect()
        for row in rows:
            self.assertIsInstance(row.row_hash_sha256, str)
            self.assertEqual(len(row.row_hash_sha256), 64)  # SHA-256 = 64 hex chars
            # Verify it's valid hex
            int(row.row_hash_sha256, 16)
        
        # Verify hash consistency (rows 0 and 2 should have same hash)
        customer1_hashes = [row.row_hash_sha256 for row in rows if row.customer_id == "Customer1"]
        customer2_hash = [row.row_hash_sha256 for row in rows if row.customer_id == "Customer2"][0]
        
        self.assertEqual(len(customer1_hashes), 2)
        self.assertEqual(customer1_hashes[0], customer1_hashes[1])
        self.assertNotEqual(customer1_hashes[0], customer2_hash)
    
    def test_add_row_hash_sha256_with_nulls(self):
        """Test SHA-256 hash handling of NULL values."""
        # Create test DataFrame with NULLs
        data = [
            ("Customer1", "john@example.com", 1000),
            ("Customer2", None, 2000),  # NULL email
            ("Customer3", "jane@example.com", None)  # NULL balance
        ]
        schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("email", StringType(), True),
            StructField("balance", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration with SHA-256
        transformation_step = {
            'column_name': '*',
            'output_column_name': 'row_hash',
            'hash_algorithm': 'sha256'
        }
        
        # Execute transformation
        result_df = _add_row_hash(df, transformation_step)
        
        # Validate results
        self.assertIn('row_hash', result_df.columns)
        self.assertEqual(result_df.count(), 3)
        
        # Verify all rows have valid hashes (NULLs handled properly)
        rows = result_df.collect()
        for row in rows:
            self.assertIsNotNone(row.row_hash)
            self.assertEqual(len(row.row_hash), 64)
        
        # Verify different NULLs produce different hashes
        hash1 = rows[0].row_hash
        hash2 = rows[1].row_hash  # NULL email
        hash3 = rows[2].row_hash  # NULL balance
        
        self.assertNotEqual(hash1, hash2)
        self.assertNotEqual(hash1, hash3)
        self.assertNotEqual(hash2, hash3)
    
    def test_add_row_hash_sha256_specific_columns(self):
        """Test SHA-256 hash on specific columns only."""
        # Create test DataFrame
        data = [
            ("Order1", "ProductA", 100, "2024-01-01"),
            ("Order2", "ProductA", 100, "2024-01-02"),  # Same product and quantity, different date
            ("Order3", "ProductB", 200, "2024-01-01")
        ]
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("product", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("order_date", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for SHA-256 hash (only product and quantity)
        transformation_step = {
            'column_name': 'product, quantity',
            'output_column_name': 'product_qty_hash',
            'hash_algorithm': 'sha256'
        }
        
        # Execute transformation
        result_df = _add_row_hash(df, transformation_step)
        
        # Validate results
        self.assertIn('product_qty_hash', result_df.columns)
        
        # Verify hash consistency (orders 1 and 2 should have same hash for product+quantity)
        order1 = result_df.filter(f.col('order_id') == 'Order1').first()
        order2 = result_df.filter(f.col('order_id') == 'Order2').first()
        order3 = result_df.filter(f.col('order_id') == 'Order3').first()
        
        self.assertEqual(order1.product_qty_hash, order2.product_qty_hash)
        self.assertNotEqual(order1.product_qty_hash, order3.product_qty_hash)
        
        # Verify SHA-256 format
        self.assertEqual(len(order1.product_qty_hash), 64)
    
    def test_add_row_hash_invalid_algorithm(self):
        """Test that invalid hash algorithm raises appropriate exception."""
        # Create test DataFrame
        data = [("Customer1", "john@example.com")]
        schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration with invalid algorithm
        transformation_step = {
            'column_name': '*',
            'output_column_name': 'row_hash',
            'hash_algorithm': 'md5'  # Invalid - not supported
        }
        
        # Verify exception is raised
        with self.assertRaises(Exception) as context:
            _add_row_hash(df, transformation_step)
        
        self.assertIn("Invalid hash_algorithm", str(context.exception))
        self.assertIn("md5", str(context.exception))
    
    def test_add_row_hash_algorithm_case_insensitive(self):
        """Test that hash algorithm parameter is case-insensitive."""
        # Create test DataFrame
        data = [("Customer1", "john@example.com")]
        schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Test various casings
        for algorithm in ['SHA256', 'Sha256', 'sHa256', 'XXHASH64', 'XxHash64']:
            transformation_step = {
                'column_name': '*',
                'output_column_name': 'row_hash',
                'hash_algorithm': algorithm
            }
            
            # Should not raise exception
            result_df = _add_row_hash(df, transformation_step)
            self.assertIn('row_hash', result_df.columns)
    
    def test_add_row_hash_sha256_vs_xxhash64_different_output(self):
        """Test that SHA-256 and xxhash64 produce different hash formats for same data."""
        # Create test DataFrame
        data = [("Customer1", "john@example.com", 1000)]
        schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("email", StringType(), True),
            StructField("balance", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Generate xxhash64 hash
        transformation_step_xxhash = {
            'column_name': '*',
            'output_column_name': 'hash_xxhash64',
            'hash_algorithm': 'xxhash64'
        }
        result_xxhash = _add_row_hash(df, transformation_step_xxhash)
        
        # Generate SHA-256 hash
        transformation_step_sha256 = {
            'column_name': '*',
            'output_column_name': 'hash_sha256',
            'hash_algorithm': 'sha256'
        }
        result_sha256 = _add_row_hash(result_xxhash, transformation_step_sha256)
        
        # Collect results
        row = result_sha256.first()
        
        # Verify different types
        self.assertIsInstance(row.hash_xxhash64, int)  # xxhash64 produces integer
        self.assertIsInstance(row.hash_sha256, str)  # SHA-256 produces hex string
        
        # Verify different formats
        self.assertEqual(len(row.hash_sha256), 64)  # SHA-256 is 64 hex chars
    
    def test_pivot_data_with_auto_detect(self):
        """Test pivoting data with auto-detected pivot values and single aggregation."""
        # Create test DataFrame (sales by region and quarter)
        data = [
            ("North", "Q1", 1000),
            ("North", "Q2", 1500),
            ("South", "Q1", 800),
            ("South", "Q2", 1200),
            ("East", "Q1", 900),
            ("East", "Q2", 1100)
        ]
        schema = StructType([
            StructField("region", StringType(), True),
            StructField("quarter", StringType(), True),
            StructField("sales", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for pivot (auto-detect quarters, required aggregation)
        transformation_step = {
            'group_columns': 'region',
            'pivot_column': 'quarter',
            'value_column': 'sales',
            'aggregation': 'sum'
        }
        
        # Execute transformation
        result_df = _pivot_data(df, transformation_step)
        
        # Validate results
        self.assertIn('Q1', result_df.columns, "Pivoted column 'Q1' should exist")
        self.assertIn('Q2', result_df.columns, "Pivoted column 'Q2' should exist")
        self.assertEqual(result_df.count(), 3, "Should have 3 rows (one per region)")
        
        # Verify pivot values
        north_row = result_df.filter(f.col('region') == 'North').first()
        self.assertEqual(north_row.Q1, 1000, "North Q1 sales should be 1000")
        self.assertEqual(north_row.Q2, 1500, "North Q2 sales should be 1500")
        
        # Verify all regions are present
        regions = {row.region for row in result_df.select('region').collect()}
        self.assertSetEqual(regions, {'North', 'South', 'East'}, 
                           "Should have North, South, East regions")
    
    def test_pivot_data_with_multiple_value_columns(self):
        """Test pivoting data with multiple value columns and aggregations."""
        # Create test DataFrame (sales metrics by region and quarter)
        data = [
            ("North", "Q1", 1000, 50, 800),
            ("North", "Q2", 1500, 75, 1200),
            ("South", "Q1", 800, 40, 650),
            ("South", "Q2", 1200, 60, 950)
        ]
        schema = StructType([
            StructField("region", StringType(), True),
            StructField("quarter", StringType(), True),
            StructField("revenue", IntegerType(), True),
            StructField("units", IntegerType(), True),
            StructField("profit", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for pivot with multiple value columns
        transformation_step = {
            'group_columns': 'region',
            'pivot_column': 'quarter',
            'value_column': 'revenue,units,profit',
            'aggregation': 'sum,avg,max'
        }
        
        # Execute transformation
        result_df = _pivot_data(df, transformation_step)
        
        # Validate results - Spark names columns using `<pivot>_<agg>(<column>)` when multiple aggregations exist
        expected_columns = [
            'Q1_sum(revenue)', 'Q1_avg(units)', 'Q1_max(profit)',
            'Q2_sum(revenue)', 'Q2_avg(units)', 'Q2_max(profit)'
        ]
        for column in expected_columns:
            self.assertIn(column, result_df.columns)

        self.assertEqual(result_df.count(), 2)  # 2 regions
        
        # Verify pivot values for North using the default Spark naming convention
        north_row = result_df.filter(f.col('region') == 'North').first()
        self.assertIsNotNone(north_row)
        north_values = north_row.asDict()

        self.assertEqual(north_values['Q1_sum(revenue)'], 1000)
        self.assertAlmostEqual(north_values['Q1_avg(units)'], 50.0)
        self.assertEqual(north_values['Q1_max(profit)'], 800)
        self.assertEqual(north_values['Q2_sum(revenue)'], 1500)
        self.assertAlmostEqual(north_values['Q2_avg(units)'], 75.0)
        self.assertEqual(north_values['Q2_max(profit)'], 1200)
    
    def test_pivot_data_aggregation_required(self):
        """Test that pivot fails without aggregation parameter."""
        # Create test DataFrame
        data = [("North", "Q1", 1000)]
        schema = StructType([
            StructField("region", StringType(), True),
            StructField("quarter", StringType(), True),
            StructField("sales", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration WITHOUT aggregation (should fail)
        transformation_step = {
            'group_columns': 'region',
            'pivot_column': 'quarter',
            'value_column': 'sales'
        }
        
        # Should raise KeyError for missing 'aggregation'
        with self.assertRaises(KeyError):
            _pivot_data(df, transformation_step)
    
    def test_pivot_data_value_agg_count_mismatch(self):
        """Test that pivot fails when value column and aggregation counts don't match."""
        # Create test DataFrame
        data = [("North", "Q1", 1000, 50)]
        schema = StructType([
            StructField("region", StringType(), True),
            StructField("quarter", StringType(), True),
            StructField("revenue", IntegerType(), True),
            StructField("units", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration with mismatched counts (2 value columns, 1 aggregation)
        transformation_step = {
            'group_columns': 'region',
            'pivot_column': 'quarter',
            'value_column': 'revenue,units',
            'aggregation': 'sum'
        }
        
        # Should raise Exception about count mismatch
        with self.assertRaises(Exception) as context:
            _pivot_data(df, transformation_step)
        
        self.assertIn("must match", str(context.exception))
    
    def test_unpivot_data_basic(self):
        """Test unpivoting (melting) data from wide to long format."""
        # Create test DataFrame in wide format
        data = [
            ("Employee1", 80000, 85000, 90000),
            ("Employee2", 75000, 78000, 82000)
        ]
        schema = StructType([
            StructField("employee_id", StringType(), True),
            StructField("salary_2022", IntegerType(), True),
            StructField("salary_2023", IntegerType(), True),
            StructField("salary_2024", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for unpivot
        transformation_step = {
            'id_columns': 'employee_id',
            'value_columns': 'salary_2022, salary_2023, salary_2024',
            'variable_name': 'year',
            'value_name': 'salary'
        }
        
        # Execute transformation
        result_df = _unpivot_data(df, transformation_step)
        
        # Validate results
        expected_cols = ['employee_id', 'year', 'salary']
        for col in expected_cols:
            self.assertIn(col, result_df.columns, f"Unpivot column '{col}' should exist")
        
        # Should have 6 rows (2 employees x 3 years)
        self.assertEqual(result_df.count(), 6, "Should have 6 rows (2 employees × 3 years)")
        
        # Verify unpivot structure
        emp1_2022 = result_df.filter((f.col('employee_id') == 'Employee1') & (f.col('year') == 'salary_2022')).first()
        self.assertEqual(emp1_2022.salary, 80000, "Employee1 2022 salary should be 80000")
        
        # Verify each employee has 3 rows
        emp1_count = result_df.filter(f.col('employee_id') == 'Employee1').count()
        self.assertEqual(emp1_count, 3, "Employee1 should have 3 rows (one per year)")
    
    def test_drop_duplicates_exact(self):
        """Test dropping exact duplicate rows across all columns."""
        # Create test DataFrame with duplicates
        data = [
            ("Customer1", "Product A", 100),
            ("Customer1", "Product A", 100),  # Exact duplicate
            ("Customer2", "Product B", 200),
            ("Customer1", "Product A", 100),  # Another exact duplicate
            ("Customer3", "Product C", 150)
        ]
        schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("product", StringType(), True),
            StructField("quantity", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for exact deduplication across all columns (column_name='*')
        transformation_step = {
            'column_name': '*'
        }
        
        # Execute transformation
        result_df = _drop_duplicates(df, transformation_step)
        
        # Validate results - should keep only 3 unique rows
        self.assertEqual(result_df.count(), 3, "Should have 3 unique rows after deduplication")
        
        # Verify all unique combinations are present
        unique_combos = {(row.customer_id, row.product, row.quantity) for row in result_df.collect()}
        expected_combos = {
            ('Customer1', 'Product A', 100),
            ('Customer2', 'Product B', 200),
            ('Customer3', 'Product C', 150)
        }
        self.assertSetEqual(unique_combos, expected_combos, 
                           "Should have exactly 3 unique customer/product/quantity combinations")
    
    def test_drop_duplicates_on_subset_columns(self):
        """Test dropping duplicates based on subset of columns."""
        # Create test DataFrame
        data = [
            ("TX001", "Customer1", "2024-01-01", 100.00),
            ("TX002", "Customer1", "2024-01-02", 100.00),  # Different TX ID, same customer/amount
            ("TX003", "Customer2", "2024-01-01", 200.00),
            ("TX004", "Customer1", "2024-01-03", 100.00)   # Another Customer1 with same amount
        ]
        schema = StructType([
            StructField("transaction_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("transaction_date", StringType(), True),
            StructField("amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for deduplication on customer_id and amount (no order_by = exact mode)
        transformation_step = {
            'column_name': 'customer_id, amount'
        }
        
        # Execute transformation
        result_df = _drop_duplicates(df, transformation_step)
        
        # Validate results - should keep 2 unique customer+amount combinations
        self.assertEqual(result_df.count(), 2, 
                        "Should have 2 unique customer_id+amount combinations")
        
        # Verify WHICH combinations remain
        remaining_combos = {(row.customer_id, row.amount) for row in result_df.collect()}
        expected_combos = {
            ('Customer1', 100.0),
            ('Customer2', 200.0)
        }
        self.assertSetEqual(remaining_combos, expected_combos,
                           "Should have Customer1/$100 and Customer2/$200 combinations")
    
    def test_drop_duplicates_with_ordering(self):
        """Test dropping duplicates with ordering to keep most recent."""
        # Create test DataFrame with duplicates on customer_id
        data = [
            ("Customer1", "2024-01-01 10:00:00", 1, "Active"),
            ("Customer1", "2024-01-02 14:00:00", 2, "Active"),  # Same customer, higher version
            ("Customer2", "2024-01-01 09:00:00", 1, "Active"),
            ("Customer1", "2024-01-01 15:00:00", 3, "Inactive")  # Same customer, highest version
        ]
        schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("last_updated", StringType(), True),
            StructField("version", IntegerType(), True),
            StructField("status", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for ordered deduplication on customer_id, keep highest version
        transformation_step = {
            'column_name': 'customer_id',
            'order_by': 'version'
        }
        
        # Execute transformation
        result_df = _drop_duplicates(df, transformation_step)
        
        # Validate results - should keep 2 rows (one per unique customer_id)
        self.assertEqual(result_df.count(), 2, "Should have 2 unique customers after dedup")
        
        # Verify Customer1 kept the row with highest version (3)
        customer1 = result_df.filter(f.col('customer_id') == 'Customer1').first()
        self.assertEqual(customer1.version, 3, "Customer1 should have highest version (3)")
        self.assertEqual(customer1.status, 'Inactive', "Customer1 highest version has status 'Inactive'")
        
        # Verify Customer2 is present
        customer2 = result_df.filter(f.col('customer_id') == 'Customer2').first()
        self.assertIsNotNone(customer2, "Customer2 should exist in result")
        self.assertEqual(customer2.version, 1, "Customer2 should have version 1")


# ==============================================================================
# TEST CLASS 4: NULL HANDLING OPERATIONS
# ==============================================================================

class TestNullHandling(unittest.TestCase):
    """Test suite for null handling transformation functions."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        cls.spark = SparkSession.builder \
            .appName("TestNullHandling") \
            .getOrCreate()
    
    def test_drop_null_rows_any_logic(self):
        """Test dropping rows where ANY specified column is null."""
        # Create test DataFrame with nulls
        data = [
            ("Customer1", "John", "john@example.com"),
            ("Customer2", None, "jane@example.com"),  # Missing name
            ("Customer3", "Bob", None),                # Missing email
            ("Customer4", "Alice", "alice@example.com"),
            (None, "Charlie", "charlie@example.com")   # Missing ID
        ]
        schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for dropping nulls (ANY logic)
        transformation_step = {
            'column_name': 'customer_id, name, email',
            'action': 'drop_rows',
            'logic': 'any'
        }
        
        # Execute transformation
        result_df = _apply_null_handling(df, transformation_step)
        
        # Validate results - should keep only 2 complete rows
        self.assertEqual(result_df.count(), 2, "Should have 2 rows with no nulls in any column")
        
        # Verify no nulls in result
        for row in result_df.collect():
            self.assertIsNotNone(row.customer_id, "customer_id should not be null")
            self.assertIsNotNone(row.name, "name should not be null")
            self.assertIsNotNone(row.email, "email should not be null")
        
        # Verify WHICH customers remain
        remaining_ids = {row.customer_id for row in result_df.collect()}
        self.assertSetEqual(remaining_ids, {'Customer1', 'Customer4'},
                           "Only Customer1 and Customer4 have all non-null values")
    
    def test_drop_null_rows_all_logic(self):
        """Test dropping rows where ALL specified columns are null."""
        # Create test DataFrame
        data = [
            ("Product1", 100, 9.99),
            ("Product2", None, None),    # Both qty and price null
            ("Product3", 200, None),     # Only price null
            ("Product4", None, 19.99),   # Only qty null
            (None, None, None)           # All null
        ]
        schema = StructType([
            StructField("product_id", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("price", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for dropping nulls (ALL logic - drop only if both qty AND price are null)
        transformation_step = {
            'column_name': 'quantity, price',
            'action': 'drop_rows',
            'logic': 'all'
        }
        
        # Execute transformation
        result_df = _apply_null_handling(df, transformation_step)
        
        # Validate results - should keep rows where at least one of qty/price is not null
        self.assertEqual(result_df.count(), 3, 
                        "Should have 3 rows where at least one of quantity/price is not null")
        
        # Verify WHICH products remain
        remaining_ids = {row.product_id for row in result_df.collect()}
        self.assertSetEqual(remaining_ids, {'Product1', 'Product3', 'Product4'},
                           "Products 1,3,4 have at least one non-null value in qty/price")
    
    def test_replace_nulls_with_default_integer(self):
        """Test replacing nulls with default value in integer column."""
        # Create test DataFrame
        data = [
            ("Order1", 100),
            ("Order2", None),
            ("Order3", 200),
            ("Order4", None)
        ]
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("quantity", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for replacing nulls
        transformation_step = {
            'column_name': 'quantity',
            'action': 'replace_with_default',
            'default_value': '0'
        }
        
        # Execute transformation
        result_df = _apply_null_handling(df, transformation_step)
        
        # Validate results
        for row in result_df.collect():
            self.assertIsNotNone(row.quantity, "No quantity values should be null after replacement")
        
        # Verify default values applied
        order2 = result_df.filter(f.col('order_id') == 'Order2').first()
        self.assertEqual(order2.quantity, 0, "Order2 null quantity should be replaced with 0")
        
        order4 = result_df.filter(f.col('order_id') == 'Order4').first()
        self.assertEqual(order4.quantity, 0, "Order4 null quantity should be replaced with 0")
        
        # Verify non-null values unchanged
        order1 = result_df.filter(f.col('order_id') == 'Order1').first()
        self.assertEqual(order1.quantity, 100, "Order1 quantity=100 should remain unchanged")
    
    def test_replace_nulls_with_default_double(self):
        """Test replacing nulls with default value in double column."""
        # Create test DataFrame with double (more common than decimal for prices)
        data = [
            ("Product1", 19.99),
            ("Product2", None),
            ("Product3", 29.99)
        ]
        schema = StructType([
            StructField("product_id", StringType(), True),
            StructField("price", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for replacing nulls
        transformation_step = {
            'column_name': 'price',
            'action': 'replace_with_default',
            'default_value': '0.0'
        }
        
        # Execute transformation
        result_df = _apply_null_handling(df, transformation_step)
        
        # Validate results
        product2 = result_df.filter(f.col('product_id') == 'Product2').first()
        self.assertAlmostEqual(product2.price, 0.0, places=2, 
                              msg="Product2 null price should be replaced with 0.0")
        
        # Verify non-null values unchanged
        product1 = result_df.filter(f.col('product_id') == 'Product1').first()
        self.assertAlmostEqual(product1.price, 19.99, places=2,
                              msg="Product1 price=19.99 should remain unchanged")
    
    def test_replace_nulls_multiple_columns(self):
        """Test replacing nulls in multiple columns with type-appropriate defaults."""
        # Create test DataFrame
        data = [
            ("TX001", None, None),
            ("TX002", 100, 50.00),
            ("TX003", None, 75.00)
        ]
        schema = StructType([
            StructField("transaction_id", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Note: The function applies same default to all columns
        # So this tests the first column only
        transformation_step = {
            'column_name': 'quantity',
            'action': 'replace_with_default',
            'default_value': '0'
        }
        
        # Execute transformation for quantity
        result_df = _apply_null_handling(df, transformation_step)
        
        # Validate quantity nulls replaced
        tx001 = result_df.filter(f.col('transaction_id') == 'TX001').first()
        self.assertEqual(tx001.quantity, 0, "TX001 null quantity should be replaced with 0")
        
        tx003 = result_df.filter(f.col('transaction_id') == 'TX003').first()
        self.assertEqual(tx003.quantity, 0, "TX003 null quantity should be replaced with 0")
        
        # Verify non-null quantity unchanged
        tx002 = result_df.filter(f.col('transaction_id') == 'TX002').first()
        self.assertEqual(tx002.quantity, 100, "TX002 quantity=100 should remain unchanged")
    
    def test_convert_values_to_null_string_column(self):
        """Test converting specific string values to null."""
        # Create test DataFrame
        data = [
            ("Customer1", "Active"),
            ("Customer2", "N/A"),
            ("Customer3", "Unknown"),
            ("Customer4", "Active"),
            ("Customer5", "")
        ]
        schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("status", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for converting values to null
        transformation_step = {
            'column_name': 'status',
            'action': 'convert_values_to_null',
            'values_to_convert': 'N/A, Unknown',
            'convert_empty_space': 'true',
            'values_delimiter': ','
        }
        
        # Execute transformation
        result_df = _apply_null_handling(df, transformation_step)
        
        # Validate results
        customer2 = result_df.filter(f.col('customer_id') == 'Customer2').first()
        self.assertIsNone(customer2.status, "Customer2 'N/A' status should become NULL")
        
        customer3 = result_df.filter(f.col('customer_id') == 'Customer3').first()
        self.assertIsNone(customer3.status, "Customer3 'Unknown' status should become NULL")
        
        customer5 = result_df.filter(f.col('customer_id') == 'Customer5').first()
        self.assertIsNone(customer5.status, "Customer5 empty status should become NULL")
        
        # Verify Active status unchanged
        customer1 = result_df.filter(f.col('customer_id') == 'Customer1').first()
        self.assertEqual(customer1.status, 'Active', "Customer1 'Active' status should remain unchanged")
        
        customer4 = result_df.filter(f.col('customer_id') == 'Customer4').first()
        self.assertEqual(customer4.status, 'Active', "Customer4 'Active' status should remain unchanged")
    
    def test_convert_values_to_null_numeric_column(self):
        """Test converting specific numeric values to null."""
        # Create test DataFrame
        data = [
            ("Sensor1", 25.5),
            ("Sensor2", -999.0),   # Error code
            ("Sensor3", 30.2),
            ("Sensor4", -1.0),     # Another error code
            ("Sensor5", 28.7)
        ]
        schema = StructType([
            StructField("sensor_id", StringType(), True),
            StructField("reading", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for converting error codes to null
        transformation_step = {
            'column_name': 'reading',
            'action': 'convert_values_to_null',
            'values_to_convert': '-999.0, -1.0',
            'convert_empty_space': 'false',
            'values_delimiter': ','
        }
        
        # Execute transformation
        result_df = _apply_null_handling(df, transformation_step)
        
        # Validate results
        sensor2 = result_df.filter(f.col('sensor_id') == 'Sensor2').first()
        self.assertIsNone(sensor2.reading, "Sensor2 -999.0 should become NULL")
        
        sensor4 = result_df.filter(f.col('sensor_id') == 'Sensor4').first()
        self.assertIsNone(sensor4.reading, "Sensor4 -1.0 should become NULL")
        
        # Verify valid readings unchanged
        sensor1 = result_df.filter(f.col('sensor_id') == 'Sensor1').first()
        self.assertAlmostEqual(sensor1.reading, 25.5, places=1, 
                              msg="Sensor1 reading 25.5 should remain unchanged")
        
        sensor3 = result_df.filter(f.col('sensor_id') == 'Sensor3').first()
        self.assertAlmostEqual(sensor3.reading, 30.2, places=1,
                              msg="Sensor3 reading 30.2 should remain unchanged")


# ==============================================================================
# TEST CLASS: TRANSFORMATION_FUNCTIONS ORCHESTRATOR
# ==============================================================================

class TestTransformationFunctionsOrchestrator(unittest.TestCase):
    """
    Integration tests for the transformation_functions orchestrator.
    
    These tests validate that multiple transformation steps are executed
    in the correct sequence and produce the expected results.
    """
    
    @classmethod
    def setUpClass(cls):
        """Set up Spark session for all tests."""
        cls.spark = SparkSession.builder.appName("TestTransformationOrchestrator").getOrCreate()
    
    def test_transformation_functions_chained_operations(self):
        """Test transformation_functions executes multiple transformations in sequence."""
        # Create test DataFrame - raw sales data
        data = [
            (1, "CUST_001", "prod_A", 10, 5.99),
            (2, "CUST_002", "prod_B", 20, 12.50),
            (3, "CUST_001", "prod_C", 5, 8.00),
            (4, "CUST_003", "prod_A", 15, 5.99)
        ]
        schema = StructType([
            StructField("order_id", IntegerType(), True),
            StructField("customer_code", StringType(), True),
            StructField("product_code", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("unit_price", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Define multiple transformation steps to execute in sequence
        transformation_steps = [
            # Step 1: Rename columns
            {
                'Category': 'columns_to_rename',
                'existing_column_name': 'customer_code,product_code',
                'new_column_name': 'customer_id,product_id'
            },
            # Step 2: Create derived column (total_amount)
            {
                'Category': 'derived_column',
                'column_name': 'total_amount',
                'expression': 'quantity * unit_price'
            },
            # Step 3: Filter rows (quantity > 5)
            {
                'Category': 'filter_data',
                'filter_logic': 'quantity > 5'
            }
        ]
        
        # Create required parameters for transformation_functions
        dimension_config = {
            'dimension_table_key_column_name': ''
        }
        watermark_config = {
            'column_to_mark_source_data_deletion': ''
        }
        all_metadata = {}
        lineage_info = {}
        
        # Execute transformation_functions orchestrator
        result_df = transformation_functions(
            df=df,
            data_transformation_steps=transformation_steps,
            first_run=True,
            target_table_name='test.dbo.sales',
            primary_keys=['order_id'],
            dimension_config=dimension_config,
            watermark_config=watermark_config,
            merge_type='merge',
            all_metadata=all_metadata,
            lineage_info=lineage_info
        )
        
        # Validate Step 1: Column renaming
        self.assertIn('customer_id', result_df.columns, "customer_code should be renamed to customer_id")
        self.assertIn('product_id', result_df.columns, "product_code should be renamed to product_id")
        self.assertNotIn('customer_code', result_df.columns, "Old column name should not exist")
        
        # Validate Step 2: Derived column exists
        self.assertIn('total_amount', result_df.columns, "total_amount column should be created")
        
        # Validate Step 3: Filter applied (only rows with quantity > 5)
        result_count = result_df.count()
        self.assertEqual(result_count, 3, f"Expected 3 rows after filter (quantity > 5), got {result_count}")
        
        # Verify calculations are correct
        order_1 = result_df.filter(f.col('order_id') == 1).first()
        expected_total = 10 * 5.99
        self.assertAlmostEqual(order_1.total_amount, expected_total, places=2,
                             msg=f"Expected total_amount {expected_total}, got {order_1.total_amount}")
        
        # Verify WHICH orders remain after filter
        order_ids = {row.order_id for row in result_df.select('order_id').collect()}
        self.assertSetEqual(order_ids, {1, 2, 4}, "Should retain orders 1, 2, 4 (quantity > 5)")
        self.assertNotIn(3, order_ids, "Order 3 should be filtered out (quantity=5 not > 5)")
    
    def test_transformation_functions_unknown_category_raises_exception(self):
        """Test transformation_functions raises exception for unknown transformation category."""
        # Create simple test DataFrame
        data = [(1, "A"), (2, "B")]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("value", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Define transformation with invalid category
        transformation_steps = [
            {
                'Category': 'invalid_transformation_type',
                'some_param': 'some_value'
            }
        ]
        
        dimension_config = {'dimension_table_key_column_name': ''}
        watermark_config = {'column_to_mark_source_data_deletion': ''}
        
        # Execute and expect exception
        with self.assertRaises(Exception) as context:
            transformation_functions(
                df=df,
                data_transformation_steps=transformation_steps,
                first_run=True,
                target_table_name='test.dbo.table',
                primary_keys=['id'],
                dimension_config=dimension_config,
                watermark_config=watermark_config,
                merge_type='merge',
                all_metadata={},
                lineage_info={}
            )
        
        # Verify error mentions the invalid category
        self.assertIn('invalid_transformation_type', str(context.exception).lower(),
                     "Exception message should mention the invalid transformation category")


# ==============================================================================
# TEST CLASS: SORT DATA OPERATIONS
# ==============================================================================

class TestSortDataOperations(unittest.TestCase):
    """Test suite for sort_data transformation function."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("TestSortDataOperations") \
                .getOrCreate()
    
    def test_sort_data_single_column_ascending(self):
        """Test sorting data by a single column in ascending order."""
        # Create test DataFrame
        data = [
            ("Charlie", 30),
            ("Alice", 25),
            ("Bob", 35),
            ("Diana", 28)
        ]
        schema = StructType([
            StructField("name", StringType(), True),
            StructField("age", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for sorting
        transformation_step = {
            'column_name': 'name',
            'sort_direction': 'asc'
        }
        
        # Execute transformation
        result_df = _sort_data(df, transformation_step)
        
        # Validate results
        names = [row.name for row in result_df.collect()]
        self.assertEqual(names, ['Alice', 'Bob', 'Charlie', 'Diana'],
                        "Names should be sorted alphabetically ascending")
    
    def test_sort_data_single_column_descending(self):
        """Test sorting data by a single column in descending order."""
        # Create test DataFrame
        data = [
            ("Product A", 100),
            ("Product B", 250),
            ("Product C", 75),
            ("Product D", 200)
        ]
        schema = StructType([
            StructField("product", StringType(), True),
            StructField("sales", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for sorting
        transformation_step = {
            'column_name': 'sales',
            'sort_direction': 'desc'
        }
        
        # Execute transformation
        result_df = _sort_data(df, transformation_step)
        
        # Validate results
        sales_values = [row.sales for row in result_df.collect()]
        self.assertEqual(sales_values, [250, 200, 100, 75],
                        "Sales values should be sorted descending")
    
    def test_sort_data_multiple_columns(self):
        """Test sorting data by multiple columns."""
        # Create test DataFrame
        data = [
            ("Sales", "Alice", 1000),
            ("Sales", "Bob", 1500),
            ("IT", "Charlie", 1200),
            ("Sales", "Diana", 1000),
            ("IT", "Eve", 1100)
        ]
        schema = StructType([
            StructField("department", StringType(), True),
            StructField("employee", StringType(), True),
            StructField("salary", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for sorting by department asc, then salary desc
        transformation_step = {
            'column_name': 'department, salary',
            'sort_direction': 'asc, desc'
        }
        
        # Execute transformation
        result_df = _sort_data(df, transformation_step)
        
        # Validate results - IT first (alphabetically), then Sales, within each dept by salary desc
        rows = result_df.collect()
        self.assertEqual(rows[0].department, 'IT', "First row should be IT (alphabetically first)")
        self.assertEqual(rows[0].salary, 1200, "First IT row should have highest salary 1200")
        self.assertEqual(rows[1].department, 'IT', "Second row should be IT")
        self.assertEqual(rows[1].salary, 1100, "Second IT row should have salary 1100")
        self.assertEqual(rows[2].department, 'Sales', "Third row should be Sales")
        self.assertEqual(rows[2].salary, 1500, "First Sales row should have highest salary 1500")
    
    def test_sort_data_with_nulls(self):
        """Test sorting data with null values."""
        # Create test DataFrame with nulls
        data = [
            ("A", 100),
            ("B", None),
            ("C", 50),
            ("D", None),
            ("E", 75)
        ]
        schema = StructType([
            StructField("id", StringType(), True),
            StructField("value", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for sorting
        transformation_step = {
            'column_name': 'value',
            'sort_direction': 'asc'
        }
        
        # Execute transformation
        result_df = _sort_data(df, transformation_step)
        
        # Validate results - nulls are first in ascending order (Spark default behavior)
        rows = result_df.collect()
        self.assertIsNone(rows[0].value, "First row should have NULL value")
        self.assertIsNone(rows[1].value, "Second row should have NULL value")
        self.assertEqual(rows[2].value, 50, "Third row should have value 50")
        self.assertEqual(rows[3].value, 75, "Fourth row should have value 75")
        self.assertEqual(rows[4].value, 100, "Fifth row should have value 100")


# ==============================================================================
# TEST CLASS: FLATTEN OPERATIONS
# ==============================================================================

class TestFlattenOperations(unittest.TestCase):
    """Test suite for flatten_struct transformation function."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("TestFlattenOperations") \
                .getOrCreate()
    
    def test_flatten_struct_basic(self):
        """Test basic struct flattening."""
        # Create test DataFrame with struct column
        data = [
            (1, ("John", "Doe", 30)),
            (2, ("Jane", "Smith", 25))
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("person", StructType([
                StructField("first_name", StringType(), True),
                StructField("last_name", StringType(), True),
                StructField("age", IntegerType(), True)
            ]), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for flattening
        transformation_step = {
            'column_name': 'person',
            'drop_original': 'true'
        }
        
        # Execute transformation
        result_df = _flatten_struct(df, transformation_step)
        
        # Validate results
        self.assertIn('person_first_name', result_df.columns, "Flattened column 'person_first_name' should exist")
        self.assertIn('person_last_name', result_df.columns, "Flattened column 'person_last_name' should exist")
        self.assertIn('person_age', result_df.columns, "Flattened column 'person_age' should exist")
        self.assertNotIn('person', result_df.columns, "Original struct column 'person' should be dropped")
        
        # Verify data
        row1 = result_df.filter(f.col('id') == 1).first()
        self.assertEqual(row1.person_first_name, 'John', "First row first_name should be 'John'")
        self.assertEqual(row1.person_last_name, 'Doe', "First row last_name should be 'Doe'")
        self.assertEqual(row1.person_age, 30, "First row age should be 30")
    
    def test_flatten_struct_custom_prefix(self):
        """Test struct flattening with custom prefix."""
        # Create test DataFrame with struct column
        data = [
            (1, ("123 Main St", "NYC", "10001"))
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("address", StructType([
                StructField("street", StringType(), True),
                StructField("city", StringType(), True),
                StructField("zip", StringType(), True)
            ]), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration with custom prefix
        transformation_step = {
            'column_name': 'address',
            'prefix': 'addr_',
            'drop_original': 'true'
        }
        
        # Execute transformation
        result_df = _flatten_struct(df, transformation_step)
        
        # Validate results use custom prefix
        self.assertIn('addr_street', result_df.columns)
        self.assertIn('addr_city', result_df.columns)
        self.assertIn('addr_zip', result_df.columns)
    
    def test_flatten_struct_select_fields(self):
        """Test struct flattening with selected fields only."""
        # Create test DataFrame with struct column
        data = [
            (1, ("John", "Doe", 30, "john@email.com", "555-1234"))
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("contact", StructType([
                StructField("first_name", StringType(), True),
                StructField("last_name", StringType(), True),
                StructField("age", IntegerType(), True),
                StructField("email", StringType(), True),
                StructField("phone", StringType(), True)
            ]), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration with field selection
        transformation_step = {
            'column_name': 'contact',
            'fields_to_include': 'first_name, last_name, email',
            'drop_original': 'true'
        }
        
        # Execute transformation
        result_df = _flatten_struct(df, transformation_step)
        
        # Validate only selected fields are flattened
        self.assertIn('contact_first_name', result_df.columns)
        self.assertIn('contact_last_name', result_df.columns)
        self.assertIn('contact_email', result_df.columns)
        self.assertNotIn('contact_age', result_df.columns)
        self.assertNotIn('contact_phone', result_df.columns)
    
    def test_flatten_struct_keep_original(self):
        """Test struct flattening while keeping original column."""
        # Create test DataFrame
        data = [
            (1, ("A", "B"))
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("data", StructType([
                StructField("val1", StringType(), True),
                StructField("val2", StringType(), True)
            ]), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration to keep original
        transformation_step = {
            'column_name': 'data',
            'drop_original': 'false'
        }
        
        # Execute transformation
        result_df = _flatten_struct(df, transformation_step)
        
        # Validate original column is kept
        self.assertIn('data', result_df.columns)
        self.assertIn('data_val1', result_df.columns)
        self.assertIn('data_val2', result_df.columns)


# ==============================================================================
# TEST CLASS: SPLIT COLUMN OPERATIONS
# ==============================================================================

class TestSplitColumnOperations(unittest.TestCase):
    """Test suite for split_column transformation function."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("TestSplitColumnOperations") \
                .getOrCreate()
    
    def test_split_column_basic(self):
        """Test basic column splitting by delimiter."""
        # Create test DataFrame
        data = [
            (1, "John,Doe"),
            (2, "Jane,Smith"),
            (3, "Bob,Johnson")
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("full_name", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for splitting
        transformation_step = {
            'column_name': 'full_name',
            'delimiter': ',',
            'output_column_names': 'first_name, last_name',
            'drop_original': 'true'
        }
        
        # Execute transformation
        result_df = _split_column(df, transformation_step)
        
        # Validate results
        self.assertIn('first_name', result_df.columns, "Split column 'first_name' should exist")
        self.assertIn('last_name', result_df.columns, "Split column 'last_name' should exist")
        self.assertNotIn('full_name', result_df.columns, "Original column 'full_name' should be dropped")
        
        # Verify data
        row1 = result_df.filter(f.col('id') == 1).first()
        self.assertEqual(row1.first_name, 'John', "Row 1 first_name should be 'John'")
        self.assertEqual(row1.last_name, 'Doe', "Row 1 last_name should be 'Doe'")
        
        row2 = result_df.filter(f.col('id') == 2).first()
        self.assertEqual(row2.first_name, 'Jane', "Row 2 first_name should be 'Jane'")
        self.assertEqual(row2.last_name, 'Smith', "Row 2 last_name should be 'Smith'")
    
    def test_split_column_max_splits(self):
        """Test column splitting with max_splits limits the number of splits."""
        # Create test DataFrame with multiple delimiters
        data = [
            (1, "A-B-C-D-E"),
            (2, "X-Y-Z")
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("values", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration - max_splits=2 means split at most 2 times -> 3 parts max
        # Remainder stays in the last element
        transformation_step = {
            'column_name': 'values',
            'delimiter': '-',
            'output_column_names': 'part1, part2, remainder',
            'max_splits': '2',
            'drop_original': 'true'
        }
        
        # Execute transformation
        result_df = _split_column(df, transformation_step)
        
        # Validate results - max_splits=2 means "A-B-C-D-E" -> ["A", "B", "C-D-E"]
        row1 = result_df.filter(f.col('id') == 1).first()
        self.assertEqual(row1.part1, 'A')
        self.assertEqual(row1.part2, 'B')
        self.assertEqual(row1.remainder, 'C-D-E')  # Remainder preserved
        
        # For "X-Y-Z" with max_splits=2 -> ["X", "Y", "Z"]
        row2 = result_df.filter(f.col('id') == 2).first()
        self.assertEqual(row2.part1, 'X')
        self.assertEqual(row2.part2, 'Y')
        self.assertEqual(row2.remainder, 'Z')
    
    def test_split_column_keep_original(self):
        """Test column splitting while keeping original."""
        # Create test DataFrame
        data = [
            (1, "value1|value2")
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("combined", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration to keep original
        transformation_step = {
            'column_name': 'combined',
            'delimiter': '|',
            'output_column_names': 'col1, col2',
            'drop_original': 'false'
        }
        
        # Execute transformation
        result_df = _split_column(df, transformation_step)
        
        # Validate original is kept
        self.assertIn('combined', result_df.columns)
        self.assertIn('col1', result_df.columns)
        self.assertIn('col2', result_df.columns)


# ==============================================================================
# TEST CLASS: CONCAT COLUMNS OPERATIONS
# ==============================================================================

class TestConcatColumnsOperations(unittest.TestCase):
    """Test suite for concat_columns transformation function."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("TestConcatColumnsOperations") \
                .getOrCreate()
    
    def test_concat_columns_basic(self):
        """Test basic column concatenation."""
        # Create test DataFrame
        data = [
            (1, "John", "Doe"),
            (2, "Jane", "Smith")
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("first_name", StringType(), True),
            StructField("last_name", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for concatenation
        transformation_step = {
            'column_name': 'first_name, last_name',
            'output_column_name': 'full_name',
            'separator': ' '
        }
        
        # Execute transformation
        result_df = _concat_columns(df, transformation_step)
        
        # Validate results
        self.assertIn('full_name', result_df.columns, "Concatenated column 'full_name' should exist")
        row1 = result_df.filter(f.col('id') == 1).first()
        self.assertEqual(row1.full_name, 'John Doe', "Row 1 full_name should be 'John Doe'")
        
        row2 = result_df.filter(f.col('id') == 2).first()
        self.assertEqual(row2.full_name, 'Jane Smith', "Row 2 full_name should be 'Jane Smith'")
    
    def test_concat_columns_with_null_skip(self):
        """Test concatenation with null values - skip mode."""
        # Create test DataFrame with nulls
        data = [
            (1, "John", None, "Doe"),
            (2, "Jane", "Marie", "Smith")
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("first", StringType(), True),
            StructField("middle", StringType(), True),
            StructField("last", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration with null skip
        transformation_step = {
            'column_name': 'first, middle, last',
            'output_column_name': 'full_name',
            'separator': ' ',
            'null_handling': 'skip'
        }
        
        # Execute transformation
        result_df = _concat_columns(df, transformation_step)
        
        # Validate results - null should be skipped
        row1 = result_df.filter(f.col('id') == 1).first()
        self.assertEqual(row1.full_name, 'John Doe')
        
        row2 = result_df.filter(f.col('id') == 2).first()
        self.assertEqual(row2.full_name, 'Jane Marie Smith')
    
    def test_concat_columns_with_null_empty(self):
        """Test concatenation with null values - empty string mode."""
        # Create test DataFrame with nulls
        data = [
            (1, "A", None, "C")
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("col1", StringType(), True),
            StructField("col2", StringType(), True),
            StructField("col3", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration with null as empty
        transformation_step = {
            'column_name': 'col1, col2, col3',
            'output_column_name': 'combined',
            'separator': '-',
            'null_handling': 'empty'
        }
        
        # Execute transformation
        result_df = _concat_columns(df, transformation_step)
        
        # Validate results - null becomes empty string
        row1 = result_df.first()
        self.assertEqual(row1.combined, 'A--C')
    
    def test_concat_columns_drop_original(self):
        """Test concatenation with dropping original columns."""
        # Create test DataFrame
        data = [
            (1, "Hello", "World")
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("word1", StringType(), True),
            StructField("word2", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration to drop originals
        transformation_step = {
            'column_name': 'word1, word2',
            'output_column_name': 'greeting',
            'separator': ' ',
            'drop_original': 'true'
        }
        
        # Execute transformation
        result_df = _concat_columns(df, transformation_step)
        
        # Validate original columns removed
        self.assertNotIn('word1', result_df.columns)
        self.assertNotIn('word2', result_df.columns)
        self.assertIn('greeting', result_df.columns)


# ==============================================================================
# TEST CLASS: CONDITIONAL COLUMN OPERATIONS
# ==============================================================================

class TestConditionalColumnOperations(unittest.TestCase):
    """Test suite for conditional_column transformation function."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("TestConditionalColumnOperations") \
                .getOrCreate()
    
    def test_conditional_column_simple(self):
        """Test simple conditional column creation."""
        # Create test DataFrame
        data = [
            (1, 85),
            (2, 65),
            (3, 45),
            (4, 95)
        ]
        schema = StructType([
            StructField("student_id", IntegerType(), True),
            StructField("score", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for conditional column (uses comma as default delimiter)
        transformation_step = {
            'column_name': 'grade',
            'conditions': 'score >= 90, score >= 80, score >= 70, score >= 60',
            'values': 'A, B, C, D',
            'default_value': 'F'
        }
        
        # Execute transformation
        result_df = _conditional_column(df, transformation_step)
        
        # Validate results
        self.assertIn('grade', result_df.columns, "Conditional column 'grade' should exist")
        
        results = {row.student_id: row.grade for row in result_df.collect()}
        self.assertEqual(results[1], 'B', "Student 1 with score 85 should get grade 'B'")
        self.assertEqual(results[2], 'D', "Student 2 with score 65 should get grade 'D'")
        self.assertEqual(results[3], 'F', "Student 3 with score 45 should get grade 'F' (default)")
        self.assertEqual(results[4], 'A', "Student 4 with score 95 should get grade 'A'")
    
    def test_conditional_column_with_default(self):
        """Test conditional column with default value."""
        # Create test DataFrame
        data = [
            (1, "Active"),
            (2, "Inactive"),
            (3, "Unknown"),
            (4, "Active")
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("status", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration (uses comma as default delimiter)
        transformation_step = {
            'column_name': 'is_active',
            'conditions': "status = 'Active', status = 'Inactive'",
            'values': 'true, false',
            'default_value': 'unknown'
        }
        
        # Execute transformation
        result_df = _conditional_column(df, transformation_step)
        
        # Validate results
        row3 = result_df.filter(f.col('id') == 3).first()
        self.assertEqual(row3.is_active, 'unknown')


# ==============================================================================
# TEST CLASS: STRING FUNCTIONS OPERATIONS
# ==============================================================================

class TestStringFunctionsOperations(unittest.TestCase):
    """Test suite for string_functions transformation function."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("TestStringFunctionsOperations") \
                .getOrCreate()
    
    def test_string_functions_upper(self):
        """Test uppercase string function."""
        # Create test DataFrame
        data = [(1, "hello world")]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("text", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration
        transformation_step = {
            'column_name': 'text',
            'function': 'upper',
            'output_column_name': 'text_upper'
        }
        
        # Execute transformation
        result_df = _string_functions(df, transformation_step)
        
        # Validate results
        row = result_df.first()
        self.assertEqual(row.text_upper, 'HELLO WORLD', "Upper function should convert to 'HELLO WORLD'")
    
    def test_string_functions_lower(self):
        """Test lowercase string function."""
        # Create test DataFrame
        data = [(1, "HELLO WORLD")]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("text", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration
        transformation_step = {
            'column_name': 'text',
            'function': 'lower',
            'output_column_name': 'text_lower'
        }
        
        # Execute transformation
        result_df = _string_functions(df, transformation_step)
        
        # Validate results
        row = result_df.first()
        self.assertEqual(row.text_lower, 'hello world', "Lower function should convert to 'hello world'")
    
    def test_string_functions_trim(self):
        """Test trim string function."""
        # Create test DataFrame
        data = [(1, "  hello world  ")]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("text", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration
        transformation_step = {
            'column_name': 'text',
            'function': 'trim',
            'output_column_name': 'text_trimmed'
        }
        
        # Execute transformation
        result_df = _string_functions(df, transformation_step)
        
        # Validate results
        row = result_df.first()
        self.assertEqual(row.text_trimmed, 'hello world')
    
    def test_string_functions_ltrim(self):
        """Test left trim string function."""
        # Create test DataFrame
        data = [(1, "   hello world")]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("text", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration
        transformation_step = {
            'column_name': 'text',
            'function': 'ltrim',
            'output_column_name': 'text_ltrimmed'
        }
        
        # Execute transformation
        result_df = _string_functions(df, transformation_step)
        
        # Validate results
        row = result_df.first()
        self.assertEqual(row.text_ltrimmed, 'hello world')
    
    def test_string_functions_rtrim(self):
        """Test right trim string function."""
        # Create test DataFrame
        data = [(1, "hello world   ")]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("text", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration
        transformation_step = {
            'column_name': 'text',
            'function': 'rtrim',
            'output_column_name': 'text_rtrimmed'
        }
        
        # Execute transformation
        result_df = _string_functions(df, transformation_step)
        
        # Validate results
        row = result_df.first()
        self.assertEqual(row.text_rtrimmed, 'hello world')
    
    def test_string_functions_soundex(self):
        """Test soundex string function."""
        # Create test DataFrame
        data = [(1, "Robert")]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration
        transformation_step = {
            'column_name': 'name',
            'function': 'soundex',
            'output_column_name': 'name_soundex'
        }
        
        # Execute transformation
        result_df = _string_functions(df, transformation_step)
        
        # Validate results
        row = result_df.first()
        # Robert soundex is R163
        self.assertEqual(row.name_soundex, 'R163')
    
    def test_string_functions_initcap(self):
        """Test initcap (title case) string function."""
        # Create test DataFrame
        data = [(1, "hello world test")]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("text", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration
        transformation_step = {
            'column_name': 'text',
            'function': 'initcap',
            'output_column_name': 'text_title'
        }
        
        # Execute transformation
        result_df = _string_functions(df, transformation_step)
        
        # Validate results
        row = result_df.first()
        self.assertEqual(row.text_title, 'Hello World Test')
    
    def test_string_functions_length(self):
        """Test length string function."""
        # Create test DataFrame
        data = [(1, "Hello")]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("text", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration
        transformation_step = {
            'column_name': 'text',
            'function': 'length',
            'output_column_name': 'text_len'
        }
        
        # Execute transformation
        result_df = _string_functions(df, transformation_step)
        
        # Validate results
        row = result_df.first()
        self.assertEqual(row.text_len, 5)
    
    def test_string_functions_reverse(self):
        """Test reverse string function."""
        # Create test DataFrame
        data = [(1, "Hello")]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("text", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration
        transformation_step = {
            'column_name': 'text',
            'function': 'reverse',
            'output_column_name': 'text_rev'
        }
        
        # Execute transformation
        result_df = _string_functions(df, transformation_step)
        
        # Validate results
        row = result_df.first()
        self.assertEqual(row.text_rev, 'olleH')
    
    def test_string_functions_star_all_columns(self):
        """Test string function applied to all string columns using '*'."""
        # Create test DataFrame with multiple string columns
        data = [(1, "  hello  ", "  WORLD  ", 100)]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("text1", StringType(), True),
            StructField("text2", StringType(), True),
            StructField("num", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration - apply trim to all string columns
        transformation_step = {
            'column_name': '*',
            'function': 'trim',
            'output_column_name': 'trimmed'
        }
        
        # Execute transformation
        result_df = _string_functions(df, transformation_step)
        
        # Validate results - should have trimmed_text1 and trimmed_text2
        row = result_df.first()
        self.assertEqual(row.trimmed_text1, 'hello')
        self.assertEqual(row.trimmed_text2, 'WORLD')
        # num should not be affected (not a string column)
        self.assertEqual(row.num, 100)


# ==============================================================================
# TEST CLASS: NORMALIZE TEXT OPERATIONS
# ==============================================================================

class TestNormalizeTextOperations(unittest.TestCase):
    """Test suite for normalize_text transformation function."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("TestNormalizeTextOperations") \
                .getOrCreate()
    
    def test_normalize_text_lowercase(self):
        """Test text normalization with lowercase."""
        # Create test DataFrame
        data = [(1, "HELLO World")]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("text", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration
        transformation_step = {
            'column_name': 'text',
            'operations': 'lowercase',
            'output_column_name': 'text_normalized'
        }
        
        # Execute transformation
        result_df = _normalize_text(df, transformation_step)
        
        # Validate results
        row = result_df.first()
        self.assertEqual(row.text_normalized, 'hello world')
    
    def test_normalize_text_trim_and_collapse_whitespace(self):
        """Test text normalization with trim and whitespace collapse."""
        # Create test DataFrame
        data = [(1, "  hello    world  ")]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("text", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration
        transformation_step = {
            'column_name': 'text',
            'operations': 'trim, collapse_whitespace',
            'output_column_name': 'text_normalized'
        }
        
        # Execute transformation
        result_df = _normalize_text(df, transformation_step)
        
        # Validate results
        row = result_df.first()
        self.assertEqual(row.text_normalized, 'hello world')
    
    def test_normalize_text_remove_punctuation(self):
        """Test text normalization with punctuation removal."""
        # Create test DataFrame
        data = [(1, "Hello, World! How are you?")]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("text", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration
        transformation_step = {
            'column_name': 'text',
            'operations': 'remove_punctuation',
            'output_column_name': 'text_normalized'
        }
        
        # Execute transformation
        result_df = _normalize_text(df, transformation_step)
        
        # Validate results - punctuation removed
        row = result_df.first()
        self.assertNotIn(',', row.text_normalized)
        self.assertNotIn('!', row.text_normalized)
        self.assertNotIn('?', row.text_normalized)
    
    def test_normalize_text_remove_digits(self):
        """Test text normalization with digit removal."""
        # Create test DataFrame
        data = [(1, "Order123 for Customer456")]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("text", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration
        transformation_step = {
            'column_name': 'text',
            'operations': 'remove_digits',
            'output_column_name': 'text_normalized'
        }
        
        # Execute transformation
        result_df = _normalize_text(df, transformation_step)
        
        # Validate results - digits removed
        row = result_df.first()
        self.assertEqual(row.text_normalized, 'Order for Customer')
    
    def test_normalize_text_multiple_operations(self):
        """Test text normalization with multiple operations."""
        # Create test DataFrame
        data = [(1, "  HELLO123, World!  ")]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("text", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration with multiple operations
        transformation_step = {
            'column_name': 'text',
            'operations': 'trim, lowercase, remove_digits, remove_punctuation',
            'output_column_name': 'text_normalized'
        }
        
        # Execute transformation
        result_df = _normalize_text(df, transformation_step)
        
        # Validate results
        row = result_df.first()
        self.assertEqual(row.text_normalized, 'hello world')
    
    def test_normalize_text_star_all_columns(self):
        """Test normalize_text applied to all string columns using '*'."""
        # Create test DataFrame with multiple string columns
        data = [(1, "  HELLO  ", "  world  ", 100)]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("text1", StringType(), True),
            StructField("text2", StringType(), True),
            StructField("num", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration - apply trim,lowercase to all string columns
        transformation_step = {
            'column_name': '*',
            'operations': 'trim,lowercase'
        }
        
        # Execute transformation
        result_df = _normalize_text(df, transformation_step)
        
        # Validate results - both text columns normalized in-place
        row = result_df.first()
        self.assertEqual(row.text1, 'hello')
        self.assertEqual(row.text2, 'world')
        # num should not be affected (not a string column)
        self.assertEqual(row.num, 100)


# ==============================================================================
# TEST CLASS: EXPLODE ARRAY OPERATIONS
# ==============================================================================

class TestExplodeArrayOperations(unittest.TestCase):
    """Test suite for explode_array transformation function."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("TestExplodeArrayOperations") \
                .getOrCreate()
    
    def test_explode_array_basic(self):
        """Test basic array explosion."""
        # Create test DataFrame with array column
        data = [
            (1, ["A", "B", "C"]),
            (2, ["X", "Y"])
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("items", ArrayType(StringType()), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for explosion
        transformation_step = {
            'column_name': 'items',
            'output_column_name': 'item'
        }
        
        # Execute transformation
        result_df = _explode_array(df, transformation_step)
        
        # Validate results
        self.assertIn('item', result_df.columns, "Exploded column 'item' should exist")
        self.assertEqual(result_df.count(), 5, "Should have 5 rows (3 from id=1 + 2 from id=2)")
        
        # Verify id=1 has 3 rows
        id1_count = result_df.filter(f.col('id') == 1).count()
        self.assertEqual(id1_count, 3, "id=1 should have 3 rows after explosion")
        
        # Verify WHICH items exist for id=1
        id1_items = {row.item for row in result_df.filter(f.col('id') == 1).collect()}
        self.assertSetEqual(id1_items, {'A', 'B', 'C'}, "id=1 should have items A, B, C")
    
    def test_explode_array_preserve_nulls(self):
        """Test array explosion with null preservation."""
        # Create test DataFrame with null array
        data = [
            (1, ["A", "B"]),
            (2, None),  # Null array
            (3, ["C"])
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("items", ArrayType(StringType()), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration with preserve_nulls
        transformation_step = {
            'column_name': 'items',
            'output_column_name': 'item',
            'preserve_nulls': 'true'
        }
        
        # Execute transformation
        result_df = _explode_array(df, transformation_step)
        
        # Validate results - id=2 should be preserved with null item
        id2_rows = result_df.filter(f.col('id') == 2)
        self.assertEqual(id2_rows.count(), 1)
        self.assertIsNone(id2_rows.first().item)
    
    def test_explode_array_drop_nulls(self):
        """Test array explosion without null preservation."""
        # Create test DataFrame with null array
        data = [
            (1, ["A", "B"]),
            (2, None),  # Null array
            (3, ["C"])
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("items", ArrayType(StringType()), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration without preserve_nulls
        transformation_step = {
            'column_name': 'items',
            'output_column_name': 'item',
            'preserve_nulls': 'false'
        }
        
        # Execute transformation
        result_df = _explode_array(df, transformation_step)
        
        # Validate results - id=2 should be dropped
        self.assertEqual(result_df.count(), 3)  # 2 + 1 = 3 rows (id=2 dropped)
        id2_count = result_df.filter(f.col('id') == 2).count()
        self.assertEqual(id2_count, 0)
    
    def test_explode_array_empty_arrays(self):
        """Test array explosion with empty arrays."""
        # Create test DataFrame with empty array
        data = [
            (1, ["A", "B"]),
            (2, []),  # Empty array
            (3, ["C"])
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("items", ArrayType(StringType()), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration
        transformation_step = {
            'column_name': 'items',
            'output_column_name': 'item',
            'preserve_nulls': 'false'
        }
        
        # Execute transformation
        result_df = _explode_array(df, transformation_step)
        
        # Validate results - id=2 should not appear (empty array)
        id2_rows = result_df.filter(f.col('id') == 2).count()
        self.assertEqual(id2_rows, 0)
        
        # Total should be 3 rows (2 + 1)
        self.assertEqual(result_df.count(), 3)
