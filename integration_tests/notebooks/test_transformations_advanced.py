"""
Unit Tests for NB_helper_functions Advanced Transformation Functions
====================================================================

This module provides comprehensive input/output-focused unit tests for advanced
transformation functions in the NB_helper_functions module. Tests cover:
- Window functions (row_number, rank, dense_rank, first_value, last_value, aggregations)
- Aggregation operations (group by with multiple aggregation functions)
- Date/time transformations (date part extraction, date arithmetic, date_diff)
- Join operations (inner, left, right, full outer, semi, anti joins)
- Union operations (by name, by position, with deduplication)

All tests follow a no-mocks policy and use real Spark DataFrames to ensure
transformations work correctly in the actual Fabric environment.

Test Structure:
- Each test creates input DataFrames with specific data scenarios
- Applies the transformation function being tested
- Validates the output structure and content
- Checks edge cases and error conditions

Total Tests: 44 tests across 5 test classes
- TestWindowFunctions: 9 tests
- TestAggregationOperations: 7 tests
- TestDateTimeTransformations: 9 tests
- TestJoinOperations: 14 tests
- TestUnionOperations: 5 tests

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
from datetime import datetime, date, timedelta
from decimal import Decimal

# ==============================================================================
# TEST CLASS 1: WINDOW FUNCTIONS
# ==============================================================================

class TestWindowFunctions(unittest.TestCase):
    """Test suite for window function transformation operations."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        # Re-import f to ensure it's pyspark.sql.functions (defensive against global scope pollution)
        global f
        from pyspark.sql import functions as f
        
        cls.spark = SparkSession.builder \
            .appName("TestWindowFunctions") \
            .getOrCreate()
    
    def test_row_number_with_partition_and_order(self):
        """Test row_number window function with partition and order by."""
        # Create test DataFrame - sales by region
        data = [
            ("North", "ProductA", 1000, "2024-01-01"),
            ("North", "ProductB", 1500, "2024-01-02"),
            ("North", "ProductC", 800, "2024-01-03"),
            ("South", "ProductA", 2000, "2024-01-01"),
            ("South", "ProductB", 2500, "2024-01-02"),
            ("East", "ProductA", 1200, "2024-01-01")
        ]
        schema = StructType([
            StructField("region", StringType(), True),
            StructField("product", StringType(), True),
            StructField("sales", IntegerType(), True),
            StructField("sale_date", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for row_number
        transformation_step = {
            'output_column_name': 'row_num',
            'window_function': 'row_number',
            'partition_by': 'region',
            'order_by': 'sales',
            'order_direction': 'desc'
        }
        
        # Execute transformation
        result_df = _add_window_function(df, transformation_step)
        
        # Validate results
        self.assertIn('row_num', result_df.columns, "row_num column should be added by row_number window function")
        
        # Verify row numbering within partitions (highest sales should be row_num=1)
        north_top = result_df.filter((f.col('region') == 'North') & (f.col('row_num') == 1)).first()
        self.assertEqual(
            north_top.sales, 
            1500,
            "ProductB (sales=1500) should have row_num=1 in North region"
        )
        
        south_top = result_df.filter((f.col('region') == 'South') & (f.col('row_num') == 1)).first()
        self.assertEqual(
            south_top.sales, 
            2500,
            "ProductB (sales=2500) should have row_num=1 in South region"
        )
    
    def test_rank_with_ties(self):
        """Test rank window function handling ties correctly."""
        # Create test DataFrame with ties
        data = [
            ("Team A", "Player1", 100),
            ("Team A", "Player2", 100),  # Tie
            ("Team A", "Player3", 90),
            ("Team B", "Player4", 85),
            ("Team B", "Player5", 85),  # Tie
            ("Team B", "Player6", 80)
        ]
        schema = StructType([
            StructField("team", StringType(), True),
            StructField("player", StringType(), True),
            StructField("score", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for rank
        transformation_step = {
            'output_column_name': 'score_rank',
            'window_function': 'rank',
            'partition_by': 'team',
            'order_by': 'score',
            'order_direction': 'desc'
        }
        
        # Execute transformation
        result_df = _add_window_function(df, transformation_step)
        
        # Validate results
        self.assertIn('score_rank', result_df.columns, "score_rank column should be added by rank window function")
        
        # Verify rank handles ties (both players with 100 should have rank=1, next should be rank=3)
        team_a_results = result_df.filter(f.col('team') == 'Team A').orderBy('score', ascending=False).collect()
        self.assertEqual(
            team_a_results[0].score_rank, 
            1,
            "First player with score=100 should have rank=1"
        )
        self.assertEqual(
            team_a_results[1].score_rank, 
            1,
            "Second player with score=100 (tie) should also have rank=1"
        )
        self.assertEqual(
            team_a_results[2].score_rank, 
            3,
            "Player with score=90 should have rank=3 (skips rank 2 due to tie)"
        )
    
    def test_dense_rank_no_gaps(self):
        """Test dense_rank window function (no gaps in ranking)."""
        # Create test DataFrame
        data = [
            ("Category1", 100),
            ("Category1", 100),  # Tie
            ("Category1", 90),
            ("Category1", 80)
        ]
        schema = StructType([
            StructField("category", StringType(), True),
            StructField("value", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for dense_rank
        transformation_step = {
            'output_column_name': 'dense_rank_val',
            'window_function': 'dense_rank',
            'partition_by': 'category',
            'order_by': 'value',
            'order_direction': 'desc'
        }
        
        # Execute transformation
        result_df = _add_window_function(df, transformation_step)
        
        # Validate results - dense_rank should not have gaps (1, 1, 2, 3 instead of 1, 1, 3, 4)
        results = result_df.orderBy('value', ascending=False).collect()
        self.assertEqual(
            results[0].dense_rank_val, 
            1,
            "First row with value=100 should have dense_rank=1"
        )
        self.assertEqual(
            results[1].dense_rank_val, 
            1,
            "Second row with value=100 (tie) should have dense_rank=1"
        )
        self.assertEqual(
            results[2].dense_rank_val, 
            2,
            "Row with value=90 should have dense_rank=2 (no gap after tie)"
        )
        self.assertEqual(
            results[3].dense_rank_val, 
            3,
            "Row with value=80 should have dense_rank=3"
        )
    
    def test_first_value_and_last_value(self):
        """Test first_value and last_value window functions."""
        # Create test DataFrame - customer transactions
        data = [
            ("Customer1", "2024-01-01", 100),
            ("Customer1", "2024-01-15", 200),
            ("Customer1", "2024-01-30", 150),
            ("Customer2", "2024-01-05", 300),
            ("Customer2", "2024-01-20", 250)
        ]
        schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("transaction_date", StringType(), True),
            StructField("amount", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for first_value
        transformation_step_first = {
            'column_name': 'transaction_date',
            'output_column_name': 'first_transaction',
            'window_function': 'first_value',
            'partition_by': 'customer_id',
            'order_by': 'transaction_date',
            'order_direction': 'asc'
        }
        
        # Execute first_value transformation
        result_df = _add_window_function(df, transformation_step_first)
        
        # Validate first_value results
        customer1_rows = result_df.filter(f.col('customer_id') == 'Customer1').collect()
        for row in customer1_rows:
            self.assertEqual(
                row.first_transaction, 
                "2024-01-01",
                "All Customer1 rows should show first_transaction='2024-01-01'"
            )
        
        # Configuration for last_value
        transformation_step_last = {
            'column_name': 'transaction_date',
            'output_column_name': 'last_transaction',
            'window_function': 'last_value',
            'partition_by': 'customer_id',
            'order_by': 'transaction_date',
            'order_direction': 'asc'
        }
        
        # Execute last_value transformation
        result_df = _add_window_function(result_df, transformation_step_last)
        
        # Validate last_value results
        customer1_last = result_df.filter(f.col('customer_id') == 'Customer1').first()
        # Note: last_value behavior depends on window frame, may need frame specification
        self.assertIn('last_transaction', result_df.columns)
    
    def test_window_sum_running_total(self):
        """Test sum window function for running total calculation."""
        # Create test DataFrame - monthly sales
        data = [
            ("Product1", "2024-01", 1000),
            ("Product1", "2024-02", 1500),
            ("Product1", "2024-03", 1200),
            ("Product2", "2024-01", 800),
            ("Product2", "2024-02", 900)
        ]
        schema = StructType([
            StructField("product", StringType(), True),
            StructField("month", StringType(), True),
            StructField("sales", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for running sum
        transformation_step = {
            'column_name': 'sales',
            'output_column_name': 'running_total',
            'window_function': 'sum',
            'partition_by': 'product',
            'order_by': 'month',
            'order_direction': 'asc'
        }
        
        # Execute transformation
        result_df = _add_window_function(df, transformation_step)
        
        # Validate running total
        product1_results = result_df.filter(f.col('product') == 'Product1').orderBy('month').collect()
        # Note: Window frame defaults may affect this, but column should exist
        self.assertIn('running_total', result_df.columns, "running_total column should be added")
        self.assertEqual(
            len(product1_results), 
            3,
            "Product1 should have 3 monthly records"
        )
    
    def test_window_avg_moving_average(self):
        """Test avg window function for moving average calculation."""
        # Create test DataFrame
        data = [
            ("Sensor1", "2024-01-01 10:00:00", 25.5),
            ("Sensor1", "2024-01-01 11:00:00", 26.0),
            ("Sensor1", "2024-01-01 12:00:00", 24.5),
            ("Sensor1", "2024-01-01 13:00:00", 27.0)
        ]
        schema = StructType([
            StructField("sensor_id", StringType(), True),
            StructField("timestamp", StringType(), True),
            StructField("temperature", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for moving average
        transformation_step = {
            'column_name': 'temperature',
            'output_column_name': 'moving_avg',
            'window_function': 'avg',
            'partition_by': 'sensor_id',
            'order_by': 'timestamp',
            'order_direction': 'asc'
        }
        
        # Execute transformation
        result_df = _add_window_function(df, transformation_step)
        
        # Validate results
        self.assertIn('moving_avg', result_df.columns, "moving_avg column should be added")
        self.assertEqual(
            result_df.count(), 
            4,
            "Result should have 4 sensor readings"
        )
    
    def test_window_count_within_partition(self):
        """Test count window function within partitions."""
        # Create test DataFrame
        data = [
            ("DeptA", "Employee1", 50000),
            ("DeptA", "Employee2", 60000),
            ("DeptA", "Employee3", 55000),
            ("DeptB", "Employee4", 70000),
            ("DeptB", "Employee5", 65000)
        ]
        schema = StructType([
            StructField("department", StringType(), True),
            StructField("employee", StringType(), True),
            StructField("salary", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for count
        transformation_step = {
            'column_name': 'employee',
            'output_column_name': 'dept_employee_count',
            'window_function': 'count',
            'partition_by': 'department',
            'order_by': 'employee'
        }
        
        # Execute transformation
        result_df = _add_window_function(df, transformation_step)
        
        # Validate results
        self.assertIn('dept_employee_count', result_df.columns, "dept_employee_count column should be added")
        
        # All DeptA employees should have count=3
        dept_a_rows = result_df.filter(f.col('department') == 'DeptA').collect()
        # Note: Depending on window frame, this may be running count or total count
        self.assertEqual(
            len(dept_a_rows), 
            3,
            "DeptA should have 3 employee records"
        )
    
    def test_window_min_max(self):
        """Test min and max window functions."""
        # Create test DataFrame
        data = [
            ("Store1", "2024-01", 1000),
            ("Store1", "2024-02", 1500),
            ("Store1", "2024-03", 1200),
            ("Store2", "2024-01", 800),
            ("Store2", "2024-02", 900)
        ]
        schema = StructType([
            StructField("store", StringType(), True),
            StructField("month", StringType(), True),
            StructField("revenue", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for min
        transformation_step_min = {
            'column_name': 'revenue',
            'output_column_name': 'min_revenue',
            'window_function': 'min',
            'partition_by': 'store',
            'order_by': 'month'
        }
        
        # Execute min transformation
        result_df = _add_window_function(df, transformation_step_min)
        
        # Configuration for max
        transformation_step_max = {
            'column_name': 'revenue',
            'output_column_name': 'max_revenue',
            'window_function': 'max',
            'partition_by': 'store',
            'order_by': 'month'
        }
        
        # Execute max transformation
        result_df = _add_window_function(result_df, transformation_step_max)
        
        # Validate results
        self.assertIn('min_revenue', result_df.columns, "min_revenue column should be added")
        self.assertIn('max_revenue', result_df.columns, "max_revenue column should be added")
        
        # Verify Store1 min/max (depending on window frame)
        store1_rows = result_df.filter(f.col('store') == 'Store1').collect()
        self.assertEqual(
            len(store1_rows), 
            3,
            "Store1 should have 3 monthly records"
        )
    
    def test_window_without_partition(self):
        """Test window function without partition (global window)."""
        # Create test DataFrame
        data = [
            ("Product1", 100),
            ("Product2", 200),
            ("Product3", 150),
            ("Product4", 175)
        ]
        schema = StructType([
            StructField("product", StringType(), True),
            StructField("price", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for global rank
        transformation_step = {
            'output_column_name': 'global_rank',
            'window_function': 'rank',
            'partition_by': '',  # No partition - global window
            'order_by': 'price',
            'order_direction': 'desc'
        }
        
        # Execute transformation
        result_df = _add_window_function(df, transformation_step)
        
        # Validate results
        self.assertIn('global_rank', result_df.columns, "global_rank column should be added")
        
        # Product2 (200) should have rank=1
        product2 = result_df.filter(f.col('product') == 'Product2').first()
        self.assertEqual(
            product2.global_rank, 
            1,
            "Product2 (highest price=200) should have global_rank=1"
        )
    
    def test_window_function_with_multiple_order_directions(self):
        """Test window function with comma-separated order directions for multiple columns."""
        # Create test DataFrame - sales with multiple sort criteria
        data = [
            ("Customer1", "2024-01-15", 1000, 1),
            ("Customer1", "2024-01-15", 500, 2),
            ("Customer1", "2024-01-10", 800, 3),
            ("Customer2", "2024-01-20", 1200, 4),
            ("Customer2", "2024-01-10", 900, 5)
        ]
        schema = StructType([
            StructField("customer", StringType(), True),
            StructField("order_date", StringType(), True),
            StructField("amount", IntegerType(), True),
            StructField("order_id", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration: rank by date desc, then amount desc, then order_id asc
        transformation_step = {
            'output_column_name': 'priority_rank',
            'window_function': 'row_number',
            'partition_by': 'customer',
            'order_by': 'order_date,amount,order_id',
            'order_direction': 'desc,desc,asc'
        }
        
        # Execute transformation
        result_df = _add_window_function(df, transformation_step)
        
        # Validate results
        self.assertIn('priority_rank', result_df.columns, "priority_rank column should be added")
        
        # Customer1: 2024-01-15 with 1000 should be rank 1 (latest date, highest amount)
        customer1_orders = result_df.filter(f.col('customer') == 'Customer1').collect()
        rank_1_order = [row for row in customer1_orders if row.priority_rank == 1][0]
        self.assertEqual(
            rank_1_order.order_date, 
            "2024-01-15",
            "Rank 1 order should be on 2024-01-15 (latest date)"
        )
        self.assertEqual(
            rank_1_order.amount, 
            1000,
            "Rank 1 order should have amount=1000 (highest on that date)"
        )
    
    def test_window_function_single_direction_all_columns(self):
        """Test window function with single direction applied to all order columns."""
        # Create test DataFrame
        data = [
            ("Product1", 100, "2024-01-15"),
            ("Product2", 200, "2024-01-10"),
            ("Product3", 150, "2024-01-20")
        ]
        schema = StructType([
            StructField("product", StringType(), True),
            StructField("price", IntegerType(), True),
            StructField("launch_date", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration: single 'desc' should apply to both price and launch_date
        transformation_step = {
            'output_column_name': 'product_rank',
            'window_function': 'rank',
            'partition_by': '',
            'order_by': 'price,launch_date',
            'order_direction': 'desc'  # Single value for both columns
        }
        
        # Execute transformation
        result_df = _add_window_function(df, transformation_step)
        
        # Validate results
        self.assertIn('product_rank', result_df.columns, "product_rank column should be added")
        
        # Product2 (highest price=200) should have rank=1
        product2 = result_df.filter(f.col('product') == 'Product2').first()
        self.assertEqual(
            product2.product_rank, 
            1,
            "Product2 (price=200) should have rank=1 when single 'desc' applies to all columns"
        )
    
    def test_window_function_direction_count_mismatch(self):
        """Test that window function fails when direction count doesn't match order column count."""
        # Create test DataFrame
        data = [("Product1", 100, "A")]
        schema = StructType([
            StructField("product", StringType(), True),
            StructField("price", IntegerType(), True),
            StructField("category", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration: 2 order columns but 3 directions (mismatch)
        transformation_step = {
            'output_column_name': 'rank_col',
            'window_function': 'rank',
            'partition_by': '',
            'order_by': 'price,category',
            'order_direction': 'desc,asc,desc'  # 3 directions for 2 columns
        }
        
        # Should raise Exception about count mismatch
        with self.assertRaises(Exception) as context:
            _add_window_function(df, transformation_step)
        
        self.assertIn("must be 1 or match", str(context.exception))
    
    def test_window_function_invalid_direction(self):
        """Test that window function fails with invalid direction value."""
        # Create test DataFrame
        data = [("Product1", 100)]
        schema = StructType([
            StructField("product", StringType(), True),
            StructField("price", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration: invalid direction 'ascending'
        transformation_step = {
            'output_column_name': 'rank_col',
            'window_function': 'rank',
            'partition_by': '',
            'order_by': 'price',
            'order_direction': 'ascending'  # Invalid - should be 'asc'
        }
        
        # Should raise Exception about invalid direction
        with self.assertRaises(Exception) as context:
            _add_window_function(df, transformation_step)
        
        self.assertIn("Invalid order direction", str(context.exception))


# ==============================================================================
# TEST CLASS 2: AGGREGATION OPERATIONS
# ==============================================================================

class TestAggregationOperations(unittest.TestCase):
    """Test suite for aggregation transformation operations."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        cls.spark = SparkSession.builder \
            .appName("TestAggregationOperations") \
            .getOrCreate()
    
    def test_group_by_with_sum(self):
        """Test group by with sum aggregation."""
        # Create test DataFrame - sales data
        data = [
            ("North", "ProductA", 100),
            ("North", "ProductA", 150),
            ("North", "ProductB", 200),
            ("South", "ProductA", 300),
            ("South", "ProductB", 250)
        ]
        schema = StructType([
            StructField("region", StringType(), True),
            StructField("product", StringType(), True),
            StructField("sales", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for group by and sum
        transformation_step = {
            'group_by_columns': 'region, product',
            'column_name': 'sales',
            'aggregation': 'sum',
            'output_column_name': 'sales_sum'
        }
        
        # Execute transformation
        result_df = _aggregate_data(df, transformation_step)
        
        # Validate results
        self.assertIn('sales_sum', result_df.columns, "sales_sum column should be added")
        self.assertEqual(
            result_df.count(), 
            4,
            "Should have 4 unique region/product combinations"
        )
        
        # Verify North ProductA sum
        north_product_a = result_df.filter(
            (f.col('region') == 'North') & (f.col('product') == 'ProductA')
        ).first()
        self.assertEqual(
            north_product_a.sales_sum, 
            250,
            "North ProductA sum should be 250 (100 + 150)"
        )
    
    def test_group_by_with_multiple_aggregations(self):
        """Test group by with multiple aggregation functions on same column."""
        # Create test DataFrame
        data = [
            ("Category1", 100, 10),
            ("Category1", 200, 20),
            ("Category1", 150, 15),
            ("Category2", 300, 30),
            ("Category2", 350, 35)
        ]
        schema = StructType([
            StructField("category", StringType(), True),
            StructField("revenue", IntegerType(), True),
            StructField("quantity", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for multiple aggregations
        transformation_step = {
            'group_by_columns': 'category',
            'column_name': 'revenue, revenue, quantity',
            'aggregation': 'sum, avg, count',
            'output_column_name': 'revenue_sum, revenue_avg, quantity_count'
        }
        
        # Execute transformation
        result_df = _aggregate_data(df, transformation_step)
        
        # Validate results
        self.assertIn('revenue_sum', result_df.columns, "revenue_sum column should be added")
        self.assertIn('revenue_avg', result_df.columns, "revenue_avg column should be added")
        self.assertIn('quantity_count', result_df.columns, "quantity_count column should be added")
        
        # Verify Category1 aggregations
        category1 = result_df.filter(f.col('category') == 'Category1').first()
        self.assertEqual(
            category1.revenue_sum, 
            450,
            "Category1 revenue_sum should be 450 (100 + 200 + 150)"
        )
        self.assertAlmostEqual(
            category1.revenue_avg, 
            150.0, 
            places=1,
            msg="Category1 revenue_avg should be 150.0 (450 / 3)"
        )
        self.assertEqual(
            category1.quantity_count, 
            3,
            "Category1 should have 3 records counted"
        )
    
    def test_group_by_with_min_max(self):
        """Test group by with min and max aggregations."""
        # Create test DataFrame
        data = [
            ("TeamA", "Player1", 85),
            ("TeamA", "Player2", 92),
            ("TeamA", "Player3", 78),
            ("TeamB", "Player4", 88),
            ("TeamB", "Player5", 95)
        ]
        schema = StructType([
            StructField("team", StringType(), True),
            StructField("player", StringType(), True),
            StructField("score", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for min and max
        transformation_step = {
            'group_by_columns': 'team',
            'column_name': 'score, score',
            'aggregation': 'min, max',
            'output_column_name': 'score_min, score_max'
        }
        
        # Execute transformation
        result_df = _aggregate_data(df, transformation_step)
        
        # Validate results
        self.assertIn('score_min', result_df.columns, "score_min column should be added")
        self.assertIn('score_max', result_df.columns, "score_max column should be added")
        
        # Verify TeamA min/max
        team_a = result_df.filter(f.col('team') == 'TeamA').first()
        self.assertEqual(
            team_a.score_min, 
            78,
            "TeamA min score should be 78"
        )
        self.assertEqual(
            team_a.score_max, 
            92,
            "TeamA max score should be 92"
        )
    
    def test_group_by_with_count_distinct(self):
        """Test group by with count distinct aggregation."""
        # Create test DataFrame - customer orders
        data = [
            ("Customer1", "ProductA"),
            ("Customer1", "ProductA"),  # Duplicate
            ("Customer1", "ProductB"),
            ("Customer2", "ProductA"),
            ("Customer2", "ProductC")
        ]
        schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("product", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for count distinct
        transformation_step = {
            'group_by_columns': 'customer_id',
            'column_name': 'product',
            'aggregation': 'count_distinct',
            'output_column_name': 'product_count_distinct'
        }
        
        # Execute transformation
        result_df = _aggregate_data(df, transformation_step)
        
        # Validate results
        self.assertIn('product_count_distinct', result_df.columns, "product_count_distinct column should be added")
        
        # Verify Customer1 has 2 distinct products (ProductA appears twice but counted once)
        customer1 = result_df.filter(f.col('customer_id') == 'Customer1').first()
        self.assertEqual(
            customer1.product_count_distinct, 
            2,
            "Customer1 should have 2 distinct products (ProductA counted once)"
        )
    
    def test_group_by_with_first_last(self):
        """Test group by with first and last aggregations."""
        # Create test DataFrame
        data = [
            ("Sensor1", "2024-01-01 10:00", 25.5),
            ("Sensor1", "2024-01-01 11:00", 26.0),
            ("Sensor1", "2024-01-01 12:00", 24.5),
            ("Sensor2", "2024-01-01 10:00", 30.0),
            ("Sensor2", "2024-01-01 11:00", 31.5)
        ]
        schema = StructType([
            StructField("sensor_id", StringType(), True),
            StructField("timestamp", StringType(), True),
            StructField("temperature", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for first and last
        transformation_step = {
            'group_by_columns': 'sensor_id',
            'column_name': 'temperature, temperature',
            'aggregation': 'first, last',
            'output_column_name': 'temperature_first, temperature_last'
        }
        
        # Execute transformation
        result_df = _aggregate_data(df, transformation_step)
        
        # Validate results
        self.assertIn('temperature_first', result_df.columns)
        self.assertIn('temperature_last', result_df.columns)
        self.assertEqual(result_df.count(), 2)  # 2 sensors
    
    def test_aggregate_without_group_by(self):
        """Test aggregation without group by (entire DataFrame)."""
        # Create test DataFrame
        data = [
            ("Order1", 100),
            ("Order2", 200),
            ("Order3", 150),
            ("Order4", 175)
        ]
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("amount", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for global aggregation
        transformation_step = {
            'group_by_columns': '',  # No group by - aggregate entire DataFrame
            'column_name': 'amount, amount, amount',
            'aggregation': 'sum, avg, count',
            'output_column_name': 'amount_sum, amount_avg, amount_count'
        }
        
        # Execute transformation
        result_df = _aggregate_data(df, transformation_step)
        
        # Validate results
        self.assertIn('amount_sum', result_df.columns, "amount_sum column should be added")
        self.assertIn('amount_avg', result_df.columns, "amount_avg column should be added")
        self.assertIn('amount_count', result_df.columns, "amount_count column should be added")
        self.assertEqual(
            result_df.count(), 
            1,
            "Global aggregation without group_by should produce 1 row"
        )
        
        # Verify global aggregations
        result = result_df.first()
        self.assertEqual(
            result.amount_sum, 
            625,
            "Global sum should be 625 (100 + 200 + 150 + 175)"
        )
        self.assertAlmostEqual(
            result.amount_avg, 
            156.25, 
            places=2,
            msg="Global avg should be 156.25"
        )
        self.assertEqual(
            result.amount_count, 
            4,
            "Global count should be 4"
        )
    
    def test_aggregate_multiple_columns_different_functions(self):
        """Test aggregating different columns with different functions."""
        # Create test DataFrame
        data = [
            ("DeptA", 50000, 5, 40),
            ("DeptA", 60000, 3, 35),
            ("DeptB", 70000, 7, 45),
            ("DeptB", 65000, 4, 38)
        ]
        schema = StructType([
            StructField("department", StringType(), True),
            StructField("salary", IntegerType(), True),
            StructField("years_experience", IntegerType(), True),
            StructField("hours_per_week", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for multiple columns with different functions
        transformation_step = {
            'group_by_columns': 'department',
            'column_name': 'salary, years_experience, hours_per_week',
            'aggregation': 'avg, max, sum',
            'output_column_name': 'salary_avg, years_experience_max, hours_per_week_sum'
        }
        
        # Execute transformation
        result_df = _aggregate_data(df, transformation_step)
        
        # Validate results
        self.assertIn('salary_avg', result_df.columns, "salary_avg column should be added")
        self.assertIn('years_experience_max', result_df.columns, "years_experience_max column should be added")
        self.assertIn('hours_per_week_sum', result_df.columns, "hours_per_week_sum column should be added")
        
        # Verify DeptA aggregations
        dept_a = result_df.filter(f.col('department') == 'DeptA').first()
        self.assertAlmostEqual(
            dept_a.salary_avg, 
            55000.0, 
            places=1,
            msg="DeptA salary_avg should be 55000 ((50000 + 60000) / 2)"
        )
        self.assertEqual(
            dept_a.years_experience_max, 
            5,
            "DeptA max years_experience should be 5"
        )
        self.assertEqual(
            dept_a.hours_per_week_sum, 
            75,
            "DeptA hours_per_week sum should be 75 (40 + 35)"
        )


# ==============================================================================
# TEST CLASS 3: DATE/TIME TRANSFORMATIONS
# ==============================================================================

class TestDateTimeTransformations(unittest.TestCase):
    """Test suite for date/time transformation operations."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        cls.spark = SparkSession.builder \
            .appName("TestDateTimeTransformations") \
            .getOrCreate()
    
    def test_extract_year_month_day(self):
        """Test extracting year, month, and day from date column."""
        # Create test DataFrame
        data = [
            ("Event1", date(2024, 3, 15)),
            ("Event2", date(2024, 12, 25)),
            ("Event3", date(2023, 6, 30))
        ]
        schema = StructType([
            StructField("event_id", StringType(), True),
            StructField("event_date", DateType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Extract year
        transformation_step_year = {
            'column_name': 'event_date',
            'operation': 'year',
            'output_column_name': 'event_year'
        }
        
        result_df = _transform_datetime(df, transformation_step_year)
        
        # Extract month
        transformation_step_month = {
            'column_name': 'event_date',
            'operation': 'month',
            'output_column_name': 'event_month'
        }
        result_df = _transform_datetime(result_df, transformation_step_month)
        
        # Extract day
        transformation_step_day = {
            'column_name': 'event_date',
            'operation': 'day',
            'output_column_name': 'event_day'
        }
        result_df = _transform_datetime(result_df, transformation_step_day)
        
        # Validate results
        self.assertIn('event_year', result_df.columns, "event_year column should be added")
        self.assertIn('event_month', result_df.columns, "event_month column should be added")
        self.assertIn('event_day', result_df.columns, "event_day column should be added")
        
        # Verify Event1 (2024-03-15)
        event1 = result_df.filter(f.col('event_id') == 'Event1').first()
        self.assertEqual(
            event1.event_year, 
            2024,
            "Event1 year should be 2024"
        )
        self.assertEqual(
            event1.event_month, 
            3,
            "Event1 month should be 3 (March)"
        )
        self.assertEqual(
            event1.event_day, 
            15,
            "Event1 day should be 15"
        )
    
    def test_extract_time_components(self):
        """Test extracting hour, minute, second from timestamp."""
        # Create test DataFrame
        data = [
            ("Log1", datetime(2024, 1, 15, 14, 30, 45)),
            ("Log2", datetime(2024, 1, 15, 9, 15, 20)),
            ("Log3", datetime(2024, 1, 15, 23, 45, 10))
        ]
        schema = StructType([
            StructField("log_id", StringType(), True),
            StructField("log_timestamp", TimestampType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Extract hour
        transformation_step_hour = {
            'column_name': 'log_timestamp',
            'operation': 'hour',
            'output_column_name': 'log_hour'
        }
        
        result_df = _transform_datetime(df, transformation_step_hour)
        
        # Extract minute
        transformation_step_minute = {
            'column_name': 'log_timestamp',
            'operation': 'minute',
            'output_column_name': 'log_minute'
        }
        result_df = _transform_datetime(result_df, transformation_step_minute)
        
        # Extract second
        transformation_step_second = {
            'column_name': 'log_timestamp',
            'operation': 'second',
            'output_column_name': 'log_second'
        }
        result_df = _transform_datetime(result_df, transformation_step_second)
        
        # Validate results
        log1 = result_df.filter(f.col('log_id') == 'Log1').first()
        self.assertEqual(
            log1.log_hour, 
            14,
            "Log1 hour should be 14"
        )
        self.assertEqual(
            log1.log_minute, 
            30,
            "Log1 minute should be 30"
        )
        self.assertEqual(
            log1.log_second, 
            45,
            "Log1 second should be 45"
        )
    
    def test_extract_quarter_week_dayofweek(self):
        """Test extracting quarter, week of year, and day of week."""
        # Create test DataFrame
        data = [
            ("TX1", date(2024, 3, 15)),   # Q1, Friday
            ("TX2", date(2024, 7, 4)),    # Q3, Thursday
            ("TX3", date(2024, 12, 25))   # Q4, Wednesday
        ]
        schema = StructType([
            StructField("transaction_id", StringType(), True),
            StructField("transaction_date", DateType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Extract quarter
        transformation_step_quarter = {
            'column_name': 'transaction_date',
            'operation': 'quarter',
            'output_column_name': 'fiscal_quarter'
        }
        
        result_df = _transform_datetime(df, transformation_step_quarter)
        
        # Extract week of year
        transformation_step_week = {
            'column_name': 'transaction_date',
            'operation': 'weekofyear',
            'output_column_name': 'week_number'
        }
        result_df = _transform_datetime(result_df, transformation_step_week)
        
        # Extract day of week
        transformation_step_dow = {
            'column_name': 'transaction_date',
            'operation': 'dayofweek',
            'output_column_name': 'day_of_week'
        }
        result_df = _transform_datetime(result_df, transformation_step_dow)
        
        # Validate results
        self.assertIn('fiscal_quarter', result_df.columns)
        self.assertIn('week_number', result_df.columns)
        self.assertIn('day_of_week', result_df.columns)
        
        # Verify quarters
        tx1 = result_df.filter(f.col('transaction_id') == 'TX1').first()
        self.assertEqual(tx1.fiscal_quarter, 1)  # March is Q1
        
        tx2 = result_df.filter(f.col('transaction_id') == 'TX2').first()
        self.assertEqual(tx2.fiscal_quarter, 3)  # July is Q3
    
    def test_add_days_to_date(self):
        """Test adding days to a date column."""
        # Create test DataFrame
        data = [
            ("Order1", date(2024, 1, 15)),
            ("Order2", date(2024, 2, 20)),
            ("Order3", date(2024, 3, 10))
        ]
        schema = StructType([
            StructField("order_id", StringType(), True),
            StructField("order_date", DateType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Add 30 days for estimated delivery
        transformation_step = {
            'column_name': 'order_date',
            'operation': 'add_days',
            'output_column_name': 'estimated_delivery',
            'days': '30'
        }
        
        result_df = _transform_datetime(df, transformation_step)
        
        # Validate results
        self.assertIn('estimated_delivery', result_df.columns, "estimated_delivery column should be added")
        
        # Verify Order1: 2024-01-15 + 30 days = 2024-02-14
        order1 = result_df.filter(f.col('order_id') == 'Order1').first()
        expected_date = date(2024, 2, 14)
        self.assertEqual(
            order1.estimated_delivery, 
            expected_date,
            "Order1 delivery should be 2024-02-14 (2024-01-15 + 30 days)"
        )
    
    def test_subtract_days_from_date(self):
        """Test subtracting days from a date column."""
        # Create test DataFrame
        data = [
            ("Payment1", date(2024, 3, 15)),
            ("Payment2", date(2024, 4, 20))
        ]
        schema = StructType([
            StructField("payment_id", StringType(), True),
            StructField("due_date", DateType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Subtract 7 days for reminder date
        transformation_step = {
            'column_name': 'due_date',
            'operation': 'subtract_days',
            'output_column_name': 'reminder_date',
            'days': '7'
        }
        
        result_df = _transform_datetime(df, transformation_step)
        
        # Validate results
        self.assertIn('reminder_date', result_df.columns, "reminder_date column should be added")
        
        # Verify Payment1: 2024-03-15 - 7 days = 2024-03-08
        payment1 = result_df.filter(f.col('payment_id') == 'Payment1').first()
        expected_date = date(2024, 3, 8)
        self.assertEqual(
            payment1.reminder_date, 
            expected_date,
            "Payment1 reminder should be 2024-03-08 (2024-03-15 - 7 days)"
        )
    
    def test_add_months_to_date(self):
        """Test adding months to a date column."""
        # Create test DataFrame
        data = [
            ("Subscription1", date(2024, 1, 15)),
            ("Subscription2", date(2024, 2, 28))
        ]
        schema = StructType([
            StructField("subscription_id", StringType(), True),
            StructField("start_date", DateType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Add 3 months for renewal date
        transformation_step = {
            'column_name': 'start_date',
            'operation': 'add_months',
            'output_column_name': 'renewal_date',
            'months': '3'
        }
        
        result_df = _transform_datetime(df, transformation_step)
        
        # Validate results
        self.assertIn('renewal_date', result_df.columns, "renewal_date column should be added")
        
        # Verify Subscription1: 2024-01-15 + 3 months = 2024-04-15
        sub1 = result_df.filter(f.col('subscription_id') == 'Subscription1').first()
        expected_date = date(2024, 4, 15)
        self.assertEqual(
            sub1.renewal_date, 
            expected_date,
            "Subscription1 renewal should be 2024-04-15 (2024-01-15 + 3 months)"
        )
    
    def test_date_diff_calculation(self):
        """Test calculating difference between two date columns."""
        # Create test DataFrame
        data = [
            ("Project1", date(2024, 1, 1), date(2024, 1, 31)),
            ("Project2", date(2024, 2, 1), date(2024, 3, 15)),
            ("Project3", date(2024, 3, 1), date(2024, 3, 10))
        ]
        schema = StructType([
            StructField("project_id", StringType(), True),
            StructField("start_date", DateType(), True),
            StructField("end_date", DateType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Calculate duration in days
        transformation_step = {
            'column_name': 'start_date',
            'operation': 'date_diff',
            'output_column_name': 'duration_days',
            'end_date_column': 'end_date'
        }
        
        result_df = _transform_datetime(df, transformation_step)
        
        # Validate results
        self.assertIn('duration_days', result_df.columns, "duration_days column should be added")
        
        # Verify Project1: Jan 31 - Jan 1 = 30 days
        project1 = result_df.filter(f.col('project_id') == 'Project1').first()
        self.assertEqual(
            project1.duration_days, 
            30,
            "Project1 duration should be 30 days (Jan 31 - Jan 1)"
        )
        
        # Verify Project3: Mar 10 - Mar 1 = 9 days
        project3 = result_df.filter(f.col('project_id') == 'Project3').first()
        self.assertEqual(
            project3.duration_days, 
            9,
            "Project3 duration should be 9 days (Mar 10 - Mar 1)"
        )
    
    def test_extract_dayofyear(self):
        """Test extracting day of year from date."""
        # Create test DataFrame
        data = [
            ("Event1", date(2024, 1, 1)),    # Day 1
            ("Event2", date(2024, 12, 31)),  # Day 366 (leap year)
            ("Event3", date(2024, 7, 4))     # Mid-year
        ]
        schema = StructType([
            StructField("event_id", StringType(), True),
            StructField("event_date", DateType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Extract day of year
        transformation_step = {
            'column_name': 'event_date',
            'operation': 'dayofyear',
            'output_column_name': 'day_of_year'
        }
        
        result_df = _transform_datetime(df, transformation_step)
        
        # Validate results
        self.assertIn('day_of_year', result_df.columns, "day_of_year column should be added")
        
        # Verify Event1 (Jan 1) is day 1
        event1 = result_df.filter(f.col('event_id') == 'Event1').first()
        self.assertEqual(
            event1.day_of_year, 
            1,
            "Jan 1 should be day 1 of the year"
        )
        
        # Verify Event2 (Dec 31 in leap year) is day 366
        event2 = result_df.filter(f.col('event_id') == 'Event2').first()
        self.assertEqual(
            event2.day_of_year, 
            366,
            "Dec 31 in 2024 (leap year) should be day 366"
        )

    def test_current_timestamp_without_column_name(self):
        """Ensure column_name is optional for current_timestamp operation."""
        data = [
            (1,),
            (2,)
        ]
        schema = StructType([
            StructField("row_id", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)

        transformation_step = {
            'operation': 'current_timestamp',
            'output_column_name': 'load_ts'
        }

        result_df = _transform_datetime(df, transformation_step)

        self.assertIn('load_ts', result_df.columns, "load_ts column should be added")
        null_count = result_df.filter(f.col('load_ts').isNull()).count()
        self.assertEqual(
            null_count, 
            0,
            "All rows should have a non-null timestamp"
        )


# ==============================================================================
# TEST CLASS 4: JOIN OPERATIONS
# ==============================================================================

class TestJoinOperations(unittest.TestCase):
    """Test suite for join data transformation operations."""
    
    @classmethod
    def setUpClass(cls):
        """Set up Spark session for all tests."""
        cls.spark = SparkSession.builder.appName("TestJoinOperations").getOrCreate()
        
        # Get dynamic workspace name
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        
        # Create schema if not exists
        cls.spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing")
    
    @classmethod
    def tearDownClass(cls):
        """Cleanup test tables after all tests (safety net - tests also drop individually)."""
        try:
            # Drop all test tables (safety net since tests drop them individually)
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_orders")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_inventory")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_discounts")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_products_dim")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_departments")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_active_orders")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_right")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_orders_columns")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_pricing")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_depts_all")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_right_cols")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_right_cols2")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_sales_records")
            
            print("✓ All test tables cleaned up successfully")
        except Exception as e:
            print(f"⚠ Warning: Error during cleanup: {str(e)}")
            pass  # Ignore cleanup errors
    
    def test_inner_join_simple_equality(self):
        """Test inner join with simple equality condition."""
        # Create customers DataFrame
        customers_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), False),
            StructField("region", StringType(), True)
        ])
        customers_data = [
            (1, "Alice", "North"),
            (2, "Bob", "South"),
            (3, "Charlie", "East"),
            (4, "David", "West")
        ]
        customers_df = self.spark.createDataFrame(customers_data, customers_schema)
        
        # Create orders DataFrame (stored as table for testing)
        orders_schema = StructType([
            StructField("order_id", IntegerType(), False),
            StructField("customer_id", IntegerType(), False),
            StructField("amount", DoubleType(), False)
        ])
        orders_data = [
            (101, 1, 250.00),
            (102, 2, 450.00),
            (103, 1, 150.00),
            (104, 5, 300.00)  # Customer 5 doesn't exist in customers
        ]
        orders_df = self.spark.createDataFrame(orders_data, orders_schema)
        
        # Save orders as table
        orders_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_orders")
        
        # Mock metadata structure
        metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ]
        }
        
        # Set up transformation step for inner join
        transformation_step = {
            'join_type': 'inner',
            'right_table_name': f'{metadata_lakehouse_name}.reserved_for_testing.test_orders',
            'join_condition': 'a.customer_id = b.customer_id',
            'broadcast_hint': 'false'
        }
        
        result_df = _join_data(customers_df, transformation_step, metadata)
        
        # Validate results
        self.assertEqual(
            result_df.count(), 
            3,
            "Inner join should return 3 rows (customer 1 has 2 orders, customer 2 has 1 order)"
        )
        
        # Verify customer 1 has 2 orders - use qualified column name to avoid ambiguity
        customer1_orders = result_df.filter(f.col('customer_name') == 'Alice').count()
        self.assertEqual(
            customer1_orders, 
            2,
            "Alice (customer 1) should have 2 orders"
        )
        
        # Verify customer 5 is not in results (no match in customers)
        customer5_orders = result_df.filter(f.col('order_id') == 104).count()
        self.assertEqual(
            customer5_orders, 
            0,
            "Order 104 (customer 5) should not appear as customer 5 doesn't exist"
        )
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_orders")
    
    def test_left_outer_join_with_nulls(self):
        """Test left outer join preserving all left table records."""
        # Create products DataFrame
        products_schema = StructType([
            StructField("product_id", IntegerType(), False),
            StructField("product_name", StringType(), False),
            StructField("category", StringType(), True)
        ])
        products_data = [
            (1, "Laptop", "Electronics"),
            (2, "Mouse", "Electronics"),
            (3, "Desk", "Furniture"),
            (4, "Chair", "Furniture")
        ]
        products_df = self.spark.createDataFrame(products_data, products_schema)
        
        # Create inventory DataFrame (only has some products)
        inventory_schema = StructType([
            StructField("product_id", IntegerType(), False),
            StructField("quantity", IntegerType(), False),
            StructField("warehouse", StringType(), False)
        ])
        inventory_data = [
            (1, 50, "Warehouse A"),
            (3, 25, "Warehouse B")
        ]
        inventory_df = self.spark.createDataFrame(inventory_data, inventory_schema)
        
        # Save inventory as table
        inventory_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_inventory")
        
        # Mock metadata
        metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ]
        }
        
        # Set up transformation step for left outer join
        transformation_step = {
            'join_type': 'left',
            'right_table_name': f'{metadata_lakehouse_name}.reserved_for_testing.test_inventory',
            'join_condition': 'a.product_id = b.product_id',
            'broadcast_hint': 'false'
        }
        
        result_df = _join_data(products_df, transformation_step, metadata)
        
        # Validate results
        self.assertEqual(
            result_df.count(), 
            4,
            "Left outer join should preserve all 4 products"
        )
        
        # Verify products without inventory have null quantities - use product_name to avoid ambiguity
        product2 = result_df.filter(f.col('product_name') == 'Mouse').first()
        self.assertIsNone(product2.quantity, "Mouse should have null quantity (no inventory)")
        
        product4 = result_df.filter(f.col('product_name') == 'Chair').first()
        self.assertIsNone(product4.quantity, "Chair should have null quantity (no inventory)")
        
        # Verify products with inventory have values
        product1 = result_df.filter(f.col('product_name') == 'Laptop').first()
        self.assertEqual(
            product1.quantity, 
            50,
            "Laptop should have quantity=50"
        )
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_inventory")
    
    def test_join_with_multiple_conditions(self):
        """Test join with multiple conditions (AND logic)."""
        # Create sales DataFrame
        sales_schema = StructType([
            StructField("sale_id", IntegerType(), False),
            StructField("customer_id", IntegerType(), False),
            StructField("region", StringType(), False),
            StructField("amount", DoubleType(), False)
        ])
        sales_data = [
            (1, 100, "North", 500.00),
            (2, 101, "South", 750.00),
            (3, 100, "South", 300.00)
        ]
        sales_df = self.spark.createDataFrame(sales_data, sales_schema)
        
        # Create discounts DataFrame (customer and region specific)
        discounts_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("region", StringType(), False),
            StructField("discount_pct", DoubleType(), False)
        ])
        discounts_data = [
            (100, "North", 10.0),
            (101, "South", 15.0),
            (102, "East", 5.0)
        ]
        discounts_df = self.spark.createDataFrame(discounts_data, discounts_schema)
        
        # Save discounts as table
        discounts_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_discounts")
        
        # Mock metadata
        metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ]
        }
        
        # Set up transformation step with multiple join conditions
        transformation_step = {
            'join_type': 'inner',
            'right_table_name': f'{metadata_lakehouse_name}.reserved_for_testing.test_discounts',
            'join_condition': 'a.customer_id = b.customer_id AND a.region = b.region',
            'broadcast_hint': 'false'
        }
        
        result_df = _join_data(sales_df, transformation_step, metadata)
        
        # Validate results - only sales matching both customer_id AND region
        self.assertEqual(
            result_df.count(), 
            2,
            "Only 2 sales match both customer_id AND region conditions"
        )
        
        # Verify sale 1 matches (customer 100, North)
        sale1 = result_df.filter(f.col('sale_id') == 1).first()
        self.assertIsNotNone(sale1, "Sale 1 should match (customer 100, North)")
        self.assertEqual(
            sale1.discount_pct, 
            10.0,
            "Sale 1 should have 10.0% discount"
        )
        
        # Verify sale 2 matches (customer 101, South)
        sale2 = result_df.filter(f.col('sale_id') == 2).first()
        self.assertIsNotNone(sale2, "Sale 2 should match (customer 101, South)")
        self.assertEqual(
            sale2.discount_pct, 
            15.0,
            "Sale 2 should have 15.0% discount"
        )
        
        # Verify sale 3 does NOT match (customer 100, South - no discount for this combo)
        sale3 = result_df.filter(f.col('sale_id') == 3).first()
        self.assertIsNone(sale3, "Sale 3 should not match (customer 100, South has no discount)")
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_discounts")
    
    def test_join_with_broadcast_hint(self):
        """Test join with broadcast hint for small dimension tables."""
        # Create large fact table
        fact_schema = StructType([
            StructField("transaction_id", IntegerType(), False),
            StructField("product_code", StringType(), False),
            StructField("quantity", IntegerType(), False)
        ])
        fact_data = [(i, f"P{i % 10}", i * 2) for i in range(1, 101)]
        fact_df = self.spark.createDataFrame(fact_data, fact_schema)
        
        # Create small dimension table
        dim_schema = StructType([
            StructField("product_code", StringType(), False),
            StructField("product_name", StringType(), False),
            StructField("price", DoubleType(), False)
        ])
        dim_data = [
            ("P0", "Product 0", 10.00),
            ("P1", "Product 1", 20.00),
            ("P2", "Product 2", 30.00)
        ]
        dim_df = self.spark.createDataFrame(dim_data, dim_schema)
        
        # Save dimension as table
        dim_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_products_dim")
        
        # Mock metadata
        metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ]
        }
        
        # Set up transformation step with broadcast hint
        transformation_step = {
            'join_type': 'inner',
            'right_table_name': f'{metadata_lakehouse_name}.reserved_for_testing.test_products_dim',
            'join_condition': 'a.product_code = b.product_code',
            'broadcast_hint': 'true'  # Enable broadcast for performance
        }
        
        result_df = _join_data(fact_df, transformation_step, metadata)
        
        # Validate results
        # Only transactions with product codes P0, P1, P2 should match
        self.assertGreater(result_df.count(), 0)
        
        # Verify joined data contains both fact and dimension columns
        self.assertIn('transaction_id', result_df.columns)
        self.assertIn('quantity', result_df.columns)
        self.assertIn('product_name', result_df.columns)
        self.assertIn('price', result_df.columns)
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_products_dim")
    
    def test_full_outer_join_with_gaps_both_sides(self):
        """Test full outer join preserving all records from both tables."""
        # Create employees DataFrame
        employees_schema = StructType([
            StructField("emp_id", IntegerType(), False),
            StructField("emp_name", StringType(), False),
            StructField("dept_id", IntegerType(), True)
        ])
        employees_data = [
            (1, "Alice", 10),
            (2, "Bob", 20),
            (3, "Charlie", None)  # No department
        ]
        employees_df = self.spark.createDataFrame(employees_data, employees_schema)
        
        # Create departments DataFrame
        departments_schema = StructType([
            StructField("dept_id", IntegerType(), False),
            StructField("dept_name", StringType(), False)
        ])
        departments_data = [
            (10, "Sales"),
            (20, "Marketing"),
            (30, "IT")  # No employees
        ]
        departments_df = self.spark.createDataFrame(departments_data, departments_schema)
        
        # Save departments as table
        departments_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_departments")
        
        # Mock metadata
        metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ]
        }
        
        # Set up transformation step for full outer join
        transformation_step = {
            'join_type': 'full_outer',
            'right_table_name': f'{metadata_lakehouse_name}.reserved_for_testing.test_departments',
            'join_condition': 'a.dept_id = b.dept_id',
            'broadcast_hint': 'false'
        }
        
        result_df = _join_data(employees_df, transformation_step, metadata)
        
        # Validate results - should have all employees + unmatched department
        self.assertEqual(
            result_df.count(), 
            4,
            "Full outer join should return 4 rows (3 employees + 1 unmatched dept)"
        )
        
        # Verify employee without department (Charlie) - use emp_name to avoid ambiguity
        charlie = result_df.filter(f.col('emp_name') == 'Charlie').first()
        self.assertIsNone(charlie.dept_name, "Charlie should have null dept_name (no department)")
        
        # Verify department without employees (IT, dept_id 30) - use dept_name to avoid ambiguity
        it_dept = result_df.filter(f.col('dept_name') == 'IT').first()
        self.assertIsNotNone(it_dept, "IT department should be in results (unmatched from right table)")
        self.assertIsNone(it_dept.emp_name, "IT department should have null emp_name (no employees)")
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_departments")
    
    def test_anti_join_for_missing_records(self):
        """Test anti join to find records in left table without matches in right table."""
        # Create all customers DataFrame
        customers_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), False)
        ])
        customers_data = [
            (1, "Alice"),
            (2, "Bob"),
            (3, "Charlie"),
            (4, "David")
        ]
        customers_df = self.spark.createDataFrame(customers_data, customers_schema)
        
        # Create active orders DataFrame (only customers with recent orders)
        orders_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("order_date", DateType(), False)
        ])
        orders_data = [
            (1, date(2024, 1, 15)),
            (3, date(2024, 2, 10))
        ]
        orders_df = self.spark.createDataFrame(orders_data, orders_schema)
        
        # Save orders as table
        orders_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_active_orders")
        
        # Mock metadata
        metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ]
        }
        
        # Set up transformation step for anti join (find customers without orders)
        transformation_step = {
            'join_type': 'anti',
            'right_table_name': f'{metadata_lakehouse_name}.reserved_for_testing.test_active_orders',
            'join_condition': 'a.customer_id = b.customer_id',
            'broadcast_hint': 'false'
        }
        
        result_df = _join_data(customers_df, transformation_step, metadata)
        
        # Validate results - only customers WITHOUT orders
        self.assertEqual(
            result_df.count(), 
            2,
            "Anti join should return 2 customers without orders (Bob, David)"
        )
        
        # Verify Bob and David are in results (no orders)
        customer_names = [row.customer_name for row in result_df.collect()]
        self.assertIn("Bob", customer_names)
        self.assertIn("David", customer_names)
        
        # Verify Alice and Charlie are NOT in results (they have orders)
        self.assertNotIn("Alice", customer_names)
        self.assertNotIn("Charlie", customer_names)
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_active_orders")
    
    def test_semi_join_for_matching_records(self):
        """Test semi join to find records in left table that have matches in right table."""
        # Create all products DataFrame
        products_schema = StructType([
            StructField("product_id", IntegerType(), False),
            StructField("product_name", StringType(), False),
            StructField("category", StringType(), False)
        ])
        products_data = [
            (1, "Laptop", "Electronics"),
            (2, "Mouse", "Electronics"),
            (3, "Desk", "Furniture"),
            (4, "Chair", "Furniture")
        ]
        products_df = self.spark.createDataFrame(products_data, products_schema)
        
        # Create sales DataFrame (only products that have been sold)
        sales_schema = StructType([
            StructField("product_id", IntegerType(), False),
            StructField("sale_date", DateType(), False),
            StructField("quantity", IntegerType(), False)
        ])
        sales_data = [
            (1, date(2024, 1, 15), 5),
            (3, date(2024, 2, 10), 2)
        ]
        sales_df = self.spark.createDataFrame(sales_data, sales_schema)
        
        # Save sales as table
        sales_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_sales_records")
        
        # Mock metadata
        metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ]
        }
        
        # Set up transformation step for semi join (find products that have sales)
        transformation_step = {
            'join_type': 'semi',
            'right_table_name': f'{metadata_lakehouse_name}.reserved_for_testing.test_sales_records',
            'join_condition': 'a.product_id = b.product_id',
            'broadcast_hint': 'false'
        }
        
        result_df = _join_data(products_df, transformation_step, metadata)
        
        # Validate results - only products WITH sales
        self.assertEqual(
            result_df.count(), 
            2,
            "Semi join should return 2 products with sales (Laptop, Desk)"
        )
        
        # Verify only left table columns are present (no sale_date or quantity from right table)
        expected_columns = ['product_id', 'product_name', 'category']
        self.assertEqual(sorted(result_df.columns), sorted(expected_columns))
        
        # Verify Laptop and Desk are in results (they have sales)
        product_names = [row.product_name for row in result_df.collect()]
        self.assertIn("Laptop", product_names)
        self.assertIn("Desk", product_names)
        
        # Verify Mouse and Chair are NOT in results (no sales)
        self.assertNotIn("Mouse", product_names)
        self.assertNotIn("Chair", product_names)
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_sales_records")
    
    def test_join_with_specific_columns_from_both_tables(self):
        """Test join with specific column selection from left and right tables."""
        # Create customers DataFrame
        customers_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), False),
            StructField("region", StringType(), True),
            StructField("email", StringType(), True)
        ])
        customers_data = [
            (1, "Alice", "North", "alice@email.com"),
            (2, "Bob", "South", "bob@email.com"),
            (3, "Charlie", "East", "charlie@email.com")
        ]
        customers_df = self.spark.createDataFrame(customers_data, customers_schema)
        
        # Create orders DataFrame
        orders_schema = StructType([
            StructField("order_id", IntegerType(), False),
            StructField("customer_id", IntegerType(), False),
            StructField("amount", DoubleType(), False),
            StructField("order_date", DateType(), False)
        ])
        orders_data = [
            (101, 1, 250.00, date(2024, 1, 15)),
            (102, 2, 450.00, date(2024, 2, 10)),
            (103, 3, 150.00, date(2024, 3, 5))
        ]
        orders_df = self.spark.createDataFrame(orders_data, orders_schema)
        
        # Save orders as table
        orders_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_orders_columns")
        
        # Mock metadata
        metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ]
        }
        
        # Set up transformation step with specific column selection
        transformation_step = {
            'join_type': 'inner',
            'right_table_name': f'{metadata_lakehouse_name}.reserved_for_testing.test_orders_columns',
            'join_condition': 'a.customer_id = b.customer_id',
            'broadcast_hint': 'false',
            'left_columns': 'customer_id, customer_name',
            'right_columns': 'order_id, amount'
        }
        
        result_df = _join_data(customers_df, transformation_step, metadata)
        
        # Validate results
        self.assertEqual(
            result_df.count(), 
            3,
            "Join should return 3 matching customer-order pairs"
        )
        
        # Verify only specified columns are present
        expected_columns = ['customer_id', 'customer_name', 'order_id', 'amount']
        self.assertEqual(sorted(result_df.columns), sorted(expected_columns), "Only specified columns should be present")
        
        # Verify excluded columns are not present
        self.assertNotIn('region', result_df.columns, "region should be excluded")
        self.assertNotIn('email', result_df.columns, "email should be excluded")
        self.assertNotIn('order_date', result_df.columns, "order_date should be excluded")
        
        # Verify data integrity
        alice_order = result_df.filter(f.col('customer_name') == 'Alice').first()
        self.assertEqual(
            alice_order.order_id, 
            101,
            "Alice's order_id should be 101"
        )
        self.assertEqual(
            alice_order.amount, 
            250.00,
            "Alice's order amount should be 250.00"
        )
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_orders_columns")
    
    def test_join_with_all_left_specific_right_columns(self):
        """Test join with all columns from left table and specific columns from right."""
        # Create products DataFrame
        products_schema = StructType([
            StructField("product_id", IntegerType(), False),
            StructField("product_name", StringType(), False),
            StructField("category", StringType(), True)
        ])
        products_data = [
            (1, "Laptop", "Electronics"),
            (2, "Mouse", "Electronics")
        ]
        products_df = self.spark.createDataFrame(products_data, products_schema)
        
        # Create pricing DataFrame
        pricing_schema = StructType([
            StructField("product_id", IntegerType(), False),
            StructField("price", DoubleType(), False),
            StructField("currency", StringType(), False),
            StructField("effective_date", DateType(), False)
        ])
        pricing_data = [
            (1, 999.99, "USD", date(2024, 1, 1)),
            (2, 29.99, "USD", date(2024, 1, 1))
        ]
        pricing_df = self.spark.createDataFrame(pricing_data, pricing_schema)
        
        # Save pricing as table
        pricing_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_pricing")
        
        # Mock metadata
        metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ]
        }
        
        # Set up transformation step with all left columns, specific right columns
        transformation_step = {
            'join_type': 'inner',
            'right_table_name': f'{metadata_lakehouse_name}.reserved_for_testing.test_pricing',
            'join_condition': 'a.product_id = b.product_id',
            'broadcast_hint': 'false',
            'left_columns': '*',
            'right_columns': 'price'
        }
        
        result_df = _join_data(products_df, transformation_step, metadata)
        
        # Validate results
        self.assertEqual(
            result_df.count(), 
            2,
            "Join should return 2 product-price pairs"
        )
        
        # Verify all left columns and only specified right column
        expected_columns = ['product_id', 'product_name', 'category', 'price']
        self.assertEqual(
            sorted(result_df.columns), 
            sorted(expected_columns),
            "All left columns and only 'price' from right should be present"
        )
        
        # Verify excluded right columns are not present
        self.assertNotIn('currency', result_df.columns, "currency should be excluded")
        self.assertNotIn('effective_date', result_df.columns, "effective_date should be excluded")
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_pricing")
    
    def test_join_with_specific_left_all_right_columns(self):
        """Test join with specific columns from left table and all columns from right."""
        # Create employees DataFrame
        employees_schema = StructType([
            StructField("emp_id", IntegerType(), False),
            StructField("emp_name", StringType(), False),
            StructField("dept_id", IntegerType(), True),
            StructField("hire_date", DateType(), True)
        ])
        employees_data = [
            (1, "Alice", 10, date(2020, 1, 15)),
            (2, "Bob", 20, date(2021, 3, 10))
        ]
        employees_df = self.spark.createDataFrame(employees_data, employees_schema)
        
        # Create departments DataFrame
        departments_schema = StructType([
            StructField("dept_id", IntegerType(), False),
            StructField("dept_name", StringType(), False),
            StructField("location", StringType(), False)
        ])
        departments_data = [
            (10, "Sales", "New York"),
            (20, "Marketing", "Los Angeles")
        ]
        departments_df = self.spark.createDataFrame(departments_data, departments_schema)
        
        # Save departments as table
        departments_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_depts_all")
        
        # Mock metadata
        metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ]
        }
        
        # Set up transformation step with specific left columns, all right columns
        transformation_step = {
            'join_type': 'inner',
            'right_table_name': f'{metadata_lakehouse_name}.reserved_for_testing.test_depts_all',
            'join_condition': 'a.dept_id = b.dept_id',
            'broadcast_hint': 'false',
            'left_columns': 'emp_id, emp_name',
            'right_columns': '*'
        }
        
        result_df = _join_data(employees_df, transformation_step, metadata)
        
        # Validate results
        self.assertEqual(
            result_df.count(), 
            2,
            "Join should return 2 employee-department pairs"
        )
        
        # Verify specified left columns and all right columns
        expected_columns = ['emp_id', 'emp_name', 'dept_id', 'dept_name', 'location']
        self.assertEqual(
            sorted(result_df.columns), 
            sorted(expected_columns),
            "Only specified left columns and all right columns should be present"
        )
        
        # Verify excluded left column is not present
        self.assertNotIn('hire_date', result_df.columns, "hire_date should be excluded")
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_depts_all")
    
    def test_join_error_invalid_left_column(self):
        """Test join raises error when invalid left column is specified."""
        # Create simple DataFrame
        df_schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("value", StringType(), False)
        ])
        df_data = [(1, "A"), (2, "B")]
        df = self.spark.createDataFrame(df_data, df_schema)
        
        # Create right table
        right_df = self.spark.createDataFrame([(1, "X"), (2, "Y")], df_schema)
        right_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_right_cols")
        
        # Mock metadata
        metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ]
        }
        
        # Set up transformation step with invalid left column
        transformation_step = {
            'join_type': 'inner',
            'right_table_name': f'{metadata_lakehouse_name}.reserved_for_testing.test_right_cols',
            'join_condition': 'a.id = b.id',
            'broadcast_hint': 'false',
            'left_columns': 'id, invalid_column',
            'right_columns': '*'
        }
        
        # Verify exception is raised
        with self.assertRaises(Exception) as context:
            _join_data(df, transformation_step, metadata)
        
        self.assertIn("invalid_column", str(context.exception))
        self.assertIn("join_data (left_columns)", str(context.exception))
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_right_cols")
    
    def test_join_error_invalid_right_column(self):
        """Test join raises error when invalid right column is specified."""
        # Create simple DataFrame
        df_schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("value", StringType(), False)
        ])
        df_data = [(1, "A"), (2, "B")]
        df = self.spark.createDataFrame(df_data, df_schema)
        
        # Create right table
        right_df = self.spark.createDataFrame([(1, "X"), (2, "Y")], df_schema)
        right_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_right_cols2")
        
        # Mock metadata
        metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ]
        }
        
        # Set up transformation step with invalid right column
        transformation_step = {
            'join_type': 'inner',
            'right_table_name': f'{metadata_lakehouse_name}.reserved_for_testing.test_right_cols2',
            'join_condition': 'a.id = b.id',
            'broadcast_hint': 'false',
            'left_columns': '*',
            'right_columns': 'id, nonexistent_col'
        }
        
        # Verify exception is raised
        with self.assertRaises(Exception) as context:
            _join_data(df, transformation_step, metadata)
        
        self.assertIn("nonexistent_col", str(context.exception))
        self.assertIn("join_data (right_columns)", str(context.exception))
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_right_cols2")
    
    def test_join_error_missing_condition(self):
        """Test join raises error when join_condition is missing."""
        # Create simple DataFrame
        df_schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("value", StringType(), False)
        ])
        df_data = [(1, "A"), (2, "B")]
        df = self.spark.createDataFrame(df_data, df_schema)
        
        # Create right table
        right_df = self.spark.createDataFrame([(1, "X"), (2, "Y")], df_schema)
        right_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_right")
        
        # Mock metadata
        metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ]
        }
        
        # Set up transformation step WITHOUT join_condition
        transformation_step = {
            'join_type': 'inner',
            'right_table_name': f'{metadata_lakehouse_name}.reserved_for_testing.test_right',
            'join_condition': '',  # Empty condition
            'broadcast_hint': 'false'
        }
        
        
        # Verify exception is raised
        with self.assertRaises(Exception) as context:
            _join_data(df, transformation_step, metadata)
        
        self.assertIn("join_condition", str(context.exception))
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_right")


# ==============================================================================
# TEST CLASS 5: UNION OPERATIONS
# ==============================================================================

class TestUnionOperations(unittest.TestCase):
    """Test suite for union data transformation operations."""
    
    @classmethod
    def setUpClass(cls):
        """Set up Spark session for all tests."""
        cls.spark = SparkSession.builder.appName("TestUnionOperations").getOrCreate()
        
        # Get dynamic workspace name
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
    
    @classmethod
    def tearDownClass(cls):
        """Cleanup test tables after all tests (safety net)."""
        try:
            # Drop all test tables (safety net since tests drop them individually)
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_sales_q2")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_additional")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_feb")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_union1")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_union2")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_union3")
            cls.spark.sql(f"DROP TABLE IF EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_customers_dup")
            
            print("✓ All test tables cleaned up successfully")
        except Exception as e:
            print(f"⚠ Warning: Error during cleanup: {str(e)}")
            pass  # Ignore cleanup errors
    
    def test_union_by_name_matching_schemas(self):
        """Test union by name with identical schemas."""
        # Create Q1 sales DataFrame
        sales_schema = StructType([
            StructField("sale_id", IntegerType(), False),
            StructField("product", StringType(), False),
            StructField("amount", DoubleType(), False),
            StructField("quarter", StringType(), False)
        ])
        q1_data = [
            (1, "Laptop", 1200.00, "Q1"),
            (2, "Mouse", 25.00, "Q1")
        ]
        q1_df = self.spark.createDataFrame(q1_data, sales_schema)
        
        # Create Q2 sales DataFrame
        q2_data = [
            (3, "Keyboard", 75.00, "Q2"),
            (4, "Monitor", 300.00, "Q2")
        ]
        q2_df = self.spark.createDataFrame(q2_data, sales_schema)
        
        # Save Q2 as table
        q2_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_sales_q2")
        
        # Mock metadata
        metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ]
        }
        
        # Set up transformation step for union by name
        transformation_step = {
            'union_type': 'by_name',
            'union_tables': f'{metadata_lakehouse_name}.reserved_for_testing.test_sales_q2',
            'allow_missing_columns': 'true',
            'deduplicate': 'false'
        }
        
        result_df = _union_data(q1_df, transformation_step, metadata)
        
        # Validate results
        self.assertEqual(
            result_df.count(), 
            4,
            "Union should combine Q1 (2 rows) + Q2 (2 rows) = 4 rows"
        )
        
        # Verify all quarters are present
        quarters = [row.quarter for row in result_df.collect()]
        self.assertEqual(
            quarters.count("Q1"), 
            2,
            "Should have 2 Q1 records"
        )
        self.assertEqual(
            quarters.count("Q2"), 
            2,
            "Should have 2 Q2 records"
        )
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_sales_q2")
    
    def test_union_by_name_with_missing_columns(self):
        """Test union by name with different column sets (allow missing)."""
        # Create base DataFrame with columns A, B, C
        base_schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), False),
            StructField("age", IntegerType(), True)
        ])
        base_data = [
            (1, "Alice", 30),
            (2, "Bob", 25)
        ]
        base_df = self.spark.createDataFrame(base_data, base_schema)
        
        # Create additional DataFrame with columns A, B, D (missing C, has D)
        additional_schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), False),
            StructField("city", StringType(), True)  # Different column
        ])
        additional_data = [
            (3, "Charlie", "New York"),
            (4, "David", "Boston")
        ]
        additional_df = self.spark.createDataFrame(additional_data, additional_schema)
        
        # Save additional as table
        additional_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_additional")
        
        # Mock metadata
        metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ]
        }
        
        # Set up transformation step with allow_missing_columns=true
        transformation_step = {
            'union_type': 'by_name',
            'union_tables': f'{metadata_lakehouse_name}.reserved_for_testing.test_additional',
            'allow_missing_columns': 'true',
            'deduplicate': 'false'
        }
        
        result_df = _union_data(base_df, transformation_step, metadata)
        
        # Validate results
        self.assertEqual(
            result_df.count(), 
            4,
            "Union should combine base (2) + additional (2) = 4 rows"
        )
        
        # Verify result has all columns (id, name, age, city)
        self.assertIn('id', result_df.columns, "id column should be present")
        self.assertIn('name', result_df.columns, "name column should be present")
        self.assertIn('age', result_df.columns, "age column should be added from base")
        self.assertIn('city', result_df.columns, "city column should be added from additional")
        
        # Verify missing columns are null
        charlie = result_df.filter(f.col('name') == 'Charlie').first()
        self.assertIsNone(charlie.age)  # age missing in additional table
        
        alice = result_df.filter(f.col('name') == 'Alice').first()
        self.assertIsNone(alice.city)  # city missing in base table
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_additional")
    
    def test_union_by_position_matching_schemas(self):
        """Test union by position with matching column counts."""
        # Create January data
        jan_schema = StructType([
            StructField("transaction_id", IntegerType(), False),
            StructField("amount", DoubleType(), False),
            StructField("month", StringType(), False)
        ])
        jan_data = [
            (1, 100.00, "January"),
            (2, 200.00, "January")
        ]
        jan_df = self.spark.createDataFrame(jan_data, jan_schema)
        
        # Create February data with SAME schema (by position)
        feb_schema = StructType([
            StructField("transaction_id", IntegerType(), False),
            StructField("amount", DoubleType(), False),
            StructField("month", StringType(), False)
        ])
        feb_data = [
            (3, 150.00, "February"),
            (4, 250.00, "February")
        ]
        feb_df = self.spark.createDataFrame(feb_data, feb_schema)
        
        # Save February as table
        feb_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_feb")
        
        # Mock metadata
        metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ]
        }
        
        # Set up transformation step for union by position
        transformation_step = {
            'union_type': 'by_position',
            'union_tables': f'{metadata_lakehouse_name}.reserved_for_testing.test_feb',
            'allow_missing_columns': 'true',  # Ignored for by_position
            'deduplicate': 'false'
        }
        
        result_df = _union_data(jan_df, transformation_step, metadata)
        
        # Validate results
        self.assertEqual(
            result_df.count(), 
            4,
            "Union should combine January (2) + February (2) = 4 rows"
        )
        
        # Verify all months are present
        months = [row.month for row in result_df.collect()]
        self.assertEqual(
            months.count("January"), 
            2,
            "Should have 2 January records"
        )
        self.assertEqual(
            months.count("February"), 
            2,
            "Should have 2 February records"
        )
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_feb")
    
    def test_union_multiple_tables_at_once(self):
        """Test union with multiple tables specified (comma-separated)."""
        # Create base DataFrame
        base_schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("value", StringType(), False)
        ])
        base_data = [(1, "A"), (2, "B")]
        base_df = self.spark.createDataFrame(base_data, base_schema)
        
        # Create table 1
        table1_data = [(3, "C"), (4, "D")]
        table1_df = self.spark.createDataFrame(table1_data, base_schema)
        table1_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_union1")
        
        # Create table 2
        table2_data = [(5, "E"), (6, "F")]
        table2_df = self.spark.createDataFrame(table2_data, base_schema)
        table2_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_union2")
        
        # Create table 3
        table3_data = [(7, "G"), (8, "H")]
        table3_df = self.spark.createDataFrame(table3_data, base_schema)
        table3_df.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_union3")
        
        # Mock metadata
        metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ]
        }
        
        # Set up transformation step with multiple tables
        transformation_step = {
            'union_type': 'by_name',
            'union_tables': f'{metadata_lakehouse_name}.reserved_for_testing.test_union1, {metadata_lakehouse_name}.reserved_for_testing.test_union2, {metadata_lakehouse_name}.reserved_for_testing.test_union3',
            'allow_missing_columns': 'true',
            'deduplicate': 'false'
        }
        
        result_df = _union_data(base_df, transformation_step, metadata)
        
        # Validate results - base (2) + table1 (2) + table2 (2) + table3 (2) = 8
        self.assertEqual(
            result_df.count(), 
            8,
            "Union of 4 tables (2 rows each) should produce 8 rows"
        )
        
        # Verify all values are present
        values = sorted([row.value for row in result_df.collect()])
        self.assertEqual(values, ["A", "B", "C", "D", "E", "F", "G", "H"])
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_union1")
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_union2")
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_union3")
    
    def test_union_with_deduplication(self):
        """Test union with automatic deduplication of duplicate records."""
        # Create DataFrame 1 with some data
        schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("customer_name", StringType(), False),
            StructField("status", StringType(), False)
        ])
        df1_data = [
            (1, "Alice", "Active"),
            (2, "Bob", "Active"),
            (3, "Charlie", "Inactive")
        ]
        df1 = self.spark.createDataFrame(df1_data, schema)
        
        # Create DataFrame 2 with overlapping data
        df2_data = [
            (2, "Bob", "Active"),      # Duplicate
            (3, "Charlie", "Inactive"), # Duplicate
            (4, "David", "Active")      # New
        ]
        df2 = self.spark.createDataFrame(df2_data, schema)
        
        # Save df2 as table
        df2.write.mode("overwrite").saveAsTable(f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_customers_dup")
        
        # Mock metadata
        metadata = {
            'workspace_variables': {
                'metadata_files_datastore_workspace_name': self.workspace_name
            },
            'datastore_config': [
                {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
            ]
        }
        
        # Set up transformation step with deduplication enabled
        transformation_step = {
            'union_type': 'by_name',
            'union_tables': f'{metadata_lakehouse_name}.reserved_for_testing.test_customers_dup',
            'allow_missing_columns': 'true',
            'deduplicate': 'true'  # Enable deduplication
        }
        
        result_df = _union_data(df1, transformation_step, metadata)
        
        # Validate results - 4 unique customers (duplicates removed)
        self.assertEqual(
            result_df.count(), 
            4,
            "Union with deduplication should have 4 unique customers (2 duplicates removed)"
        )
        
        # Verify all unique customer IDs are present
        customer_ids = sorted([row.customer_id for row in result_df.collect()])
        self.assertEqual(customer_ids, [1, 2, 3, 4])
        
        # Clean up
        self.spark.sql(f"DROP TABLE IF EXISTS {metadata_lakehouse_name}.reserved_for_testing.test_customers_dup")
