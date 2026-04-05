"""
Unit tests for transformation internal helper functions (43ab205f notebook).

Tests internal helper functions used within the transformation_functions orchestrator.
These functions handle specialized transformation operations like entity resolution,
custom function execution, and result validation.

Test Coverage:
- entity_resolution(): Entity resolution logic with exact and fuzzy matching
- _execute_custom_transformation_function(): Custom notebook function execution with lakehouse path
- _validate_transformation_results(): Data validation after transformations
- _reorder_columns_with_sk_first(): Column reordering for dimension and fact surrogate keys

These functions are internal helpers called by transformation_functions()
and implement specific transformation patterns.

NO MOCKS - All tests call actual functions with real PySpark DataFrames.

Setup Instructions:
1. Run this in a Microsoft Fabric notebook
2. First cell: %run path/to/43ab205f notebook
3. Second cell: %run path/to/this/test/file

Author: Test Suite
Date: October 14, 2025
Version: 3.0
"""

import unittest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from pyspark.sql import functions as f

# These functions will be available after running %run on the 43ab205f notebook
# The notebook contains the actual implementations we're testing


class TestTransformationInternalFunctions(unittest.TestCase):
    """Test suite for transformation internal helper functions."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize SparkSession once for all tests."""
        # Re-import f to ensure it's pyspark.sql.functions (defensive against global scope pollution)
        global f
        from pyspark.sql import functions as f
        
        cls.spark = SparkSession.builder \
            .appName("TestTransformationInternals") \
            .master("local[2]") \
            .getOrCreate()
        
        # Get Fabric runtime context
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.lakehouse_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
    
    def setUp(self):
        """Create test DataFrame and metadata before each test."""
        # Standard test DataFrame
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("value", DoubleType(), True),
            StructField("category", StringType(), True)
        ])
        data = [
            (1, "test1", 100.5, "A"),
            (2, "test2", 200.75, "B"),
            (3, "test3", 300.25, "A"),
            (4, "test4", 400.00, "C")
        ]
        self.test_df = self.spark.createDataFrame(data, schema)
        
        # Test DataFrame with surrogate keys (fact table pattern)
        fact_schema = StructType([
            StructField("customer_name", StringType(), True),
            StructField("email", StringType(), True),
            StructField("SK_dim_customer", IntegerType(), True),
            StructField("order_date", StringType(), True),
            StructField("SK_dim_product", IntegerType(), True),
            StructField("amount", DoubleType(), True)
        ])
        fact_data = [
            ("John Doe", "john@example.com", 101, "2024-01-01", 201, 1000.50),
            ("Jane Smith", "jane@example.com", 102, "2024-01-02", 202, 2000.75)
        ]
        self.test_fact_df = self.spark.createDataFrame(fact_data, fact_schema)
        
        # Test DataFrame for dimension with SK
        dim_schema = StructType([
            StructField("customer_name", StringType(), True),
            StructField("email", StringType(), True),
            StructField("SK_dim_customer", IntegerType(), True),
            StructField("city", StringType(), True)
        ])
        dim_data = [
            ("John Doe", "john@example.com", 101, "New York"),
            ("Jane Smith", "jane@example.com", 102, "Los Angeles")
        ]
        self.test_dim_df = self.spark.createDataFrame(dim_data, dim_schema)
        
        # Empty DataFrame for validation tests
        self.empty_df = self.spark.createDataFrame([], schema)
        
        # Test metadata dictionary
        self.test_metadata = {
            'source_details': 'test_source',
            'status': 'Running',
            'data_quality_warnings': '',
            'records_processed': '0',
            'quarantined_records': '0',
            'new_watermark_value': '',
            'new_schema': 'False'
        }
    
    # =============================================================================
    # Test entity_resolution()
    # Signature: entity_resolution(primary_dataset_df: DataFrame, data_transformation_config: Dict[str, Any]) -> DataFrame
    # =============================================================================
    
    def test_apply_entity_resolution_self_comparison_exact_match(self):
        """Test entity resolution with self-comparison using exact matching."""
        # Create DataFrame with duplicate names
        schema = StructType([
            StructField("customer_id", IntegerType(), True),
            StructField("customer_name", StringType(), True),
            StructField("email", StringType(), True)
        ])
        data = [
            (1, "John Smith", "john@example.com"),
            (2, "John Smith", "johnsmith@example.com"),  # Duplicate name
            (3, "Jane Doe", "jane@example.com"),
            (4, "Bob Johnson", "bob@example.com")
        ]
        test_df = self.spark.createDataFrame(data, schema)
        
        data_transformation_step = {
            'type': 'entity_resolution',
            'primary_dataset_comparison_fields': 'customer_name',
            'comparison_types': 'exact',
            'primary_dataset_alias': 'primary',
            'secondary_dataset_alias': 'secondary',
            'auto_match_logic': 'primary_customer_name_secondary_customer_name_exact = 1',
            'match_with_manual_review_logic': '1 = 0'  # No manual review matches
        }
        
        result = entity_resolution(
            primary_dataset_df=test_df,
            data_transformation_config=data_transformation_step
        )
        
        # Verify function returns a DataFrame with match_outcome column
        self.assertIsNotNone(result, "entity_resolution should return a DataFrame")
        self.assertIn('match_outcome', result.columns, "Result should contain 'match_outcome' column")
        
        # Verify we have Auto_Match for duplicate "John Smith" records
        auto_matches = result.filter(f.col('match_outcome') == 'Auto_Match').count()
        self.assertGreater(auto_matches, 0, "Should have at least one Auto_Match for duplicate 'John Smith' records")
    
    def test_apply_entity_resolution_fuzzy_matching(self):
        """Test entity resolution with fuzzy matching for similar names."""
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("company_name", StringType(), True),
            StructField("revenue", DoubleType(), True)
        ])
        data = [
            (1, "Microsoft Corporation", 150000.0),
            (2, "Microsoft Corp", 155000.0),  # Similar name
            (3, "Apple Inc", 200000.0),
            (4, "Google LLC", 180000.0)
        ]
        test_df = self.spark.createDataFrame(data, schema)
        
        data_transformation_step = {
            'type': 'entity_resolution',
            'primary_dataset_comparison_fields': 'company_name',
            'comparison_types': 'fuzzy',
            'primary_dataset_alias': 'primary',
            'secondary_dataset_alias': 'secondary',
            'use_ngram_filtering_for_fuzzy_comparisons': 'false',
            'auto_match_logic': 'primary_company_name_secondary_company_name_fuzzy >= 0.8',
            'match_with_manual_review_logic': 'primary_company_name_secondary_company_name_fuzzy >= 0.6 AND primary_company_name_secondary_company_name_fuzzy < 0.8'
        }
        
        result = entity_resolution(
            primary_dataset_df=test_df,
            data_transformation_config=data_transformation_step
        )
        
        # Verify fuzzy comparison column exists
        fuzzy_cols = [col for col in result.columns if 'fuzzy' in col]
        self.assertGreater(len(fuzzy_cols), 0)
        
        # Verify we have matches or manual review records
        matches = result.filter(f.col('match_outcome').isin(['Auto_Match', 'Match_For_Manual_Review'])).count()
        self.assertGreater(matches, 0)
    
    def test_apply_entity_resolution_cross_dataset_comparison(self):
        """Test entity resolution comparing primary dataset against secondary query."""
        # Primary dataset
        primary_schema = StructType([
            StructField("order_id", IntegerType(), True),
            StructField("customer_name", StringType(), True),
            StructField("order_amount", DoubleType(), True)
        ])
        primary_data = [
            (1, "John Smith", 1000.0),
            (2, "Jane Doe", 2000.0),
            (3, "Bob Johnson", 1500.0)
        ]
        primary_df = self.spark.createDataFrame(primary_data, primary_schema)
        
        # Create secondary dataset in temp view for SQL query
        secondary_schema = StructType([
            StructField("customer_id", IntegerType(), True),
            StructField("full_name", StringType(), True),
            StructField("credit_limit", DoubleType(), True)
        ])
        secondary_data = [
            (101, "John Smith", 5000.0),
            (102, "Jane Doe", 8000.0),
            (103, "Robert Johnson", 6000.0)
        ]
        secondary_df = self.spark.createDataFrame(secondary_data, secondary_schema)
        secondary_df.createOrReplaceTempView("temp_customers")
        
        data_transformation_step = {
            'type': 'entity_resolution',
            'secondary_dataset_query': 'SELECT * FROM temp_customers',
            'primary_dataset_comparison_fields': 'customer_name',
            'secondary_dataset_comparison_fields': 'full_name',
            'comparison_types': 'exact',
            'primary_dataset_alias': 'orders',
            'secondary_dataset_alias': 'customers',
            'auto_match_logic': 'orders_customer_name_customers_full_name_exact = 1',
            'match_with_manual_review_logic': '1 = 0'
        }
        
        result = entity_resolution(
            primary_dataset_df=primary_df,
            data_transformation_config=data_transformation_step
        )
        
        # Verify cross-dataset matching works
        self.assertIsNotNone(result, "entity_resolution with secondary dataset should return a DataFrame")
        auto_matches = result.filter(f.col('match_outcome') == 'Auto_Match').count()
        self.assertEqual(auto_matches, 2, "Should have 2 Auto_Matches for John Smith and Jane Doe")
        
        # Clean up temp view
        self.spark.catalog.dropTempView("temp_customers")
    
    # =============================================================================
    # Test _execute_custom_transformation_function()
    # Signature: _execute_custom_transformation_function(df: DataFrame, data_transformation_step: Dict[str, Any], 
    #                                      all_metadata: Dict[str, Any]) -> DataFrame
    # =============================================================================
    
    def _create_test_function_in_globals(self, function_name, function_body=None):
        """Helper to dynamically create a test function in global scope using exec().
        
        This simulates what happens when a notebook is instantiated - the function
        becomes available in globals() and can be called by _execute_custom_transformation_function.
        
        Args:
            function_name: Name of the function to create
            function_body: Optional custom function body. If None, creates a default
                          function that adds a 'custom_test_column' with the function name.
        
        Returns:
            bool: True if function was created successfully
        """
        if function_body is None:
            # Default function body that adds a test column
            function_body = f"""
def {function_name}(new_data, metadata, spark):
    '''Test custom function that adds a test column.'''
    from pyspark.sql import functions as f
    return new_data.withColumn('custom_test_column', f.lit('{function_name}_executed'))
"""
        
        # Use exec() to create the function in global scope
        # Let exceptions propagate to fail the test if something goes wrong
        exec(function_body, globals())
    
    def _cleanup_test_function(self, function_name):
        """Helper to clean up dynamically created test functions from global scope."""
        if function_name in globals():
            del globals()[function_name]
    
    def test_execute_custom_transformation_function_with_inline_function(self):
        """Test custom function execution when function is already in global scope."""
        # Define test function in globals for this test
        def test_transform_function(new_data, metadata, spark):
            from pyspark.sql import functions as f
            return new_data.withColumn('processed', f.lit(True))
        
        # Make function available globally
        globals()['test_transform_function'] = test_transform_function
        
        all_metadata = self.test_metadata.copy()
        data_transformation_step = {
            'notebooks_to_run': '',  # No notebook to run
            'functions_to_execute': 'test_transform_function'
        }
        
        result = _execute_custom_transformation_function(
            df=self.test_df,
            data_transformation_step=data_transformation_step,
            all_metadata=all_metadata
        )
        
        # Verify function was executed
        self.assertIsNotNone(result, "_execute_custom_transformation_function should return a DataFrame")
        self.assertIn('processed', result.columns, "Custom function should have added 'processed' column")
        self.assertEqual(
            result.filter(f.col('processed') == True).count(), 
            self.test_df.count(),
            "All rows should have processed=True after custom function execution"
        )
        
        # Clean up
        del globals()['test_transform_function']
    
    def test_execute_custom_transformation_function_chain_multiple_functions(self):
        """Test executing multiple custom functions in sequence."""
        # Define two test functions
        def add_column_a(new_data, metadata, spark):
            from pyspark.sql import functions as f
            return new_data.withColumn('column_a', f.lit('added_by_function_a'))
        
        def add_column_b(new_data, metadata, spark):
            from pyspark.sql import functions as f
            return new_data.withColumn('column_b', f.lit('added_by_function_b'))
        
        # Make functions available globally
        globals()['add_column_a'] = add_column_a
        globals()['add_column_b'] = add_column_b
        
        all_metadata = self.test_metadata.copy()
        data_transformation_step = {
            'notebooks_to_run': '',
            'functions_to_execute': 'add_column_a, add_column_b'
        }
        
        result = _execute_custom_transformation_function(
            df=self.test_df,
            data_transformation_step=data_transformation_step,
            all_metadata=all_metadata
        )
        
        # Verify both functions were executed in order
        self.assertIsNotNone(result, "_execute_custom_transformation_function with chained functions should return a DataFrame")
        self.assertIn('column_a', result.columns, "First function should have added 'column_a'")
        self.assertIn('column_b', result.columns, "Second function should have added 'column_b'")
        
        # Clean up
        del globals()['add_column_a']
        del globals()['add_column_b']
    
    def test_execute_custom_transformation_function_updates_metadata(self):
        """Test custom function execution updates metadata with function config."""
        def metadata_aware_function(new_data, metadata, spark):
            # Function that reads from metadata
            return new_data
        
        globals()['metadata_aware_function'] = metadata_aware_function
        
        all_metadata = self.test_metadata.copy()
        data_transformation_step = {
            'notebooks_to_run': '',
            'functions_to_execute': 'metadata_aware_function',
            'custom_param_1': 'value_1',
            'custom_param_2': 'value_2'
        }
        
        result = _execute_custom_transformation_function(
            df=self.test_df,
            data_transformation_step=data_transformation_step,
            all_metadata=all_metadata
        )
        
        # Verify metadata was updated with function_config
        self.assertIn('function_config', all_metadata, "Metadata should contain 'function_config' key")
        self.assertEqual(
            all_metadata['function_config'], 
            data_transformation_step,
            "function_config should contain the entire data_transformation_step"
        )
        self.assertEqual(
            all_metadata['function_config']['custom_param_1'], 
            'value_1',
            "function_config should preserve custom_param_1"
        )
        self.assertEqual(
            all_metadata['function_config']['custom_param_2'], 
            'value_2',
            "function_config should preserve custom_param_2"
        )
        
        # Clean up
        del globals()['metadata_aware_function']
    
    def test_execute_custom_transformation_function_with_spark_parameter(self):
        """Test custom function receives and can use spark parameter."""
        def spark_using_function(new_data, metadata, spark):
            # Function that uses spark parameter
            from pyspark.sql import functions as f
            # Create a small temp table using spark
            spark.range(5).createOrReplaceTempView("test_temp_range")
            range_df = spark.sql("SELECT * FROM test_temp_range")
            
            # Add count from range query to metadata
            metadata['test_range_count'] = str(range_df.count())
            
            return new_data.withColumn('spark_test', f.lit(True))
        
        globals()['spark_using_function'] = spark_using_function
        
        all_metadata = self.test_metadata.copy()
        data_transformation_step = {
            'notebooks_to_run': '',
            'functions_to_execute': 'spark_using_function'
        }
        
        result = _execute_custom_transformation_function(
            df=self.test_df,
            data_transformation_step=data_transformation_step,
            all_metadata=all_metadata
        )
        
        # Verify function used spark parameter
        self.assertIsNotNone(result, "Custom function with spark parameter should return a DataFrame")
        self.assertIn('spark_test', result.columns, "Function using spark parameter should have added 'spark_test' column")
        self.assertEqual(
            all_metadata['test_range_count'], 
            '5',
            "Metadata should contain test_range_count=5 from spark.range(5) call"
        )
        
        # Clean up
        self.spark.catalog.dropTempView("test_temp_range")
        del globals()['spark_using_function']
    
    def test_execute_custom_transformation_function_modifies_dataframe(self):
        """Test custom function can filter, transform, and aggregate data."""
        def complex_transformation(new_data, metadata, spark):
            from pyspark.sql import functions as f
            from pyspark.sql.window import Window
            
            # Filter data
            filtered = new_data.filter(f.col('value') > 150.0)
            
            # Add aggregation column
            result = filtered.withColumn(
                'value_rank',
                f.row_number().over(
                    Window.orderBy(f.col('value').desc())
                )
            )
            
            # Update metadata with counts
            metadata['original_count'] = str(new_data.count())
            metadata['filtered_count'] = str(result.count())
            
            return result
        
        globals()['complex_transformation'] = complex_transformation
        
        all_metadata = self.test_metadata.copy()
        data_transformation_step = {
            'notebooks_to_run': '',
            'functions_to_execute': 'complex_transformation'
        }
        
        result = _execute_custom_transformation_function(
            df=self.test_df,
            data_transformation_step=data_transformation_step,
            all_metadata=all_metadata
        )
        
        # Verify transformation worked
        self.assertIsNotNone(result, "Complex transformation function should return a DataFrame")
        self.assertIn('value_rank', result.columns, "Complex transformation should have added 'value_rank' column")
        self.assertLess(
            result.count(), 
            self.test_df.count(),
            "Filtered result should have fewer rows than original"
        )
        self.assertEqual(
            all_metadata['original_count'], 
            '4',
            "Metadata should track original count of 4 rows"
        )
        self.assertEqual(
            all_metadata['filtered_count'], 
            '3',
            "Metadata should track filtered count of 3 rows (values > 150: 200.75, 300.25, 400.00)"
        )
        
        # Clean up
        del globals()['complex_transformation']
    
    # =============================================================================
    # Test _validate_transformation_results()
    # Signature: _validate_transformation_results(df: DataFrame, first_run: bool, lineage_info: dict) -> None
    # =============================================================================
    
    def test_validate_transformation_results_first_run_with_data(self):
        """Test validation succeeds when first run returns data."""
        lineage_info = {
            "source_medallion_layer": "Silver",
            "source_type": "Fabric Lakehouse (Tables)",
            "target_medallion_layer": "Gold",
            "target_type": "Fabric Lakehouse"
        }
        result = _validate_transformation_results(
            df=self.test_df,
            first_run=True,
            lineage_info=lineage_info
        )
        
        # Verify validation passes - function should return without raising exception
        # and the result should be None or the DataFrame depending on implementation
        self.assertIsNone(result, "First run with data should complete validation without returning a value")
    
    def test_validate_transformation_results_first_run_empty_raises_exception(self):
        """Test validation raises exception when first run returns no data."""
        lineage_info = {
            "source_medallion_layer": "Silver",
            "source_type": "Fabric Lakehouse (Tables)",
            "target_medallion_layer": "Gold",
            "target_type": "Fabric Lakehouse"
        }
        with self.assertRaises(Exception) as context:
            _validate_transformation_results(
                df=self.empty_df,
                first_run=True,
                lineage_info=lineage_info
            )
        
        # Verify proper error message for first run empty DataFrame
        self.assertIn(
            "FIRST RUN FAILURE", 
            str(context.exception),
            "Exception should indicate first run failure when no data found"
        )
    
    def test_validate_transformation_results_incremental_with_data(self):
        """Test validation continues when incremental run returns data."""
        lineage_info = {
            "source_medallion_layer": "Silver",
            "source_type": "Fabric Lakehouse (Tables)",
            "target_medallion_layer": "Gold",
            "target_type": "Fabric Lakehouse"
        }
        result = _validate_transformation_results(
            df=self.test_df,
            first_run=False,
            lineage_info=lineage_info
        )
        
        # Verify validation passes - incremental run with data should complete without exception
        self.assertIsNone(result, "Incremental run with data should complete validation without returning a value")
    
    def test_validate_transformation_results_large_dataset(self):
        """Test validation handles large datasets efficiently."""
        # Create larger test dataset
        large_data = [(i, f"name_{i}", float(i * 100), "category") for i in range(1000)]
        large_df = self.spark.createDataFrame(large_data, self.test_df.schema)
        lineage_info = {
            "source_medallion_layer": "Silver",
            "source_type": "Fabric Lakehouse (Tables)",
            "target_medallion_layer": "Gold",
            "target_type": "Fabric Lakehouse"
        }
        
        result = _validate_transformation_results(
            df=large_df,
            first_run=False,
            lineage_info=lineage_info
        )
        
        # Verify validation handles large datasets without exception
        self.assertIsNone(result, "Large dataset validation (1000 rows) should complete without returning a value")
    
    def test_validate_transformation_results_single_row(self):
        """Test validation handles single row DataFrame."""
        single_row_data = [(1, "single", 100.0, "A")]
        single_row_df = self.spark.createDataFrame(single_row_data, self.test_df.schema)
        lineage_info = {
            "source_medallion_layer": "Silver",
            "source_type": "Fabric Lakehouse (Tables)",
            "target_medallion_layer": "Gold",
            "target_type": "Fabric Lakehouse"
        }
        
        result = _validate_transformation_results(
            df=single_row_df,
            first_run=False,
            lineage_info=lineage_info
        )
        
        # Verify validation handles single row DataFrame without exception
        self.assertIsNone(result, "Single row DataFrame validation should complete without returning a value")
    
    # =============================================================================
    # Test _reorder_columns_with_sk_first()
    # Signature: _reorder_columns_with_sk_first(df: DataFrame, dimension_table_key_column_name: str) -> DataFrame
    # Note: This function now handles both fact and dimension tables (replaces old _reorder_columns)
    # =============================================================================
    
    def test_reorder_columns_with_sk_first_fact_table(self):
        """Test column reordering moves specified surrogate key column to front for fact tables."""
        result = _reorder_columns_with_sk_first(
            df=self.test_fact_df,
            dimension_table_key_column_name="SK_dim_customer"
        )
        
        # Verify function returns a DataFrame
        self.assertIsNotNone(result, "_reorder_columns_with_sk_first should return a DataFrame")
        
        # Verify specified SK column is at the front
        self.assertEqual(
            result.columns[0], 
            "SK_dim_customer",
            "SK_dim_customer should be moved to the first column position"
        )
    
    def test_reorder_columns_with_sk_first_dimension_table(self):
        """Test column reordering moves SK to front for dimension tables."""
        result = _reorder_columns_with_sk_first(
            df=self.test_dim_df,
            dimension_table_key_column_name="SK_dim_customer"
        )
        
        # Verify SK column moved to front
        self.assertEqual(
            result.columns[0], 
            "SK_dim_customer",
            "SK_dim_customer should be first column in dimension table"
        )
    
    def test_reorder_columns_with_sk_first_preserves_all_columns(self):
        """Test column reordering preserves all columns."""
        original_columns = set(self.test_fact_df.columns)
        
        result = _reorder_columns_with_sk_first(
            df=self.test_fact_df,
            dimension_table_key_column_name="SK_dim_product"
        )
        
        result_columns = set(result.columns)
        
        # Verify same columns before and after
        self.assertEqual(
            original_columns, 
            result_columns,
            "All original columns should be preserved after reordering"
        )
        self.assertEqual(
            len(result.columns), 
            len(self.test_fact_df.columns),
            "Column count should remain the same after reordering"
        )
    
    def test_reorder_columns_with_sk_first_preserves_data(self):
        """Test column reordering preserves all data values."""
        original_count = self.test_dim_df.count()
        
        result = _reorder_columns_with_sk_first(
            df=self.test_dim_df,
            dimension_table_key_column_name="SK_dim_customer"
        )
        
        # Verify data preserved
        self.assertEqual(
            result.count(), 
            original_count,
            f"Row count should remain {original_count} after reordering"
        )
        self.assertEqual(
            set(result.columns), 
            set(self.test_dim_df.columns),
            "All columns should be preserved after reordering"
        )
    
    def test_reorder_columns_with_sk_first_different_surrogate_keys(self):
        """Test column reordering with different surrogate key columns."""
        # Test with first SK column
        result1 = _reorder_columns_with_sk_first(
            df=self.test_fact_df,
            dimension_table_key_column_name="SK_dim_customer"
        )
        self.assertEqual(
            result1.columns[0], 
            "SK_dim_customer",
            "SK_dim_customer should be first when specified"
        )
        
        # Test with second SK column
        result2 = _reorder_columns_with_sk_first(
            df=self.test_fact_df,
            dimension_table_key_column_name="SK_dim_product"
        )
        self.assertEqual(
            result2.columns[0], 
            "SK_dim_product",
            "SK_dim_product should be first when specified"
        )
    
    def test_reorder_columns_with_sk_first_empty_dataframe(self):
        """Test column reordering handles empty DataFrame."""
        empty_fact_df = self.spark.createDataFrame([], self.test_fact_df.schema)
        
        result = _reorder_columns_with_sk_first(
            df=empty_fact_df,
            dimension_table_key_column_name="SK_dim_customer"
        )
        
        # Verify function handles empty DataFrame
        self.assertIsNotNone(result, "_reorder_columns_with_sk_first should handle empty DataFrame")
        self.assertEqual(result.count(), 0, "Empty DataFrame should remain empty after reordering")
        self.assertEqual(
            result.columns[0], 
            "SK_dim_customer",
            "SK column should still be first even in empty DataFrame"
        )
    
    # =============================================================================
    # Integration Tests: Multiple Internal Functions Together
    # =============================================================================
    
    def test_transformation_pipeline_full_flow(self):
        """Test transformation pipeline: custom function execution, validation, and column reordering."""
        # Start with fact table that has surrogate keys (simulating a table after SK insertion)
        schema = StructType([
            StructField("transaction_id", IntegerType(), True),
            StructField("customer_name", StringType(), True),
            StructField("amount", DoubleType(), True),
            StructField("SK_dim_customer", IntegerType(), True)
        ])
        data = [
            (1, "John Smith", 1000.0, 101),
            (2, "Jane Doe", 1500.0, 102),
            (3, "Bob Johnson", 2000.0, 103),
            (4, "Alice Williams", 1200.0, 104)
        ]
        pipeline_df = self.spark.createDataFrame(data, schema)
        
        # Step 1: Execute custom function to add calculated field
        def add_tax_column(new_data, metadata, spark):
            from pyspark.sql import functions as f
            return new_data.withColumn('tax', f.col('amount') * 0.1)
        
        globals()['add_tax_column'] = add_tax_column
        
        all_metadata = self.test_metadata.copy()
        custom_config = {
            'notebooks_to_run': '',
            'functions_to_execute': 'add_tax_column'
        }
        df_after_custom = _execute_custom_transformation_function(
            df=pipeline_df,
            data_transformation_step=custom_config,
            all_metadata=all_metadata
        )
        
        # Step 2: Validate results
        lineage_info = {
            "source_medallion_layer": "Silver",
            "source_type": "Fabric Lakehouse (Tables)",
            "target_medallion_layer": "Gold",
            "target_type": "Fabric Lakehouse"
        }
        _validate_transformation_results(
            df=df_after_custom,
            first_run=False,
            lineage_info=lineage_info
        )
        
        # Step 3: Reorder columns - move surrogate key to front
        final_df = _reorder_columns_with_sk_first(
            df=df_after_custom,
            dimension_table_key_column_name="SK_dim_customer"
        )
        
        # Verify pipeline executed successfully
        self.assertIsNotNone(final_df, "Full transformation pipeline should return a DataFrame")
        self.assertGreater(final_df.count(), 0, "Final DataFrame should have at least one row")
        
        # Verify SK column is first
        self.assertEqual(
            final_df.columns[0], 
            "SK_dim_customer",
            "SK_dim_customer should be first column after pipeline"
        )
        
        # Verify all expected columns exist
        self.assertIn('transaction_id', final_df.columns, "transaction_id should be preserved")
        self.assertIn('customer_name', final_df.columns, "customer_name should be preserved")
        self.assertIn('amount', final_df.columns, "amount should be preserved")
        self.assertIn('tax', final_df.columns, "tax column should be added by custom function")
        
        # Verify tax column was calculated correctly
        first_row = final_df.filter(f.col('transaction_id') == 1).first()
        self.assertAlmostEqual(
            first_row['tax'], 
            100.0, 
            places=2,
            msg="Tax for amount=1000.0 should be 100.0 (10%)"
        )
        
        # Clean up
        del globals()['add_tax_column']
    
    def test_transformation_internal_functions_error_propagation(self):
        """Test internal functions properly propagate errors."""
        # Test that errors in transformation steps are caught and reported
        
        # Attempt validation with invalid first run
        lineage_info = {
            "source_medallion_layer": "Silver",
            "source_type": "Fabric Lakehouse (Tables)",
            "target_medallion_layer": "Gold",
            "target_type": "Fabric Lakehouse"
        }
        with self.assertRaises(Exception) as context:
            _validate_transformation_results(
                df=self.empty_df,
                first_run=True,
                lineage_info=lineage_info
            )
        
        # Verify error propagation includes meaningful message
        self.assertIn(
            "FIRST RUN FAILURE", 
            str(context.exception),
            "Error propagation should indicate first run failure"
        )
    
    def test_transformation_both_reorder_functions(self):
        """Test reorder function works for both fact and dimension patterns."""
        # Fact table pattern: _reorder_columns_with_sk_first()
        fact_result = _reorder_columns_with_sk_first(
            df=self.test_fact_df,
            dimension_table_key_column_name="SK_dim_customer"
        )
        self.assertEqual(
            fact_result.columns[0], 
            "SK_dim_customer",
            "Fact table should have SK_dim_customer as first column"
        )
        
        # Dimension table pattern: _reorder_columns_with_sk_first()
        dim_result = _reorder_columns_with_sk_first(
            df=self.test_dim_df,
            dimension_table_key_column_name="SK_dim_customer"
        )
        self.assertEqual(
            dim_result.columns[0], 
            "SK_dim_customer",
            "Dimension table should have SK_dim_customer as first column"
        )
        
        # Verify both preserve data
        self.assertEqual(
            fact_result.count(), 
            self.test_fact_df.count(),
            "Fact table row count should be preserved after reordering"
        )
        self.assertEqual(
            dim_result.count(), 
            self.test_dim_df.count(),
            "Dimension table row count should be preserved after reordering"
        )
    
    def test_end_to_end_transformation_with_validation_and_reordering(self):
        """Test end-to-end scenario with validation checks and column reordering."""
        # Create fact table with customer and product SKs
        fact_schema = StructType([
            StructField("order_id", IntegerType(), True),
            StructField("order_date", StringType(), True),
            StructField("amount", DoubleType(), True),
            StructField("SK_dim_customer", IntegerType(), True),
            StructField("SK_dim_product", IntegerType(), True),
            StructField("SK_dim_date", IntegerType(), True)
        ])
        fact_data = [
            (1001, "2024-01-01", 5000.0, 201, 301, 401),
            (1002, "2024-01-02", 7500.0, 202, 302, 402),
            (1003, "2024-01-03", 3200.0, 203, 303, 403)
        ]
        fact_df = self.spark.createDataFrame(fact_data, fact_schema)
        
        # Step 1: Apply custom transformation
        def enrich_with_calc_fields(new_data, metadata, spark):
            from pyspark.sql import functions as f
            return new_data.withColumn('tax', f.col('amount') * 0.1) \
                          .withColumn('total', f.col('amount') * 1.1)
        
        globals()['enrich_with_calc_fields'] = enrich_with_calc_fields
        
        all_metadata = self.test_metadata.copy()
        transform_config = {
            'notebooks_to_run': '',
            'functions_to_execute': 'enrich_with_calc_fields'
        }
        
        enriched_df = _execute_custom_transformation_function(
            df=fact_df,
            data_transformation_step=transform_config,
            all_metadata=all_metadata
        )
        
        # Step 2: Validate we have data
        lineage_info = {
            "source_medallion_layer": "Silver",
            "source_type": "Fabric Lakehouse (Tables)",
            "target_medallion_layer": "Gold",
            "target_type": "Fabric Lakehouse"
        }
        _validate_transformation_results(
            df=enriched_df,
            first_run=True,  # Should pass since we have data
            lineage_info=lineage_info
        )
        
        # Step 3: Reorder with primary SK first
        final_df = _reorder_columns_with_sk_first(
            df=enriched_df,
            dimension_table_key_column_name="SK_dim_customer"
        )
        
        # Verify complete transformation
        self.assertEqual(
            final_df.count(), 
            3,
            "Final DataFrame should have 3 rows after end-to-end transformation"
        )
        self.assertEqual(
            final_df.columns[0], 
            "SK_dim_customer",
            "SK_dim_customer should be first column after reordering"
        )
        self.assertIn('tax', final_df.columns, "tax column should be added by custom function")
        self.assertIn('total', final_df.columns, "total column should be added by custom function")
        
        # Verify calculated fields are correct
        first_row = final_df.filter(f.col('order_id') == 1001).first()
        self.assertAlmostEqual(
            first_row['tax'], 
            500.0, 
            places=2,
            msg="Tax for amount=5000.0 should be 500.0 (10%)"
        )
        self.assertAlmostEqual(
            first_row['total'], 
            5500.0, 
            places=2,
            msg="Total for amount=5000.0 should be 5500.0 (110%)"
        )
        
        # Clean up
        del globals()['enrich_with_calc_fields']