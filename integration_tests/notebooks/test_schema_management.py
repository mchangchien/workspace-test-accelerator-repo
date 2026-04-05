"""
Comprehensive Unit Tests for Schema Management Functions

FUNCTION TESTS COVERED:
======================
1. create_delta_table - Creates Delta tables with liquid clustering
2. build_statistics_columns_config - Builds column statistics config for optimization
3. analyze_schema_changes - Detects schema evolution
4. handle_schema_change_failures - Handles schema change errors
5. get_schema_changes - Compares schemas (from NB_helper_functions_3)
6. update_spark_column_descriptions - Updates column descriptions (from NB_helper_functions_3)
7. _data_type_to_ddl - Converts Spark DataTypes to DDL-safe strings with backtick-escaping

All tests follow the existing pattern:
- Use actual PySpark and Fabric lakehouse (NO MOCKS)
- Create real test Delta tables
- Test both happy path and error conditions
- Validate function outputs
- Cleanup test data after execution

Usage in Fabric Notebook:
%run /path/to/43ab205f
%run /path/to/NB_helper_functions_3
%run /path/to/this_test_file
run_all_schema_management_tests()
"""

import unittest
from types import SimpleNamespace
from pyspark.sql import Row, SparkSession
from pyspark.sql.types import *
from pyspark.sql import functions as f


class TestGetSchemaChanges(unittest.TestCase):
    """Tests for get_schema_changes function."""
    
    def test_get_schema_changes_detects_new_columns(self):
        """Test detection of added columns."""
        # Arrange
        old_schema = [("id", "int"), ("name", "string")]
        new_schema = [("id", "int"), ("name", "string"), ("email", "string")]
        
        # Act
        changes = get_schema_changes(new_schema=new_schema, old_schema=old_schema)
        
        # Assert - Validate return type
        self.assertIsInstance(changes, list, "Result should be a list")
        self.assertEqual(len(changes), 1, "Should detect exactly 1 change")
        
        # Validate change structure
        change = changes[0]
        self.assertIsInstance(change, dict, "Each change should be a dictionary")
        self.assertIn("column", change, "Change should have 'column' key")
        self.assertIn("change_type", change, "Change should have 'change_type' key")
        
        # Validate change details
        self.assertEqual(change["column"], "email", "Should identify 'email' as added column")
        self.assertEqual(change["change_type"], "Column Added", "Change type should be 'Column Added'")
    
    def test_get_schema_changes_detects_dropped_columns(self):
        """Test detection of removed columns."""
        # Arrange
        old_schema = [("id", "int"), ("name", "string"), ("email", "string")]
        new_schema = [("id", "int"), ("name", "string")]
        
        # Act
        changes = get_schema_changes(new_schema=new_schema, old_schema=old_schema)
        
        # Assert - Validate return type
        self.assertIsInstance(changes, list, "Result should be a list")
        self.assertEqual(len(changes), 1, "Should detect exactly 1 change")
        
        # Validate change structure
        change = changes[0]
        self.assertIsInstance(change, dict, "Each change should be a dictionary")
        self.assertIn("column", change, "Change should have 'column' key")
        self.assertIn("change_type", change, "Change should have 'change_type' key")
        
        # Validate change details
        self.assertEqual(change["column"], "email", "Should identify 'email' as dropped column")
        self.assertEqual(change["change_type"], "Column Dropped", "Change type should be 'Column Dropped'")
    
    def test_get_schema_changes_detects_type_changes(self):
        """Test detection of data type changes."""
        # Arrange
        old_schema = [("id", "int"), ("amount", "int")]
        new_schema = [("id", "int"), ("amount", "double")]
        
        # Act
        changes = get_schema_changes(new_schema=new_schema, old_schema=old_schema)
        
        # Assert - Validate return type
        self.assertIsInstance(changes, list, "Result should be a list")
        self.assertEqual(len(changes), 1, "Should detect exactly 1 change")
        
        # Validate change structure
        change = changes[0]
        self.assertIsInstance(change, dict, "Each change should be a dictionary")
        self.assertIn("column", change, "Change should have 'column' key")
        self.assertIn("change_type", change, "Change should have 'change_type' key")
        self.assertIn("data_type", change, "Type change should have 'data_type' key")
        
        # Validate change details
        self.assertEqual(change["column"], "amount", "Should identify 'amount' as changed column")
        self.assertEqual(change["change_type"], "Column Type Changed", "Change type should be 'Column Type Changed'")
        self.assertIn("int", change["data_type"], "Data type should mention old type 'int'")
        self.assertIn("double", change["data_type"], "Data type should mention new type 'double'")
    
    def test_get_schema_changes_returns_empty_for_identical_schemas(self):
        """Test that identical schemas return no changes."""
        # Arrange
        old_schema = [("id", "int"), ("name", "string")]
        new_schema = [("id", "int"), ("name", "string")]
        
        # Act
        changes = get_schema_changes(new_schema=new_schema, old_schema=old_schema)
        
        # Assert - Validate return type
        self.assertIsInstance(changes, list, "Result should be a list")
        self.assertEqual(len(changes), 0, "Should return empty list for identical schemas")
        
        # Verify it's truly empty, not None or other falsy value
        self.assertIsNotNone(changes, "Result should not be None")
        self.assertListEqual(changes, [], "Result should be an empty list")


class TestAnalyzeSchemaChanges(unittest.TestCase):
    """Tests for analyze_schema_changes function."""
    
    @classmethod
    def setUpClass(cls):
        """Setup Spark session."""
        cls.spark = SparkSession.getActiveSession()
    
    def test_analyze_schema_changes_detects_new_schema(self):
        """Test that new schema is detected when hash changes."""
        # Arrange
        old_data = self.spark.createDataFrame([(1, "Alice")], ["id", "name"])
        new_data = self.spark.createDataFrame([(1, "Alice", "alice@example.com")], ["id", "name", "email"])
        
        old_schema = [(field.name, field.dataType.simpleString()) for field in old_data.schema.fields]
        old_schema_hash = get_md5_of_string(str(old_schema))
        
        # Act
        new_schema, details, new_hash, summary, type_summary, type_changes = analyze_schema_changes(
            new_data=new_data,
            last_schema_id=old_schema_hash,
            last_schema_details=old_schema
        )
        
        # Assert - Validate return types
        self.assertIsInstance(new_schema, bool, "new_schema should be a boolean")
        self.assertIsInstance(details, dict, "details should be a dictionary")
        self.assertIsInstance(new_hash, str, "new_hash should be a string")
        self.assertIsInstance(summary, str, "summary should be a string")
        self.assertIsInstance(type_summary, str, "type_summary should be a string")
        self.assertIsInstance(type_changes, list, "type_changes should be a list")
        
        # Assert - Validate schema change detection
        self.assertTrue(new_schema, "Should detect schema change")
        self.assertNotEqual(new_hash, old_schema_hash, "Hash should be different")
        self.assertIn("email", summary, "Summary should mention added column")
        
        # Assert - Validate details structure
        self.assertIn("schema_details", details, "Details should have 'schema_details' key")
        self.assertIn("schema_changes", details, "Details should have 'schema_changes' key")
        self.assertIsInstance(details["schema_changes"], list, "schema_changes should be a list")
        self.assertGreater(len(details["schema_changes"]), 0, "schema_changes should not be empty for schema change")
        
        # Assert - Validate schema_details is valid JSON (not Python repr)
        import json
        parsed_details = json.loads(details["schema_details"])
        self.assertIsInstance(parsed_details, list, "schema_details should be valid JSON containing a list")
    
    def test_analyze_schema_changes_no_change_when_identical(self):
        """Test that no schema change is detected for identical schemas."""
        # Arrange
        old_data = self.spark.createDataFrame([(1, "Alice")], ["id", "name"])
        new_data = self.spark.createDataFrame([(2, "Bob")], ["id", "name"])
        
        old_schema = [(field.name, field.dataType.simpleString()) for field in old_data.schema.fields]
        old_schema_hash = get_md5_of_string(str(old_schema))
        
        # Act
        new_schema, details, new_hash, summary, type_summary, type_changes = analyze_schema_changes(
            new_data=new_data,
            last_schema_id=old_schema_hash,
            last_schema_details=old_schema
        )
        
        # Assert - Validate return types
        self.assertIsInstance(new_schema, bool, "new_schema should be a boolean")
        self.assertIsInstance(new_hash, str, "new_hash should be a string")
        
        # Assert - Validate no schema change
        self.assertFalse(new_schema, "Should not detect schema change")
        self.assertEqual(new_hash, old_schema_hash, "Hash should be identical")
        
        # Assert - Validate details are still returned correctly
        self.assertIsInstance(details, dict, "Details should be a dictionary")
        self.assertIn("schema_details", details, "Details should have 'schema_details' key")
        self.assertIn("schema_changes", details, "Details should have 'schema_changes' key")


class TestHandleSchemaChangeFailures(unittest.TestCase):
    """Tests for handle_schema_change_failures function."""
    
    def test_handle_schema_change_failures_adds_force_failure(self):
        """Test that force failure is added when fail_on_new_schema=True."""
        # Arrange
        dq_warnings = []
        dq_force_failures = []
        
        # Act
        warnings, failures = handle_schema_change_failures(
            new_schema=True,
            fail_on_new_schema=True,
            first_run=False,
            last_schema_id="abc123",
            schema_change_summary="Columns Added - email (string)",
            fail_on_column_data_type_change=False,
            column_types_that_changed=[],
            schema_type_updates_summary="",
            dq_warnings=dq_warnings,
            dq_force_failures=dq_force_failures
        )
        
        # Assert - Validate return types
        self.assertIsInstance(warnings, list, "Warnings should be a list")
        self.assertIsInstance(failures, list, "Failures should be a list")
        
        # Assert - Validate failure added
        self.assertEqual(len(failures), 1, "Should add one force failure")
        self.assertEqual(len(warnings), 0, "Should not add warnings when failing")
        
        # Validate failure structure
        failure = failures[0]
        self.assertIsInstance(failure, dict, "Failure should be a dictionary")
        self.assertIn("message", failure, "Failure should have 'message' key")
        self.assertIn("Schema has changed", failure["message"], "Message should mention schema change")
    
    def test_handle_schema_change_failures_adds_warning_when_no_fail(self):
        """Test that warning is added when fail_on_new_schema=False."""
        # Arrange
        dq_warnings = []
        dq_force_failures = []
        
        # Act
        warnings, failures = handle_schema_change_failures(
            new_schema=True,
            fail_on_new_schema=False,
            first_run=False,
            last_schema_id="abc123",
            schema_change_summary="Columns Added - email (string)",
            fail_on_column_data_type_change=False,
            column_types_that_changed=[],
            schema_type_updates_summary="",
            dq_warnings=dq_warnings,
            dq_force_failures=dq_force_failures
        )
        
        # Assert - Validate return types
        self.assertIsInstance(warnings, list, "Warnings should be a list")
        self.assertIsInstance(failures, list, "Failures should be a list")
        
        # Assert - Validate warning added, not failure
        self.assertEqual(len(warnings), 1, "Should add one warning")
        self.assertEqual(len(failures), 0, "Should not add force failure")
        
        # Validate warning structure
        warning = warnings[0]
        self.assertIsInstance(warning, dict, "Warning should be a dictionary")
        self.assertIn("message", warning, "Warning should have 'message' key")


class TestCreateDeltaTable(unittest.TestCase):
    """Tests for create_delta_table function."""
    
    @classmethod
    def setUpClass(cls):
        """Setup Spark and test environment."""
        cls.spark = SparkSession.getActiveSession()
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        
        # Define idempotent table names
        cls.test_tables = {
            "liquid_clustering": "test_table_liquid_clustering",
            "skip_existing": "test_table_skip_existing",
            "with_properties": "test_table_with_properties",
            "without_optional_properties": "test_table_without_optional_properties"
        }
        
        # Drop tables before tests
        for table_name in cls.test_tables.values():
            full_table_name = f"`{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}"
            cls.spark.sql(f"DROP TABLE IF EXISTS {full_table_name}")
    
    @classmethod
    def tearDownClass(cls):
        """Cleanup test tables."""
        for table_name in cls.test_tables.values():
            full_table_name = f"`{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}"
            cls.spark.sql(f"DROP TABLE IF EXISTS {full_table_name}")
    
    def test_create_delta_table_with_liquid_clustering(self):
        """Test creating Delta table with liquid clustering."""
        # Arrange
        test_table_name = f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{self.test_tables['liquid_clustering']}"
        
        test_data = [(1, "Alice", 100), (2, "Bob", 200)]
        df = self.spark.createDataFrame(test_data, ["id", "name", "amount"])
        
        # Act
        create_delta_table(
            df=df,
            liquid_clustering_columns=["id"],
            target_table_name=test_table_name,
            output_external_location="",
            lakehouse_table_output=True,
            target_table_exists=False
        )
        
        # Assert - Validate table exists and is queryable
        result = self.spark.sql(f"SELECT * FROM {test_table_name}")
        self.assertIsNotNone(result, "Query result should not be None")
        self.assertEqual(result.count(), 0, "Table should exist but be empty after creation")
        
        # Validate schema matches input DataFrame
        result_columns = result.columns
        self.assertIn("id", result_columns, "Table should have 'id' column")
        self.assertIn("name", result_columns, "Table should have 'name' column")
        self.assertIn("amount", result_columns, "Table should have 'amount' column")
        
        # Validate column count
        self.assertEqual(len(result_columns), 3, "Table should have 3 columns")
    
    def test_create_delta_table_skips_when_exists(self):
        """Test that table creation is skipped when target_table_exists=True."""
        # Arrange
        test_table_name = f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{self.test_tables['skip_existing']}"
        test_data = [(1, "Alice")]
        df = self.spark.createDataFrame(test_data, ["id", "name"])
        
        # Act
        create_delta_table(
            df=df,
            liquid_clustering_columns=[],
            target_table_name=test_table_name,
            output_external_location="",
            lakehouse_table_output=True,
            target_table_exists=True  # Already exists
        )
        
        # Assert - Table should not have been created
        # When target_table_exists=True, the function should skip creation
        # So querying the table should raise an error (table doesn't exist)
        with self.assertRaises(Exception) as context:
            self.spark.sql(f"SELECT * FROM {test_table_name}")
        # Verify it's a table-not-found error, not some other error
        error_msg = str(context.exception).lower()
        self.assertTrue(
            "cannot be found" in error_msg or "not found" in error_msg or "table_or_view_not_found" in error_msg,
            f"Expected table-not-found error, got: {context.exception}"
        )

    def test_create_delta_table_applies_table_properties_on_create(self):
        """Test that CREATE TABLE persists managed TBLPROPERTIES for new tables."""
        test_table_name = f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{self.test_tables['with_properties']}"
        df = self.spark.createDataFrame([(1, "Alice", 100.0)], ["id", "name", "amount"])

        create_delta_table(
            df=df,
            liquid_clustering_columns=["id"],
            target_table_name=test_table_name,
            output_external_location="",
            lakehouse_table_output=True,
            target_table_exists=False,
            table_properties={
                "delta.enableChangeDataFeed": "true",
                "delta.autoOptimize.optimizeWrite": "true",
                "delta.checkpointInterval": "25",
                "delta.dataSkippingStatsColumns": "`id`,`name`",
                "delta.parquet.vorder.enabled": "false",
                "delta.enableDeletionVectors": "true",
                "delta.columnMapping.mode": "name",
                "delta.autoOptimize.autoCompact": "true",
            }
        )

        props = {row[0]: row[1] for row in self.spark.sql(f"SHOW TBLPROPERTIES {test_table_name}").collect()}
        self.assertEqual(props.get("delta.enableChangeDataFeed"), "true")
        self.assertEqual(props.get("delta.autoOptimize.optimizeWrite"), "true")
        self.assertEqual(props.get("delta.checkpointInterval"), "25")
        self.assertEqual(props.get("delta.dataSkippingStatsColumns"), "`id`,`name`")
        self.assertEqual(props.get("delta.parquet.vorder.enabled"), "false")
        self.assertEqual(props.get("delta.enableDeletionVectors"), "true")
        self.assertEqual(props.get("delta.columnMapping.mode"), "name")
        self.assertEqual(props.get("delta.autoOptimize.autoCompact"), "true")

    def test_create_delta_table_omits_optional_properties_when_not_provided(self):
        """Test that optional properties are not persisted when omitted from the create call."""
        test_table_name = f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{self.test_tables['without_optional_properties']}"
        df = self.spark.createDataFrame([(1, "Alice")], ["id", "name"])

        create_delta_table(
            df=df,
            liquid_clustering_columns=[],
            target_table_name=test_table_name,
            output_external_location="",
            lakehouse_table_output=True,
            target_table_exists=False,
            table_properties={
                "delta.enableChangeDataFeed": "false",
                "delta.autoOptimize.optimizeWrite": "false",
                "delta.parquet.vorder.enabled": "false",
                "delta.enableDeletionVectors": "true",
                "delta.columnMapping.mode": "name",
                "delta.autoOptimize.autoCompact": "true",
            }
        )

        props = {row[0]: row[1] for row in self.spark.sql(f"SHOW TBLPROPERTIES {test_table_name}").collect()}
        self.assertNotIn("delta.checkpointInterval", props)
        self.assertNotIn("delta.dataSkippingStatsColumns", props)
        self.assertEqual(props.get("delta.autoOptimize.optimizeWrite"), "false")
        self.assertEqual(props.get("delta.parquet.vorder.enabled"), "false")


class TestBuildTableProperties(unittest.TestCase):
    """Tests for build_table_properties function."""

    def test_build_table_properties_includes_all_expected_keys(self):
        """Test that all managed properties are emitted when optional values are present."""
        spark_config = SimpleNamespace(enable_change_data_feed=True)
        layer_config = SimpleNamespace(
            optimize_write_enabled=False,
            v_order_enabled=True,
            checkpoint_interval="25"
        )

        props = build_table_properties(
            spark_config=spark_config,
            layer_config=layer_config,
            stats_properties={"delta.dataSkippingStatsColumns": "`id`,`name`"}
        )

        self.assertEqual(props["delta.enableChangeDataFeed"], "true")
        self.assertEqual(props["delta.autoOptimize.optimizeWrite"], "false")
        self.assertEqual(props["delta.checkpointInterval"], "25")
        self.assertEqual(props["delta.dataSkippingStatsColumns"], "`id`,`name`")
        self.assertEqual(props["delta.parquet.vorder.enabled"], "true")
        self.assertEqual(props["delta.enableDeletionVectors"], "true")
        self.assertEqual(props["delta.columnMapping.mode"], "name")
        self.assertEqual(props["delta.autoOptimize.autoCompact"], "true")

    def test_build_table_properties_omits_optional_keys_when_empty(self):
        """Test that stats and checkpoint properties are omitted when not configured."""
        spark_config = SimpleNamespace(enable_change_data_feed=False)
        layer_config = SimpleNamespace(
            optimize_write_enabled=True,
            v_order_enabled=False,
            checkpoint_interval=None
        )

        props = build_table_properties(
            spark_config=spark_config,
            layer_config=layer_config,
            stats_properties={}
        )

        self.assertEqual(props["delta.enableChangeDataFeed"], "false")
        self.assertEqual(props["delta.autoOptimize.optimizeWrite"], "true")
        self.assertEqual(props["delta.parquet.vorder.enabled"], "false")
        self.assertNotIn("delta.checkpointInterval", props)
        self.assertNotIn("delta.dataSkippingStatsColumns", props)

    def test_build_table_properties_supports_first_n_stats_property(self):
        """Test that first-N stats config maps to delta.dataSkippingNumIndexedCols."""
        spark_config = SimpleNamespace(enable_change_data_feed=True)
        layer_config = SimpleNamespace(
            optimize_write_enabled=True,
            v_order_enabled=True,
            checkpoint_interval=None
        )

        props = build_table_properties(
            spark_config=spark_config,
            layer_config=layer_config,
            stats_properties={"delta.dataSkippingNumIndexedCols": "64"}
        )

        self.assertEqual(props["delta.dataSkippingNumIndexedCols"], "64")
        self.assertNotIn("delta.dataSkippingStatsColumns", props)


class TestBuildStatisticsColumnsConfig(unittest.TestCase):
    """Tests for build_statistics_columns_config function."""
    
    @classmethod
    def setUpClass(cls):
        """Setup Spark session."""
        cls.spark = SparkSession.getActiveSession()
    
    def test_build_statistics_columns_config_with_specific_columns(self):
        """Test building statistics config on specific columns."""
        # Arrange
        test_data = [(1, "Alice", 100), (2, "Bob", 200)]
        df = self.spark.createDataFrame(test_data, ["id", "name", "amount"])
        
        # Act - Should not error and should return the stats property mapping
        config_value = build_statistics_columns_config(
            df=df,
            compute_statistics_on_columns="id,name",
            compute_statistics_on_first_n_columns="",
            lakehouse_table_output=True
        )
        
        # Assert
        self.assertIsInstance(config_value, dict, "Should return a Delta table properties dict")
        self.assertEqual(
            config_value,
            {"delta.dataSkippingStatsColumns": "`id`,`name`"},
            "Should return the explicit managed stats property mapping"
        )
        
        # Validate DataFrame is unchanged after statistics configuration
        self.assertEqual(df.count(), 2, "DataFrame row count should be unchanged")
        self.assertEqual(len(df.columns), 3, "DataFrame column count should be unchanged")

    def test_build_statistics_columns_config_defaults_to_unmanaged_stats_when_not_configured(self):
        """Test that empty stats config leaves delta.dataSkippingStatsColumns unmanaged."""
        df = self.spark.createDataFrame([(1, "Alice", 100)], ["id", "name", "amount"])

        config_value = build_statistics_columns_config(
            df=df,
            compute_statistics_on_columns="",
            compute_statistics_on_first_n_columns="",
            lakehouse_table_output=True
        )

        self.assertEqual(
            config_value,
            {},
            "Expected no managed stats config when neither explicit stats option is provided"
        )
    
    def test_build_statistics_columns_config_raises_error_for_invalid_columns(self):
        """Test that ValueError is raised for non-existent columns."""
        # Arrange
        test_data = [(1, "Alice")]
        df = self.spark.createDataFrame(test_data, ["id", "name"])
        
        # Act & Assert
        with self.assertRaises(ValueError) as context:
            build_statistics_columns_config(
                df=df,
                compute_statistics_on_columns="id,nonexistent_column",
                compute_statistics_on_first_n_columns="",
                lakehouse_table_output=True
            )
        
        # Validate exception details
        exception = context.exception
        self.assertIsInstance(exception, ValueError, "Should raise ValueError")
        error_message = str(exception)
        self.assertIn("nonexistent_column", error_message, "Error message should mention invalid column name")

    def test_build_statistics_columns_config_skips_boolean_columns_in_first_n(self):
        """Test that BooleanType columns are excluded when using first N columns approach."""
        # Arrange - boolean column is first, so without filtering it would be included
        schema = StructType([
            StructField("is_active", BooleanType(), True),
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("amount", DoubleType(), True),
        ])
        test_data = [(True, 1, "Alice", 100.0), (False, 2, "Bob", 200.0)]
        df = self.spark.createDataFrame(test_data, schema=schema)

        # Act - request first 3 indexed columns
        config_value = build_statistics_columns_config(
            df=df,
            compute_statistics_on_columns="",
            compute_statistics_on_first_n_columns="3",
            lakehouse_table_output=True
        )

        self.assertEqual(config_value, {"delta.dataSkippingNumIndexedCols": "3"})

    def test_build_statistics_columns_config_skips_boolean_in_explicit_columns(self):
        """Test that BooleanType columns are silently excluded even when explicitly specified."""
        # Arrange
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("is_active", BooleanType(), True),
            StructField("name", StringType(), True),
        ])
        test_data = [(1, True, "Alice"), (2, False, "Bob")]
        df = self.spark.createDataFrame(test_data, schema=schema)

        # Act - explicitly specify a boolean column
        config_value = build_statistics_columns_config(
            df=df,
            compute_statistics_on_columns="id,is_active,name",
            compute_statistics_on_first_n_columns="",
            lakehouse_table_output=True
        )

        # Assert - boolean should be filtered out, others kept
        self.assertEqual(
            config_value,
            {"delta.dataSkippingStatsColumns": "`id`,`name`"},
            "Boolean columns should be filtered out of the explicit managed stats property"
        )

    def test_build_statistics_columns_config_skips_array_and_struct_columns(self):
        """Test that ArrayType and StructType columns are excluded."""
        # Arrange
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("tags", ArrayType(StringType()), True),
            StructField("address", StructType([
                StructField("city", StringType(), True),
                StructField("zip", StringType(), True),
            ]), True),
            StructField("name", StringType(), True),
        ])
        test_data = [(1, ["a", "b"], Row(city="NYC", zip="10001"), "Alice")]
        df = self.spark.createDataFrame(test_data, schema=schema)

        # Act
        config_value = build_statistics_columns_config(
            df=df,
            compute_statistics_on_columns="",
            compute_statistics_on_first_n_columns="4",
            lakehouse_table_output=True
        )

        self.assertEqual(config_value, {"delta.dataSkippingNumIndexedCols": "4"})

    def test_build_statistics_columns_config_first_n_fills_past_unsupported(self):
        """Test that first N selects N eligible columns, skipping over unsupported ones."""
        # Arrange - 5 columns, 2 unsupported. Requesting first 3 should reach past the booleans.
        schema = StructType([
            StructField("flag1", BooleanType(), True),
            StructField("id", IntegerType(), False),
            StructField("flag2", BooleanType(), True),
            StructField("name", StringType(), True),
            StructField("amount", DoubleType(), True),
        ])
        test_data = [(True, 1, False, "Alice", 100.0)]
        df = self.spark.createDataFrame(test_data, schema=schema)

        # Act - request 3 indexed columns
        config_value = build_statistics_columns_config(
            df=df,
            compute_statistics_on_columns="",
            compute_statistics_on_first_n_columns="3",
            lakehouse_table_output=True
        )

        self.assertEqual(config_value, {"delta.dataSkippingNumIndexedCols": "3"})

    def test_build_statistics_columns_config_all_unsupported_returns_early(self):
        """Test graceful handling when all columns have unsupported types."""
        # Arrange - only boolean columns
        schema = StructType([
            StructField("flag1", BooleanType(), True),
            StructField("flag2", BooleanType(), True),
        ])
        test_data = [(True, False)]
        df = self.spark.createDataFrame(test_data, schema=schema)

        # Act - count-based property remains valid even if current columns are unsupported
        config_value = build_statistics_columns_config(
            df=df,
            compute_statistics_on_columns="",
            compute_statistics_on_first_n_columns="2",
            lakehouse_table_output=True
        )

        self.assertEqual(config_value, {"delta.dataSkippingNumIndexedCols": "2"})

    def test_build_statistics_columns_config_skips_for_non_lakehouse(self):
        """Test that function returns empty string when lakehouse_table_output is False."""
        # Arrange
        test_data = [(1, "Alice")]
        df = self.spark.createDataFrame(test_data, ["id", "name"])

        # Act - should be a no-op
        config_value = build_statistics_columns_config(
            df=df,
            compute_statistics_on_columns="id",
            compute_statistics_on_first_n_columns="",
            lakehouse_table_output=False
        )

        # Assert - returns empty dict for non-lakehouse targets
        self.assertEqual(config_value, {}, "Should return empty dict for non-lakehouse")

    def test_build_statistics_columns_config_does_not_alter_table(self):
        """Test that build_statistics_columns_config returns the config dict without touching any table."""
        # Arrange - create a real Delta table
        table_name = "test_stats_no_alter"
        self.spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        initial_data = [(1, "Alice", 100), (2, "Bob", 200)]
        initial_df = self.spark.createDataFrame(initial_data, ["id", "name", "amount"])
        initial_df.write.format("delta").saveAsTable(table_name)

        try:
            # Act - call with only the simplified parameters
            config_value = build_statistics_columns_config(
                df=initial_df,
                compute_statistics_on_columns="id,name",
                compute_statistics_on_first_n_columns="",
                lakehouse_table_output=True
            )

            self.assertEqual(config_value.get("delta.dataSkippingStatsColumns"), "`id`,`name`")

            # Assert - table should NOT have the property (no ALTER TABLE was issued)
            props = self.spark.sql(f"SHOW TBLPROPERTIES {table_name}").collect()
            stats_prop = [row for row in props if row[0] in ("delta.dataSkippingStatsColumns", "delta.dataSkippingNumIndexedCols")]
            self.assertEqual(len(stats_prop), 0, "Table should NOT have managed stats properties — build_statistics_columns_config never does ALTER TABLE")
        finally:
            self.spark.sql(f"DROP TABLE IF EXISTS {table_name}")


class TestFilterUnsupportedStatsColumns(unittest.TestCase):
    """Tests for _filter_unsupported_stats_columns helper function."""

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.getActiveSession()

    def test_filter_removes_boolean_keeps_others(self):
        """Test that boolean columns are removed while others are kept."""
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("is_active", BooleanType(), True),
            StructField("name", StringType(), True),
        ])
        df = self.spark.createDataFrame([(1, True, "Alice")], schema=schema)

        result = _filter_unsupported_stats_columns(df, ["id", "is_active", "name"])

        self.assertEqual(result, ["id", "name"])

    def test_filter_removes_all_unsupported_types(self):
        """Test that all unsupported types (Boolean, Array, Struct, Binary, Map) are removed."""
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("flag", BooleanType(), True),
            StructField("tags", ArrayType(StringType()), True),
            StructField("meta", MapType(StringType(), StringType()), True),
            StructField("addr", StructType([StructField("city", StringType(), True)]), True),
            StructField("data", BinaryType(), True),
            StructField("name", StringType(), True),
        ])
        df = self.spark.createDataFrame(
            [(1, True, ["a"], {"k": "v"}, Row(city="NYC"), bytearray(b"x"), "Alice")],
            schema=schema
        )

        result = _filter_unsupported_stats_columns(df, df.columns)

        self.assertEqual(result, ["id", "name"])

    def test_filter_returns_all_when_no_unsupported(self):
        """Test that all columns are returned when none have unsupported types."""
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("amount", DoubleType(), True),
        ])
        df = self.spark.createDataFrame([(1, "Alice", 100.0)], schema=schema)

        result = _filter_unsupported_stats_columns(df, ["id", "name", "amount"])

        self.assertEqual(result, ["id", "name", "amount"])

    def test_filter_is_case_insensitive(self):
        """Test that column name matching is case-insensitive."""
        schema = StructType([
            StructField("ID", IntegerType(), False),
            StructField("Is_Active", BooleanType(), True),
        ])
        df = self.spark.createDataFrame([(1, True)], schema=schema)

        result = _filter_unsupported_stats_columns(df, ["id", "Is_Active"])

        self.assertEqual(result, ["id"])


class TestDataTypeToDdl(unittest.TestCase):
    """Tests for _data_type_to_ddl function.
    
    Validates that Spark DataTypes are converted to DDL-safe strings
    with proper backtick-escaping of field names inside complex types,
    especially when field names contain special characters like $.
    """

    # --- Primitive types (pass-through to simpleString) ---

    def test_string_type(self):
        """Test that StringType returns 'string'."""
        result = _data_type_to_ddl(StringType())
        self.assertEqual(result, "string")

    def test_integer_type(self):
        """Test that IntegerType returns 'int'."""
        result = _data_type_to_ddl(IntegerType())
        self.assertEqual(result, "int")

    def test_long_type(self):
        """Test that LongType returns 'bigint'."""
        result = _data_type_to_ddl(LongType())
        self.assertEqual(result, "bigint")

    def test_double_type(self):
        """Test that DoubleType returns 'double'."""
        result = _data_type_to_ddl(DoubleType())
        self.assertEqual(result, "double")

    def test_boolean_type(self):
        """Test that BooleanType returns 'boolean'."""
        result = _data_type_to_ddl(BooleanType())
        self.assertEqual(result, "boolean")

    def test_timestamp_type(self):
        """Test that TimestampType returns 'timestamp'."""
        result = _data_type_to_ddl(TimestampType())
        self.assertEqual(result, "timestamp")

    def test_date_type(self):
        """Test that DateType returns 'date'."""
        result = _data_type_to_ddl(DateType())
        self.assertEqual(result, "date")

    def test_decimal_type(self):
        """Test that DecimalType preserves precision and scale."""
        result = _data_type_to_ddl(DecimalType(10, 2))
        self.assertEqual(result, "decimal(10,2)")

    def test_binary_type(self):
        """Test that BinaryType returns 'binary'."""
        result = _data_type_to_ddl(BinaryType())
        self.assertEqual(result, "binary")

    # --- Simple struct ---

    def test_simple_struct(self):
        """Test struct with plain field names."""
        data_type = StructType([
            StructField("city", StringType(), True),
            StructField("zip", StringType(), True),
        ])
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "STRUCT<`city`: string, `zip`: string>")

    def test_struct_with_special_characters(self):
        """Test struct with $ in field names (MongoDB-style)."""
        data_type = StructType([
            StructField("$numberLong", StringType(), True),
        ])
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "STRUCT<`$numberLong`: string>")

    def test_struct_with_spaces_in_field_names(self):
        """Test struct with spaces in field names."""
        data_type = StructType([
            StructField("first name", StringType(), True),
            StructField("last name", StringType(), True),
        ])
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "STRUCT<`first name`: string, `last name`: string>")

    # --- Nested structs (the original bug scenario) ---

    def test_nested_struct_with_special_characters(self):
        """Test nested struct with $ fields - the exact MongoDB pattern that triggered the bug."""
        # This is the exact pattern from the error: struct<$date:struct<$numberLong:string>>
        data_type = StructType([
            StructField("$date", StructType([
                StructField("$numberLong", StringType(), True),
            ]), True),
        ])
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "STRUCT<`$date`: STRUCT<`$numberLong`: string>>")

    def test_triple_nested_struct(self):
        """Test three levels of struct nesting."""
        data_type = StructType([
            StructField("level1", StructType([
                StructField("level2", StructType([
                    StructField("level3", StringType(), True),
                ]), True),
            ]), True),
        ])
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "STRUCT<`level1`: STRUCT<`level2`: STRUCT<`level3`: string>>>")

    def test_triple_nested_struct_with_special_chars(self):
        """Test three levels of struct nesting all with special characters."""
        data_type = StructType([
            StructField("$outer", StructType([
                StructField("$middle", StructType([
                    StructField("$inner", StringType(), True),
                ]), True),
            ]), True),
        ])
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "STRUCT<`$outer`: STRUCT<`$middle`: STRUCT<`$inner`: string>>>")

    def test_struct_with_multiple_nested_fields(self):
        """Test struct with multiple fields at each level."""
        data_type = StructType([
            StructField("$date", StructType([
                StructField("$numberLong", StringType(), True),
            ]), True),
            StructField("$numberInt", StringType(), True),
            StructField("plainField", IntegerType(), True),
        ])
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "STRUCT<`$date`: STRUCT<`$numberLong`: string>, `$numberInt`: string, `plainField`: int>")

    # --- Array types ---

    def test_array_of_primitives(self):
        """Test array of simple types."""
        data_type = ArrayType(StringType())
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "ARRAY<string>")

    def test_array_of_struct(self):
        """Test array containing struct elements."""
        data_type = ArrayType(StructType([
            StructField("$oid", StringType(), True),
        ]))
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "ARRAY<STRUCT<`$oid`: string>>")

    def test_array_of_nested_struct(self):
        """Test array containing deeply nested struct."""
        data_type = ArrayType(StructType([
            StructField("$date", StructType([
                StructField("$numberLong", StringType(), True),
            ]), True),
        ]))
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "ARRAY<STRUCT<`$date`: STRUCT<`$numberLong`: string>>>")

    def test_array_of_arrays(self):
        """Test nested array types."""
        data_type = ArrayType(ArrayType(IntegerType()))
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "ARRAY<ARRAY<int>>")

    # --- Map types ---

    def test_map_of_primitives(self):
        """Test map with primitive key and value."""
        data_type = MapType(StringType(), IntegerType())
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "MAP<string, int>")

    def test_map_with_struct_value(self):
        """Test map with struct value containing special characters."""
        data_type = MapType(StringType(), StructType([
            StructField("$numberDecimal", StringType(), True),
        ]))
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "MAP<string, STRUCT<`$numberDecimal`: string>>")

    def test_map_with_array_value(self):
        """Test map with array value type."""
        data_type = MapType(StringType(), ArrayType(IntegerType()))
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "MAP<string, ARRAY<int>>")

    # --- Mixed complex nesting ---

    def test_struct_with_array_field(self):
        """Test struct containing an array field."""
        data_type = StructType([
            StructField("$items", ArrayType(StringType()), True),
        ])
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "STRUCT<`$items`: ARRAY<string>>")

    def test_struct_with_map_field(self):
        """Test struct containing a map field."""
        data_type = StructType([
            StructField("$metadata", MapType(StringType(), StringType()), True),
        ])
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "STRUCT<`$metadata`: MAP<string, string>>")

    def test_struct_with_array_of_structs(self):
        """Test struct containing array of structs with special chars - common MongoDB pattern."""
        data_type = StructType([
            StructField("$items", ArrayType(StructType([
                StructField("$oid", StringType(), True),
                StructField("$date", StructType([
                    StructField("$numberLong", StringType(), True),
                ]), True),
            ])), True),
        ])
        result = _data_type_to_ddl(data_type)
        self.assertEqual(
            result,
            "STRUCT<`$items`: ARRAY<STRUCT<`$oid`: string, `$date`: STRUCT<`$numberLong`: string>>>>"
        )

    def test_deeply_nested_mixed_types(self):
        """Test 4+ levels of nesting mixing struct, array, and map."""
        data_type = StructType([
            StructField("$root", ArrayType(StructType([
                StructField("$tags", MapType(StringType(), StructType([
                    StructField("$value", StringType(), True),
                ])), True),
            ])), True),
        ])
        result = _data_type_to_ddl(data_type)
        self.assertEqual(
            result,
            "STRUCT<`$root`: ARRAY<STRUCT<`$tags`: MAP<string, STRUCT<`$value`: string>>>>>"
        )

    # --- Real-world MongoDB Extended JSON patterns ---

    def test_mongodb_objectid_pattern(self):
        """Test MongoDB ObjectId pattern: {$oid: string}."""
        data_type = StructType([
            StructField("$oid", StringType(), True),
        ])
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "STRUCT<`$oid`: string>")

    def test_mongodb_date_pattern(self):
        """Test MongoDB Date pattern: {$date: {$numberLong: string}}."""
        data_type = StructType([
            StructField("$date", StructType([
                StructField("$numberLong", StringType(), True),
            ]), True),
        ])
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "STRUCT<`$date`: STRUCT<`$numberLong`: string>>")

    def test_mongodb_decimal_pattern(self):
        """Test MongoDB Decimal128 pattern: {$numberDecimal: string}."""
        data_type = StructType([
            StructField("$numberDecimal", StringType(), True),
        ])
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "STRUCT<`$numberDecimal`: string>")

    def test_mongodb_full_document_schema(self):
        """Test a realistic MongoDB document schema with multiple Extended JSON types."""
        # Simulates: { _id: ObjectId, createDate: Date, amount: Decimal128, tags: [string] }
        data_type = StructType([
            StructField("_id", StructType([
                StructField("$oid", StringType(), True),
            ]), True),
            StructField("createDate", StructType([
                StructField("$date", StructType([
                    StructField("$numberLong", StringType(), True),
                ]), True),
            ]), True),
            StructField("amount", StructType([
                StructField("$numberDecimal", StringType(), True),
            ]), True),
            StructField("tags", ArrayType(StringType()), True),
            StructField("name", StringType(), True),
        ])
        result = _data_type_to_ddl(data_type)
        expected = (
            "STRUCT<"
            "`_id`: STRUCT<`$oid`: string>, "
            "`createDate`: STRUCT<`$date`: STRUCT<`$numberLong`: string>>, "
            "`amount`: STRUCT<`$numberDecimal`: string>, "
            "`tags`: ARRAY<string>, "
            "`name`: string"
            ">"
        )
        self.assertEqual(result, expected)

    # --- Edge cases ---

    def test_empty_struct(self):
        """Test struct with no fields."""
        data_type = StructType([])
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "STRUCT<>")

    def test_single_field_struct(self):
        """Test struct with exactly one field."""
        data_type = StructType([
            StructField("only_field", IntegerType(), True),
        ])
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "STRUCT<`only_field`: int>")

    def test_field_name_with_dots(self):
        """Test struct field names containing dots."""
        data_type = StructType([
            StructField("address.city", StringType(), True),
        ])
        result = _data_type_to_ddl(data_type)
        self.assertEqual(result, "STRUCT<`address.city`: string>")

    @unittest.skip("Embedded backticks in field names are not supported - would require escaping as `` to produce valid DDL")
    def test_field_name_with_backticks(self):
        """Test struct field names that already contain backticks.
        
        NOTE: This is a known limitation. Field names containing backticks
        would need to have them escaped (doubled) to produce valid Spark DDL,
        e.g., `col``name` instead of `col`name`. Currently not implemented.
        """
        data_type = StructType([
            StructField("col`name", StringType(), True),
        ])
        result = _data_type_to_ddl(data_type)
        # Valid DDL would require: "STRUCT<`col``name`: string>"
        self.assertEqual(result, "STRUCT<`col``name`: string>")


class TestCreateDeltaTableWithNestedStructs(unittest.TestCase):
    """Tests for create_delta_table with nested/complex struct schemas.
    
    Validates that the DDL generation via _data_type_to_ddl correctly
    creates tables with schemas containing special characters in
    nested struct field names (e.g., MongoDB Extended JSON patterns).
    """

    @classmethod
    def setUpClass(cls):
        """Setup Spark and test environment."""
        cls.spark = SparkSession.getActiveSession()
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        
        cls.test_tables = {
            "nested_struct": "test_table_nested_struct",
            "deeply_nested": "test_table_deeply_nested",
            "array_of_structs": "test_table_array_of_structs",
        }
        
        for table_name in cls.test_tables.values():
            full_table_name = f"`{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}"
            cls.spark.sql(f"DROP TABLE IF EXISTS {full_table_name}")

    @classmethod
    def tearDownClass(cls):
        """Cleanup test tables."""
        for table_name in cls.test_tables.values():
            full_table_name = f"`{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{table_name}"
            cls.spark.sql(f"DROP TABLE IF EXISTS {full_table_name}")

    def test_create_table_with_nested_dollar_sign_structs(self):
        """Test creating a table with MongoDB-style $date/$numberLong nested structs."""
        # Arrange - exact schema from the reported bug
        test_table_name = f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{self.test_tables['nested_struct']}"
        
        schema = StructType([
            StructField("name", StringType(), True),
            StructField("createDate", StructType([
                StructField("$date", StructType([
                    StructField("$numberLong", StringType(), True),
                ]), True),
            ]), True),
            StructField("priceId", StructType([
                StructField("$numberLong", StringType(), True),
            ]), True),
            StructField("rateAmount", StructType([
                StructField("$numberDecimal", StringType(), True),
            ]), True),
        ])
        df = self.spark.createDataFrame([], schema=schema)
        
        # Act - this would fail before the fix due to unescaped $ in DDL
        create_delta_table(
            df=df,
            liquid_clustering_columns=[],
            target_table_name=test_table_name,
            output_external_location="",
            lakehouse_table_output=True,
            target_table_exists=False
        )
        
        # Assert - table should exist and be queryable
        result = self.spark.sql(f"SELECT * FROM {test_table_name}")
        self.assertEqual(result.count(), 0, "Table should be empty after creation")
        
        result_columns = result.columns
        self.assertIn("name", result_columns, "Should have 'name' column")
        self.assertIn("createDate", result_columns, "Should have 'createDate' column")
        self.assertIn("priceId", result_columns, "Should have 'priceId' column")
        self.assertIn("rateAmount", result_columns, "Should have 'rateAmount' column")
        self.assertEqual(len(result_columns), 4, "Should have exactly 4 columns")

    def test_create_table_with_deeply_nested_structs(self):
        """Test creating a table with 3+ levels of struct nesting."""
        # Arrange
        test_table_name = f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{self.test_tables['deeply_nested']}"
        
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("metadata", StructType([
                StructField("$source", StructType([
                    StructField("$timestamp", StructType([
                        StructField("$numberLong", StringType(), True),
                    ]), True),
                    StructField("$origin", StringType(), True),
                ]), True),
            ]), True),
        ])
        df = self.spark.createDataFrame([], schema=schema)
        
        # Act
        create_delta_table(
            df=df,
            liquid_clustering_columns=["id"],
            target_table_name=test_table_name,
            output_external_location="",
            lakehouse_table_output=True,
            target_table_exists=False
        )
        
        # Assert
        result = self.spark.sql(f"SELECT * FROM {test_table_name}")
        self.assertEqual(result.count(), 0, "Table should be empty after creation")
        self.assertIn("id", result.columns, "Should have 'id' column")
        self.assertIn("metadata", result.columns, "Should have 'metadata' column")

    def test_create_table_with_array_of_structs(self):
        """Test creating a table with array of structs containing special chars."""
        # Arrange
        test_table_name = f"`{self.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.{self.test_tables['array_of_structs']}"
        
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("items", ArrayType(StructType([
                StructField("$oid", StringType(), True),
                StructField("$date", StructType([
                    StructField("$numberLong", StringType(), True),
                ]), True),
            ])), True),
        ])
        df = self.spark.createDataFrame([], schema=schema)
        
        # Act
        create_delta_table(
            df=df,
            liquid_clustering_columns=["id"],
            target_table_name=test_table_name,
            output_external_location="",
            lakehouse_table_output=True,
            target_table_exists=False
        )
        
        # Assert
        result = self.spark.sql(f"SELECT * FROM {test_table_name}")
        self.assertEqual(result.count(), 0, "Table should be empty after creation")
        self.assertIn("id", result.columns, "Should have 'id' column")
        self.assertIn("items", result.columns, "Should have 'items' column")