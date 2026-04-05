"""
Consolidated Unit Tests for Configuration Parsing in NB_helper_functions_3.

This module contains comprehensive unit tests for all configuration parsing functions
in NB_helper_functions_3.Notebook. The tests are designed to run in Microsoft Fabric
notebooks after importing the helper functions.

CONFIGURATION PARSING FUNCTION TESTS COVERED:
=============================================

1. TestParseJsonMetadata - Tests for JSON parsing:
   - parse_json_metadata: Orchestration metadata, primary config, advanced config
   - JSON validation and error handling
   - Empty and malformed JSON handling
   - Complex nested JSON structures

2. TestCleanAdvancedConfig - Tests for advanced config cleaning:
   - clean_advanced_config: Remove NoData placeholder rows
   - Empty config handling
   - Missing key handling

3. TestNormalizeSchemaDetails - Tests for schema normalization:
   - normalize_schema_details: Convert NoData placeholders to empty dicts
   - Valid schema preservation
   - Edge case handling

4. TestExtractSchemaTrackingInfo - Tests for schema tracking:
   - extract_schema_tracking_info: Extract schema ID and details
   - Complex data type handling
   - Empty schema handling

5. TestParseSourceConfiguration - Tests for source configuration:
   - parse_source_configuration: Connection details, query specs, file paths
   - Watermark handling and source type detection
   - Custom ingestion function configuration
   - External Delta table location

6. TestParseTargetConfiguration - Tests for target configuration:
   - parse_target_configuration: Workspace, lakehouse, table settings
   - External location handling
   - Merge type and liquid clustering configuration
   - Quarantine table configuration

7. TestParseWatermarkConfiguration - Tests for watermark/incremental processing:
   - parse_watermark_configuration: Watermark column and data type handling
   - Merge type determination
   - Batch processing configuration
   - Soft delete configuration

8. TestParseAdvancedProcessingConfiguration - Tests for advanced processing:
   - parse_advanced_processing_configuration: SCD, clustering, schema settings
   - Liquid clustering columns
   - Duplicate primary key handling

9. TestDetermineMedallionLayerDefaults - Tests for medallion layer defaults:
   - determine_medallion_layer_defaults: Bronze, Silver, Gold default settings
   - Default watermark column names
   - Default merge types per layer

10. TestExtractLineageInformation - Tests for lineage extraction:
    - extract_lineage_information: Source/target medallion layers
    - Source type detection (Files vs Tables)
    - Target type detection (Lakehouse vs Warehouse)
    - Case normalization of medallion layer names

11. TestExtractFileConfiguration - Tests for file configuration:
    - extract_file_configuration: CSV, JSON, Excel, XML settings
    - Delimiter, header, encoding configuration
    - Multiline JSON and Excel sheet name handling
    - Bad records mode and schema handling

12. TestResolveFileHeaderSettings - Tests for header settings helper
13. TestResolveEncoding - Tests for encoding helper
14. TestResolveXmlSettings - Tests for XML settings helper
15. TestResolveOnBadRecordsMode - Tests for bad records mode helper
16. TestBuildSchemaKwargs - Tests for schema kwargs builder

CONFIG → DOWNSTREAM FUNCTION CONTRACT TESTS:
============================================
These tests validate that config parsing provides ALL required values for
downstream functions, preventing bugs where downstream functions silently
receive empty/None required values.

17. TestSourceConfigToIngestFromTableContract:
    - Validates parse_source_configuration outputs → ingest_from_fabric_table inputs
    - Tests: table-based, custom function (with/without watermark), staging folder,
      wildcard folder, external delta table
    - Ensures watermark_table_name is fully qualified when needed

18. TestTargetConfigToWriteContract:
    - Validates parse_target_configuration outputs → write function inputs
    - Tests: table targets, file targets
    - Ensures schema/table path components are properly set

19. TestWatermarkConfigContract:
    - Validates parse_watermark_configuration outputs → ingestion function inputs
    - Tests: watermark column, CDF, staging folder, overwrite, soft delete
    - Ensures proper watermark enablement/disablement

20. TestMedallionLayerDefaultsContract:
    - Validates determine_medallion_layer_defaults outputs → layer processing
    - Tests: Bronze (append, no watermark), Silver (merge, watermark), Gold (merge, watermark)
    - Ensures invalid layers raise ValueError

21. TestAdvancedProcessingConfigContract:
    - Validates parse_advanced_processing_configuration outputs → transformation functions
    - Tests: file source defaults, table source defaults, Silver cleansing, Bronze no-cleansing

22. TestLineageInfoContract:
    - Validates extract_lineage_information outputs → logging and tracking
    - Tests: file source, table source, warehouse target, medallion layer casing

23. TestFileIngestionPathsContract:
    - Validates parse_file_ingestion_paths outputs → ingest_raw_files inputs
    - Tests: ABFSS path construction, staging paths with table_id, Excel/XML cleanup flag
    - Ensures primary_config mutation with file_staging_path

24. TestDimensionConfigContract:
    - Validates parse_dimension_table_configuration outputs → transformation_functions inputs
    - Tests: SCD2 defaults, enabled SCD2, surrogate key column, fact table attach configs
    - Ensures dimension_table_key_column_name and fact_table_data_load are properly set

25. TestPrimaryKeyConfigContract:
    - Validates parse_primary_key_configuration outputs → merge/dedup functions
    - Tests: single key, multiple keys, no keys (empty list not None)
    - Ensures primary_keys is always a list

26. TestAdvancedConfigStepsContract:
    - Validates parse_advanced_configuration_steps outputs → transformation/quality functions
    - Tests: empty config (empty lists), mixed configs separation
    - Ensures data_quality_steps and data_transformation_steps are properly parsed

27. TestPerformanceConfigContract:
    - Validates parse_performance_configuration outputs → Spark setup functions
    - Tests: default layer config, statistics column configuration
    - Ensures use_spark_config_for_lakehouse defaults correctly

28. TestSparkConfigContract:
    - Validates parse_spark_configuration outputs → apply_spark_configurations
    - Tests: default CDF disabled, CDF enabled
    - Ensures enable_change_data_feed and timestamp rebase modes are set

29. TestFileConfigContract:
    - Validates extract_file_configuration outputs → file reader functions
    - Tests: CSV defaults, fail_on_schema disables missing columns, schema preservation
    - Ensures all 13 required keys for file readers are present

All tests follow the existing pattern:
- Use actual PySpark DataFrames and Fabric environment (no mocking)
- Test both happy path and error conditions
- Validate function outputs and expected data structures
- Include edge cases: missing keys, invalid JSON, null values
- Validate configuration precedence and defaults
- CONTRACT TESTS: Ensure downstream functions receive ALL required values

Usage in Fabric Notebook:
    %run /path/to/NB_helper_functions_3
    %run /path/to/this_test_file
    unittest.main(module='test_helper_functions_config_parsing', exit=False, verbosity=2)

Consolidated from:
    - test_helper_functions_config.py
    - test_helper_functions_metadata_parsing.py
    - test_helper_functions_watermark_config.py
"""

import unittest
from pyspark.sql import SparkSession
import json


# =============================================================================
# TEST HELPER FUNCTIONS
# =============================================================================

def create_datastore_config(*datastores) -> list:
    """
    Create a datastore_config list from datastore dictionaries.
    
    This helper converts test-friendly datastore definitions into the format
    expected by the Datastore_Configuration table lookup results.
    
    Args:
        *datastores: Variable number of datastore config dicts with keys:
            - name (str): Datastore name (e.g., 'bronze', 'silver', 'gold')
            - medallion_layer (str): Medallion layer name
            - workspace_name (str): Fabric workspace name
            - datastore_id (str): Datastore GUID
            - workspace_id (str): Workspace GUID
            - endpoint (str, optional): SQL endpoint for warehouses
            - connection_id (str, optional): Connection ID
            - datastore_type (str, optional): 'Lakehouse' or 'Warehouse'
    
    Returns:
        list: List of datastore configuration dictionaries in Datastore_Configuration format
    
    Example:
        >>> config = create_datastore_config(
        ...     {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'Dev', 
        ...      'datastore_id': 'lh-123', 'workspace_id': 'ws-456'},
        ...     {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'Dev',
        ...      'datastore_id': 'lh-789', 'workspace_id': 'ws-456'}
        ... )
    """
    result = []
    for ds in datastores:
        config = {
            'Datastore_Name': ds.get('name', ''),
            'Medallion_Layer': ds.get('medallion_layer', ds.get('name', '')),
            'Workspace_Name': ds.get('workspace_name', ''),
            'Datastore_ID': ds.get('datastore_id', ''),
            'Workspace_ID': ds.get('workspace_id', ''),
            'Endpoint': ds.get('endpoint', ''),
            'Connection_ID': ds.get('connection_id', ''),
            'Datastore_Type': ds.get('datastore_type', 'Lakehouse')
        }
        result.append(config)
    return result


# =============================================================================
# BASE TEST CLASS
# =============================================================================

class TestConfigurationParsing(unittest.TestCase):
    """
    Base class for configuration parsing tests.
    
    These tests validate JSON parsing and configuration extraction logic without using mocks.
    """
    
    @classmethod
    def setUpClass(cls):
        """Setup test environment for all tests."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("ConfigurationParsingTests") \
                .getOrCreate()


# =============================================================================
# JSON METADATA PARSING TESTS
# =============================================================================

class TestParseJsonMetadata(TestConfigurationParsing):
    """Test parse_json_metadata function."""
    
    def test_parse_all_metadata_successful(self):
        """Test successful parsing of all JSON metadata inputs."""
        orchestration_json = '{"Table_ID": 123, "Target_Datastore": "silver"}'
        primary_json = '{"source_details_table_name": "dbo.sales", "merge_type": "merge"}'
        advanced_json = '[{"Configuration_Category": "data_quality"}, {"Configuration_Category": "transformation"}]'
        ddl_json = '[{"column_name": "id", "data_type": "int"}, {"column_name": "name", "data_type": "string"}]'
        schema_json = '{"Schema_ID": "abc123", "Schema_Details": "[(\\\"id\\\", \\\"int\\\")]"}'
        
        result = parse_json_metadata(
            orchestration_json, primary_json, advanced_json, ddl_json, schema_json
        )
        
        # Verify mapping-like result structure (dict or dataclass with mapping compatibility)
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
        expected_keys = {'orchestration_metadata', 'primary_config', 'advanced_config', 'table_ddl', 'latest_schema_details'}
        actual_keys = set(result.keys())
        self.assertEqual(actual_keys, expected_keys, f"Result keys should be {expected_keys}, got {actual_keys}")
        self.assertIn('orchestration_metadata', result, "Result should contain 'orchestration_metadata' key")
        self.assertIn('primary_config', result, "Result should contain 'primary_config' key")
        self.assertIn('advanced_config', result, "Result should contain 'advanced_config' key")
        self.assertIn('table_ddl', result, "Result should contain 'table_ddl' key")
        self.assertIn('latest_schema_details', result, "Result should contain 'latest_schema_details' key")
        
        # Verify parsed content values
        self.assertEqual(result['orchestration_metadata']['Table_ID'], 123, "Table_ID should be parsed as 123")
        self.assertEqual(result['primary_config']['source_details_table_name'], 'dbo.sales', "source_details_table_name should be 'dbo.sales'")
        self.assertEqual(len(result['advanced_config']), 2, "advanced_config should have 2 items")
        self.assertEqual(len(result['table_ddl']), 2, "table_ddl should have 2 columns")
        self.assertEqual(result['latest_schema_details']['Schema_ID'], 'abc123', "Schema_ID should be 'abc123'")
    
    def test_parse_empty_arrays(self):
        """Test parsing with empty arrays for advanced_config and table_ddl."""
        orchestration_json = '{"Table_ID": 1}'
        primary_json = '{}'
        advanced_json = '[]'
        ddl_json = '[]'
        schema_json = '{}'
        
        result = parse_json_metadata(
            orchestration_json, primary_json, advanced_json, ddl_json, schema_json
        )
        
        # Verify empty arrays are handled correctly
        self.assertIsInstance(result['advanced_config'], list, "advanced_config should be a list")
        self.assertIsInstance(result['table_ddl'], list, "table_ddl should be a list")
        self.assertEqual(result['advanced_config'], [], "Empty JSON array should parse to empty list")
        self.assertEqual(result['table_ddl'], [], "Empty JSON array should parse to empty list")
        self.assertEqual(len(result['advanced_config']), 0, "Empty advanced_config should have length 0")
        self.assertEqual(len(result['table_ddl']), 0, "Empty table_ddl should have length 0")
    
    def test_parse_complex_nested_json(self):
        """Test parsing complex nested JSON structures."""
        orchestration_json = '{"Table_ID": 999, "Target_Datastore": "gold", "metadata": {"version": "2.0"}}'
        primary_json = '{"source": {"type": "database", "connection": "conn1"}, "target": {"lakehouse": "gold"}}'
        advanced_json = '[{"cat": "transform", "steps": [{"id": 1}, {"id": 2}]}]'
        ddl_json = '[{"col": "date", "type": "timestamp", "nullable": true}]'
        schema_json = '{"Schema_ID": "xyz789", "nested": {"key": "value"}}'
        
        result = parse_json_metadata(
            orchestration_json, primary_json, advanced_json, ddl_json, schema_json
        )
        
        # Verify nested structures are preserved correctly
        self.assertIn('metadata', result['orchestration_metadata'], "Nested 'metadata' key should be preserved")
        self.assertEqual(result['orchestration_metadata']['metadata']['version'], '2.0', "Nested metadata version should be '2.0'")
        self.assertIn('source', result['primary_config'], "Nested 'source' key should be preserved")
        self.assertEqual(result['primary_config']['source']['type'], 'database', "Nested source type should be 'database'")
        self.assertIn('steps', result['advanced_config'][0], "Nested 'steps' array should be preserved")
        self.assertEqual(len(result['advanced_config'][0]['steps']), 2, "Nested steps array should have 2 items")
        self.assertIn('nullable', result['table_ddl'][0], "DDL 'nullable' key should be preserved")
        self.assertTrue(result['table_ddl'][0]['nullable'], "DDL nullable should be True")
    
    def test_parse_json_metadata_invalid_json(self):
        """Test parse_json_metadata with invalid JSON."""
        with self.assertRaises(ValueError, msg="Should raise ValueError for invalid JSON"):
            parse_json_metadata(
                orchestration_metadata_json="{invalid json}",
                primary_config_json="{}",
                advanced_config_json="[]",
                table_ddl_json="[]",
                latest_schema_details_json="{}"
            )


# =============================================================================
# CLEAN ADVANCED CONFIG TESTS
# =============================================================================

class TestCleanAdvancedConfig(TestConfigurationParsing):
    """Test clean_advanced_config function."""
    
    def test_remove_nodata_rows(self):
        """Test removal of NoData placeholder rows."""
        config = [
            {'Configuration_Category': 'data_quality', 'value': 'enabled'},
            {'Configuration_Category': 'NoData'},
            {'Configuration_Category': 'data_transformation_steps', 'steps': []},
            {'Configuration_Category': 'NoData'},
            {'Configuration_Category': 'entity_resolution'}
        ]
        
        result = clean_advanced_config(config)
        
        self.assertEqual(len(result), 3)
        self.assertEqual(result[0]['Configuration_Category'], 'data_quality')
        self.assertEqual(result[1]['Configuration_Category'], 'data_transformation_steps')
        self.assertEqual(result[2]['Configuration_Category'], 'entity_resolution')
    
    def test_no_nodata_rows(self):
        """Test config with no NoData rows remains unchanged."""
        config = [
            {'Configuration_Category': 'transform'},
            {'Configuration_Category': 'validate'}
        ]
        
        result = clean_advanced_config(config)
        
        self.assertEqual(len(result), 2)
        self.assertEqual(result, config)
    
    def test_empty_config(self):
        """Test empty configuration list."""
        result = clean_advanced_config([])
        self.assertEqual(result, [])
    
    def test_all_nodata_rows(self):
        """Test configuration with all NoData rows."""
        config = [
            {'Configuration_Category': 'NoData'},
            {'Configuration_Category': 'NoData'},
            {'Configuration_Category': 'NoData'}
        ]
        
        result = clean_advanced_config(config)
        self.assertEqual(result, [])
    
    def test_missing_category_key(self):
        """Test handling of rows missing Configuration_Category key."""
        config = [
            {'Configuration_Category': 'valid'},
            {'some_other_key': 'value'},  # Missing Configuration_Category
            {'Configuration_Category': 'NoData'},
            {}  # Empty dict
        ]
        
        result = clean_advanced_config(config)
        
        # Rows without Configuration_Category or empty dicts should remain
        # (they don't match 'NoData')
        self.assertEqual(len(result), 3)
        self.assertEqual(result[0]['Configuration_Category'], 'valid')


# =============================================================================
# NORMALIZE SCHEMA DETAILS TESTS
# =============================================================================

class TestNormalizeSchemaDetails(TestConfigurationParsing):
    """Test normalize_schema_details function."""
    
    def test_nodata_schema_returns_empty_dict(self):
        """Test NoData schema placeholder is converted to empty dict."""
        schema = {'Schema_ID': 'NoData'}
        result = normalize_schema_details(schema)
        self.assertEqual(result, {})
    
    def test_valid_schema_unchanged(self):
        """Test valid schema details are returned unchanged."""
        schema = {
            'Schema_ID': 'abc123',
            'Schema_Details': "[('id', 'int'), ('name', 'string')]",
            'Modified_Datetime': '2024-01-15'
        }
        
        result = normalize_schema_details(schema)
        self.assertEqual(result, schema)
        self.assertEqual(result['Schema_ID'], 'abc123')
    
    def test_empty_schema_unchanged(self):
        """Test empty schema dict is returned unchanged."""
        schema = {}
        result = normalize_schema_details(schema)
        self.assertEqual(result, {})
    
    def test_schema_without_schema_id_key(self):
        """Test schema missing Schema_ID key."""
        schema = {'Schema_Details': "[('col1', 'string')]"}
        result = normalize_schema_details(schema)
        self.assertEqual(result, schema)
    
    def test_schema_id_none_value(self):
        """Test schema with None Schema_ID value."""
        schema = {'Schema_ID': None, 'data': 'value'}
        result = normalize_schema_details(schema)
        self.assertEqual(result, schema)  # Not 'NoData' string, so unchanged


# =============================================================================
# EXTRACT SCHEMA TRACKING INFO TESTS
# =============================================================================

class TestExtractSchemaTrackingInfo(TestConfigurationParsing):
    """Test extract_schema_tracking_info function."""
    
    def test_extract_valid_json_schema_info(self):
        """Test extraction of valid JSON-format schema details (new format)."""
        schema = {
            'Schema_ID': 'schema_v1_2024',
            'Schema_Details': '[["customer_id", "int"], ["customer_name", "string"], ["created_date", "timestamp"]]'
        }
        
        result = extract_schema_tracking_info(schema)
        
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
        self.assertIn('last_schema_id', result, "Result should contain 'last_schema_id' key")
        self.assertIn('last_schema_details', result, "Result should contain 'last_schema_details' key")
        self.assertEqual(result['last_schema_id'], 'schema_v1_2024', "Schema ID should match input")
        self.assertIsInstance(result['last_schema_details'], list, "Schema details should be a list")
        self.assertEqual(len(result['last_schema_details']), 3, "Should have 3 schema columns")
        self.assertEqual(list(result['last_schema_details'][0]), ['customer_id', 'int'], "First column should be customer_id:int")
        self.assertEqual(list(result['last_schema_details'][1]), ['customer_name', 'string'], "Second column should be customer_name:string")

    def test_extract_legacy_repr_schema_info(self):
        """Test parsing of legacy Python repr format stored in database."""
        schema = {
            'Schema_ID': 'schema_v1_2024',
            'Schema_Details': "[('customer_id', 'int'), ('customer_name', 'string'), ('created_date', 'timestamp')]"
        }
        
        result = extract_schema_tracking_info(schema)
        
        self.assertEqual(result['last_schema_id'], 'schema_v1_2024', "Schema ID should match input")
        self.assertIsInstance(result['last_schema_details'], list, "Schema details should be a list")
        self.assertEqual(len(result['last_schema_details']), 3, "Should have 3 schema columns")
        self.assertEqual(result['last_schema_details'][0][0], 'customer_id', "First column name should be customer_id")
        self.assertEqual(result['last_schema_details'][0][1], 'int', "First column type should be int")

    def test_extract_empty_schema_details(self):
        """Test extraction when Schema_Details is empty or missing."""
        schema = {'Schema_ID': 'schema_123'}
        
        result = extract_schema_tracking_info(schema)
        
        self.assertEqual(result['last_schema_id'], 'schema_123', "Schema ID should be preserved when details are missing")
        self.assertEqual(result['last_schema_details'], [], "Missing schema details should return empty list")
        self.assertIsInstance(result['last_schema_details'], list, "Schema details should be a list even when empty")
    
    def test_extract_from_empty_dict(self):
        """Test extraction from empty dictionary."""
        result = extract_schema_tracking_info({})
        
        self.assertIsNone(result['last_schema_id'], "Empty dict should return None for schema ID")
        self.assertEqual(result['last_schema_details'], [], "Empty dict should return empty list for schema details")
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access even for empty input")
    
    def test_schema_details_with_complex_types(self):
        """Test schema details with complex data types (JSON format)."""
        schema = {
            'Schema_ID': 'complex_v1',
            'Schema_Details': '[["id", "bigint"], ["data", "struct<field1:string,field2:int>"], ["arr", "array<string>"]]'
        }
        
        result = extract_schema_tracking_info(schema)
        
        self.assertEqual(len(result['last_schema_details']), 3, "Should parse all 3 columns including complex types")
        self.assertEqual(result['last_schema_details'][1][0], 'data', "Second column name should be 'data'")
        self.assertIn('struct', result['last_schema_details'][1][1], "Complex struct type should be preserved")
        self.assertIn('array', result['last_schema_details'][2][1], "Array type should be preserved")


# =============================================================================
# SOURCE CONFIGURATION PARSING TESTS
# =============================================================================

class TestParseSourceConfiguration(TestConfigurationParsing):
    """Tests for source configuration parsing (parse_source_configuration function)."""
    
    def test_parse_table_based_source(self):
        """Test parsing table-based source configuration."""
        orchestration_metadata = {
            'Table_ID': 100,
            'Target_Datastore': 'silver'
        }
        primary_config = {
            'source_details_table_name': 'bronze.dbo.sales',
            'watermark_details_table_name': 'bronze.dbo.sales_watermark'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'},
            {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lh-silver-789', 'workspace_id': 'ws-456'}
        )
        folder_path = ''
        
        result = parse_source_configuration(
            orchestration_metadata, primary_config, datastore_config, folder_path
        )
        
        self.assertEqual(result['table_id'], 100, "Table ID should be 100")
        self.assertEqual(result['source_datastore_name'], 'bronze', "Source datastore should be 'bronze'")
        self.assertEqual(result['source_workspace_name'], 'BronzeWorkspace', "Source workspace should be 'BronzeWorkspace'")
        self.assertEqual(result['source_query'], 'SELECT * FROM `BronzeWorkspace`.bronze.dbo.sales', "Should generate correct SELECT query")
        self.assertFalse(result['using_source_folder_path'], "Table-based source should not use folder path")
        self.assertIn('bronze.dbo.sales_watermark', result['watermark_table_name'].lower(), "Watermark table should be set")
    
    def test_parse_staging_folder_source(self):
        """Test parsing staging folder-based source."""
        orchestration_metadata = {
            'Table_ID': 200,
            'Target_Datastore': 'bronze'
        }
        primary_config = {
            'source_details_table_name': 'external.data',
            'source_details_staging_folder_path': '/landing/files',
            'source_details_staging_lakehouse_name': 'Staging'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'},
            {'name': 'staging', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-staging-123', 'workspace_id': 'ws-456'}
        )
        
        result = parse_source_configuration(
            orchestration_metadata, primary_config, datastore_config, ''
        )
        
        self.assertEqual(result['staging_folder_path'], '/landing/files', "Staging folder path should be set")
        self.assertEqual(result['source_path'], '/landing/files', "Source path should match staging folder")
        self.assertTrue(result['using_source_folder_path'], "Staging folder source should use folder path")
        self.assertEqual(result['source_datastore_name'], 'staging', "Source datastore should be 'staging'")
        self.assertEqual(result['source_query'], '', "File-based source should have empty query")
    
    def test_parse_wildcard_folder_source(self):
        """Test parsing wildcard folder-based source."""
        orchestration_metadata = {
            'Table_ID': 300,
            'Target_Datastore': 'bronze'
        }
        primary_config = {
            'source_details_table_name': 'files.data',
            'source_details_wildcard_folder_path': '/data/*/2024/*',
            'source_details_datastore_name': 'Bronze'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'}
        )
        
        result = parse_source_configuration(
            orchestration_metadata, primary_config, datastore_config, ''
        )
        
        self.assertEqual(result['wildcard_folder_path'], '/data/*/2024/*', "Wildcard folder path should be preserved")
        self.assertEqual(result['source_path'], '/data/*/2024/*', "Source path should match wildcard path")
        self.assertTrue(result['using_source_folder_path'], "Wildcard source should use folder path")
        self.assertEqual(result['source_query'], '', "Wildcard source should have empty query")
    
    def test_parse_trigger_based_folder(self):
        """Test parsing folder path from trigger event."""
        orchestration_metadata = {
            'Table_ID': 400,
            'Target_Datastore': 'bronze'
        }
        primary_config = {
            'source_details_table_name': 'event.data',
            'source_details_datastore_name': 'Bronze'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'}
        )
        folder_from_trigger = '/events/2024/01/15'
        
        result = parse_source_configuration(
            orchestration_metadata, primary_config, datastore_config, folder_from_trigger
        )
        
        self.assertEqual(result['source_path'], '/events/2024/01/15', "Source path should come from trigger")
        self.assertTrue(result['using_source_folder_path'], "Trigger-based source should use folder path")
    
    def test_parse_custom_table_ingestion_function(self):
        """Test parsing custom table ingestion function configuration."""
        orchestration_metadata = {
            'Table_ID': 500,
            'Target_Datastore': 'silver'
        }
        primary_config = {
            'source_details_custom_table_ingestion_function': 'process_custom_data',
            'source_details_custom_table_ingestion_function_notebook': 'NB_Custom_Ingestion',
            'source_details_datastore_name': 'Bronze'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'},
            {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lh-silver-789', 'workspace_id': 'ws-456'}
        )
        
        result = parse_source_configuration(
            orchestration_metadata, primary_config, datastore_config, ''
        )
        
        self.assertEqual(result['custom_table_ingestion_function'], 'process_custom_data', "Custom function name should be set")
        self.assertEqual(result['custom_table_ingestion_function_notebook'], 'NB_Custom_Ingestion', "Custom notebook should be set")
        self.assertEqual(result['source_query'], '', "Custom function source should have empty query")
        self.assertEqual(result['watermark_table_name'], '', "Watermark table should be empty when not configured")
    
    def test_parse_custom_table_ingestion_function_with_watermark_table(self):
        """Test custom table ingestion function with watermark_details_table_name for incremental loads.
        
        This test ensures that custom table ingestion functions can use a separate watermark table
        for incremental processing - a critical feature for scenarios where the watermark
        must be queried from a different table than the source data.
        """
        orchestration_metadata = {
            'Table_ID': 501,
            'Target_Datastore': 'silver'
        }
        primary_config = {
            'source_details_custom_table_ingestion_function': 'ingest_api_data',
            'source_details_custom_table_ingestion_function_notebook': 'NB_API_Ingestion',
            'source_details_datastore_name': 'Bronze',
            'watermark_details_table_name': 'bronze.dbo.api_watermark_tracker'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'},
            {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lh-silver-789', 'workspace_id': 'ws-456'}
        )
        
        result = parse_source_configuration(
            orchestration_metadata, primary_config, datastore_config, ''
        )
        
        self.assertEqual(result['custom_table_ingestion_function'], 'ingest_api_data', "Custom function name should be set")
        self.assertEqual(result['custom_table_ingestion_function_notebook'], 'NB_API_Ingestion', "Custom notebook should be set")
        self.assertEqual(result['source_query'], '', "Custom function source should have empty query")
        # Critical assertion: watermark table must be properly resolved for incremental loads
        self.assertIn('bronze.dbo.api_watermark_tracker', result['watermark_table_name'].lower(), 
                      "Watermark table should be set when watermark_details_table_name is configured")
        self.assertIn('bronzeworkspace', result['watermark_table_name'].lower(),
                      "Watermark table should include workspace name for cross-workspace queries")

    def test_parse_custom_staging_notebook_allows_staging_with_custom_table_function(self):
        """Test custom staging notebook sources can combine staging_folder_path and custom table ingestion."""
        orchestration_metadata = {
            'Table_ID': 501,
            'Target_Datastore': 'bronze'
        }
        primary_config = {
            'source_details_source': 'custom_staging_notebook',
            'source_details_staging_folder_path': '/landing/files',
            'source_details_staging_lakehouse_name': 'staging',
            'source_details_custom_table_ingestion_function': 'stage_from_api',
            'source_details_custom_table_ingestion_function_notebook': 'NB_Custom_Stage'
        }
        datastore_config = create_datastore_config(
            {'name': 'staging', 'medallion_layer': 'bronze', 'workspace_name': 'StagingWorkspace',
             'datastore_id': 'lh-staging-123', 'workspace_id': 'ws-456'},
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'}
        )

        result = parse_source_configuration(
            orchestration_metadata, primary_config, datastore_config, ''
        )

        self.assertEqual(result['source_category'], 'custom_staging_notebook')
        self.assertEqual(result['staging_folder_path'], '/landing/files')
        self.assertEqual(result['custom_table_ingestion_function'], 'stage_from_api')
        self.assertTrue(result['using_source_folder_path'])
    
    def test_parse_custom_table_ingestion_function_watermark_different_datastore(self):
        """Test custom table ingestion with watermark table in a different datastore than source.
        
        Validates that the watermark datastore is correctly derived from the
        watermark_details_table_name prefix, not from source_details_datastore_name.
        """
        orchestration_metadata = {
            'Table_ID': 502,
            'Target_Datastore': 'gold'
        }
        primary_config = {
            'source_details_custom_table_ingestion_function': 'process_external_feed',
            'source_details_datastore_name': 'Bronze',  # Source is Bronze
            'watermark_details_table_name': 'silver.audit.feed_watermarks'  # Watermark is in Silver
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'},
            {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lh-silver-789', 'workspace_id': 'ws-456'},
            {'name': 'gold', 'medallion_layer': 'gold', 'workspace_name': 'GoldWorkspace',
             'datastore_id': 'lh-gold-111', 'workspace_id': 'ws-456'}
        )
        
        result = parse_source_configuration(
            orchestration_metadata, primary_config, datastore_config, ''
        )
        
        # Source datastore should be bronze (from source_details_datastore_name)
        self.assertEqual(result['source_datastore_name'], 'bronze', "Source datastore should be 'bronze'")
        # Watermark table should use silver workspace (from watermark_details_table_name prefix)
        self.assertIn('silverworkspace', result['watermark_table_name'].lower(),
                      "Watermark table should use Silver workspace based on table name prefix")
        self.assertIn('silver.audit.feed_watermarks', result['watermark_table_name'].lower(),
                      "Watermark table name should be preserved")
    
    def test_parse_external_source_with_connection(self):
        """Test parsing external source with connection ID."""
        orchestration_metadata = {
            'Table_ID': 600,
            'Target_Datastore': 'bronze'
        }
        primary_config = {
            'source_details_table_name': 'external.customers',
            'source_details_connection_id': 'conn_oracle_prod',
            'source_details_source': 'Oracle',
            'source_details_file_extension': 'csv'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'},
            {'name': 'external', 'medallion_layer': 'external', 'workspace_name': 'External',
             'datastore_id': 'lh-external-999', 'workspace_id': 'ws-456'}
        )
        
        result = parse_source_configuration(
            orchestration_metadata, primary_config, datastore_config, ''
        )
        
        self.assertEqual(result['connection_id'], 'conn_oracle_prod', "Connection ID should be preserved")
        self.assertEqual(result['source_category'], 'oracle', "Source category should be 'oracle' (lowercase)")
        self.assertEqual(result['file_extension'], 'csv', "File extension should be 'csv'")

    def test_parse_custom_source_function(self):
        """Test parsing custom source function configuration."""
        orchestration_metadata = {
            'Table_ID': 300,
            'Target_Datastore': 'bronze'
        }
        primary_config = {
            'source_details_custom_source_function': 'my_api_function',
            'source_details_custom_source_function_notebook': 'NB_External_API',
            'source_details_custom_source_function_api_endpoint': 'https://api.example.com/v2'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'}
        )

        result = parse_source_configuration(
            orchestration_metadata, primary_config, datastore_config, ''
        )

        self.assertEqual(result['custom_source_function'], 'my_api_function', "Custom source function name should be set")
        self.assertEqual(result['custom_source_function_notebook'], 'NB_External_API', "Custom source notebook should be set")
        self.assertEqual(result['source_query'], '', "Custom source function should have empty source_query")
        self.assertEqual(result['watermark_table_name'], '', "Custom source function should have empty watermark_table_name")

    def test_parse_custom_source_function_without_notebook(self):
        """Test custom source function without a separate notebook (function in same namespace)."""
        orchestration_metadata = {
            'Table_ID': 301,
            'Target_Datastore': 'bronze'
        }
        primary_config = {
            'source_details_custom_source_function': 'inline_api_function'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'}
        )

        result = parse_source_configuration(
            orchestration_metadata, primary_config, datastore_config, ''
        )

        self.assertEqual(result['custom_source_function'], 'inline_api_function')
        self.assertEqual(result['custom_source_function_notebook'], '', "Notebook should default to empty string")

    def test_parse_input_delta_table_external_location(self):
        """Test parsing with external Delta table location."""
        orchestration_metadata = {
            'Table_ID': 700,
            'Target_Datastore': 'silver'
        }
        primary_config = {
            'source_details_table_name': 'delta.table',
            'source_details_input_delta_table_external_location': 'abfss://container@storage.dfs.core.windows.net/path/to/delta'
        }
        datastore_config = create_datastore_config(
            {'name': 'delta', 'medallion_layer': 'bronze', 'workspace_name': 'DataLake',
             'datastore_id': 'lh-delta-123', 'workspace_id': 'ws-456'},
            {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lh-silver-789', 'workspace_id': 'ws-456'}
        )
        
        result = parse_source_configuration(
            orchestration_metadata, primary_config, datastore_config, ''
        )
        
        self.assertEqual(
            result['input_delta_table_external_location'],
            'abfss://container@storage.dfs.core.windows.net/path/to/delta'
        )


# =============================================================================
# TARGET CONFIGURATION PARSING TESTS
# =============================================================================

class TestParseTargetConfiguration(TestConfigurationParsing):
    """Tests for target configuration parsing (parse_target_configuration function)."""
    
    def test_parse_table_target(self):
        """Test parsing table-based target configuration."""
        orchestration_metadata = {
            'Target_Entity': 'dbo.customers',
            'Target_Datastore': 'silver'
        }
        primary_config = {}
        datastore_config = create_datastore_config(
            {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lakehouse-silver-123', 'workspace_id': 'workspace-456'}
        )
        
        result = parse_target_configuration(
            orchestration_metadata=orchestration_metadata,
            primary_config=primary_config,
            datastore_config=datastore_config
        )
        
        self.assertEqual(result['target_workspace_name'], 'SilverWorkspace', "Target workspace should be 'SilverWorkspace'")
        self.assertEqual(result['target_datastore_id'], 'lakehouse-silver-123', "Target datastore ID should match")
        self.assertEqual(result['target_table_name'], '`SilverWorkspace`.silver.dbo.customers', "Target table name should be fully qualified")
        self.assertIsNone(result['target_folder_path'], "Table target should have no folder path")
        self.assertEqual(result['default_merge_type'], 'merge', "Silver layer should default to 'merge'")
        self.assertEqual(result['schema_name_for_path'], 'dbo', "Schema name should be 'dbo'")
        self.assertEqual(result['table_name_for_path'], 'customers', "Table name should be 'customers'")
        self.assertIn('abfss://workspace-456@onelake.dfs.fabric.microsoft.com', result['target_abfss_path'], "ABFSS path should contain workspace ID")
        self.assertIn('/Tables/dbo/customers', result['target_abfss_path'], "ABFSS path should contain table path")
    
    def test_parse_file_target(self):
        """Test parsing file-based target configuration."""
        orchestration_metadata = {
            'Target_Entity': 'output/reports/daily',
            'Target_Datastore': 'silver'
        }
        primary_config = {}
        datastore_config = create_datastore_config(
            {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lakehouse-silver-123', 'workspace_id': 'workspace-456'}
        )
        
        result = parse_target_configuration(
            orchestration_metadata=orchestration_metadata,
            primary_config=primary_config,
            datastore_config=datastore_config
        )
        
        self.assertEqual(result['target_table_name'], '', "File target should have empty table name")
        self.assertEqual(result['target_folder_path'], 'output/reports/daily', "Folder path should be set")
        self.assertEqual(result['default_merge_type'], 'output_file', "File target should use 'output_file' merge type")
        self.assertIsNone(result['schema_name_for_path'], "File target should have no schema name")
        self.assertIsNone(result['table_name_for_path'], "File target should have no table name")
        self.assertIn('/Files/output/reports/daily', result['target_abfss_path'], "ABFSS path should be in Files folder")
        self.assertIsNone(result['target_quarantined_abfss_path'], "File target should have no quarantine path")
    
    def test_parse_with_external_location(self):
        """Test parsing with external storage location."""
        orchestration_metadata = {
            'Target_Entity': 'dbo.archive_data',
            'Target_Datastore': 'silver'
        }
        primary_config = {
            'target_details_external_location': 'abfss://archive@storage.dfs.core.windows.net/historical'
        }
        datastore_config = create_datastore_config(
            {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lakehouse-silver-123', 'workspace_id': 'workspace-456'}
        )
        
        result = parse_target_configuration(
            orchestration_metadata=orchestration_metadata,
            primary_config=primary_config,
            datastore_config=datastore_config
        )
        
        self.assertEqual(
            result['output_external_location'],
            'abfss://archive@storage.dfs.core.windows.net/historical'
        )
    
    def test_parse_with_not_null_enforcement(self):
        """Test parsing with NOT NULL constraint enforcement."""
        orchestration_metadata = {
            'Target_Entity': 'dbo.critical_data',
            'Target_Datastore': 'silver'
        }
        primary_config = {
            'target_details_enforce_not_null': 'true'
        }
        datastore_config = create_datastore_config(
            {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lakehouse-silver-111', 'workspace_id': 'workspace-222'}
        )
        
        result = parse_target_configuration(
            orchestration_metadata=orchestration_metadata,
            primary_config=primary_config,
            datastore_config=datastore_config
        )
        
        self.assertTrue(result['enforce_not_null'], "NOT NULL enforcement should be enabled when 'true'")
        self.assertIsInstance(result['enforce_not_null'], bool, "enforce_not_null should be a boolean")
    
    def test_parse_with_custom_quarantine_table(self):
        """Test parsing with custom quarantine table name."""
        orchestration_metadata = {
            'Target_Entity': 'dbo.validated_orders',
            'Target_Datastore': 'silver'
        }
        primary_config = {
            'target_details_quarantine_table_name': 'dbo.rejected_orders'
        }
        datastore_config = create_datastore_config(
            {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lakehouse-silver-333', 'workspace_id': 'workspace-444'}
        )
        
        result = parse_target_configuration(
            orchestration_metadata=orchestration_metadata,
            primary_config=primary_config,
            datastore_config=datastore_config
        )
        
        self.assertIn('rejected_orders', result['target_quarantined_abfss_path'], "Custom quarantine table name should be in path")
        self.assertIsNotNone(result['target_quarantined_abfss_path'], "Quarantine path should be set")
    
    def test_parse_default_quarantine_table(self):
        """Test default quarantine table name generation."""
        orchestration_metadata = {
            'Target_Entity': 'dbo.transactions',
            'Target_Datastore': 'silver'
        }
        primary_config = {}
        datastore_config = create_datastore_config(
            {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lakehouse-silver-555', 'workspace_id': 'workspace-666'}
        )
        
        result = parse_target_configuration(
            orchestration_metadata=orchestration_metadata,
            primary_config=primary_config,
            datastore_config=datastore_config
        )
        
        self.assertIn('transactions_quarantined', result['target_quarantined_abfss_path'], "Default quarantine table should append '_quarantined' to table name")
    
    def test_parse_not_null_enforcement_false(self):
        """Test parsing with NOT NULL enforcement explicitly set to false."""
        orchestration_metadata = {
            'Target_Entity': 'dbo.optional_data',
            'Target_Datastore': 'bronze'
        }
        primary_config = {
            'target_details_enforce_not_null': 'false'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lakehouse-bronze-777', 'workspace_id': 'workspace-888'}
        )
        
        result = parse_target_configuration(
            orchestration_metadata=orchestration_metadata,
            primary_config=primary_config,
            datastore_config=datastore_config
        )
        
        self.assertFalse(result['enforce_not_null'], "NOT NULL enforcement should be disabled when 'false'")
        self.assertIsInstance(result['enforce_not_null'], bool, "enforce_not_null should be a boolean")


# =============================================================================
# WATERMARK CONFIGURATION PARSING TESTS
# =============================================================================

class TestParseWatermarkConfiguration(TestConfigurationParsing):
    """Tests for watermark configuration parsing (parse_watermark_configuration function)."""
    
    def test_basic_watermark_with_merge(self):
        """Test basic watermark configuration with merge type."""
        primary_config = {
            'watermark_details_column_name': 'modified_date',
            'watermark_details_data_type': 'timestamp',
            'watermark_details_use_watermark_column': 'true'
        }
        
        result = parse_watermark_configuration(
            primary_config=primary_config,
            default_merge_type='merge',
            default_watermark_column_name='delta__modified_datetime',
            staging_folder_path='',
            using_source_folder_path=False,
            watermark_value='2024-01-01 00:00:00'
        )
        
        self.assertEqual(result['watermark_column_name'], 'modified_date', "Watermark column should be 'modified_date'")
        self.assertEqual(result['watermark_column_data_type'], 'timestamp', "Watermark data type should be 'timestamp'")
        self.assertEqual(result['merge_type'], 'merge', "Merge type should be 'merge'")
        self.assertTrue(result['use_watermark_column'], "Use watermark column should be True")
        self.assertEqual(result['watermark_value'], '2024-01-01 00:00:00', "Watermark value should be preserved")
        self.assertEqual(result['column_to_mark_source_data_deletion'], '', "Delete column should be empty")
        self.assertEqual(result['delete_rows_with_value'], '', "Delete value should be empty")
    
    def test_soft_delete_overrides_merge_type(self):
        """Test soft delete configuration overrides default merge type to merge_and_delete."""
        primary_config = {
            'target_details_column_to_mark_source_data_deletion': 'is_deleted',
            'target_details_delete_rows_with_value': 'true'
        }
        
        result = parse_watermark_configuration(
            primary_config=primary_config,
            default_merge_type='merge',
            default_watermark_column_name='',
            staging_folder_path='',
            using_source_folder_path=False,
            watermark_value=''
        )
        
        self.assertEqual(result['column_to_mark_source_data_deletion'], 'is_deleted', "Soft delete column should be set")
        self.assertEqual(result['delete_rows_with_value'], 'true', "Delete value should be 'true'")
        self.assertEqual(result['default_merge_type'], 'merge_and_delete', "Default merge type should be overridden to 'merge_and_delete'")
        self.assertEqual(result['merge_type'], 'merge_and_delete', "Merge type should be 'merge_and_delete'")
    
    def test_staging_folder_disables_watermark(self):
        """Test staging folder path disables watermark column usage."""
        primary_config = {
            'watermark_details_column_name': 'modified_date',
            'watermark_details_data_type': 'timestamp'
        }
        
        result = parse_watermark_configuration(
            primary_config=primary_config,
            default_merge_type='merge',
            default_watermark_column_name='delta__modified_datetime',
            staging_folder_path='/staging/files',
            using_source_folder_path=True,
            watermark_value='2024-01-01'
        )
        
        # Staging folder should clear watermark settings
        self.assertEqual(result['watermark_column_name'], '', "Staging folder should clear watermark column name")
        self.assertEqual(result['watermark_column_data_type'], '', "Staging folder should clear watermark data type")
    
    def test_overwrite_merge_type(self):
        """Test overwrite merge type configuration."""
        primary_config = {
            'target_details_merge_type': 'overwrite',
            'watermark_details_column_name': 'created_date'
        }
        
        result = parse_watermark_configuration(
            primary_config=primary_config,
            default_merge_type='merge',
            default_watermark_column_name='',
            staging_folder_path='',
            using_source_folder_path=False,
            watermark_value=''
        )
        
        self.assertEqual(result['merge_type'], 'overwrite', "Explicit merge type should override default")
    
    def test_use_watermark_column_false_resets_value(self):
        """Test that disabling watermark column resets watermark value."""
        primary_config = {
            'watermark_details_use_watermark_column': 'false',
            'watermark_details_column_name': 'modified_date'
        }
        
        result = parse_watermark_configuration(
            primary_config=primary_config,
            default_merge_type='merge',
            default_watermark_column_name='',
            staging_folder_path='',
            using_source_folder_path=False,
            watermark_value='2024-01-01'
        )
        
        self.assertFalse(result['use_watermark_column'], "Use watermark column should be False when explicitly disabled")
        self.assertEqual(result['watermark_value'], '', "Watermark value should be cleared when watermark disabled")
    
    def test_merge_in_batches_with_columns(self):
        """Test parsing of batch merge columns."""
        primary_config = {
            'target_details_merge_in_batches_with_columns': 'region, category, year'
        }
        
        result = parse_watermark_configuration(
            primary_config=primary_config,
            default_merge_type='merge',
            default_watermark_column_name='',
            staging_folder_path='',
            using_source_folder_path=False,
            watermark_value=''
        )
        
        self.assertEqual(len(result['merge_in_batches_with_columns']), 3, "Should have 3 batch columns")
        self.assertEqual(result['merge_in_batches_with_columns'], ['region', 'category', 'year'], "Batch columns should match input")
        self.assertIsInstance(result['merge_in_batches_with_columns'], list, "Batch columns should be a list")
    
    def test_empty_batch_columns(self):
        """Test handling of empty batch merge columns."""
        primary_config = {}
        
        result = parse_watermark_configuration(
            primary_config=primary_config,
            default_merge_type='merge',
            default_watermark_column_name='',
            staging_folder_path='',
            using_source_folder_path=False,
            watermark_value=''
        )
        
        self.assertEqual(result['merge_in_batches_with_columns'], [], "Empty batch columns should return empty list")
    
    def test_default_watermark_column_used(self):
        """Test that default watermark column is used when not specified."""
        primary_config = {}
        
        result = parse_watermark_configuration(
            primary_config=primary_config,
            default_merge_type='merge',
            default_watermark_column_name='delta__modified_datetime',
            staging_folder_path='',
            using_source_folder_path=False,
            watermark_value=''
        )
        
        self.assertEqual(result['watermark_column_name'], 'delta__modified_datetime', "Default watermark column should be used")
        self.assertEqual(result['watermark_column_data_type'], 'datetime', "Default watermark data type should be 'datetime'")
    
    def test_file_ingestion_1900_watermark_reset_to_empty(self):
        """Test that file-based ingestion with 1900-01-01 watermark is reset to empty string.
        
        Empty string works for both ingestion patterns:
        - Base path: `not watermark_value` evaluates True, processing all folders
        - Wildcard path: `if watermark_value:` evaluates False, skipping timestamp filter
        """
        primary_config = {}
        
        result = parse_watermark_configuration(
            primary_config=primary_config,
            default_merge_type='append',
            default_watermark_column_name='',
            staging_folder_path='',
            using_source_folder_path=True,
            watermark_value='1900-01-01 00:00:00'
        )
        
        # File ingestion with 1900-01-01 should be reset to empty string
        self.assertEqual(result['watermark_value'], '', "File ingestion with 1900-01-01 should reset to empty string")
    
    def test_explicit_merge_type_override(self):
        """Test explicit merge type overrides default."""
        primary_config = {
            'target_details_merge_type': 'append'
        }
        
        result = parse_watermark_configuration(
            primary_config=primary_config,
            default_merge_type='merge',
            default_watermark_column_name='',
            staging_folder_path='',
            using_source_folder_path=False,
            watermark_value=''
        )
        
        self.assertEqual(result['merge_type'], 'append', "Explicit merge type 'append' should override default")
        self.assertEqual(result['default_merge_type'], 'merge', "Default merge type should remain unchanged")
    
    def test_complex_soft_delete_scenario(self):
        """Test complex scenario with soft deletes and custom watermark."""
        primary_config = {
            'target_details_column_to_mark_source_data_deletion': 'deleted_flag',
            'target_details_delete_rows_with_value': 'Y',
            'watermark_details_column_name': 'last_updated',
            'watermark_details_data_type': 'timestamp',
            'watermark_details_use_watermark_column': 'true',
            'target_details_merge_in_batches_with_columns': 'customer_id'
        }
        
        result = parse_watermark_configuration(
            primary_config=primary_config,
            default_merge_type='merge',
            default_watermark_column_name='delta__modified_datetime',
            staging_folder_path='',
            using_source_folder_path=False,
            watermark_value='2024-06-01'
        )
        
        self.assertEqual(result['column_to_mark_source_data_deletion'], 'deleted_flag', "Soft delete column should be 'deleted_flag'")
        self.assertEqual(result['delete_rows_with_value'], 'Y', "Delete value should be 'Y'")
        self.assertEqual(result['default_merge_type'], 'merge_and_delete', "Default merge type should be overridden for soft delete")
        self.assertEqual(result['merge_type'], 'merge_and_delete', "Merge type should be 'merge_and_delete'")
        self.assertEqual(result['watermark_column_name'], 'last_updated', "Custom watermark column should be used")
        self.assertTrue(result['use_watermark_column'], "Use watermark column should be True")
        self.assertEqual(result['watermark_value'], '2024-06-01', "Watermark value should be preserved")
        self.assertEqual(result['merge_in_batches_with_columns'], ['customer_id'], "Batch columns should be parsed")


# =============================================================================
# ADVANCED PROCESSING CONFIGURATION TESTS
# =============================================================================

class TestParseAdvancedProcessingConfiguration(TestConfigurationParsing):
    """Test parse_advanced_processing_configuration function."""
    
    def test_scd_comparison_column_default(self):
        """Test default SCD comparison column."""
        primary_config = {}
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        self.assertEqual(result['liquid_clustering_columns'], [], "Default liquid clustering columns should be empty list")
        self.assertFalse(result['fail_on_new_schema'], "Default fail_on_new_schema should be False")
        self.assertFalse(result['fail_on_column_data_type_change'], "Default fail_on_column_data_type_change should be False")
        self.assertEqual(result['if_duplicate_primary_keys'], 'fail', "Default duplicate primary keys action should be 'fail'")
    
    def test_custom_scd_comparison_column(self):
        """Test custom SCD comparison column configuration."""
        primary_config = {
            'target_details_source_timestamp_column_name': 'update_timestamp'
        }
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        self.assertTrue(hasattr(result, 'get'))
    
    def test_liquid_clustering_single_column(self):
        """Test liquid clustering with single column."""
        primary_config = {
            'target_details_liquid_clustering_columns': 'customer_id'
        }
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        self.assertEqual(result['liquid_clustering_columns'], ['customer_id'], "Single column should be parsed into list")
        self.assertIsInstance(result['liquid_clustering_columns'], list, "Clustering columns should be a list")
    
    def test_liquid_clustering_multiple_columns(self):
        """Test liquid clustering with multiple columns."""
        primary_config = {
            'target_details_liquid_clustering_columns': 'region, category, year, month'
        }
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        self.assertEqual(len(result['liquid_clustering_columns']), 4, "Should have 4 clustering columns")
        self.assertEqual(result['liquid_clustering_columns'], ['region', 'category', 'year', 'month'], "Columns should be parsed in order")
    
    def test_liquid_clustering_with_extra_whitespace(self):
        """Test liquid clustering columns with extra whitespace."""
        primary_config = {
            'target_details_liquid_clustering_columns': '  region  ,  category  ,   year  '
        }
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        self.assertEqual(result['liquid_clustering_columns'], ['region', 'category', 'year'], "Whitespace should be trimmed from column names")
    
    def test_fail_on_new_schema_enabled(self):
        """Test fail_on_new_schema enabled."""
        primary_config = {
            'target_details_fail_on_new_schema': 'true'
        }
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        self.assertTrue(result['fail_on_new_schema'], "fail_on_new_schema should be True when enabled")
        self.assertIsInstance(result['fail_on_new_schema'], bool, "fail_on_new_schema should be a boolean")
    
    def test_fail_on_column_data_type_change_enabled(self):
        """Test fail_on_column_data_type_change enabled."""
        primary_config = {
            'target_details_fail_on_column_data_type_change': 'true'
        }
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        self.assertTrue(result['fail_on_column_data_type_change'], "fail_on_column_data_type_change should be True when enabled")
        self.assertIsInstance(result['fail_on_column_data_type_change'], bool, "fail_on_column_data_type_change should be a boolean")
    
    def test_both_schema_failure_flags_enabled(self):
        """Test both schema evolution failure flags enabled."""
        primary_config = {
            'target_details_fail_on_new_schema': 'true',
            'target_details_fail_on_column_data_type_change': 'true'
        }
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        self.assertTrue(result['fail_on_new_schema'], "fail_on_new_schema should be True")
        self.assertTrue(result['fail_on_column_data_type_change'], "fail_on_column_data_type_change should be True")
    
    def test_if_duplicate_primary_keys_fail(self):
        """Test duplicate primary key handling set to fail."""
        primary_config = {
            'target_details_if_duplicate_primary_keys': 'fail'
        }
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        self.assertEqual(result['if_duplicate_primary_keys'], 'fail', "Duplicate key handling should be 'fail'")
    
    def test_if_duplicate_primary_keys_warn(self):
        """Test duplicate primary key handling set to warn."""
        primary_config = {
            'target_details_if_duplicate_primary_keys': 'warn'
        }
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        self.assertEqual(result['if_duplicate_primary_keys'], 'warn', "Duplicate key handling should be 'warn'")
    
    def test_if_duplicate_primary_keys_quarantine(self):
        """Test duplicate primary key handling set to quarantine."""
        primary_config = {
            'target_details_if_duplicate_primary_keys': 'quarantine'
        }
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        self.assertEqual(result['if_duplicate_primary_keys'], 'quarantine', "Duplicate key handling should be 'quarantine'")
    
    def test_comprehensive_advanced_config(self):
        """Test comprehensive advanced processing configuration."""
        primary_config = {
            'target_details_source_timestamp_column_name': 'updated_at',
            'target_details_liquid_clustering_columns': 'customer_id, product_id',
            'target_details_fail_on_new_schema': 'true',
            'target_details_fail_on_column_data_type_change': 'false',
            'target_details_if_duplicate_primary_keys': 'quarantine'
        }
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        self.assertEqual(result['liquid_clustering_columns'], ['customer_id', 'product_id'], "Clustering columns should be parsed")
        self.assertTrue(result['fail_on_new_schema'], "fail_on_new_schema should be True")
        self.assertFalse(result['fail_on_column_data_type_change'], "fail_on_column_data_type_change should be False")
        self.assertEqual(result['if_duplicate_primary_keys'], 'quarantine', "Duplicate key handling should be 'quarantine'")
    
    def test_case_insensitive_boolean_parsing(self):
        """Test case-insensitive boolean parsing for flags."""
        primary_config = {
            'target_details_fail_on_new_schema': 'TRUE',
            'target_details_fail_on_column_data_type_change': 'True'
        }
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        self.assertTrue(result['fail_on_new_schema'], "'TRUE' should be parsed as True")
        self.assertTrue(result['fail_on_column_data_type_change'], "'True' should be parsed as True")
    
    def test_false_values_for_schema_flags(self):
        """Test explicit false values for schema flags."""
        primary_config = {
            'target_details_fail_on_new_schema': 'false',
            'target_details_fail_on_column_data_type_change': 'FALSE'
        }
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        self.assertFalse(result['fail_on_new_schema'], "'false' should be parsed as False")
        self.assertFalse(result['fail_on_column_data_type_change'], "'FALSE' should be parsed as False")
    
    def test_empty_liquid_clustering_columns(self):
        """Test empty liquid clustering columns returns empty list."""
        primary_config = {
            'target_details_liquid_clustering_columns': ''
        }
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        self.assertEqual(result['liquid_clustering_columns'], [], "Empty string should return empty list")
    
    def test_all_metadata_passthrough(self):
        """Test that function returns valid config structure."""
        primary_config = {}
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
        self.assertIn('liquid_clustering_columns', result, "Result should contain liquid_clustering_columns key")
        self.assertEqual(result['liquid_clustering_columns'], [], "Default liquid clustering should be empty list")


# =============================================================================
# DETERMINE MEDALLION LAYER DEFAULTS TESTS
# =============================================================================

class TestDetermineMedallionLayerDefaults(TestConfigurationParsing):
    """Tests for determine_medallion_layer_defaults function."""
    
    def test_determine_medallion_layer_bronze_defaults(self):
        """Test Bronze layer defaults."""
        result = determine_medallion_layer_defaults('bronze')
        
        self.assertEqual(result['default_watermark_column_name'], "", "Bronze should have empty default watermark column")
        self.assertEqual(result['default_merge_type'], "append", "Bronze should default to 'append' merge type")
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
    
    def test_determine_medallion_layer_silver_defaults(self):
        """Test Silver layer defaults."""
        result = determine_medallion_layer_defaults('silver')
        
        self.assertEqual(result['default_watermark_column_name'], "delta__modified_datetime", "Silver should use delta__modified_datetime as default watermark")
        self.assertEqual(result['default_merge_type'], "merge", "Silver should default to 'merge' merge type")
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
    
    def test_determine_medallion_layer_gold_defaults(self):
        """Test Gold layer defaults."""
        result = determine_medallion_layer_defaults('gold')
        
        self.assertEqual(result['default_watermark_column_name'], "delta__modified_datetime", "Gold should use delta__modified_datetime as default watermark")
        self.assertEqual(result['default_merge_type'], "merge", "Gold should default to 'merge' merge type")
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
    
    def test_determine_medallion_layer_unknown_raises_value_error(self):
        """Test that unknown layer raises a clear ValueError."""
        with self.assertRaises(ValueError) as ctx:
            determine_medallion_layer_defaults('platinum')
        self.assertIn("Unsupported target_datastore_medallion_name 'platinum'", str(ctx.exception))
        self.assertIn("'bronze'", str(ctx.exception))
    
    def test_determine_medallion_layer_case_sensitive(self):
        """Test that layer name is case-sensitive (must be lowercase)."""
        # Only lowercase values match the expected layer
        result_lower = determine_medallion_layer_defaults('silver')
        
        # Non-lowercase inputs should raise ValueError
        with self.assertRaises(ValueError):
            determine_medallion_layer_defaults('Silver')
        with self.assertRaises(ValueError):
            determine_medallion_layer_defaults('SILVER')
        
        # Only lowercase returns Silver defaults
        self.assertEqual(result_lower['default_watermark_column_name'], "delta__modified_datetime", "Lowercase 'silver' should return correct watermark")
        self.assertEqual(result_lower['default_merge_type'], "merge", "Lowercase 'silver' should return 'merge' merge type")


# =============================================================================
# EXTRACT LINEAGE INFORMATION TESTS
# =============================================================================

class TestExtractLineageInformation(TestConfigurationParsing):
    """Tests for extract_lineage_information function.
    
    This function extracts source and target lineage information for logging
    and tracking data flow through the medallion architecture.
    """
    
    def test_file_source_to_silver_lakehouse(self):
        """Test lineage extraction for file-based source to Silver lakehouse."""
        source_config = {
            'source_datastore_name': 'bronze',
            'using_source_folder_path': True,
            'staging_folder_path': ''
        }
        target_config = {
            'target_datastore_medallion_name': 'silver'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'Bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'}
        )
        
        result = extract_lineage_information(
            source_config=source_config,
            target_config=target_config,
            datastore_config=datastore_config,
            merge_type='merge'
        )
        
        self.assertEqual(result['source_medallion_layer'], 'Bronze', "Source medallion layer should be 'Bronze'")
        self.assertEqual(result['source_type'], 'Fabric Lakehouse (Files)', "File source should be 'Fabric Lakehouse (Files)'")
        self.assertEqual(result['target_medallion_layer'], 'Silver', "Target medallion layer should be 'Silver'")
        self.assertEqual(result['target_type'], 'Fabric Lakehouse', "Target type should be 'Fabric Lakehouse'")
    
    def test_staged_external_db_source(self):
        """Test lineage extraction for external DB staged in lakehouse Files."""
        source_config = {
            'source_datastore_name': 'bronze',
            'using_source_folder_path': False,
            'staging_folder_path': 'oracle/sales/'
        }
        target_config = {
            'target_datastore_medallion_name': 'bronze'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'Bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'}
        )
        
        result = extract_lineage_information(
            source_config=source_config,
            target_config=target_config,
            datastore_config=datastore_config,
            merge_type='append'
        )
        
        self.assertEqual(result['source_medallion_layer'], 'Bronze', "Source medallion layer should be 'Bronze'")
        self.assertEqual(result['source_type'], 'Fabric Lakehouse (Files)', "Staged source should be 'Fabric Lakehouse (Files)'")
        self.assertEqual(result['target_medallion_layer'], 'Bronze', "Target medallion layer should be 'Bronze'")
        self.assertEqual(result['target_type'], 'Fabric Lakehouse', "Target type should be 'Fabric Lakehouse'")
    
    def test_delta_table_source_to_gold(self):
        """Test lineage extraction for Delta table source to Gold layer."""
        source_config = {
            'source_datastore_name': 'silver',
            'using_source_folder_path': False,
            'staging_folder_path': ''
        }
        target_config = {
            'target_datastore_medallion_name': 'gold'
        }
        datastore_config = create_datastore_config(
            {'name': 'silver', 'medallion_layer': 'Silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lh-silver-123', 'workspace_id': 'ws-456'}
        )
        
        result = extract_lineage_information(
            source_config=source_config,
            target_config=target_config,
            datastore_config=datastore_config,
            merge_type='merge'
        )
        
        self.assertEqual(result['source_medallion_layer'], 'Silver', "Source medallion layer should be 'Silver'")
        self.assertEqual(result['source_type'], 'Fabric Lakehouse (Tables)', "Delta table source should be 'Fabric Lakehouse (Tables)'")
        self.assertEqual(result['target_medallion_layer'], 'Gold', "Target medallion layer should be 'Gold'")
        self.assertEqual(result['target_type'], 'Fabric Lakehouse', "Target type should be 'Fabric Lakehouse'")
    
    def test_target_warehouse_spark_connector(self):
        """Test lineage extraction when using warehouse_spark_connector merge type."""
        source_config = {
            'source_datastore_name': 'silver',
            'using_source_folder_path': False,
            'staging_folder_path': ''
        }
        target_config = {
            'target_datastore_medallion_name': 'gold'
        }
        datastore_config = create_datastore_config(
            {'name': 'silver', 'medallion_layer': 'Silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lh-silver-123', 'workspace_id': 'ws-456'}
        )
        
        result = extract_lineage_information(
            source_config=source_config,
            target_config=target_config,
            datastore_config=datastore_config,
            merge_type='warehouse_spark_connector'
        )
        
        self.assertEqual(result['source_medallion_layer'], 'Silver', "Source medallion layer should be 'Silver'")
        self.assertEqual(result['source_type'], 'Fabric Lakehouse (Tables)', "Delta table source should be 'Fabric Lakehouse (Tables)'")
        self.assertEqual(result['target_medallion_layer'], 'Gold', "Target medallion layer should be 'Gold'")
        self.assertEqual(result['target_type'], 'Fabric Warehouse', "warehouse_spark_connector should target 'Fabric Warehouse'")
    
    def test_bronze_to_silver_transformation(self):
        """Test standard Bronze to Silver transformation lineage."""
        source_config = {
            'source_datastore_name': 'bronze',
            'using_source_folder_path': False,
            'staging_folder_path': ''
        }
        target_config = {
            'target_datastore_medallion_name': 'silver'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'Bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'}
        )
        
        result = extract_lineage_information(
            source_config=source_config,
            target_config=target_config,
            datastore_config=datastore_config,
            merge_type='merge'
        )
        
        self.assertEqual(result['source_medallion_layer'], 'Bronze', "Source medallion layer should be 'Bronze'")
        self.assertEqual(result['source_type'], 'Fabric Lakehouse (Tables)', "Table source should be 'Fabric Lakehouse (Tables)'")
        self.assertEqual(result['target_medallion_layer'], 'Silver', "Target medallion layer should be 'Silver'")
        self.assertEqual(result['target_type'], 'Fabric Lakehouse', "Target type should be 'Fabric Lakehouse'")
    
    def test_result_contains_all_expected_keys(self):
        """Test that result dictionary contains all expected keys."""
        source_config = {
            'source_datastore_name': 'bronze',
            'using_source_folder_path': False,
            'staging_folder_path': ''
        }
        target_config = {
            'target_datastore_medallion_name': 'silver'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'Bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'}
        )
        
        result = extract_lineage_information(
            source_config=source_config,
            target_config=target_config,
            datastore_config=datastore_config,
            merge_type='merge'
        )
        
        expected_keys = ['source_medallion_layer', 'source_type', 'target_medallion_layer', 'target_type']
        for key in expected_keys:
            self.assertIn(key, result, f"Result should contain key '{key}'")
    
    def test_case_normalization_of_medallion_layers(self):
        """Test that medallion layer names are properly title-cased."""
        source_config = {
            'source_datastore_name': 'bronze',
            'using_source_folder_path': False,
            'staging_folder_path': ''
        }
        target_config = {
            'target_datastore_medallion_name': '  SILVER  '  # With whitespace and uppercase
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': '  bronze  ', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'}
        )
        
        result = extract_lineage_information(
            source_config=source_config,
            target_config=target_config,
            datastore_config=datastore_config,
            merge_type='merge'
        )
        
        # Should be title-cased
        self.assertEqual(result['source_medallion_layer'], 'Bronze', "Source layer should be title-cased to 'Bronze'")
        self.assertEqual(result['target_medallion_layer'], 'Silver', "Target layer should be title-cased to 'Silver'")


# =============================================================================
# EXTRACT FILE CONFIGURATION TESTS
# =============================================================================

class TestExtractFileConfiguration(TestConfigurationParsing):
    """Tests for extract_file_configuration function.
    
    This function extracts file-related configuration for CSV, JSON, Excel, 
    XML, and Parquet file ingestion.
    """
    
    def test_csv_default_configuration(self):
        """Test default CSV configuration extraction."""
        primary_config = {}
        
        result = extract_file_configuration(
            primary_config=primary_config,
            fail_on_new_schema=False
        )
        
        # Check defaults
        self.assertEqual(result['delimiter'], ',', "Default delimiter should be comma")
        self.assertTrue(result['file_has_header_row'], "Default file should have header row")
        self.assertEqual(result['sheet_name'], '', "Default sheet name should be empty")
        self.assertEqual(result['pandas_header_config'], 0, "pandas_header_config 0 means first row is header")
        self.assertFalse(result['multiline'], "Default multiline should be False")
        self.assertEqual(result['encoding'], 'utf-8', "Default encoding should be 'utf-8'")
        self.assertTrue(result['allow_missing_columns'], "Default allow_missing_columns should be True")
        self.assertFalse(result['process_one_file_at_a_time'], "Default process_one_file_at_a_time should be False")
    
    def test_csv_custom_delimiter(self):
        """Test CSV with custom delimiter (pipe, tab, semicolon)."""
        # Test pipe delimiter
        result_pipe = extract_file_configuration(
            primary_config={'source_details_delimiter': '|'},
            fail_on_new_schema=False
        )
        self.assertEqual(result_pipe['delimiter'], '|', "Pipe delimiter should be preserved")
        
        # Test tab delimiter
        result_tab = extract_file_configuration(
            primary_config={'source_details_delimiter': '\t'},
            fail_on_new_schema=False
        )
        self.assertEqual(result_tab['delimiter'], '\t', "Tab delimiter should be preserved")
        
        # Test semicolon delimiter
        result_semi = extract_file_configuration(
            primary_config={'source_details_delimiter': ';'},
            fail_on_new_schema=False
        )
        self.assertEqual(result_semi['delimiter'], ';', "Semicolon delimiter should be preserved")
    
    def test_file_without_header_row(self):
        """Test configuration when file has no header row."""
        primary_config = {
            'source_details_file_has_header_row': 'false'
        }
        
        result = extract_file_configuration(
            primary_config=primary_config,
            fail_on_new_schema=False
        )
        
        self.assertFalse(result['file_has_header_row'], "file_has_header_row should be False")
        self.assertIsNone(result['pandas_header_config'], "pandas_header_config should be None when no header")
    
    def test_excel_sheet_name_configuration(self):
        """Test Excel sheet name configuration."""
        primary_config = {
            'source_details_sheet_name': 'Sales2024'
        }
        
        result = extract_file_configuration(
            primary_config=primary_config,
            fail_on_new_schema=False
        )
        
        self.assertEqual(result['sheet_name'], 'Sales2024', "Excel sheet name should be preserved")
    
    def test_json_multiline_configuration(self):
        """Test JSON multiline configuration."""
        # Test multiline true
        result_multiline = extract_file_configuration(
            primary_config={'source_details_multiline': 'true'},
            fail_on_new_schema=False
        )
        self.assertTrue(result_multiline['multiline'], "multiline should be True when set to 'true'")
        
        # Test multiline false
        result_not_multiline = extract_file_configuration(
            primary_config={'source_details_multiline': 'false'},
            fail_on_new_schema=False
        )
        self.assertFalse(result_not_multiline['multiline'], "multiline should be False when set to 'false'")
    
    def test_custom_encoding(self):
        """Test custom file encoding configuration."""
        primary_config = {
            'source_details_encoding': 'ISO-8859-1'
        }
        
        result = extract_file_configuration(
            primary_config=primary_config,
            fail_on_new_schema=False
        )
        
        self.assertEqual(result['encoding'], 'ISO-8859-1', "Custom encoding should be preserved")
    
    def test_xml_xpath_configuration(self):
        """Test XML XPath configuration."""
        primary_config = {
            'source_details_xml_xpath': '/root/items/item'
        }
        
        result = extract_file_configuration(
            primary_config=primary_config,
            fail_on_new_schema=False
        )
        
        self.assertEqual(result['xml_xpath'], '/root/items/item', "XML xpath should be preserved")
    
    def test_fail_on_new_schema_affects_allow_missing_columns(self):
        """Test that fail_on_new_schema flag affects allow_missing_columns."""
        # When fail_on_new_schema is False, allow_missing_columns should be True
        result_allow = extract_file_configuration(
            primary_config={},
            fail_on_new_schema=False
        )
        self.assertTrue(result_allow['allow_missing_columns'], "allow_missing_columns should be True when fail_on_new_schema is False")
        
        # When fail_on_new_schema is True, allow_missing_columns should be False
        result_strict = extract_file_configuration(
            primary_config={},
            fail_on_new_schema=True
        )
        self.assertFalse(result_strict['allow_missing_columns'], "allow_missing_columns should be False when fail_on_new_schema is True")
    
    def test_process_one_file_at_a_time(self):
        """Test process_one_file_at_a_time configuration."""
        # Test true
        result_one = extract_file_configuration(
            primary_config={'source_details_process_one_file_at_a_time': 'true'},
            fail_on_new_schema=False
        )
        self.assertTrue(result_one['process_one_file_at_a_time'], "process_one_file_at_a_time should be True when set")
        
        # Test false (default)
        result_batch = extract_file_configuration(
            primary_config={'source_details_process_one_file_at_a_time': 'false'},
            fail_on_new_schema=False
        )
        self.assertFalse(result_batch['process_one_file_at_a_time'], "process_one_file_at_a_time should be False when disabled")
    
    def test_result_contains_all_expected_keys(self):
        """Test that result dictionary contains all expected keys."""
        result = extract_file_configuration(
            primary_config={},
            fail_on_new_schema=False
        )
        
        expected_keys = [
            'delimiter', 'file_has_header_row', 'sheet_name', 'pandas_header_config',
            'multiline', 'encoding', 'allow_missing_columns', 'parquet_schema_kwargs',
            'schema_kwargs', 'xml_xpath', 'xml_namespaces', 'process_one_file_at_a_time'
        ]
        for key in expected_keys:
            self.assertIn(key, result, f"Result should contain key '{key}'")


# =============================================================================
# FILE CONFIGURATION HELPER FUNCTION TESTS
# =============================================================================

class TestResolveFileHeaderSettings(TestConfigurationParsing):
    """Tests for _resolve_file_header_settings helper function."""
    
    def test_header_true_returns_correct_values(self):
        """Test that header=true returns correct boolean and pandas config."""
        primary_config = {'source_details_file_has_header_row': 'true'}
        
        file_has_header, pandas_config = _resolve_file_header_settings(primary_config)
        
        self.assertTrue(file_has_header, "file_has_header should be True")
        self.assertEqual(pandas_config, 0, "pandas_config should be 0 (first row is header)")
    
    def test_header_false_returns_correct_values(self):
        """Test that header=false returns correct boolean and pandas config."""
        primary_config = {'source_details_file_has_header_row': 'false'}
        
        file_has_header, pandas_config = _resolve_file_header_settings(primary_config)
        
        self.assertFalse(file_has_header, "file_has_header should be False")
        self.assertIsNone(pandas_config, "pandas_config should be None when no header")
    
    def test_default_is_true(self):
        """Test that default header setting is true."""
        primary_config = {}
        
        file_has_header, pandas_config = _resolve_file_header_settings(primary_config)
        
        self.assertTrue(file_has_header)
        self.assertEqual(pandas_config, 0)
    
    def test_case_insensitive(self):
        """Test that header value is case-insensitive."""
        for value in ['TRUE', 'True', 'TrUe']:
            primary_config = {'source_details_file_has_header_row': value}
            file_has_header, _ = _resolve_file_header_settings(primary_config)
            self.assertTrue(file_has_header, f"'{value}' should be parsed as True")
        
        for value in ['FALSE', 'False', 'FaLsE']:
            primary_config = {'source_details_file_has_header_row': value}
            file_has_header, _ = _resolve_file_header_settings(primary_config)
            self.assertFalse(file_has_header, f"'{value}' should be parsed as False")


class TestResolveEncoding(TestConfigurationParsing):
    """Tests for _resolve_encoding helper function."""
    
    def test_default_encoding_is_utf8(self):
        """Test that default encoding is UTF-8."""
        result = _resolve_encoding({})
        self.assertEqual(result, 'utf-8', "Default encoding should be 'utf-8'")
    
    def test_custom_encoding(self):
        """Test custom encoding values."""
        encodings = ['ISO-8859-1', 'windows-1252', 'utf-16', 'ascii']
        
        for encoding in encodings:
            result = _resolve_encoding({'source_details_encoding': encoding})
            self.assertEqual(result, encoding, f"Encoding '{encoding}' should be preserved")


class TestResolveXmlSettings(TestConfigurationParsing):
    """Tests for _resolve_xml_settings helper function."""
    
    def test_no_xml_settings_returns_none(self):
        """Test that empty config returns None for both values."""
        xpath, namespaces = _resolve_xml_settings({})
        
        self.assertIsNone(xpath, "XPath should be None for empty config")
        self.assertIsNone(namespaces, "Namespaces should be None for empty config")
    
    def test_xpath_only(self):
        """Test XPath without namespaces."""
        primary_config = {'source_details_xml_xpath': '/root/items/item'}
        
        xpath, namespaces = _resolve_xml_settings(primary_config)
        
        self.assertEqual(xpath, '/root/items/item', "XPath should be preserved")
        self.assertIsNone(namespaces, "Namespaces should be None when not provided")
    
    def test_namespace_configuration(self):
        """Test XML namespace configuration."""
        primary_config = {
            'source_details_xml_xpath': '/ns:root/ns:item',
            'source_details_xml_namespaces_keys': 'ns,xsi',
            'source_details_xml_namespaces_values': 'http://example.com/ns,http://www.w3.org/2001/XMLSchema-instance'
        }
        
        xpath, namespaces = _resolve_xml_settings(primary_config)
        
        self.assertEqual(xpath, '/ns:root/ns:item', "XPath should be preserved")
        self.assertEqual(namespaces, {
            'ns': 'http://example.com/ns',
            'xsi': 'http://www.w3.org/2001/XMLSchema-instance'
        }, "Namespaces should be parsed into dictionary")
    
    def test_namespace_keys_without_values_raises_error(self):
        """Test that providing keys without values raises exception."""
        primary_config = {
            'source_details_xml_namespaces_keys': 'ns'
        }
        
        with self.assertRaises(Exception) as ctx:
            _resolve_xml_settings(primary_config)
        
        self.assertIn('Both xml namespace keys and values must be provided', str(ctx.exception))
    
    def test_namespace_values_without_keys_raises_error(self):
        """Test that providing values without keys raises exception."""
        primary_config = {
            'source_details_xml_namespaces_values': 'http://example.com/ns'
        }
        
        with self.assertRaises(Exception) as ctx:
            _resolve_xml_settings(primary_config)
        
        self.assertIn('Both xml namespace keys and values must be provided', str(ctx.exception))
    
    def test_mismatched_namespace_counts_raises_error(self):
        """Test that mismatched key/value counts raises exception."""
        primary_config = {
            'source_details_xml_namespaces_keys': 'ns,xsi',
            'source_details_xml_namespaces_values': 'http://example.com/ns'  # Only one value
        }
        
        with self.assertRaises(Exception) as ctx:
            _resolve_xml_settings(primary_config)
        
        self.assertIn('same number of entries', str(ctx.exception))


class TestResolveOnBadRecordsMode(TestConfigurationParsing):
    """Tests for _resolve_on_bad_records_mode helper function."""
    
    def test_fail_mode(self):
        """Test fail mode returns FAILFAST."""
        result = _resolve_on_bad_records_mode('fail')
        self.assertEqual(result, 'FAILFAST', "'fail' should return 'FAILFAST'")
    
    def test_drop_mode(self):
        """Test drop mode returns DROPMALFORMED."""
        result = _resolve_on_bad_records_mode('drop')
        self.assertEqual(result, 'DROPMALFORMED', "'drop' should return 'DROPMALFORMED'")
    
    def test_quarantine_mode(self):
        """Test quarantine mode returns PERMISSIVE."""
        result = _resolve_on_bad_records_mode('quarantine')
        self.assertEqual(result, 'PERMISSIVE', "'quarantine' should return 'PERMISSIVE'")
    
    def test_case_insensitive(self):
        """Test that mode value is case-insensitive."""
        self.assertEqual(_resolve_on_bad_records_mode('FAIL'), 'FAILFAST', "'FAIL' should be case-insensitive")
        self.assertEqual(_resolve_on_bad_records_mode('Drop'), 'DROPMALFORMED', "'Drop' should be case-insensitive")
        self.assertEqual(_resolve_on_bad_records_mode('QUARANTINE'), 'PERMISSIVE', "'QUARANTINE' should be case-insensitive")
    
    def test_empty_value_returns_none(self):
        """Test that empty value returns None."""
        result = _resolve_on_bad_records_mode('')
        self.assertIsNone(result, "Empty value should return None")
    
    def test_invalid_value_raises_exception(self):
        """Test that invalid value raises exception."""
        with self.assertRaises(Exception) as ctx:
            _resolve_on_bad_records_mode('invalid')
        
        self.assertIn('Invalid on_bad_records value', str(ctx.exception))
        self.assertIn('fail, drop, and quarantine', str(ctx.exception))


# =============================================================================
# CONFIG → DOWNSTREAM FUNCTION CONTRACT TESTS
# =============================================================================
# These tests validate that config parsing provides ALL required values for
# downstream functions. This prevents bugs like the custom ingestion watermark
# issue where downstream functions silently received empty required values.
# =============================================================================

class TestSourceConfigToIngestFromTableContract(TestConfigurationParsing):
    """
    Contract tests: parse_source_configuration outputs → ingest_from_fabric_table inputs.
    
    Validates that every scenario produces ALL required keys for downstream functions.
    Downstream functions: _ingest_from_table, _ingest_with_custom_transformation_function
    """
    
    # Required keys that must ALWAYS be present in source_config for table ingestion
    REQUIRED_SOURCE_CONFIG_KEYS = [
        'table_id',
        'source_query',
        'watermark_table_name',
        'source_datastore_name',
        'custom_source_function',
        'custom_source_function_notebook',
        'custom_table_ingestion_function',
        'custom_table_ingestion_function_notebook',
        'custom_file_ingestion_function',
        'custom_file_ingestion_function_notebook',
        'using_source_folder_path',
        'connection_id',
        'source_category',
        'file_extension',
        'expected_schema'
    ]
    
    def _assert_all_required_keys_present(self, result: dict, scenario: str):
        """Helper to verify all required keys are present."""
        for key in self.REQUIRED_SOURCE_CONFIG_KEYS:
            self.assertIn(key, result, f"Missing required key '{key}' for scenario: {scenario}")
    
    def _assert_no_none_values_for_strings(self, result: dict, scenario: str):
        """Helper to verify string values are not None (should be empty string if not set)."""
        string_keys = [
            'source_query', 'watermark_table_name', 'custom_source_function',
            'custom_source_function_notebook', 'custom_table_ingestion_function',
            'custom_table_ingestion_function_notebook', 'custom_file_ingestion_function',
            'custom_file_ingestion_function_notebook', 'connection_id', 'source_category',
            'file_extension', 'expected_schema'
        ]
        for key in string_keys:
            if key in result:
                self.assertIsNotNone(result[key], f"Key '{key}' should not be None (use empty string) for scenario: {scenario}")
    
    def test_table_based_ingestion_contract(self):
        """Contract: Table-based source must provide watermark_table_name for _ingest_from_table."""
        orchestration_metadata = {'Table_ID': 1, 'Target_Datastore': 'silver'}
        primary_config = {
            'source_details_table_name': 'bronze.dbo.sales',
            'watermark_details_table_name': 'bronze.dbo.sales'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'},
            {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lh-silver-789', 'workspace_id': 'ws-456'}
        )
        
        result = parse_source_configuration(orchestration_metadata, primary_config, datastore_config, '')
        
        self._assert_all_required_keys_present(result, "table-based ingestion")
        self._assert_no_none_values_for_strings(result, "table-based ingestion")
        
        # Contract: watermark_table_name must be fully qualified for _ingest_from_table
        self.assertIn('bronzeworkspace', result['watermark_table_name'].lower(),
                      "Contract violation: watermark_table_name must include workspace for _ingest_from_table")
        self.assertIn('bronze.dbo.sales', result['watermark_table_name'].lower(),
                      "Contract violation: watermark_table_name must include table name")
        
        # Contract: source_query must be non-empty for table-based ingestion
        self.assertTrue(result['source_query'], 
                        "Contract violation: source_query must be non-empty for table-based ingestion")
    
    def test_custom_transformation_function_without_watermark_contract(self):
        """Contract: Custom function without watermark must NOT fail downstream."""
        orchestration_metadata = {'Table_ID': 2, 'Target_Datastore': 'silver'}
        primary_config = {
            'source_details_custom_table_ingestion_function': 'ingest_api_data',
            'source_details_datastore_name': 'Bronze'
            # NO watermark_details_table_name
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'},
            {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lh-silver-789', 'workspace_id': 'ws-456'}
        )
        
        result = parse_source_configuration(orchestration_metadata, primary_config, datastore_config, '')
        
        self._assert_all_required_keys_present(result, "custom function without watermark")
        self._assert_no_none_values_for_strings(result, "custom function without watermark")
        
        # Contract: watermark_table_name should be empty string, NOT None
        self.assertEqual(result['watermark_table_name'], '',
                         "Contract violation: watermark_table_name should be empty string when not configured")
        
        # Contract: custom_table_ingestion_function must be set
        self.assertEqual(result['custom_table_ingestion_function'], 'ingest_api_data',
                         "Contract violation: custom_table_ingestion_function must be preserved")
    
    def test_custom_transformation_function_with_watermark_contract(self):
        """Contract: Custom function WITH watermark must have fully qualified watermark_table_name."""
        orchestration_metadata = {'Table_ID': 3, 'Target_Datastore': 'silver'}
        primary_config = {
            'source_details_custom_table_ingestion_function': 'ingest_incremental_api',
            'source_details_datastore_name': 'Bronze',
            'watermark_details_table_name': 'bronze.dbo.api_watermarks'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'},
            {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lh-silver-789', 'workspace_id': 'ws-456'}
        )
        
        result = parse_source_configuration(orchestration_metadata, primary_config, datastore_config, '')
        
        self._assert_all_required_keys_present(result, "custom function with watermark")
        self._assert_no_none_values_for_strings(result, "custom function with watermark")
        
        # Contract: watermark_table_name must be fully qualified for _ingest_with_custom_table_function
        self.assertIn('bronzeworkspace', result['watermark_table_name'].lower(),
                      "Contract violation: custom function watermark_table_name must include workspace")
        self.assertIn('bronze.dbo.api_watermarks', result['watermark_table_name'].lower(),
                      "Contract violation: watermark_table_name must include table name")
    
    def test_staging_folder_contract(self):
        """Contract: Staging folder source must have empty watermark_table_name."""
        orchestration_metadata = {'Table_ID': 4, 'Target_Datastore': 'bronze'}
        primary_config = {
            'source_details_table_name': 'external.data',
            'source_details_staging_folder_path': '/landing/files',
            'source_details_staging_lakehouse_name': 'StagingLakehouse'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'},
            {'name': 'staging', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-staging-123', 'workspace_id': 'ws-456'}
        )
        
        result = parse_source_configuration(orchestration_metadata, primary_config, datastore_config, '')
        
        self._assert_all_required_keys_present(result, "staging folder")
        self._assert_no_none_values_for_strings(result, "staging folder")
        
        # Contract: staging folder should NOT use table watermarks
        self.assertEqual(result['watermark_table_name'], '',
                         "Contract violation: staging_folder_path should clear watermark_table_name")
        
        # Contract: source_query should be empty for file-based ingestion
        self.assertEqual(result['source_query'], '',
                         "Contract violation: source_query must be empty for staging folder ingestion")
    
    def test_wildcard_folder_contract(self):
        """Contract: Wildcard folder source must have watermark_table_name if configured."""
        orchestration_metadata = {'Table_ID': 5, 'Target_Datastore': 'silver'}
        primary_config = {
            'source_details_table_name': 'files.data',
            'source_details_wildcard_folder_path': '/data/*/2024/*',
            'source_details_datastore_name': 'Bronze',
            'watermark_details_table_name': 'bronze.audit.file_watermarks'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'},
            {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lh-silver-789', 'workspace_id': 'ws-456'}
        )
        
        result = parse_source_configuration(orchestration_metadata, primary_config, datastore_config, '')
        
        self._assert_all_required_keys_present(result, "wildcard folder with watermark")
        self._assert_no_none_values_for_strings(result, "wildcard folder with watermark")
        
        # Contract: using_source_folder_path must be True
        self.assertTrue(result['using_source_folder_path'],
                        "Contract violation: using_source_folder_path must be True for wildcard paths")
        
        # Contract: watermark_table_name should be fully qualified if configured
        self.assertIn('bronzeworkspace', result['watermark_table_name'].lower(),
                      "Contract violation: watermark_table_name must include workspace when configured")
    
    def test_external_delta_table_contract(self):
        """Contract: External Delta table location must be preserved."""
        orchestration_metadata = {'Table_ID': 6, 'Target_Datastore': 'silver'}
        primary_config = {
            'source_details_table_name': 'external.delta_data',
            'source_details_input_delta_table_external_location': 'abfss://container@storage.dfs.core.windows.net/path/to/delta'
        }
        datastore_config = create_datastore_config(
            {'name': 'external', 'medallion_layer': 'bronze', 'workspace_name': 'ExternalWorkspace',
             'datastore_id': 'lh-external-123', 'workspace_id': 'ws-456'},
            {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lh-silver-789', 'workspace_id': 'ws-456'}
        )
        
        result = parse_source_configuration(orchestration_metadata, primary_config, datastore_config, '')
        
        self._assert_all_required_keys_present(result, "external delta table")
        
        # Contract: input_delta_table_external_location must be preserved for external Delta reads
        self.assertIn('input_delta_table_external_location', result,
                      "Contract violation: input_delta_table_external_location must be in result")
        self.assertEqual(result['input_delta_table_external_location'], 
                         'abfss://container@storage.dfs.core.windows.net/path/to/delta',
                         "Contract violation: external location must be preserved exactly")
    
    def test_source_workspace_name_required_for_table_query(self):
        """Contract: source_workspace_name must be set for table-based ingestion queries."""
        orchestration_metadata = {'Table_ID': 7, 'Target_Datastore': 'silver'}
        primary_config = {
            'source_details_table_name': 'bronze.dbo.customers',
            'watermark_details_table_name': 'bronze.dbo.customers'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'},
            {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lh-silver-789', 'workspace_id': 'ws-456'}
        )
        
        result = parse_source_configuration(orchestration_metadata, primary_config, datastore_config, '')
        
        # Contract: source_workspace_name must be set for building SELECT query
        self.assertIn('source_workspace_name', result,
                      "Contract violation: source_workspace_name must be in result")
        self.assertEqual(result['source_workspace_name'], 'BronzeWorkspace',
                         "Contract violation: source_workspace_name must be resolved from datastore_config")
        
        # Contract: source_query must include workspace name
        self.assertIn('BronzeWorkspace', result['source_query'],
                      "Contract violation: source_query must include resolved workspace name")

    def test_custom_source_function_contract(self):
        """Contract: custom_source_function must clear source_query and watermark_table_name."""
        orchestration_metadata = {'Table_ID': 300, 'Target_Datastore': 'bronze'}
        primary_config = {
            'source_details_custom_source_function': 'my_api_function',
            'source_details_custom_source_function_notebook': 'NB_External_API'
        }
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'}
        )

        result = parse_source_configuration(orchestration_metadata, primary_config, datastore_config, '')

        self._assert_all_required_keys_present(result, "custom source function")
        self._assert_no_none_values_for_strings(result, "custom source function")

        # Contract: source_query must be empty — no table-based query
        self.assertEqual(result['source_query'], '',
                         "Contract violation: custom_source_function should clear source_query")
        # Contract: watermark_table_name must be empty — function manages its own watermark
        self.assertEqual(result['watermark_table_name'], '',
                         "Contract violation: custom_source_function should clear watermark_table_name")
        # Contract: custom_source_function must be preserved
        self.assertEqual(result['custom_source_function'], 'my_api_function',
                         "Contract violation: custom_source_function must be preserved")
        self.assertEqual(result['custom_source_function_notebook'], 'NB_External_API',
                         "Contract violation: custom_source_function_notebook must be preserved")


class TestTargetConfigToWriteContract(TestConfigurationParsing):
    """
    Contract tests: parse_target_configuration outputs → write functions inputs.
    
    Validates target config provides all required values for downstream write operations.
    """
    
    REQUIRED_TARGET_CONFIG_KEYS = [
        'target_workspace_name',
        'target_datastore_id',
        'target_datastore_workspace_id',
        'target_table_name',
        'target_folder_path',
        'target_abfss_path',
        'default_merge_type',
        'schema_name_for_path',
        'table_name_for_path',
        'enforce_not_null',
        'lakehouse_table_output'
    ]
    
    def _assert_all_required_keys_present(self, result: dict, scenario: str):
        """Helper to verify all required keys are present."""
        for key in self.REQUIRED_TARGET_CONFIG_KEYS:
            self.assertIn(key, result, f"Missing required key '{key}' for scenario: {scenario}")
    
    def test_table_target_contract(self):
        """Contract: Table target must have all path components for Delta writes."""
        orchestration_metadata = {
            'Target_Entity': 'dbo.customers',
            'Target_Datastore': 'silver'
        }
        primary_config = {}
        datastore_config = create_datastore_config(
            {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lakehouse-123', 'workspace_id': 'workspace-456'}
        )
        
        result = parse_target_configuration(orchestration_metadata, primary_config, datastore_config)
        
        self._assert_all_required_keys_present(result, "table target")
        
        # Contract: schema_name_for_path and table_name_for_path must be set for table targets
        self.assertEqual(result['schema_name_for_path'], 'dbo',
                         "Contract violation: schema_name_for_path must be extracted from target_entity")
        self.assertEqual(result['table_name_for_path'], 'customers',
                         "Contract violation: table_name_for_path must be extracted from target_entity")
        
        # Contract: target_table_name must be fully qualified
        self.assertIn('SilverWorkspace', result['target_table_name'],
                      "Contract violation: target_table_name must include workspace name")
        
        # Contract: lakehouse_table_output must be True for table targets
        self.assertTrue(result['lakehouse_table_output'],
                        "Contract violation: lakehouse_table_output must be True for table targets")
    
    def test_file_target_contract(self):
        """Contract: File target must have folder_path and output_file merge type."""
        orchestration_metadata = {
            'Target_Entity': 'output/reports/daily',
            'Target_Datastore': 'silver'
        }
        primary_config = {}
        datastore_config = create_datastore_config(
            {'name': 'silver', 'medallion_layer': 'silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lakehouse-123', 'workspace_id': 'workspace-456'}
        )
        
        result = parse_target_configuration(orchestration_metadata, primary_config, datastore_config)
        
        self._assert_all_required_keys_present(result, "file target")
        
        # Contract: table components must be empty/None for file targets
        self.assertEqual(result['target_table_name'], '',
                         "Contract violation: target_table_name must be empty for file targets")
        self.assertIsNone(result['schema_name_for_path'],
                          "Contract violation: schema_name_for_path must be None for file targets")
        self.assertIsNone(result['table_name_for_path'],
                          "Contract violation: table_name_for_path must be None for file targets")
        
        # Contract: folder_path must be set
        self.assertEqual(result['target_folder_path'], 'output/reports/daily',
                         "Contract violation: target_folder_path must match target_entity")
        
        # Contract: merge_type must be output_file
        self.assertEqual(result['default_merge_type'], 'output_file',
                         "Contract violation: file targets must use 'output_file' merge type")
        
        # Contract: ABFSS path must use Files section
        self.assertIn('/Files/', result['target_abfss_path'],
                      "Contract violation: file targets must use /Files/ in ABFSS path")


class TestWatermarkConfigContract(TestConfigurationParsing):
    """
    Contract tests: parse_watermark_configuration outputs → ingestion function inputs.
    
    Validates watermark config provides all required values for incremental processing.
    """
    
    REQUIRED_WATERMARK_CONFIG_KEYS = [
        'watermark_column_name',
        'watermark_column_data_type',
        'use_watermark_column',
        'merge_type',
        'watermark_value',
        'use_change_data_feed'
    ]
    
    def _assert_all_required_keys_present(self, result: dict, scenario: str):
        """Helper to verify all required keys are present."""
        for key in self.REQUIRED_WATERMARK_CONFIG_KEYS:
            self.assertIn(key, result, f"Missing required key '{key}' for scenario: {scenario}")
    
    def test_watermark_with_column_contract(self):
        """Contract: Watermark with column must enable watermark filtering."""
        primary_config = {
            'watermark_details_column_name': 'modified_datetime',
            'watermark_details_data_type': 'datetime'
        }
        
        result = parse_watermark_configuration(
            primary_config=primary_config,
            default_merge_type='merge',
            default_watermark_column_name='delta__modified_datetime',
            staging_folder_path='',
            using_source_folder_path=False,
            watermark_value='2024-01-01 00:00:00'
        )
        
        self._assert_all_required_keys_present(result, "watermark with column")
        
        # Contract: use_watermark_column must be True when column is specified
        self.assertTrue(result['use_watermark_column'],
                        "Contract violation: use_watermark_column must be True when watermark column is specified")
        
        # Contract: watermark_column_name must be set
        self.assertEqual(result['watermark_column_name'], 'modified_datetime',
                         "Contract violation: watermark_column_name must be preserved")
    
    def test_cdf_contract(self):
        """Contract: Change Data Feed must override watermark settings."""
        primary_config = {
            'watermark_details_use_change_data_feed': 'true'
        }
        
        result = parse_watermark_configuration(
            primary_config=primary_config,
            default_merge_type='merge',
            default_watermark_column_name='delta__modified_datetime',
            staging_folder_path='',
            using_source_folder_path=False,
            watermark_value='5'  # CDF uses version numbers
        )
        
        self._assert_all_required_keys_present(result, "CDF enabled")
        
        # Contract: CDF must be enabled
        self.assertTrue(result['use_change_data_feed'],
                        "Contract violation: use_change_data_feed must be True")
        
        # Contract: CDF overrides watermark column (uses _commit_timestamp internally)
        self.assertEqual(result['watermark_column_name'], '',
                         "Contract violation: CDF should clear watermark_column_name")
        
        # Contract: soft delete settings must be set for CDF
        self.assertEqual(result['column_to_mark_source_data_deletion'], '_change_type',
                         "Contract violation: CDF must set column_to_mark_source_data_deletion to '_change_type'")
        self.assertEqual(result['delete_rows_with_value'], 'delete',
                         "Contract violation: CDF must set delete_rows_with_value to 'delete'")
    
    def test_staging_folder_clears_watermark_contract(self):
        """Contract: Staging folder must clear watermark column settings."""
        primary_config = {
            'watermark_details_column_name': 'modified_datetime',
            'watermark_details_data_type': 'datetime'
        }
        
        result = parse_watermark_configuration(
            primary_config=primary_config,
            default_merge_type='merge',
            default_watermark_column_name='delta__modified_datetime',
            staging_folder_path='/landing/files',  # Staging folder set
            using_source_folder_path=True,
            watermark_value='2024-01-01'
        )
        
        self._assert_all_required_keys_present(result, "staging folder")
        
        # Contract: staging folder must clear watermark column (uses file timestamps)
        self.assertEqual(result['watermark_column_name'], '',
                         "Contract violation: staging folder should clear watermark_column_name")
        self.assertEqual(result['watermark_column_data_type'], '',
                         "Contract violation: staging folder should clear watermark_column_data_type")
    
    def test_overwrite_preserves_watermark_default_contract(self):
        """Contract: Overwrite merge type should NOT affect watermark default (always true)."""
        primary_config = {
            'target_details_merge_type': 'overwrite'
        }
        
        result = parse_watermark_configuration(
            primary_config=primary_config,
            default_merge_type='merge',
            default_watermark_column_name='delta__modified_datetime',
            staging_folder_path='',
            using_source_folder_path=False,
            watermark_value='2024-01-01'
        )
        
        self._assert_all_required_keys_present(result, "overwrite merge")
        
        # Contract: use_watermark_column defaults to true regardless of merge type
        self.assertTrue(result['use_watermark_column'],
                         "Contract violation: use_watermark_column should default to True")
    
    def test_soft_delete_changes_merge_type_contract(self):
        """Contract: Soft delete configuration must change default merge type."""
        primary_config = {
            'target_details_column_to_mark_source_data_deletion': 'is_deleted',
            'target_details_delete_rows_with_value': 'true'
        }
        
        result = parse_watermark_configuration(
            primary_config=primary_config,
            default_merge_type='merge',
            default_watermark_column_name='delta__modified_datetime',
            staging_folder_path='',
            using_source_folder_path=False,
            watermark_value='2024-01-01'
        )
        
        self._assert_all_required_keys_present(result, "soft delete")
        
        # Contract: soft delete must change default merge type
        self.assertEqual(result['default_merge_type'], 'merge_and_delete',
                         "Contract violation: soft delete should change default_merge_type to 'merge_and_delete'")


class TestMedallionLayerDefaultsContract(TestConfigurationParsing):
    """
    Contract tests: determine_medallion_layer_defaults outputs → layer-specific processing.
    
    Validates that each layer returns appropriate defaults for downstream functions.
    """
    
    def test_bronze_defaults_contract(self):
        """Contract: Bronze layer must default to append with no watermark."""
        result = determine_medallion_layer_defaults('bronze')
        
        # Contract: Bronze defaults to append (raw data ingestion)
        self.assertEqual(result['default_merge_type'], 'append',
                         "Contract violation: Bronze must default to 'append' merge type")
        
        # Contract: Bronze has no default watermark column (file timestamps used)
        self.assertEqual(result['default_watermark_column_name'], '',
                         "Contract violation: Bronze must have empty default watermark column")
    
    def test_silver_defaults_contract(self):
        """Contract: Silver layer must default to merge with watermark."""
        result = determine_medallion_layer_defaults('silver')
        
        # Contract: Silver defaults to merge (data transformation)
        self.assertEqual(result['default_merge_type'], 'merge',
                         "Contract violation: Silver must default to 'merge' type")
        
        # Contract: Silver has default watermark column for incremental processing
        self.assertEqual(result['default_watermark_column_name'], 'delta__modified_datetime',
                         "Contract violation: Silver must default to 'delta__modified_datetime' watermark")
    
    def test_gold_defaults_contract(self):
        """Contract: Gold layer must default to merge with watermark."""
        result = determine_medallion_layer_defaults('gold')
        
        # Contract: Gold defaults to merge (analytics-ready data)
        self.assertEqual(result['default_merge_type'], 'merge',
                         "Contract violation: Gold must default to 'merge' type")
        
        # Contract: Gold has default watermark column for incremental processing
        self.assertEqual(result['default_watermark_column_name'], 'delta__modified_datetime',
                         "Contract violation: Gold must default to 'delta__modified_datetime' watermark")
    
    def test_invalid_layer_raises_contract(self):
        """Contract: Invalid medallion layer must raise ValueError."""
        with self.assertRaises(ValueError) as ctx:
            determine_medallion_layer_defaults('platinum')
        
        self.assertIn('Unsupported', str(ctx.exception),
                      "Contract violation: invalid layer must raise ValueError with 'Unsupported'")


class TestAdvancedProcessingConfigContract(TestConfigurationParsing):
    """
    Contract tests: parse_advanced_processing_configuration outputs → transformation functions.
    
    Validates advanced config provides all required values for data processing.
    """
    
    REQUIRED_ADVANCED_CONFIG_KEYS = [
        'liquid_clustering_columns',
        'fail_on_new_schema',
        'fail_on_column_data_type_change',
        'if_duplicate_primary_keys',
        'trim_column_names',
        'apply_case_column_names',
        'replace_non_alphanumeric_chars_with_underscore_in_column_names'
    ]
    
    def _assert_all_required_keys_present(self, result: dict, scenario: str):
        """Helper to verify all required keys are present."""
        for key in self.REQUIRED_ADVANCED_CONFIG_KEYS:
            self.assertIn(key, result, f"Missing required key '{key}' for scenario: {scenario}")
    
    def test_file_source_no_magic_defaults_contract(self):
        """Contract: File sources must NOT apply automatic column name transformations."""
        primary_config = {}
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        self._assert_all_required_keys_present(result, "file source defaults")
        
        # Contract: file sources default to no case change (user must configure explicitly)
        self.assertEqual(result['apply_case_column_names'], '',
                         "Contract violation: file sources must default to no case change")
        
        # Contract: file sources default to preserving column names (user must configure explicitly)
        self.assertFalse(result['replace_non_alphanumeric_chars_with_underscore_in_column_names'],
                        "Contract violation: file sources must default to preserving column names")
    
    def test_table_source_defaults_contract(self):
        """Contract: Table sources must preserve column names by default."""
        primary_config = {}
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        self._assert_all_required_keys_present(result, "table source defaults")
        
        # Contract: table sources default to no case change
        self.assertEqual(result['apply_case_column_names'], '',
                         "Contract violation: table sources must default to no case change")
        
        # Contract: table sources default to preserving non-alphanumeric chars
        self.assertFalse(result['replace_non_alphanumeric_chars_with_underscore_in_column_names'],
                         "Contract violation: table sources must default to preserving column names")
    
    def test_silver_layer_no_magic_cleansing_contract(self):
        """Contract: Silver layer must NOT apply automatic string cleansing."""
        primary_config = {}
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        # Contract: Silver defaults to no string trimming (user must configure explicitly)
        self.assertEqual(result['trim_data_in_string_columns'], '',
                         "Contract violation: Silver must NOT default to trim strings")
        
        # Contract: Silver defaults to no blank replacement (user must configure explicitly)
        self.assertEqual(result['replace_blank_with_null_in_string_columns'], '',
                         "Contract violation: Silver must NOT default to replace blanks")
    
    def test_bronze_layer_no_cleansing_contract(self):
        """Contract: Bronze layer must NOT apply string cleansing by default."""
        primary_config = {}
        
        result = parse_advanced_processing_configuration(
            primary_config=primary_config
        )
        
        # Contract: Bronze defaults to no string trimming
        self.assertEqual(result['trim_data_in_string_columns'], '',
                         "Contract violation: Bronze must NOT default to trim strings")
        
        # Contract: Bronze defaults to no blank replacement
        self.assertEqual(result['replace_blank_with_null_in_string_columns'], '',
                         "Contract violation: Bronze must NOT default to replace blanks")


class TestLineageInfoContract(TestConfigurationParsing):
    """
    Contract tests: extract_lineage_information outputs → logging and tracking.
    
    Validates lineage info provides consistent values for all scenarios.
    """
    
    REQUIRED_LINEAGE_KEYS = [
        'source_medallion_layer',
        'source_type',
        'target_medallion_layer',
        'target_type'
    ]
    
    def _assert_all_required_keys_present(self, result: dict, scenario: str):
        """Helper to verify all required keys are present."""
        for key in self.REQUIRED_LINEAGE_KEYS:
            self.assertIn(key, result, f"Missing required key '{key}' for scenario: {scenario}")
    
    def test_file_source_lineage_contract(self):
        """Contract: File sources must report Fabric Lakehouse (Files) type."""
        source_config = {
            'source_datastore_name': 'bronze',
            'staging_folder_path': '',
            'using_source_folder_path': True
        }
        target_config = {'target_datastore_medallion_name': 'silver'}
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'Bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'}
        )
        
        result = extract_lineage_information(source_config, target_config, datastore_config, 'merge')
        
        self._assert_all_required_keys_present(result, "file source")
        
        # Contract: file source type must be 'Fabric Lakehouse (Files)'
        self.assertEqual(result['source_type'], 'Fabric Lakehouse (Files)',
                         "Contract violation: file source must report 'Fabric Lakehouse (Files)'")
    
    def test_table_source_lineage_contract(self):
        """Contract: Table sources must report Fabric Lakehouse (Tables) type."""
        source_config = {
            'source_datastore_name': 'bronze',
            'staging_folder_path': '',
            'using_source_folder_path': False
        }
        target_config = {'target_datastore_medallion_name': 'silver'}
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'Bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'}
        )
        
        result = extract_lineage_information(source_config, target_config, datastore_config, 'merge')
        
        self._assert_all_required_keys_present(result, "table source")
        
        # Contract: table source type must be 'Fabric Lakehouse (Tables)'
        self.assertEqual(result['source_type'], 'Fabric Lakehouse (Tables)',
                         "Contract violation: table source must report 'Fabric Lakehouse (Tables)'")
    
    def test_warehouse_target_lineage_contract(self):
        """Contract: Warehouse Spark connector must report Fabric Warehouse type."""
        source_config = {
            'source_datastore_name': 'silver',
            'staging_folder_path': '',
            'using_source_folder_path': False
        }
        target_config = {'target_datastore_medallion_name': 'gold'}
        datastore_config = create_datastore_config(
            {'name': 'silver', 'medallion_layer': 'Silver', 'workspace_name': 'SilverWorkspace',
             'datastore_id': 'lh-silver-123', 'workspace_id': 'ws-456'}
        )
        
        result = extract_lineage_information(source_config, target_config, datastore_config, 'warehouse_spark_connector')
        
        self._assert_all_required_keys_present(result, "warehouse target")
        
        # Contract: warehouse_spark_connector must report 'Fabric Warehouse' target
        self.assertEqual(result['target_type'], 'Fabric Warehouse',
                         "Contract violation: warehouse_spark_connector must report 'Fabric Warehouse'")
    
    def test_medallion_layer_case_contract(self):
        """Contract: Medallion layer names must be Title Case."""
        source_config = {
            'source_datastore_name': 'bronze',
            'staging_folder_path': '',
            'using_source_folder_path': False
        }
        target_config = {'target_datastore_medallion_name': 'silver'}
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lh-bronze-123', 'workspace_id': 'ws-456'}
        )
        
        result = extract_lineage_information(source_config, target_config, datastore_config, 'merge')
        
        # Contract: medallion layers must be Title Case for consistent logging
        self.assertEqual(result['source_medallion_layer'], 'Bronze',
                         "Contract violation: source_medallion_layer must be Title Case")
        self.assertEqual(result['target_medallion_layer'], 'Silver',
                         "Contract violation: target_medallion_layer must be Title Case")


# =============================================================================
# FILE INGESTION PATHS CONTRACT TESTS
# =============================================================================

class TestFileIngestionPathsContract(TestConfigurationParsing):
    """
    Contract tests: parse_file_ingestion_paths outputs → ingest_raw_files inputs.
    
    Validates that file path parsing provides all required values for downstream
    file ingestion functions like ingest_raw_files, read_all_files_in_paths.
    """
    
    REQUIRED_FILE_PATH_KEYS = [
        'source_files_datastore_id',
        'source_files_datastore_workspace_id', 
        'source_files_lakehouse_path',
        'file_staging_path',
        'clean_up_temporary_path'
    ]
    
    def _assert_all_required_keys_present(self, result: dict, scenario: str):
        """Helper to verify all required keys are present."""
        for key in self.REQUIRED_FILE_PATH_KEYS:
            self.assertIn(key, result, f"Missing required key '{key}' for scenario: {scenario}")
    
    def test_file_paths_basic_contract(self):
        """Contract: Basic file path config must provide all lakehouse paths."""
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lakehouse-bronze-123', 'workspace_id': 'workspace-bronze-456'}
        )
        primary_config = {}
        
        result = parse_file_ingestion_paths(
            datastore_config=datastore_config,
            source_datastore_name='bronze',
            target_datastore_workspace_id='workspace-silver-789',
            target_datastore_id='lakehouse-silver-abc',
            table_id=100,
            wildcard_folder_path='',
            primary_config=primary_config
        )
        
        self._assert_all_required_keys_present(result, "basic file paths")
        
        # Contract: source path must be valid ABFSS format
        self.assertIn('abfss://', result['source_files_lakehouse_path'],
                      "Contract violation: source_files_lakehouse_path must be ABFSS format")
        self.assertIn('onelake.dfs.fabric.microsoft.com', result['source_files_lakehouse_path'],
                      "Contract violation: source_files_lakehouse_path must include OneLake host")
        
        # Contract: staging path must include table_id for uniqueness
        self.assertIn('100', result['file_staging_path'],
                      "Contract violation: file_staging_path must include table_id")
        self.assertIn('staging_for_file_ingestion', result['file_staging_path'],
                      "Contract violation: file_staging_path must be in staging folder")
    
    def test_excel_wildcard_cleanup_contract(self):
        """Contract: Excel/XML wildcard paths must enable cleanup."""
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lakehouse-123', 'workspace_id': 'workspace-456'}
        )
        
        for extension in ['.xlsx', '.xls', '.xml']:
            result = parse_file_ingestion_paths(
                datastore_config=datastore_config,
                source_datastore_name='bronze',
                target_datastore_workspace_id='workspace-789',
                target_datastore_id='lakehouse-abc',
                table_id=200,
                wildcard_folder_path=f'/data/files/*{extension}',
                primary_config={}
            )
            
            # Contract: Excel/XML wildcards must enable cleanup for temp files
            self.assertTrue(result['clean_up_temporary_path'],
                           f"Contract violation: wildcard {extension} must enable clean_up_temporary_path")
    
    def test_csv_wildcard_no_cleanup_contract(self):
        """Contract: CSV/Parquet wildcards should NOT enable cleanup."""
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lakehouse-123', 'workspace_id': 'workspace-456'}
        )
        
        for extension in ['.csv', '.parquet', '.json']:
            result = parse_file_ingestion_paths(
                datastore_config=datastore_config,
                source_datastore_name='bronze',
                target_datastore_workspace_id='workspace-789',
                target_datastore_id='lakehouse-abc',
                table_id=300,
                wildcard_folder_path=f'/data/files/*{extension}',
                primary_config={}
            )
            
            # Contract: CSV/Parquet/JSON should NOT need cleanup
            self.assertFalse(result['clean_up_temporary_path'],
                            f"Contract violation: wildcard {extension} should not enable cleanup")
    
    def test_primary_config_mutation_contract(self):
        """Contract: parse_file_ingestion_paths must add file_staging_path to primary_config."""
        datastore_config = create_datastore_config(
            {'name': 'bronze', 'medallion_layer': 'bronze', 'workspace_name': 'BronzeWorkspace',
             'datastore_id': 'lakehouse-123', 'workspace_id': 'workspace-456'}
        )
        primary_config = {'some_key': 'some_value'}
        
        parse_file_ingestion_paths(
            datastore_config=datastore_config,
            source_datastore_name='bronze',
            target_datastore_workspace_id='workspace-789',
            target_datastore_id='lakehouse-abc',
            table_id=400,
            wildcard_folder_path='',
            primary_config=primary_config
        )
        
        # Contract: primary_config must be mutated with file_staging_path
        self.assertIn('file_staging_path', primary_config,
                      "Contract violation: primary_config must receive file_staging_path")


class TestDimensionConfigContract(TestConfigurationParsing):
    """
    Contract tests: parse_dimension_table_configuration outputs → transformation_functions inputs.
    
    Validates dimension config provides all required values for SCD2 and surrogate key operations.
    """
    
    REQUIRED_DIMENSION_CONFIG_KEYS = [
        'dimension_table_key_column_name',
        'source_timestamp_column_name',
        'fact_table_data_load'
    ]
    
    def _assert_all_required_keys_present(self, result: dict, scenario: str):
        """Helper to verify all required keys are present."""
        for key in self.REQUIRED_DIMENSION_CONFIG_KEYS:
            self.assertIn(key, result, f"Missing required key '{key}' for scenario: {scenario}")
    
    def test_dimension_defaults_contract(self):
        """Contract: Default dimension config must provide sensible defaults."""
        primary_config = {}
        advanced_config = []
        
        result = parse_dimension_table_configuration(primary_config, advanced_config)
        
        self._assert_all_required_keys_present(result, "defaults")
        
        # Contract: default surrogate key column must be 'Key_SK'
        self.assertEqual(result['dimension_table_key_column_name'], 'Key_SK',
                         "Contract violation: default surrogate key column must be 'Key_SK'")
        
        # Contract: default timestamp column for SCD2
        self.assertEqual(result['source_timestamp_column_name'], 'delta__modified_datetime',
                         "Contract violation: default timestamp column must be 'delta__modified_datetime'")
        
        # Contract: fact_table_data_load must be empty list when no attach configs
        self.assertEqual(result['fact_table_data_load'], [],
                         "Contract violation: fact_table_data_load must be empty list by default")
    
    def test_scd2_enabled_contract(self):
        """Contract: SCD2 enabled must properly configure dimension table."""
        primary_config = {
            'target_details_source_timestamp_column_name': 'last_modified'
        }
        advanced_config = [
            {'advanced_settings': '{"Category": "create_surrogate_key", "column_name": "customer_sk", "type": "auto_increment"}'}
        ]
        
        result = parse_dimension_table_configuration(primary_config, advanced_config)
        
        self._assert_all_required_keys_present(result, "SCD2 enabled")
        
        # Contract: custom surrogate key column must be used
        self.assertEqual(result['dimension_table_key_column_name'], 'customer_sk',
                         "Contract violation: custom surrogate key column must be used")
        
        # Contract: custom timestamp column must be used
        self.assertEqual(result['source_timestamp_column_name'], 'last_modified',
                         "Contract violation: custom timestamp column must be used")
    
    def test_fact_table_attach_contract(self):
        """Contract: attach_dimension_surrogate_key configs must be extracted."""
        primary_config = {}
        advanced_config = [
            {'advanced_settings': '{"Category": "attach_dimension_surrogate_key", "dimension_table": "dim_customer", "key_column": "customer_sk"}'},
            {'advanced_settings': '{"Category": "attach_dimension_surrogate_key", "dimension_table": "dim_product", "key_column": "product_sk"}'},
            {'advanced_settings': '{"Category": "derived_column", "column_name": "total", "expression": "price * qty"}'}
        ]
        
        result = parse_dimension_table_configuration(primary_config, advanced_config)
        
        # Contract: must extract exactly 2 attach configs (not derived_column)
        self.assertEqual(len(result['fact_table_data_load']), 2,
                         "Contract violation: must extract attach_dimension_surrogate_key configs only")


class TestPrimaryKeyConfigContract(TestConfigurationParsing):
    """
    Contract tests: parse_primary_key_configuration outputs → merge/dedup functions inputs.
    
    Validates primary key config provides properly parsed key list.
    """
    
    def test_single_primary_key_contract(self):
        """Contract: Single primary key must be parsed to list."""
        orchestration_metadata = {'Primary_Keys': 'customer_id'}
        
        result = parse_primary_key_configuration(orchestration_metadata)
        
        self.assertIn('primary_keys', result,
                      "Contract violation: result must contain 'primary_keys' key")
        self.assertIsInstance(result['primary_keys'], list,
                              "Contract violation: primary_keys must be a list")
        self.assertEqual(result['primary_keys'], ['customer_id'],
                         "Contract violation: single key must be wrapped in list")
    
    def test_multiple_primary_keys_contract(self):
        """Contract: Multiple primary keys must be parsed and trimmed."""
        orchestration_metadata = {'Primary_Keys': 'order_id, customer_id, product_id'}
        
        result = parse_primary_key_configuration(orchestration_metadata)
        
        self.assertEqual(len(result['primary_keys']), 3,
                         "Contract violation: must parse all 3 primary keys")
        self.assertEqual(result['primary_keys'], ['order_id', 'customer_id', 'product_id'],
                         "Contract violation: keys must be trimmed and in correct order")
    
    def test_no_primary_keys_contract(self):
        """Contract: No primary keys must return empty list (not None)."""
        orchestration_metadata = {'Primary_Keys': None}
        
        result = parse_primary_key_configuration(orchestration_metadata)
        
        self.assertEqual(result['primary_keys'], [],
                         "Contract violation: None primary keys must return empty list")


class TestAdvancedConfigStepsContract(TestConfigurationParsing):
    """
    Contract tests: parse_advanced_configuration_steps outputs → transformation/quality functions.
    
    Validates advanced config steps are properly parsed into separate lists.
    """
    
    REQUIRED_ADVANCED_STEPS_KEYS = [
        'data_quality_steps',
        'data_transformation_steps'
    ]
    
    def test_empty_config_contract(self):
        """Contract: Empty config must return empty lists (not None)."""
        result = parse_advanced_configuration_steps([])
        
        for key in self.REQUIRED_ADVANCED_STEPS_KEYS:
            self.assertIn(key, result, f"Contract violation: result must contain '{key}'")
        
        self.assertEqual(result['data_quality_steps'], [],
                         "Contract violation: empty config must return empty data_quality_steps list")
        self.assertEqual(result['data_transformation_steps'], [],
                         "Contract violation: empty config must return empty data_transformation_steps list")
    
    def test_mixed_config_separation_contract(self):
        """Contract: Mixed configs must be separated into correct lists."""
        advanced_config = [
            {'Configuration_Category': 'data_quality', 'advanced_settings': '{"check": "not_null", "column": "id"}'},
            {'Configuration_Category': 'data_transformation_steps', 'advanced_settings': '{"Category": "derived_column", "column_name": "total"}'},
            {'Configuration_Category': 'data_quality', 'advanced_settings': '{"check": "unique", "column": "email"}'},
            {'Configuration_Category': 'data_transformation_steps', 'advanced_settings': '{"Category": "filter_data", "condition": "active = true"}'}
        ]
        
        result = parse_advanced_configuration_steps(advanced_config)
        
        # Contract: data quality steps must be extracted
        self.assertEqual(len(result['data_quality_steps']), 2,
                         "Contract violation: must extract exactly 2 data_quality_steps")
        
        # Contract: transformation steps must be extracted
        self.assertEqual(len(result['data_transformation_steps']), 2,
                         "Contract violation: must extract exactly 2 data_transformation_steps")
        
        # Contract: JSON must be parsed, not strings
        self.assertIsInstance(result['data_quality_steps'][0], dict,
                              "Contract violation: advanced_settings must be parsed as dicts")
        self.assertIn('check', result['data_quality_steps'][0],
                      "Contract violation: parsed dict must contain original keys")


class TestPerformanceConfigContract(TestConfigurationParsing):
    """
    Contract tests: parse_performance_configuration outputs → Spark setup functions.
    
    Validates performance config provides all required values.
    """
    
    REQUIRED_PERFORMANCE_CONFIG_KEYS = [
        'compute_statistics_on_columns',
        'compute_statistics_on_first_n_columns',
        'column_stats_configured',
        'use_spark_config_for_lakehouse'
    ]
    
    def test_default_performance_config_contract(self):
        """Contract: Default config must use target layer for Spark config."""
        primary_config = {}
        
        result = parse_performance_configuration(
            primary_config=primary_config,
            target_datastore_medallion_name='silver'
        )
        
        for key in self.REQUIRED_PERFORMANCE_CONFIG_KEYS:
            self.assertIn(key, result, f"Contract violation: result must contain '{key}'")
        
        # Contract: use_spark_config_for_lakehouse must default to target layer
        self.assertEqual(result['use_spark_config_for_lakehouse'], 'silver',
                         "Contract violation: must default to target_datastore_medallion_name")
        
        # Contract: column_stats_configured must be False when not configured
        self.assertFalse(result['column_stats_configured'],
                         "Contract violation: column_stats_configured must be False by default")
    
    def test_statistics_configured_contract(self):
        """Contract: Statistics config must set column_stats_configured flag."""
        primary_config = {
            'target_details_compute_statistics_on_columns': 'customer_id, order_date'
        }
        
        result = parse_performance_configuration(
            primary_config=primary_config,
            target_datastore_medallion_name='gold'
        )
        
        # Contract: column_stats_configured must be True when columns specified
        self.assertTrue(result['column_stats_configured'],
                        "Contract violation: column_stats_configured must be True when columns specified")


class TestSparkConfigContract(TestConfigurationParsing):
    """
    Contract tests: parse_spark_configuration outputs → apply_spark_configurations.
    
    Validates Spark config provides all required values for session setup.
    """
    
    REQUIRED_SPARK_CONFIG_KEYS = [
        'enable_change_data_feed',
        'spark_timestamp_rebase_mode_write',
        'spark_timestamp_rebase_mode_read'
    ]
    
    def test_default_spark_config_contract(self):
        """Contract: Default config must have safe defaults."""
        primary_config = {}
        
        result = parse_spark_configuration(primary_config)
        
        for key in self.REQUIRED_SPARK_CONFIG_KEYS:
            self.assertIn(key, result, f"Contract violation: result must contain '{key}'")
        
        # Contract: CDF must default to disabled
        self.assertFalse(result['enable_change_data_feed'],
                         "Contract violation: CDF must default to disabled")
    
    def test_cdf_enabled_contract(self):
        """Contract: CDF config must enable change data feed."""
        primary_config = {
            'target_details_enable_change_data_feed': 'true'
        }
        
        result = parse_spark_configuration(primary_config)
        
        # Contract: CDF must be enabled
        self.assertTrue(result['enable_change_data_feed'],
                        "Contract violation: CDF must be enabled when configured")


class TestFileConfigContract(TestConfigurationParsing):
    """
    Contract tests: extract_file_configuration outputs → file reader functions.
    
    Validates file config provides all required values for CSV/JSON/Parquet/Excel readers.
    """
    
    REQUIRED_FILE_CONFIG_KEYS = [
        'delimiter',
        'file_has_header_row',
        'sheet_name',
        'pandas_header_config',
        'multiline',
        'encoding',
        'allow_missing_columns',
        'parquet_schema_kwargs',
        'schema_kwargs',
        'xml_xpath',
        'xml_namespaces',
        'process_one_file_at_a_time',
        'expected_schema_string'
    ]
    
    def _assert_all_required_keys_present(self, result: dict, scenario: str):
        """Helper to verify all required keys are present."""
        for key in self.REQUIRED_FILE_CONFIG_KEYS:
            self.assertIn(key, result, f"Missing required key '{key}' for scenario: {scenario}")
    
    def test_csv_defaults_contract(self):
        """Contract: CSV defaults must be sensible for most files."""
        primary_config = {}
        
        result = extract_file_configuration(primary_config, fail_on_new_schema=False)
        
        self._assert_all_required_keys_present(result, "CSV defaults")
        
        # Contract: delimiter must default to comma
        self.assertEqual(result['delimiter'], ',',
                         "Contract violation: delimiter must default to comma")
        
        # Contract: header must default to True
        self.assertTrue(result['file_has_header_row'],
                        "Contract violation: file_has_header_row must default to True")
        
        # Contract: encoding must default to UTF-8
        self.assertEqual(result['encoding'], 'utf-8',
                         "Contract violation: encoding must default to utf-8")
        
        # Contract: allow_missing_columns must be True when fail_on_new_schema is False
        self.assertTrue(result['allow_missing_columns'],
                        "Contract violation: allow_missing_columns must be True when fail_on_new_schema is False")
    
    def test_fail_on_schema_disables_missing_columns_contract(self):
        """Contract: fail_on_new_schema must disable allow_missing_columns."""
        primary_config = {}
        
        result = extract_file_configuration(primary_config, fail_on_new_schema=True)
        
        # Contract: allow_missing_columns must be False when fail_on_new_schema is True
        self.assertFalse(result['allow_missing_columns'],
                         "Contract violation: allow_missing_columns must be False when fail_on_new_schema is True")
    
    def test_schema_preserved_contract(self):
        """Contract: Schema string must be preserved for post-read validation."""
        primary_config = {
            'source_details_schema': 'id INT, name STRING, amount DOUBLE'
        }
        
        result = extract_file_configuration(primary_config, fail_on_new_schema=False)
        
        # Contract: expected_schema_string must preserve original schema
        self.assertEqual(result['expected_schema_string'], 'id INT, name STRING, amount DOUBLE',
                         "Contract violation: expected_schema_string must preserve original schema")


class TestBuildSchemaKwargs(TestConfigurationParsing):
    """Tests for _build_schema_kwargs helper function."""
    
    def test_no_schema_returns_empty_dicts(self):
        """Test that no schema returns empty dictionaries."""
        parquet_kwargs, schema_kwargs = _build_schema_kwargs(None, None)
        
        self.assertEqual(parquet_kwargs, {}, "parquet_kwargs should be empty dict for None schema")
        self.assertEqual(schema_kwargs, {}, "schema_kwargs should be empty dict for None schema")
    
    def test_empty_string_schema_returns_empty_dicts(self):
        """Test that empty string schema returns empty dictionaries."""
        parquet_kwargs, schema_kwargs = _build_schema_kwargs('', None)
        
        self.assertEqual(parquet_kwargs, {}, "parquet_kwargs should be empty dict for empty string schema")
        self.assertEqual(schema_kwargs, {}, "schema_kwargs should be empty dict for empty string schema")
    
    def test_schema_with_mode(self):
        """Test schema configuration with mode."""
        from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType
        
        test_schema = 'id INT, name STRING, amount DOUBLE'
        
        parquet_kwargs, schema_kwargs = _build_schema_kwargs(test_schema, 'FAILFAST')
        
        # Function converts DDL string to StructType for Spark readers
        self.assertIn('schema', parquet_kwargs, "parquet_kwargs should contain schema key")
        self.assertIsInstance(parquet_kwargs['schema'], StructType, "parquet_kwargs schema should be StructType")
        self.assertEqual(len(parquet_kwargs['schema'].fields), 3, "Schema should have 3 fields")
        self.assertEqual(parquet_kwargs['schema'].fields[0].name, 'id', "First field should be 'id'")
        self.assertIsInstance(schema_kwargs['schema'], StructType, "schema_kwargs schema should be StructType")
        self.assertEqual(schema_kwargs['mode'], 'FAILFAST', "schema_kwargs should contain mode")
    
    def test_permissive_mode_adds_corrupt_record_column(self):
        """Test that PERMISSIVE mode adds corrupt record column name."""
        test_schema = 'id INT, name STRING'
        
        parquet_kwargs, schema_kwargs = _build_schema_kwargs(test_schema, 'PERMISSIVE')
        
        self.assertIn('columnNameOfCorruptRecord', schema_kwargs, "PERMISSIVE mode should add corrupt record column")
        self.assertEqual(schema_kwargs['columnNameOfCorruptRecord'], 'delta__corrupt_record', "Corrupt record column should be 'delta__corrupt_record'")
    
    def test_non_permissive_mode_no_corrupt_record_column(self):
        """Test that non-PERMISSIVE modes don't add corrupt record column."""
        test_schema = 'id INT, name STRING'
        
        parquet_kwargs, schema_kwargs = _build_schema_kwargs(test_schema, 'FAILFAST')
        
        self.assertNotIn('columnNameOfCorruptRecord', schema_kwargs, "FAILFAST mode should not add corrupt record column")


# =============================================================================
# CUSTOM STAGING PROCESSING TESTS
# =============================================================================

class TestParseCustomStagingParameters(TestConfigurationParsing):
    """Tests for parse_custom_staging_parameters function."""

    def test_successful_parse_with_json_strings(self):
        """Test successful parsing when all configs are JSON strings."""
        primary = json.dumps({
            'source_details_custom_staging_function': 'stage_api_data',
            'source_details_custom_staging_function_notebook': 'NB_Stage_Api'
        })
        target_ds = json.dumps([{'Datastore_Name': 'bronze', 'Datastore_ID': 'lh-123'}])
        source_ds = json.dumps([{'Datastore_Name': 'staging', 'Datastore_ID': 'lh-456'}])
        orch = json.dumps({'table_id': 'T001', 'processing_method': 'batch'})

        result = parse_custom_staging_parameters(
            watermark_value='2024-01-01',
            primary_config=primary,
            target_datastore_config=target_ds,
            source_datastore_config=source_ds,
            orchestration_metadata=orch,
            target_folderpath_w_ingestion_type='staging/data/20240101'
        )

        self.assertEqual(result['custom_staging_function'], 'stage_api_data')
        self.assertEqual(result['custom_staging_function_notebook'], 'NB_Stage_Api')
        self.assertEqual(result['metadata']['watermark_value'], '2024-01-01')
        self.assertIsInstance(result['metadata']['primary_config'], dict)
        self.assertIsInstance(result['metadata']['target_datastore_config'], list)
        self.assertEqual(result['metadata']['target_folderpath_w_ingestion_type'], 'staging/data/20240101')

    def test_successful_parse_with_dict_inputs(self):
        """Test successful parsing when configs are already dicts."""
        primary = {
            'source_details_custom_staging_function': 'my_func',
            'source_details_custom_staging_function_notebook': 'NB_My'
        }

        result = parse_custom_staging_parameters(
            watermark_value='',
            primary_config=primary,
            target_datastore_config={},
            source_datastore_config={},
            orchestration_metadata={},
            target_folderpath_w_ingestion_type='path/a'
        )

        self.assertEqual(result['custom_staging_function'], 'my_func')
        self.assertEqual(result['custom_staging_function_notebook'], 'NB_My')
        self.assertIsInstance(result['primary_config'], dict)

    def test_missing_custom_staging_function_raises_error(self):
        """Test that missing custom_staging_function raises ValueError."""
        primary = {'source_details_custom_staging_function_notebook': 'NB_My'}

        with self.assertRaises(ValueError) as ctx:
            parse_custom_staging_parameters(
                watermark_value='', primary_config=primary,
                target_datastore_config='{}', source_datastore_config='{}',
                orchestration_metadata='{}',
                target_folderpath_w_ingestion_type=''
            )
        self.assertIn('custom_staging_function', str(ctx.exception))

    def test_missing_custom_staging_function_notebook_raises_error(self):
        """Test that missing custom_staging_function_notebook raises ValueError."""
        primary = {'source_details_custom_staging_function': 'my_func'}

        with self.assertRaises(ValueError) as ctx:
            parse_custom_staging_parameters(
                watermark_value='', primary_config=primary,
                target_datastore_config='{}', source_datastore_config='{}',
                orchestration_metadata='{}',
                target_folderpath_w_ingestion_type=''
            )
        self.assertIn('custom_staging_function_notebook', str(ctx.exception))

    def test_empty_function_name_raises_error(self):
        """Test that an empty string function name raises ValueError."""
        primary = {
            'source_details_custom_staging_function': '',
            'source_details_custom_staging_function_notebook': 'NB_My'
        }

        with self.assertRaises(ValueError):
            parse_custom_staging_parameters(
                watermark_value='', primary_config=primary,
                target_datastore_config='{}', source_datastore_config='{}',
                orchestration_metadata='{}',
                target_folderpath_w_ingestion_type=''
            )

    def test_metadata_contains_all_keys(self):
        """Test that the returned metadata dict has all required keys."""
        primary = {
            'source_details_custom_staging_function': 'func',
            'source_details_custom_staging_function_notebook': 'NB_F'
        }

        result = parse_custom_staging_parameters(
            watermark_value='wm',
            primary_config=primary,
            target_datastore_config='{}',
            source_datastore_config='{}',
            orchestration_metadata='{}',
            target_folderpath_w_ingestion_type='folder'
        )

        expected_keys = {
            'watermark_value', 'primary_config', 'target_datastore_config',
            'source_datastore_config', 'orchestration_metadata',
            'target_folderpath_w_ingestion_type'
        }
        self.assertEqual(set(result['metadata'].keys()), expected_keys)


class TestBuildCustomStagingOutputPaths(TestConfigurationParsing):
    """Tests for build_custom_staging_output_paths function."""

    def test_builds_timestamped_folder_path(self):
        """Test custom staging folder paths are generated from the base staging folder."""
        run_time = datetime(2024, 1, 15, 10, 30, 45, tzinfo=timezone.utc)

        result = build_custom_staging_output_paths(
            staging_folder_path='staging/raw/',
            run_time=run_time
        )

        self.assertEqual(result, 'staging/raw/20240115103045')

    def test_builds_timestamped_folder_path_from_trigger_time(self):
        """Test custom staging uses trigger_time to preserve the timestamped folder shape."""
        result = build_custom_staging_output_paths(
            staging_folder_path='staging/raw/',
            trigger_time='2024-01-15T10:30:45Z'
        )

        self.assertEqual(result, 'staging/raw/20240115103045')

    def test_same_trigger_time_reuses_same_folder(self):
        """Test retries in the same orchestration run resolve to the same staging folder."""
        first_result = build_custom_staging_output_paths(
            staging_folder_path='staging/raw/',
            trigger_time='2024-01-15T10:30:45'
        )
        second_result = build_custom_staging_output_paths(
            staging_folder_path='staging/raw/',
            trigger_time='2024-01-15T10:30:45'
        )

        self.assertEqual(first_result, 'staging/raw/20240115103045')
        self.assertEqual(second_result, first_result)

    def test_missing_trigger_time_raises_error(self):
        """Test custom staging refuses to build a non-idempotent folder without trigger_time."""
        with self.assertRaises(ValueError) as ctx:
            build_custom_staging_output_paths(
                staging_folder_path='staging/raw/'
            )

        self.assertIn('Missing trigger_time', str(ctx.exception))

    def test_invalid_trigger_time_raises_error(self):
        """Test custom staging fails fast when trigger_time cannot be parsed deterministically."""
        with self.assertRaises(ValueError) as ctx:
            build_custom_staging_output_paths(
                staging_folder_path='staging/raw/',
                trigger_time='not-a-timestamp'
            )

        self.assertIn('Invalid trigger_time', str(ctx.exception))

    def test_builds_root_timestamp_when_base_path_missing(self):
        """Test custom staging still builds a timestamped folder when no base path is supplied."""
        run_time = datetime(2024, 1, 15, 10, 30, 45, tzinfo=timezone.utc)

        result = build_custom_staging_output_paths(
            staging_folder_path='',
            run_time=run_time
        )

        self.assertEqual(result, '20240115103045')


class TestMountAbfssPathForLocalAccess(TestConfigurationParsing):
    """Tests for _mount_abfss_path_for_local_access convenience wrapper."""

    def test_mount_abfss_path_wrapper_reuses_existing_helpers(self):
        """Test the wrapper mounts once and resolves the supplied ABFSS path locally."""
        original_mount = globals().get('_mount_lakehouse_for_local_access')
        original_convert = globals().get('_convert_abfss_paths_to_local')

        calls = {}

        try:
            def mount_stub(file_paths, table_id):
                calls['mount'] = (file_paths, table_id)
                return '/mount_table_9', '/synfs/mount_table_9', 'abfss://ws@onelake.dfs.fabric.microsoft.com/lh'

            def convert_stub(file_paths, local_mount_path, lakehouse_root):
                calls['convert'] = (file_paths, local_mount_path, lakehouse_root)
                return ['/synfs/mount_table_9/Files/staging/output/20240115/']

            globals()['_mount_lakehouse_for_local_access'] = mount_stub
            globals()['_convert_abfss_paths_to_local'] = convert_stub

            result = _mount_abfss_path_for_local_access(
                abfss_path='abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Files/staging/output/20240115/',
                table_id=9
            )
        finally:
            if original_mount is not None:
                globals()['_mount_lakehouse_for_local_access'] = original_mount
            if original_convert is not None:
                globals()['_convert_abfss_paths_to_local'] = original_convert

        self.assertEqual(calls['mount'][0], ['abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Files/staging/output/20240115/'])
        self.assertEqual(calls['mount'][1], 9)
        self.assertEqual(calls['convert'][0], ['abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Files/staging/output/20240115/'])
        self.assertEqual(result, (
            '/mount_table_9',
            '/synfs/mount_table_9/Files/staging/output/20240115/',
            '/synfs/mount_table_9',
            'abfss://ws@onelake.dfs.fabric.microsoft.com/lh'
        ))


class TestExecuteCustomStagingFunction(TestConfigurationParsing):
    """Tests for execute_custom_staging_function function."""

    def _make_globals_with_func(self, func_name, func):
        """Create a mock globals dict with a loaded function."""
        g = {func_name: func}
        return g

    def test_successful_execution(self):
        """Test successful custom function execution and result extraction."""
        def mock_staging(metadata, spark):
            return {'rows_copied': 42, 'next_watermark_value': '2024-06-15'}

        mock_globals = self._make_globals_with_func('mock_staging', mock_staging)

        # Patch instantiate_notebook to no-op
        original_instantiate = globals().get('instantiate_notebook')
        try:
            globals()['instantiate_notebook'] = lambda notebook_name: None
            # We need to also patch it in the function's scope — but since
            # execute_custom_staging_function calls instantiate_notebook directly
            # from its own scope (NB_Helper_Functions_3), we test via session_globals
            # where the function is actually looked up.
            result = execute_custom_staging_function(
                custom_staging_function='mock_staging',
                custom_staging_function_notebook='NB_Mock',
                metadata={'watermark_value': ''},
                spark_session=self.spark,
                session_globals=mock_globals
            )
        finally:
            if original_instantiate:
                globals()['instantiate_notebook'] = original_instantiate

        self.assertEqual(result['rows_copied'], 42)
        self.assertEqual(result['next_watermark_value'], '2024-06-15')

    def test_non_dict_result_raises_type_error(self):
        """Test that a function returning non-dict raises TypeError."""
        def bad_staging(metadata, spark):
            return "not a dict"

        mock_globals = self._make_globals_with_func('bad_staging', bad_staging)

        original_instantiate = globals().get('instantiate_notebook')
        try:
            globals()['instantiate_notebook'] = lambda notebook_name: None
            with self.assertRaises(TypeError) as ctx:
                execute_custom_staging_function(
                    custom_staging_function='bad_staging',
                    custom_staging_function_notebook='NB_Bad',
                    metadata={},
                    spark_session=self.spark,
                    session_globals=mock_globals
                )
            self.assertIn('must return a dict', str(ctx.exception))
        finally:
            if original_instantiate:
                globals()['instantiate_notebook'] = original_instantiate

    def test_missing_keys_default_gracefully(self):
        """Test that missing result keys default to 0 and empty string."""
        def minimal_staging(metadata, spark):
            return {}  # Missing both keys

        mock_globals = self._make_globals_with_func('minimal_staging', minimal_staging)

        original_instantiate = globals().get('instantiate_notebook')
        try:
            globals()['instantiate_notebook'] = lambda notebook_name: None
            result = execute_custom_staging_function(
                custom_staging_function='minimal_staging',
                custom_staging_function_notebook='NB_Min',
                metadata={},
                spark_session=self.spark,
                session_globals=mock_globals
            )
        finally:
            if original_instantiate:
                globals()['instantiate_notebook'] = original_instantiate

        self.assertEqual(result['rows_copied'], 0)
        self.assertEqual(result['next_watermark_value'], '')

    def test_function_not_found_raises_key_error(self):
        """Test that a missing function raises KeyError."""
        mock_globals = {}  # Function not loaded

        original_instantiate = globals().get('instantiate_notebook')
        try:
            globals()['instantiate_notebook'] = lambda notebook_name: None
            with self.assertRaises(KeyError):
                execute_custom_staging_function(
                    custom_staging_function='nonexistent_func',
                    custom_staging_function_notebook='NB_X',
                    metadata={},
                    spark_session=self.spark,
                    session_globals=mock_globals
                )
        finally:
            if original_instantiate:
                globals()['instantiate_notebook'] = original_instantiate


class TestBuildCustomStagingExitValue(TestConfigurationParsing):
    """Tests for build_custom_staging_exit_value function."""

    def test_basic_exit_value(self):
        """Test basic exit value construction."""
        result = build_custom_staging_exit_value(100, '2024-01-15')
        parsed = json.loads(result)
        self.assertEqual(parsed['rows_copied'], '100')
        self.assertEqual(parsed['next_watermark_value'], '2024-01-15')

    def test_zero_rows(self):
        """Test exit value with zero rows."""
        result = build_custom_staging_exit_value(0, '')
        parsed = json.loads(result)
        self.assertEqual(parsed['rows_copied'], '0')
        self.assertEqual(parsed['next_watermark_value'], '')

    def test_integer_rows_converted_to_string(self):
        """Test that integer rows_copied is converted to string."""
        result = build_custom_staging_exit_value(999, 'wm')
        parsed = json.loads(result)
        self.assertIsInstance(parsed['rows_copied'], str)

    def test_string_rows_stay_string(self):
        """Test that string rows_copied stays as string."""
        result = build_custom_staging_exit_value('42', 'val')
        parsed = json.loads(result)
        self.assertEqual(parsed['rows_copied'], '42')

    def test_result_is_valid_json(self):
        """Test that the result is valid JSON."""
        result = build_custom_staging_exit_value(10, '2024-12-31')
        # Should not raise
        parsed = json.loads(result)
        self.assertIn('rows_copied', parsed)
        self.assertIn('next_watermark_value', parsed)


class TestHandleCustomStaging(TestConfigurationParsing):
    """Tests for handle_custom_staging orchestration behavior."""

    def _make_source_config(self, source_category):
        return type('SourceConfig', (), {'source_category': source_category})()

    def test_non_custom_source_returns_none(self):
        """Test that non-custom sources skip custom staging entirely."""
        result = handle_custom_staging(
            logging_conn=None,
            batch_log_entry=object(),
            source_config=self._make_source_config('oracle'),
            primary_config={},
            datastore_config=[],
            orchestration_metadata={},
            spark_session=self.spark,
            session_globals={}
        )

        self.assertIsNone(result)

    def test_exit_after_staging_exits_with_finalized_payload(self):
        """Test that exit_after_staging finalizes and exits before downstream ingestion."""
        original_execute = globals().get('execute_custom_staging_for_batch')
        original_finalize = globals().get('finalize_staging_only_and_build_exit_value')
        original_notebookutils = globals().get('notebookutils')
        calls = []

        class ExitCalled(Exception):
            pass

        class NotebookExitStub:
            @staticmethod
            def exit(payload):
                raise ExitCalled(payload)

        class NotebookUtilsStub:
            notebook = NotebookExitStub()

        try:
            globals()['execute_custom_staging_for_batch'] = lambda **kwargs: {
                'rows_copied': 7,
                'next_watermark_value': 'wm-1',
                'source_details': 'custom staging'
            }

            def finalize_stub(**kwargs):
                calls.append(kwargs)
                return 'finalized-payload'

            globals()['finalize_staging_only_and_build_exit_value'] = finalize_stub
            globals()['notebookutils'] = NotebookUtilsStub()

            with self.assertRaises(ExitCalled) as ctx:
                handle_custom_staging(
                    logging_conn='conn',
                    batch_log_entry='log-entry',
                    source_config=self._make_source_config('custom_staging_notebook'),
                    primary_config={'source_details_exit_after_staging': 'true'},
                    datastore_config=[],
                    orchestration_metadata={'Table_ID': 1},
                    spark_session=self.spark,
                    session_globals={}
                )

            self.assertEqual(str(ctx.exception), 'finalized-payload')
            self.assertEqual(len(calls), 1)
            self.assertEqual(calls[0]['logging_conn'], 'conn')
            self.assertEqual(calls[0]['log_entry'], 'log-entry')
            self.assertEqual(calls[0]['staging_result']['rows_copied'], 7)
        finally:
            if original_execute is not None:
                globals()['execute_custom_staging_for_batch'] = original_execute
            if original_finalize is not None:
                globals()['finalize_staging_only_and_build_exit_value'] = original_finalize
            if original_notebookutils is not None:
                globals()['notebookutils'] = original_notebookutils

    def test_continue_after_staging_returns_staging_result(self):
        """Test that custom staging returns control to the normal processing flow when exit_after_staging is false."""
        original_execute = globals().get('execute_custom_staging_for_batch')

        try:
            globals()['execute_custom_staging_for_batch'] = lambda **kwargs: {
                'rows_copied': 3,
                'next_watermark_value': 'wm-2',
                'source_details': 'custom staging',
                'target_folderpath_w_ingestion_type': 'staging/raw/20240115103045'
            }

            result = handle_custom_staging(
                logging_conn='conn',
                batch_log_entry='log-entry',
                source_config=self._make_source_config('custom_staging_notebook'),
                primary_config={'source_details_exit_after_staging': 'false'},
                datastore_config=[],
                orchestration_metadata={'Table_ID': 1},
                spark_session=self.spark,
                session_globals={}
            )

            self.assertEqual(result['rows_copied'], 3)
            self.assertEqual(result['next_watermark_value'], 'wm-2')
            self.assertEqual(result['target_folderpath_w_ingestion_type'], 'staging/raw/20240115103045')
        finally:
            if original_execute is not None:
                globals()['execute_custom_staging_for_batch'] = original_execute


class TestValidateCustomStagingOutput(TestConfigurationParsing):
    """Tests for validating custom staging outputs before downstream ingestion."""

    def _make_entry(self, path, is_dir=False):
        return type('FsEntry', (), {
            'path': path,
            'name': path.rstrip('/').split('/')[-1],
            'isDir': is_dir
        })()

    def _make_notebookutils_stub(self, entries_by_path, calls):
        class FsStub:
            @staticmethod
            def ls(path):
                calls.append(path)
                return entries_by_path.get(path, [])

        return type('NotebookUtilsStub', (), {'fs': FsStub()})()

    def test_validate_custom_staging_output_accepts_direct_files(self):
        original_notebookutils = globals().get('notebookutils')
        calls = []
        target_path = 'abfss://ws-123@onelake.dfs.fabric.microsoft.com/lh-456/Files/staging/raw/20240115103045'
        entries_by_path = {
            target_path: [
                self._make_entry(f'{target_path}/data.json'),
                self._make_entry(f'{target_path}/data.zip')
            ]
        }

        try:
            globals()['notebookutils'] = self._make_notebookutils_stub(entries_by_path, calls)

            result = validate_custom_staging_output(
                source_datastore_config=create_datastore_config({
                    'name': 'staging',
                    'workspace_id': 'ws-123',
                    'datastore_id': 'lh-456'
                }),
                staging_lakehouse_name='staging',
                target_folderpath_w_ingestion_type='staging/raw/20240115103045',
                rows_copied=2,
                watermark_value='2024-01-15T10:30:45',
                lineage_info={}
            )
        finally:
            if original_notebookutils is not None:
                globals()['notebookutils'] = original_notebookutils

        self.assertEqual(calls, [target_path])
        self.assertEqual(result['target_folder_abfss_path'], target_path)
        self.assertEqual(result['staged_files'], [f'{target_path}/data.json', f'{target_path}/data.zip'])

    def test_validate_custom_staging_output_raises_no_data_for_empty_folder(self):
        original_notebookutils = globals().get('notebookutils')
        calls = []
        target_path = 'abfss://ws-123@onelake.dfs.fabric.microsoft.com/lh-456/Files/staging/raw/20240115103045'

        try:
            globals()['notebookutils'] = self._make_notebookutils_stub({target_path: []}, calls)

            with self.assertRaises(NoDataFoundError) as ctx:
                validate_custom_staging_output(
                    source_datastore_config=create_datastore_config({
                        'name': 'staging',
                        'workspace_id': 'ws-123',
                        'datastore_id': 'lh-456'
                    }),
                    staging_lakehouse_name='staging',
                    target_folderpath_w_ingestion_type='staging/raw/20240115103045',
                    rows_copied=0,
                    watermark_value='2024-01-15T10:30:45',
                    lineage_info={'source_type': 'Files'}
                )
        finally:
            if original_notebookutils is not None:
                globals()['notebookutils'] = original_notebookutils

        self.assertEqual(calls, [target_path])
        self.assertEqual(ctx.exception.source_details, target_path)

    def test_validate_custom_staging_output_rejects_subfolders(self):
        original_notebookutils = globals().get('notebookutils')
        target_path = 'abfss://ws-123@onelake.dfs.fabric.microsoft.com/lh-456/Files/staging/raw/20240115103045'
        entries_by_path = {
            target_path: [
                self._make_entry(f'{target_path}/nested', is_dir=True),
                self._make_entry(f'{target_path}/data.json')
            ]
        }

        try:
            globals()['notebookutils'] = self._make_notebookutils_stub(entries_by_path, [])

            with self.assertRaises(ValueError) as ctx:
                validate_custom_staging_output(
                    source_datastore_config=create_datastore_config({
                        'name': 'staging',
                        'workspace_id': 'ws-123',
                        'datastore_id': 'lh-456'
                    }),
                    staging_lakehouse_name='staging',
                    target_folderpath_w_ingestion_type='staging/raw/20240115103045',
                    rows_copied=1,
                    watermark_value='2024-01-15T10:30:45',
                    lineage_info={}
                )
        finally:
            if original_notebookutils is not None:
                globals()['notebookutils'] = original_notebookutils

        self.assertIn('direct child files only', str(ctx.exception))

    def test_validate_custom_staging_output_rejects_rows_without_files(self):
        original_notebookutils = globals().get('notebookutils')
        target_path = 'abfss://ws-123@onelake.dfs.fabric.microsoft.com/lh-456/Files/staging/raw/20240115103045'

        try:
            globals()['notebookutils'] = self._make_notebookutils_stub({target_path: []}, [])

            with self.assertRaises(ValueError) as ctx:
                validate_custom_staging_output(
                    source_datastore_config=create_datastore_config({
                        'name': 'staging',
                        'workspace_id': 'ws-123',
                        'datastore_id': 'lh-456'
                    }),
                    staging_lakehouse_name='staging',
                    target_folderpath_w_ingestion_type='staging/raw/20240115103045',
                    rows_copied=5,
                    watermark_value='2024-01-15T10:30:45',
                    lineage_info={}
                )
        finally:
            if original_notebookutils is not None:
                globals()['notebookutils'] = original_notebookutils

        self.assertIn('rows_copied > 0 but wrote no files', str(ctx.exception))


class TestExecuteCustomStagingForBatch(TestConfigurationParsing):
    """Tests for execute_custom_staging_for_batch metadata validation."""

    def _get_target_folderpath(self):
        return 'staging/raw/20240115103045'

    def _get_target_path(self):
        return 'abfss://ws-123@onelake.dfs.fabric.microsoft.com/lh-456/Files/staging/raw/20240115103045'

    def _make_entry(self, path, is_dir=False):
        return type('FsEntry', (), {
            'path': path,
            'name': path.rstrip('/').split('/')[-1],
            'isDir': is_dir
        })()

    def _make_notebookutils_stub(self, entries_by_path, fs_calls=None):
        fs_calls = fs_calls if fs_calls is not None else []

        class FsStub:
            @staticmethod
            def ls(path):
                fs_calls.append(('ls', path))
                return entries_by_path.get(path, [])

            @staticmethod
            def exists(path):
                fs_calls.append(('exists', path))
                return path in entries_by_path

            @staticmethod
            def rm(path, recurse=False):
                fs_calls.append(('rm', path, recurse))
                entries_by_path.pop(path, None)

            @staticmethod
            def mkdirs(path):
                fs_calls.append(('mkdirs', path))
                entries_by_path.setdefault(path, [])

        return type('NotebookUtilsStub', (), {'fs': FsStub()})()

    def _make_batch_log_entry(self):
        return type('BatchLogEntry', (), {
            'fabric_monitor_url': 'https://fabric/logs/123',
            'trigger_name': 'Manual',
            'trigger_step': 'Step 6',
            'trigger_id': 'trigger-123',
            'trigger_time': '2024-01-15T10:30:45',
            'source_medallion_layer': 'bronze',
            'source_type': 'Files',
            'target_medallion_layer': 'silver',
            'target_type': 'Lakehouse',
            'logging_endpoint': '',
            'logging_warehouse_name': ''
        })()

    def _run_custom_staging_batch(self, *, staged_entries, staging_result):
        original_execute = globals().get('execute_custom_staging_function')
        original_fetch_watermark = globals().get('fetch_watermark_details')
        original_build_paths = globals().get('build_custom_staging_output_paths')
        original_log_data_movement = globals().get('log_data_movement')
        original_log_and_print = globals().get('log_and_print')
        original_notebookutils = globals().get('notebookutils')

        target_path = self._get_target_path()
        entries_by_path = {target_path: list(staged_entries)}
        statuses = []
        log_messages = []

        try:
            def execute_custom_staging_function_stub(**kwargs):
                entries_by_path[target_path] = list(staged_entries)
                return dict(staging_result)

            globals()['execute_custom_staging_function'] = execute_custom_staging_function_stub
            globals()['fetch_watermark_details'] = lambda **kwargs: {'watermark_value': 'wm-prev'}
            globals()['build_custom_staging_output_paths'] = lambda **kwargs: self._get_target_folderpath()

            def log_data_movement_stub(conn, entry, status):
                statuses.append({
                    'status': status,
                    'records_processed': getattr(entry, 'records_processed', None),
                    'target_entity': getattr(entry, 'target_entity', None),
                    'watermark_value': getattr(entry, 'watermark_value', None)
                })

            def log_and_print_stub(message, level='info'):
                log_messages.append({'message': str(message), 'level': level})

            globals()['log_data_movement'] = log_data_movement_stub
            globals()['log_and_print'] = log_and_print_stub
            globals()['notebookutils'] = self._make_notebookutils_stub(entries_by_path)

            result = execute_custom_staging_for_batch(
                logging_conn='conn',
                batch_log_entry=self._make_batch_log_entry(),
                primary_config={
                    'source_details_staging_lakehouse_name': 'staging',
                    'source_details_staging_folder_path': 'staging/raw',
                    'source_details_custom_staging_function': 'stage_data',
                    'source_details_custom_staging_function_notebook': 'NB_Custom_Stage'
                },
                datastore_config=create_datastore_config({
                    'name': 'staging',
                    'workspace_id': 'ws-123',
                    'datastore_id': 'lh-456'
                }),
                orchestration_metadata={'Table_ID': 1},
                spark_session=self.spark,
                session_globals={}
            )

            return result, statuses, log_messages
        finally:
            if original_execute is not None:
                globals()['execute_custom_staging_function'] = original_execute
            if original_fetch_watermark is not None:
                globals()['fetch_watermark_details'] = original_fetch_watermark
            if original_build_paths is not None:
                globals()['build_custom_staging_output_paths'] = original_build_paths
            if original_log_data_movement is not None:
                globals()['log_data_movement'] = original_log_data_movement
            if original_log_and_print is not None:
                globals()['log_and_print'] = original_log_and_print
            if original_notebookutils is not None:
                globals()['notebookutils'] = original_notebookutils

    def test_missing_staging_folder_path_raises_error(self):
        """Test that custom staging fails fast when staging_folder_path is missing."""
        with self.assertRaises(ValueError) as ctx:
            execute_custom_staging_for_batch(
                logging_conn=None,
                batch_log_entry=object(),
                primary_config={
                    'source_details_staging_lakehouse_name': 'staging',
                    'source_details_custom_staging_function': 'stage_data',
                    'source_details_custom_staging_function_notebook': 'NB_Custom_Stage'
                },
                datastore_config=[],
                orchestration_metadata={'Table_ID': 1},
                spark_session=self.spark,
                session_globals={}
            )

        self.assertIn('source_details_staging_folder_path', str(ctx.exception))

    def test_uses_trigger_time_for_staging_folder_name(self):
        """Test custom staging derives the folder timestamp from the orchestration trigger time."""
        original_execute = globals().get('execute_custom_staging_function')
        original_fetch_watermark = globals().get('fetch_watermark_details')
        original_build_paths = globals().get('build_custom_staging_output_paths')
        original_log_data_movement = globals().get('log_data_movement')
        original_log_and_print = globals().get('log_and_print')
        original_notebookutils = globals().get('notebookutils')
        build_calls = []
        target_path = self._get_target_path()
        entries_by_path = {}

        try:
            def execute_custom_staging_function_stub(**kwargs):
                entries_by_path[target_path] = [self._make_entry(f'{target_path}/data.zip')]
                return {
                    'rows_copied': 1,
                    'next_watermark_value': 'wm-next'
                }

            globals()['execute_custom_staging_function'] = execute_custom_staging_function_stub
            globals()['fetch_watermark_details'] = lambda **kwargs: {'watermark_value': 'wm-prev'}

            def build_paths_stub(**kwargs):
                build_calls.append(kwargs)
                return self._get_target_folderpath()

            globals()['build_custom_staging_output_paths'] = build_paths_stub
            globals()['log_data_movement'] = lambda conn, entry, status: None
            globals()['log_and_print'] = lambda message, level='info': None
            globals()['notebookutils'] = self._make_notebookutils_stub(entries_by_path)

            execute_custom_staging_for_batch(
                logging_conn='conn',
                batch_log_entry=self._make_batch_log_entry(),
                primary_config={
                    'source_details_staging_lakehouse_name': 'staging',
                    'source_details_staging_folder_path': 'staging/raw',
                    'source_details_custom_staging_function': 'stage_data',
                    'source_details_custom_staging_function_notebook': 'NB_Custom_Stage'
                },
                datastore_config=create_datastore_config({
                    'name': 'staging',
                    'workspace_id': 'ws-123',
                    'datastore_id': 'lh-456'
                }),
                orchestration_metadata={'Table_ID': 1},
                spark_session=self.spark,
                session_globals={}
            )
        finally:
            if original_execute is not None:
                globals()['execute_custom_staging_function'] = original_execute
            if original_fetch_watermark is not None:
                globals()['fetch_watermark_details'] = original_fetch_watermark
            if original_build_paths is not None:
                globals()['build_custom_staging_output_paths'] = original_build_paths
            if original_log_data_movement is not None:
                globals()['log_data_movement'] = original_log_data_movement
            if original_log_and_print is not None:
                globals()['log_and_print'] = original_log_and_print
            if original_notebookutils is not None:
                globals()['notebookutils'] = original_notebookutils

        self.assertEqual(len(build_calls), 1)
        self.assertEqual(build_calls[0]['staging_folder_path'], 'staging/raw')
        self.assertEqual(build_calls[0]['trigger_time'], '2024-01-15T10:30:45')

    def test_existing_target_folder_is_cleared_before_custom_staging_runs(self):
        """Test reruns start from an empty deterministic folder instead of mixing old and new files."""
        original_execute = globals().get('execute_custom_staging_function')
        original_fetch_watermark = globals().get('fetch_watermark_details')
        original_build_paths = globals().get('build_custom_staging_output_paths')
        original_log_data_movement = globals().get('log_data_movement')
        original_log_and_print = globals().get('log_and_print')
        original_notebookutils = globals().get('notebookutils')
        target_path = self._get_target_path()
        fs_calls = []
        entries_by_path = {target_path: [self._make_entry(f'{target_path}/stale-file.parquet')]}

        try:
            def execute_custom_staging_function_stub(**kwargs):
                entries_by_path[target_path] = [self._make_entry(f'{target_path}/fresh-file.parquet')]
                return {
                    'rows_copied': 1,
                    'next_watermark_value': 'wm-next'
                }

            globals()['execute_custom_staging_function'] = execute_custom_staging_function_stub
            globals()['fetch_watermark_details'] = lambda **kwargs: {'watermark_value': 'wm-prev'}
            globals()['build_custom_staging_output_paths'] = lambda **kwargs: self._get_target_folderpath()
            globals()['log_data_movement'] = lambda conn, entry, status: None
            globals()['log_and_print'] = lambda message, level='info': None
            globals()['notebookutils'] = self._make_notebookutils_stub(entries_by_path, fs_calls=fs_calls)

            execute_custom_staging_for_batch(
                logging_conn='conn',
                batch_log_entry=self._make_batch_log_entry(),
                primary_config={
                    'source_details_staging_lakehouse_name': 'staging',
                    'source_details_staging_folder_path': 'staging/raw',
                    'source_details_custom_staging_function': 'stage_data',
                    'source_details_custom_staging_function_notebook': 'NB_Custom_Stage'
                },
                datastore_config=create_datastore_config({
                    'name': 'staging',
                    'workspace_id': 'ws-123',
                    'datastore_id': 'lh-456'
                }),
                orchestration_metadata={'Table_ID': 1},
                spark_session=self.spark,
                session_globals={}
            )
        finally:
            if original_execute is not None:
                globals()['execute_custom_staging_function'] = original_execute
            if original_fetch_watermark is not None:
                globals()['fetch_watermark_details'] = original_fetch_watermark
            if original_build_paths is not None:
                globals()['build_custom_staging_output_paths'] = original_build_paths
            if original_log_data_movement is not None:
                globals()['log_data_movement'] = original_log_data_movement
            if original_log_and_print is not None:
                globals()['log_and_print'] = original_log_and_print
            if original_notebookutils is not None:
                globals()['notebookutils'] = original_notebookutils

        self.assertEqual(
            fs_calls,
            [
                ('exists', target_path),
                ('rm', target_path, True),
                ('ls', target_path)
            ]
        )

    def test_files_exist_and_rows_zero_continues_with_warning(self):
        target_path = self._get_target_path()

        result, statuses, log_messages = self._run_custom_staging_batch(
            staged_entries=[
                self._make_entry(f'{target_path}/data.zip')
            ],
            staging_result={
                'rows_copied': 0,
                'next_watermark_value': 'wm-next'
            }
        )

        self.assertEqual(result['rows_copied'], 0)
        self.assertEqual(result['next_watermark_value'], 'wm-next')
        self.assertEqual([entry['status'] for entry in statuses], ['Started', 'Processed'])
        self.assertEqual(statuses[-1]['records_processed'], '0')
        self.assertTrue(any(entry['level'] == 'warning' for entry in log_messages))
        self.assertTrue(any('reported rows_copied = 0. Continuing because files were discovered' in entry['message'] for entry in log_messages))

    def test_no_files_and_rows_zero_raises_no_data_and_logs_processed(self):
        with self.assertRaises(NoDataFoundError):
            self._run_custom_staging_batch(
                staged_entries=[],
                staging_result={
                    'rows_copied': 0,
                    'next_watermark_value': 'wm-next'
                }
            )

        # Re-run to inspect logging side effects without reusing exception context internals.
        original_execute = globals().get('execute_custom_staging_function')
        original_fetch_watermark = globals().get('fetch_watermark_details')
        original_build_paths = globals().get('build_custom_staging_output_paths')
        original_log_data_movement = globals().get('log_data_movement')
        original_log_and_print = globals().get('log_and_print')
        original_notebookutils = globals().get('notebookutils')
        target_path = self._get_target_path()
        statuses = []

        try:
            globals()['execute_custom_staging_function'] = lambda **kwargs: {
                'rows_copied': 0,
                'next_watermark_value': 'wm-next'
            }
            globals()['fetch_watermark_details'] = lambda **kwargs: {'watermark_value': 'wm-prev'}
            globals()['build_custom_staging_output_paths'] = lambda **kwargs: self._get_target_folderpath()
            globals()['log_data_movement'] = lambda conn, entry, status: statuses.append(status)
            globals()['log_and_print'] = lambda message, level='info': None
            globals()['notebookutils'] = self._make_notebookutils_stub({target_path: []})

            with self.assertRaises(NoDataFoundError):
                execute_custom_staging_for_batch(
                    logging_conn='conn',
                    batch_log_entry=self._make_batch_log_entry(),
                    primary_config={
                        'source_details_staging_lakehouse_name': 'staging',
                        'source_details_staging_folder_path': 'staging/raw',
                        'source_details_custom_staging_function': 'stage_data',
                        'source_details_custom_staging_function_notebook': 'NB_Custom_Stage'
                    },
                    datastore_config=create_datastore_config({
                        'name': 'staging',
                        'workspace_id': 'ws-123',
                        'datastore_id': 'lh-456'
                    }),
                    orchestration_metadata={'Table_ID': 1},
                    spark_session=self.spark,
                    session_globals={}
                )
        finally:
            if original_execute is not None:
                globals()['execute_custom_staging_function'] = original_execute
            if original_fetch_watermark is not None:
                globals()['fetch_watermark_details'] = original_fetch_watermark
            if original_build_paths is not None:
                globals()['build_custom_staging_output_paths'] = original_build_paths
            if original_log_data_movement is not None:
                globals()['log_data_movement'] = original_log_data_movement
            if original_log_and_print is not None:
                globals()['log_and_print'] = original_log_and_print
            if original_notebookutils is not None:
                globals()['notebookutils'] = original_notebookutils

        self.assertEqual(statuses, ['Started', 'Processed'])

    def test_no_files_and_rows_positive_fails_and_logs_failed(self):
        original_execute = globals().get('execute_custom_staging_function')
        original_fetch_watermark = globals().get('fetch_watermark_details')
        original_build_paths = globals().get('build_custom_staging_output_paths')
        original_log_data_movement = globals().get('log_data_movement')
        original_log_and_print = globals().get('log_and_print')
        original_notebookutils = globals().get('notebookutils')
        target_path = self._get_target_path()
        statuses = []

        try:
            globals()['execute_custom_staging_function'] = lambda **kwargs: {
                'rows_copied': 5,
                'next_watermark_value': 'wm-next'
            }
            globals()['fetch_watermark_details'] = lambda **kwargs: {'watermark_value': 'wm-prev'}
            globals()['build_custom_staging_output_paths'] = lambda **kwargs: self._get_target_folderpath()
            globals()['log_data_movement'] = lambda conn, entry, status: statuses.append(status)
            globals()['log_and_print'] = lambda message, level='info': None
            globals()['notebookutils'] = self._make_notebookutils_stub({target_path: []})

            with self.assertRaises(ValueError) as ctx:
                execute_custom_staging_for_batch(
                    logging_conn='conn',
                    batch_log_entry=self._make_batch_log_entry(),
                    primary_config={
                        'source_details_staging_lakehouse_name': 'staging',
                        'source_details_staging_folder_path': 'staging/raw',
                        'source_details_custom_staging_function': 'stage_data',
                        'source_details_custom_staging_function_notebook': 'NB_Custom_Stage'
                    },
                    datastore_config=create_datastore_config({
                        'name': 'staging',
                        'workspace_id': 'ws-123',
                        'datastore_id': 'lh-456'
                    }),
                    orchestration_metadata={'Table_ID': 1},
                    spark_session=self.spark,
                    session_globals={}
                )
        finally:
            if original_execute is not None:
                globals()['execute_custom_staging_function'] = original_execute
            if original_fetch_watermark is not None:
                globals()['fetch_watermark_details'] = original_fetch_watermark
            if original_build_paths is not None:
                globals()['build_custom_staging_output_paths'] = original_build_paths
            if original_log_data_movement is not None:
                globals()['log_data_movement'] = original_log_data_movement
            if original_log_and_print is not None:
                globals()['log_and_print'] = original_log_and_print
            if original_notebookutils is not None:
                globals()['notebookutils'] = original_notebookutils

        self.assertIn('rows_copied > 0 but wrote no files', str(ctx.exception))
        self.assertEqual(statuses, ['Started', 'Failed'])

    def test_subfolders_fail_and_log_failed(self):
        original_execute = globals().get('execute_custom_staging_function')
        original_fetch_watermark = globals().get('fetch_watermark_details')
        original_build_paths = globals().get('build_custom_staging_output_paths')
        original_log_data_movement = globals().get('log_data_movement')
        original_log_and_print = globals().get('log_and_print')
        original_notebookutils = globals().get('notebookutils')
        target_path = self._get_target_path()
        statuses = []
        entries_by_path = {}

        try:
            def execute_custom_staging_function_stub(**kwargs):
                entries_by_path[target_path] = [
                    self._make_entry(f'{target_path}/unzipped', is_dir=True),
                    self._make_entry(f'{target_path}/data.csv')
                ]
                return {
                    'rows_copied': 1,
                    'next_watermark_value': 'wm-next'
                }

            globals()['execute_custom_staging_function'] = execute_custom_staging_function_stub
            globals()['fetch_watermark_details'] = lambda **kwargs: {'watermark_value': 'wm-prev'}
            globals()['build_custom_staging_output_paths'] = lambda **kwargs: self._get_target_folderpath()
            globals()['log_data_movement'] = lambda conn, entry, status: statuses.append(status)
            globals()['log_and_print'] = lambda message, level='info': None
            globals()['notebookutils'] = self._make_notebookutils_stub(entries_by_path)

            with self.assertRaises(ValueError) as ctx:
                execute_custom_staging_for_batch(
                    logging_conn='conn',
                    batch_log_entry=self._make_batch_log_entry(),
                    primary_config={
                        'source_details_staging_lakehouse_name': 'staging',
                        'source_details_staging_folder_path': 'staging/raw',
                        'source_details_custom_staging_function': 'stage_data',
                        'source_details_custom_staging_function_notebook': 'NB_Custom_Stage'
                    },
                    datastore_config=create_datastore_config({
                        'name': 'staging',
                        'workspace_id': 'ws-123',
                        'datastore_id': 'lh-456'
                    }),
                    orchestration_metadata={'Table_ID': 1},
                    spark_session=self.spark,
                    session_globals={}
                )
        finally:
            if original_execute is not None:
                globals()['execute_custom_staging_function'] = original_execute
            if original_fetch_watermark is not None:
                globals()['fetch_watermark_details'] = original_fetch_watermark
            if original_build_paths is not None:
                globals()['build_custom_staging_output_paths'] = original_build_paths
            if original_log_data_movement is not None:
                globals()['log_data_movement'] = original_log_data_movement
            if original_log_and_print is not None:
                globals()['log_and_print'] = original_log_and_print
            if original_notebookutils is not None:
                globals()['notebookutils'] = original_notebookutils

        self.assertIn('direct child files only', str(ctx.exception))
        self.assertEqual(statuses, ['Started', 'Failed'])
