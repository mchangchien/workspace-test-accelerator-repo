"""
Unit Tests for NB_helper_functions_3 Configuration Parsing
===========================================================

This module provides comprehensive input/output-focused unit tests for configuration
parsing functions in the NB_helper_functions_3 module. Tests cover:
- Medallion layer defaults (Bronze, Silver, Gold)
- Primary key configuration parsing
- Advanced configuration steps (data quality, transformations)
- Dimension table configuration
- Warehouse configuration
- Performance configuration
- Spark configuration parsing
- Custom function path parsing

All tests follow a no-mocks policy and validate configuration parsing logic
with real dictionaries and metadata structures.

Test Structure:
- Each test creates configuration dictionaries
- Applies parsing functions
- Validates extracted values and defaults
- Checks edge cases (empty, malformed, missing keys)

Total Tests: 12 tests across 1 test class
- TestConfigurationParsing: 12 comprehensive config parsing tests

Author: Test Suite Generator
Date: 2025
"""

import unittest
from typing import Dict, Any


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


# ==============================================================================
# TEST CLASS: CONFIGURATION PARSING
# ==============================================================================

class TestConfigurationParsing(unittest.TestCase):
    """Test suite for configuration parsing functions."""
    
    @classmethod
    def setUpClass(cls):
        """Set up test fixtures for all tests."""
        # Get dynamic workspace name and ID from Fabric runtime context
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        cls.workspace_id = notebookutils.runtime.context.get("currentWorkspaceId")
        cls.metadata_files_datastore_id = notebookutils.lakehouse.get(metadata_lakehouse_name)['id']
    
    def test_determine_medallion_layer_defaults_bronze(self):
        """Test medallion defaults for Bronze layer (raw ingestion)."""
        
        result = determine_medallion_layer_defaults('bronze')
        
        # Verify mapping-like result with expected keys (dict or dataclass with mapping compatibility)
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
        self.assertIn('default_merge_type', result, "Result should contain 'default_merge_type' key")
        self.assertIn('default_watermark_column_name', result, "Result should contain 'default_watermark_column_name' key")
        
        # Bronze should use append and no watermark
        self.assertEqual(result['default_merge_type'], 'append', "Bronze layer should default to 'append' merge type")
        self.assertEqual(result['default_watermark_column_name'], '', "Bronze layer should have empty watermark column (raw data)")
    
    def test_determine_medallion_layer_defaults_silver(self):
        """Test medallion defaults for Silver layer (curated data)."""
        
        result = determine_medallion_layer_defaults('silver')
        
        # Verify result structure
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
        self.assertIn('default_merge_type', result, "Result should contain 'default_merge_type' key")
        self.assertIn('default_watermark_column_name', result, "Result should contain 'default_watermark_column_name' key")
        
        # Silver should use merge with modified_datetime watermark for incremental loads
        self.assertEqual(result['default_merge_type'], 'merge', "Silver layer should default to 'merge' merge type")
        self.assertEqual(result['default_watermark_column_name'], 'delta__modified_datetime', "Silver layer should use delta__modified_datetime for watermark")
    
    def test_determine_medallion_layer_defaults_gold(self):
        """Test medallion defaults for Gold layer (analytics-ready)."""
        
        result = determine_medallion_layer_defaults('gold')
        
        # Verify result structure
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
        self.assertIn('default_merge_type', result, "Result should contain 'default_merge_type' key")
        self.assertIn('default_watermark_column_name', result, "Result should contain 'default_watermark_column_name' key")
        
        # Gold should use merge with modified_datetime watermark for analytics
        self.assertEqual(result['default_merge_type'], 'merge', "Gold layer should default to 'merge' merge type")
        self.assertEqual(result['default_watermark_column_name'], 'delta__modified_datetime', "Gold layer should use delta__modified_datetime for watermark")
    
    def test_determine_medallion_layer_defaults_unknown_layer(self):
        """Test medallion defaults raise clear error for unsupported layers."""
        
        with self.assertRaises(ValueError) as ctx:
            determine_medallion_layer_defaults('platinum')
        self.assertIn("Unsupported target_datastore_medallion_name 'platinum'", str(ctx.exception))
        self.assertIn("'bronze'", str(ctx.exception))
    
    def test_parse_primary_key_configuration_single_key(self):
        """Test parsing primary key configuration with single key."""
        
        metadata = {
            'Primary_Keys': 'customer_id'
        }
        
        result = parse_primary_key_configuration(metadata)
        
        # Verify result structure
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
        self.assertIn('primary_keys', result, "Result should contain 'primary_keys' key")
        self.assertIsInstance(result['primary_keys'], list, "primary_keys should be a list")
        
        # Verify single key parsing
        self.assertEqual(len(result['primary_keys']), 1, "Should have exactly 1 primary key")
        self.assertEqual(result['primary_keys'], ['customer_id'], "Single primary key should be parsed correctly")
    
    def test_parse_primary_key_configuration_composite_keys(self):
        """Test parsing primary key configuration with multiple keys."""
        
        metadata = {
            'Primary_Keys': 'customer_id, order_id, line_item_id'
        }
        
        result = parse_primary_key_configuration(metadata)
        
        # Verify result structure
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
        self.assertIsInstance(result['primary_keys'], list, "primary_keys should be a list")
        
        # Should parse comma-separated list and trim whitespace
        self.assertEqual(len(result['primary_keys']), 3, "Should parse 3 primary keys from comma-separated list")
        self.assertEqual(result['primary_keys'][0], 'customer_id', "First key should be 'customer_id'")
        self.assertEqual(result['primary_keys'][1], 'order_id', "Second key should be 'order_id' (whitespace trimmed)")
        self.assertEqual(result['primary_keys'][2], 'line_item_id', "Third key should be 'line_item_id' (whitespace trimmed)")
        
        # Verify no extra whitespace in parsed keys
        for key in result['primary_keys']:
            self.assertEqual(key, key.strip(), f"Key '{key}' should have no leading/trailing whitespace")
    
    def test_parse_primary_key_configuration_empty(self):
        """Test parsing primary key configuration with no keys specified."""
        
        metadata = {
            'Primary_Keys': ''
        }
        
        result = parse_primary_key_configuration(metadata)
        
        # Verify result structure
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
        self.assertIn('primary_keys', result, "Result should contain 'primary_keys' key")
        
        # Should return empty list for empty string
        self.assertEqual(result['primary_keys'], [], "Empty string should result in empty list")
        self.assertEqual(len(result['primary_keys']), 0, "Empty primary keys should have length 0")
    
    def test_parse_primary_key_configuration_missing_key(self):
        """Test parsing primary key configuration when key is missing from metadata."""
        
        metadata = {}  # No Primary_Keys field
        
        result = parse_primary_key_configuration(metadata)
        
        # Verify result structure - should handle gracefully
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access even when key is missing")
        self.assertIn('primary_keys', result, "Result should contain 'primary_keys' key even when missing from metadata")
        
        # Should return empty list when key missing
        self.assertEqual(result['primary_keys'], [], "Missing Primary_Keys should result in empty list")
    
    def test_parse_advanced_configuration_steps_data_quality(self):
        """Test parsing advanced configuration steps for data quality."""
        
        advanced_config = [
            {
                'Configuration_Category': 'data_quality',
                'advanced_settings': '{"validation_type": "not_null", "column": "customer_id"}'
            },
            {
                'Configuration_Category': 'data_quality',
                'advanced_settings': '{"validation_type": "primary_key_uniqueness"}'
            }
        ]
        
        result = parse_advanced_configuration_steps(
            advanced_config=advanced_config
        )
        
        # Verify result structure
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
        self.assertIn('data_quality_steps', result, "Result should contain 'data_quality_steps' key")
        self.assertIn('data_transformation_steps', result, "Result should contain 'data_transformation_steps' key")
        
        # Should parse both data quality steps
        self.assertEqual(len(result['data_quality_steps']), 2, "Should parse 2 data quality steps")
        self.assertEqual(result['data_quality_steps'][0]['validation_type'], 'not_null', "First DQ step should be 'not_null'")
        self.assertEqual(result['data_quality_steps'][1]['validation_type'], 'primary_key_uniqueness', "Second DQ step should be 'primary_key_uniqueness'")
        
        # No transformation steps - verify separation of categories
        self.assertEqual(len(result['data_transformation_steps']), 0, "Should have no transformation steps when only DQ config provided")
        self.assertIsInstance(result['data_transformation_steps'], list, "data_transformation_steps should be a list")
    
    def test_parse_advanced_configuration_steps_transformations(self):
        """Test parsing advanced configuration steps for transformations."""
        
        advanced_config = [
            {
                'Configuration_Category': 'data_transformation_steps',
                'advanced_settings': '{"transformation": "rename_column", "old_name": "col1", "new_name": "column1"}'
            },
            {
                'Configuration_Category': 'data_transformation_steps',
                'advanced_settings': '{"transformation": "filter_data", "condition": "status = active"}'
            }
        ]
        
        result = parse_advanced_configuration_steps(
            advanced_config=advanced_config
        )
        
        # Verify result structure
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
        
        # No quality steps - verify separation of categories
        self.assertEqual(len(result['data_quality_steps']), 0, "Should have no DQ steps when only transformation config provided")
        
        # Should parse both transformation steps
        self.assertEqual(len(result['data_transformation_steps']), 2, "Should parse 2 transformation steps")
        self.assertEqual(result['data_transformation_steps'][0]['transformation'], 'rename_column', "First transformation should be 'rename_column'")
        self.assertEqual(result['data_transformation_steps'][1]['transformation'], 'filter_data', "Second transformation should be 'filter_data'")
        
        # Verify additional parsed fields from JSON
        self.assertEqual(result['data_transformation_steps'][0]['old_name'], 'col1', "Should parse 'old_name' from first transformation")
        self.assertEqual(result['data_transformation_steps'][0]['new_name'], 'column1', "Should parse 'new_name' from first transformation")
    
    def test_parse_advanced_configuration_steps_mixed(self):
        """Test parsing advanced configuration with mixed quality and transformation steps."""
        
        advanced_config = [
            {
                'Configuration_Category': 'data_quality',
                'advanced_settings': '{"validation_type": "schema_validation"}'
            },
            {
                'Configuration_Category': 'data_transformation_steps',
                'advanced_settings': '{"transformation": "aggregate"}'
            },
            {
                'Configuration_Category': 'data_quality',
                'advanced_settings': '{"validation_type": "validate_condition"}'
            }
        ]
        
        result = parse_advanced_configuration_steps(
            advanced_config=advanced_config
        )
        
        # Verify result structure
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
        
        # Should separate by category correctly
        self.assertEqual(len(result['data_quality_steps']), 2, "Should separate 2 data quality steps from mixed config")
        self.assertEqual(len(result['data_transformation_steps']), 1, "Should separate 1 transformation step from mixed config")
        
        # Verify correct categorization of DQ steps
        dq_types = [step['validation_type'] for step in result['data_quality_steps']]
        self.assertIn('schema_validation', dq_types, "DQ steps should include 'schema_validation'")
        self.assertIn('validate_condition', dq_types, "DQ steps should include 'validate_condition'")
        
        # Verify correct categorization of transformation step
        self.assertEqual(result['data_transformation_steps'][0]['transformation'], 'aggregate', "Transformation step should be 'aggregate'")
    
    def test_parse_advanced_configuration_steps_empty(self):
        """Test parsing advanced configuration with empty config list."""
        
        result = parse_advanced_configuration_steps(
            advanced_config=[]
        )
        
        # Verify result structure
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access for empty config")
        self.assertIn('data_quality_steps', result, "Result should contain 'data_quality_steps' key")
        self.assertIn('data_transformation_steps', result, "Result should contain 'data_transformation_steps' key")
        
        # Should return empty lists
        self.assertEqual(result['data_quality_steps'], [], "Empty config should return empty DQ steps list")
        self.assertEqual(result['data_transformation_steps'], [], "Empty config should return empty transformation steps list")
        self.assertEqual(len(result['data_quality_steps']), 0, "DQ steps should have length 0")
        self.assertEqual(len(result['data_transformation_steps']), 0, "Transformation steps should have length 0")
    
    def test_parse_dimension_table_configuration_enabled(self):
        """Test parsing dimension table configuration when dimensions enabled."""
        
        primary_config = {}
        
        advanced_config = [
            {
                'advanced_settings': json.dumps({
                    'Category': 'create_surrogate_key',
                    'column_name': 'customer_sk',
                    'type': 'auto_increment'
                })
            }
        ]
        
        result = parse_dimension_table_configuration(primary_config, advanced_config)
        
        # Verify result structure
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
        self.assertIn('dimension_table_key_column_name', result, "Result should contain 'dimension_table_key_column_name' key")
        
        # Should extract dimension_table_key_column_name from create_surrogate_key
        self.assertEqual(result['dimension_table_key_column_name'], 'customer_sk', "Should extract surrogate key column name from advanced config")
    
    def test_parse_dimension_table_configuration_disabled(self):
        """Test parsing dimension table configuration with defaults."""
        
        primary_config = {}
        
        advanced_config = []
        
        result = parse_dimension_table_configuration(primary_config, advanced_config)
        
        # Verify result structure
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
        self.assertIn('dimension_table_key_column_name', result, "Result should contain 'dimension_table_key_column_name' key")
        
        # Should return default surrogate key name (when no create_surrogate_key in advanced_config)
        self.assertEqual(result['dimension_table_key_column_name'], 'Key_SK', "Should use default 'Key_SK' when no surrogate key config")  # Default value
    
    def test_parse_warehouse_configuration_with_warehouse_target(self):
        """Test parsing warehouse configuration for SQL warehouse target."""
        
        datastore_config = create_datastore_config(
            {'name': 'metadata', 'medallion_layer': 'gold', 'workspace_name': 'Metadata',
             'datastore_id': 'wh-123', 'workspace_id': 'ws-456',
             'endpoint': 'ws-123.datawarehouse.fabric.microsoft.com', 'datastore_type': 'Warehouse'}
        )
        
        result = parse_warehouse_configuration(
            merge_type='warehouse_spark_connector',
            datastore_config=datastore_config,
            target_datastore_name='metadata',
            spark_module=spark
        )
        
        # Verify result structure
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
        self.assertIn('warehouse_configured', result, "Result should contain 'warehouse_configured' key")
        self.assertIn('warehouse_endpoint', result, "Result should contain 'warehouse_endpoint' key")
        
        # Should configure warehouse for warehouse_spark_connector merge type
        self.assertTrue(result['warehouse_configured'], "Warehouse should be configured for 'warehouse_spark_connector' merge type")
        self.assertIsInstance(result['warehouse_configured'], bool, "warehouse_configured should be a boolean")
        self.assertEqual(result['warehouse_endpoint'], 'ws-123.datawarehouse.fabric.microsoft.com', "Should extract warehouse endpoint from workspace variables")
        self.assertIsNotNone(result['warehouse_endpoint'], "Warehouse endpoint should not be None when configured")
    
    def test_parse_warehouse_configuration_lakehouse_target(self):
        """Test parsing warehouse configuration for lakehouse target (not warehouse)."""
        
        datastore_config = create_datastore_config(
            {'name': metadata_lakehouse_name, 'medallion_layer': 'bronze', 'workspace_name': 'Metadata',
             'datastore_id': 'lh-123', 'workspace_id': 'ws-456'}
        )
        
        result = parse_warehouse_configuration(
            merge_type='merge',  # Not 'warehouse_spark_connector'
            datastore_config=datastore_config,
            target_datastore_name=metadata_lakehouse_name,
            spark_module=spark
        )
        
        # Verify result structure
        self.assertIsInstance(result, dict, "Result should be a dictionary")
        self.assertIn('warehouse_configured', result, "Result should contain 'warehouse_configured' key")
        self.assertIn('warehouse_endpoint', result, "Result should contain 'warehouse_endpoint' key")
        
        # Should not configure warehouse for non-warehouse merge types
        self.assertFalse(result['warehouse_configured'], "Warehouse should not be configured for 'merge' merge type")
        self.assertIsNone(result['warehouse_endpoint'], "Warehouse endpoint should be None for lakehouse target")
    
    def test_parse_performance_configuration_with_settings(self):
        """Test parsing performance configuration with valid optimization settings."""
        
        primary_config = {
            'target_details_compute_statistics_on_columns': 'col1,col2,col3',
            'target_details_use_spark_config_for_lakehouse': 'silver'
        }
        
        result = parse_performance_configuration(
            primary_config=primary_config,
            target_datastore_medallion_name='silver'
        )
        
        # Verify result structure
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
        self.assertIn('column_stats_configured', result, "Result should contain 'column_stats_configured' key")
        self.assertIn('compute_statistics_on_columns', result, "Result should contain 'compute_statistics_on_columns' key")
        self.assertIn('compute_statistics_on_first_n_columns', result, "Result should contain 'compute_statistics_on_first_n_columns' key")
        self.assertIn('use_spark_config_for_lakehouse', result, "Result should contain 'use_spark_config_for_lakehouse' key")
        
        # Should extract performance settings from config
        self.assertTrue(result['column_stats_configured'], "Column stats should be configured when columns specified")
        self.assertEqual(result['compute_statistics_on_columns'], 'col1,col2,col3', "Should extract compute_statistics_on_columns from config")
        self.assertEqual(result['compute_statistics_on_first_n_columns'], '', "compute_statistics_on_first_n_columns should be empty when not configured")
        self.assertEqual(result['use_spark_config_for_lakehouse'], 'silver', "Should extract use_spark_config_for_lakehouse from config")

    def test_parse_performance_configuration_conflicting_statistics_raises(self):
        """Test Rule 88: both statistics configs set should raise ValueError."""
        primary_config = {
            'target_details_compute_statistics_on_columns': 'col1,col2,col3',
            'target_details_compute_statistics_on_first_n_columns': '10',
            'target_details_use_spark_config_for_lakehouse': 'silver'
        }

        with self.assertRaises(ValueError):
            parse_performance_configuration(
                primary_config=primary_config,
                target_datastore_medallion_name='silver'
            )
    
    def test_parse_performance_configuration_defaults(self):
        """Test parsing performance configuration with default/missing settings."""
        
        primary_config = {}
        
        result = parse_performance_configuration(
            primary_config=primary_config,
            target_datastore_medallion_name='bronze'
        )
        
        # Should handle missing settings gracefully with proper defaults
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access for empty config")
        self.assertIn('column_stats_configured', result, "Result should contain 'column_stats_configured' key")
        self.assertIn('compute_statistics_on_columns', result, "Result should contain 'compute_statistics_on_columns' key")
        self.assertIn('use_spark_config_for_lakehouse', result, "Result should contain 'use_spark_config_for_lakehouse' key")
        
        self.assertFalse(result['column_stats_configured'], "Column stats should not be configured when no columns specified")
        self.assertEqual(result['compute_statistics_on_columns'], '', "Should default to empty string for compute_statistics_on_columns")
        self.assertEqual(result['use_spark_config_for_lakehouse'], 'bronze', "Should fall back to target medallion name for Spark config")  # Falls back to target medallion
    
    def test_parse_spark_configuration_with_custom_settings(self):
        """Test parsing Spark configuration with custom settings."""
        
        primary_config = {
            'target_details_enable_change_data_feed': 'true',
            'target_details_spark_timestamp_rebase_mode': 'LEGACY',
            'source_details_spark_timestamp_rebase_mode': 'EXCEPTION'
        }
        
        result = parse_spark_configuration(primary_config)
        
        # Verify result structure
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
        self.assertIn('enable_change_data_feed', result, "Result should contain 'enable_change_data_feed' key")
        self.assertIn('spark_timestamp_rebase_mode_write', result, "Result should contain 'spark_timestamp_rebase_mode_write' key")
        self.assertIn('spark_timestamp_rebase_mode_read', result, "Result should contain 'spark_timestamp_rebase_mode_read' key")
        
        # Should extract Spark settings from config
        self.assertTrue(result['enable_change_data_feed'], "Change data feed should be enabled when 'true' in config")
        self.assertIsInstance(result['enable_change_data_feed'], bool, "enable_change_data_feed should be a boolean")
        self.assertEqual(result['spark_timestamp_rebase_mode_write'], 'LEGACY', "Should extract write rebase mode from config")
        self.assertEqual(result['spark_timestamp_rebase_mode_read'], 'EXCEPTION', "Should extract read rebase mode from config")
    
    def test_parse_spark_configuration_empty(self):
        """Test parsing Spark configuration with no custom settings."""
        
        primary_config = {}
        
        result = parse_spark_configuration(primary_config)
        
        # Verify result structure and defaults
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access for empty config")
        self.assertIn('enable_change_data_feed', result, "Result should contain 'enable_change_data_feed' key")
        self.assertIn('spark_timestamp_rebase_mode_write', result, "Result should contain 'spark_timestamp_rebase_mode_write' key")
        self.assertIn('spark_timestamp_rebase_mode_read', result, "Result should contain 'spark_timestamp_rebase_mode_read' key")
        
        # Should return proper defaults when config is empty
        self.assertFalse(result['enable_change_data_feed'], "Change data feed should default to False")
        self.assertIsInstance(result['enable_change_data_feed'], bool, "enable_change_data_feed should be a boolean")
        self.assertEqual(result['spark_timestamp_rebase_mode_write'], 'CORRECTED', "Write rebase mode should default to 'CORRECTED'")  # Default
        self.assertEqual(result['spark_timestamp_rebase_mode_read'], 'CORRECTED', "Read rebase mode should default to 'CORRECTED'")  # Default
    
    def test_parse_file_ingestion_paths_with_paths(self):
        """Test parsing file ingestion paths configuration."""
        
        datastore_config = create_datastore_config(
            {'name': metadata_lakehouse_name, 'medallion_layer': 'bronze', 'workspace_name': 'Metadata',
             'datastore_id': self.metadata_files_datastore_id, 'workspace_id': self.workspace_id}
        )
        
        primary_config = {}  # Will be mutated by function
        
        result = parse_file_ingestion_paths(
            datastore_config=datastore_config,
            source_datastore_name=metadata_lakehouse_name,
            target_datastore_workspace_id=self.workspace_id,
            target_datastore_id=metadata_lakehouse_name,
            table_id=100,
            wildcard_folder_path='',
            primary_config=primary_config
        )
        
        # Verify result structure - should contain all expected path keys
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access")
        self.assertIn('source_files_lakehouse_path', result, "Result should contain 'source_files_lakehouse_path' key")
        self.assertIn('file_staging_path', result, "Result should contain 'file_staging_path' key")
        self.assertIn('clean_up_temporary_path', result, "Result should contain 'clean_up_temporary_path' key")
        
        # Verify paths are not None
        self.assertIsNotNone(result['source_files_lakehouse_path'], "Source files path should not be None")
        
        # Check that primary_config was mutated with file_staging_path (side effect verification)
        self.assertIn('file_staging_path', primary_config, "Primary config should be mutated with file_staging_path")
        self.assertIsNotNone(primary_config['file_staging_path'], "file_staging_path in primary_config should not be None")
    
    def test_parse_file_ingestion_paths_empty(self):
        """Test parsing file ingestion paths with minimal configuration."""
        
        datastore_config = create_datastore_config(
            {'name': metadata_lakehouse_name, 'medallion_layer': 'bronze', 'workspace_name': 'Metadata',
             'datastore_id': self.metadata_files_datastore_id, 'workspace_id': self.workspace_id}
        )
        
        primary_config = {}
        
        result = parse_file_ingestion_paths(
            datastore_config=datastore_config,
            source_datastore_name=metadata_lakehouse_name,
            target_datastore_workspace_id=self.workspace_id,
            target_datastore_id=metadata_lakehouse_name,
            table_id=1,
            wildcard_folder_path='',
            primary_config=primary_config
        )
        
        # Should still return valid mapping structure with all expected keys
        self.assertTrue(hasattr(result, 'get'), "Result should support mapping-style access even for minimal config")
        self.assertIn('source_files_lakehouse_path', result, "Result should contain 'source_files_lakehouse_path' key")
        self.assertIn('file_staging_path', result, "Result should contain 'file_staging_path' key")
        self.assertIn('clean_up_temporary_path', result, "Result should contain 'clean_up_temporary_path' key")
        
        # Verify paths are not empty/None
        self.assertIsNotNone(result['source_files_lakehouse_path'], "Source files path should not be None for minimal config")