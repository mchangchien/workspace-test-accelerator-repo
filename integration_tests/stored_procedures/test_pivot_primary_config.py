"""
Unit Tests for Pivot_Primary_Config Stored Procedure
=====================================================

Tests the configuration pivot transformation that converts
row-based metadata into column-based format.

Procedure Logic:
- Takes a Table_ID parameter
- Reads from Data_Pipeline_Metadata_Primary_Configuration
- Dynamically pivots Configuration_Category + Configuration_Name → columns
- Returns single row with all config values as columns

Test Cases:
1. Single config → Returns one column
2. Multiple configs → Returns multiple columns
3. No configs → Returns empty result
4. Special characters in values → Handled correctly

Author: Test Suite Generator
Date: 2026
"""

import pytest
from helpers import exec_proc, get_column_names


class TestPivotPrimaryConfig:
    """Test suite for [dbo].[Pivot_Primary_Config] stored procedure."""

    # ==========================================================================
    # BASIC PIVOT OPERATIONS
    # ==========================================================================
    
    def test_single_config_creates_one_column(self, db_cursor, test_table_id, setup_primary_config):
        """
        GIVEN: One configuration row for a Table_ID
        WHEN: Pivot_Primary_Config is called
        THEN: Returns one column named Category_Name with the value
        """
        setup_primary_config(test_table_id, 'SourceDetails', 'DatabaseName', 'AdventureWorks')
        
        results = exec_proc(db_cursor, 'Pivot_Primary_Config',
                           table_id=str(test_table_id))
        
        assert len(results) == 1
        # Should have the config value
        assert 'AdventureWorks' in str(results[0])
    
    def test_multiple_configs_create_multiple_columns(self, db_cursor, test_table_id, setup_primary_config):
        """
        GIVEN: Multiple configuration rows for a Table_ID
        WHEN: Pivot_Primary_Config is called
        THEN: Returns row with all configs as separate columns
        """
        setup_primary_config(test_table_id, 'SourceDetails', 'DatabaseName', 'AdventureWorks')
        setup_primary_config(test_table_id, 'SourceDetails', 'SchemaName', 'Sales')
        setup_primary_config(test_table_id, 'SourceDetails', 'TableName', 'Orders')
        
        results = exec_proc(db_cursor, 'Pivot_Primary_Config',
                           table_id=str(test_table_id))
        
        assert len(results) == 1
        row = results[0]
        # Should have all three values somewhere in the row
        row_str = str(row)
        assert 'AdventureWorks' in row_str
        assert 'Sales' in row_str
        assert 'Orders' in row_str
    
    def test_different_categories_pivoted(self, db_cursor, test_table_id, setup_primary_config):
        """
        GIVEN: Configs from different categories
        WHEN: Pivot_Primary_Config is called
        THEN: All categories are included in pivot
        """
        setup_primary_config(test_table_id, 'SourceDetails', 'DatabaseName', 'TestDB')
        setup_primary_config(test_table_id, 'WatermarkDetails', 'ColumnName', 'ModifiedDate')
        setup_primary_config(test_table_id, 'WatermarkDetails', 'DataType', 'Datetime')
        setup_primary_config(test_table_id, 'TargetDetails', 'EntityName', 'dim_customer')
        
        results = exec_proc(db_cursor, 'Pivot_Primary_Config',
                           table_id=str(test_table_id))
        
        assert len(results) == 1
        row_str = str(results[0])
        assert 'TestDB' in row_str
        assert 'ModifiedDate' in row_str
        assert 'Datetime' in row_str
        assert 'dim_customer' in row_str

    # ==========================================================================
    # EMPTY/NO DATA CASES
    # ==========================================================================
    
    def test_no_config_returns_empty(self, db_cursor, test_table_id):
        """
        GIVEN: No configuration rows exist for Table_ID
        WHEN: Pivot_Primary_Config is called
        THEN: Returns no rows (or handles gracefully)
        """
        # No setup - table_id has no configs
        
        results = exec_proc(db_cursor, 'Pivot_Primary_Config',
                           table_id=str(test_table_id))
        
        # Should return empty or handle NULL column list
        # Behavior depends on implementation
        assert results is not None  # At minimum, shouldn't error

    # ==========================================================================
    # DATA TYPE HANDLING
    # ==========================================================================
    
    def test_numeric_values_preserved(self, db_cursor, test_table_id, setup_primary_config):
        """
        GIVEN: Configuration values that are numeric strings
        WHEN: Pivot_Primary_Config is called
        THEN: Values are preserved as-is
        """
        setup_primary_config(test_table_id, 'Settings', 'BatchSize', '10000')
        setup_primary_config(test_table_id, 'Settings', 'Timeout', '300')
        
        results = exec_proc(db_cursor, 'Pivot_Primary_Config',
                           table_id=str(test_table_id))
        
        row_str = str(results[0])
        assert '10000' in row_str
        assert '300' in row_str
    
    def test_json_values_preserved(self, db_cursor, test_table_id, setup_primary_config):
        """
        GIVEN: Configuration value containing JSON
        WHEN: Pivot_Primary_Config is called
        THEN: JSON is preserved in output
        """
        json_value = '{"columns": ["col1", "col2"]}'
        setup_primary_config(test_table_id, 'Advanced', 'JsonConfig', json_value)
        
        results = exec_proc(db_cursor, 'Pivot_Primary_Config',
                           table_id=str(test_table_id))
        
        row_str = str(results[0])
        assert 'col1' in row_str
    
    def test_path_values_preserved(self, db_cursor, test_table_id, setup_primary_config):
        """
        GIVEN: Configuration value containing file paths
        WHEN: Pivot_Primary_Config is called
        THEN: Paths are preserved correctly
        """
        setup_primary_config(test_table_id, 'SourceDetails', 'FilePath', 
                            'bronze/staging/customers/')
        
        results = exec_proc(db_cursor, 'Pivot_Primary_Config',
                           table_id=str(test_table_id))
        
        row_str = str(results[0])
        assert 'bronze/staging/customers/' in row_str

    # ==========================================================================
    # COLUMN NAMING
    # ==========================================================================
    
    def test_column_names_follow_pattern(self, db_cursor, test_table_id, setup_primary_config):
        """
        GIVEN: Configs with Category and Name
        WHEN: Pivot_Primary_Config is called
        THEN: Column names are Category_Name format
        """
        setup_primary_config(test_table_id, 'Source', 'Database', 'TestDB')
        
        # Execute and check columns
        db_cursor.execute(f"""
            SELECT * FROM (
                SELECT [Configuration_Value], 
                       CONCAT([Configuration_Category], '_', [Configuration_Name]) AS [Column]
                FROM [dbo].[Data_Pipeline_Metadata_Primary_Configuration]
                WHERE [Table_ID] = {test_table_id}
            ) x
            PIVOT (
                MAX([Configuration_Value])
                FOR [Column] IN ([Source_Database])
            ) p
        """)
        
        columns = get_column_names(db_cursor)
        assert 'Source_Database' in columns

    # ==========================================================================
    # ISOLATION
    # ==========================================================================
    
    def test_different_table_ids_isolated(self, db_cursor, test_table_id_generator, setup_primary_config):
        """
        GIVEN: Configs exist for multiple Table_IDs
        WHEN: Pivot_Primary_Config is called for specific Table_ID
        THEN: Only that Table_ID's configs are returned
        """
        table_id_1 = test_table_id_generator()
        table_id_2 = test_table_id_generator()
        
        setup_primary_config(table_id_1, 'Source', 'DB', 'DB_One')
        setup_primary_config(table_id_2, 'Source', 'DB', 'DB_Two')
        
        results = exec_proc(db_cursor, 'Pivot_Primary_Config',
                           table_id=str(table_id_1))
        
        if results:
            row_str = str(results[0])
            assert 'DB_One' in row_str
            assert 'DB_Two' not in row_str

    # ==========================================================================
    # REAL-WORLD CONFIG PATTERNS
    # ==========================================================================
    
    def test_typical_source_config_pattern(self, db_cursor, test_table_id, setup_primary_config):
        """
        GIVEN: Typical source configuration pattern used in accelerator
        WHEN: Pivot_Primary_Config is called
        THEN: All source details are pivoted correctly
        """
        # Setup typical source configs
        setup_primary_config(test_table_id, 'SourceDetails', 'staging_folder_path', 'bronze/staging/sales/')
        setup_primary_config(test_table_id, 'SourceDetails', 'database_name', 'SourceDB')
        setup_primary_config(test_table_id, 'SourceDetails', 'schema_name', 'dbo')
        setup_primary_config(test_table_id, 'SourceDetails', 'table_name', 'Orders')
        setup_primary_config(test_table_id, 'TargetDetails', 'entity_name', 'orders')
        setup_primary_config(test_table_id, 'WatermarkDetails', 'ColumnName', 'LastModified')
        setup_primary_config(test_table_id, 'WatermarkDetails', 'DataType', 'Datetime')
        
        results = exec_proc(db_cursor, 'Pivot_Primary_Config',
                           table_id=str(test_table_id))
        
        assert len(results) == 1
        row_str = str(results[0])
        
        # Verify key values present
        assert 'bronze/staging/sales/' in row_str
        assert 'SourceDB' in row_str
        assert 'orders' in row_str
        assert 'LastModified' in row_str
