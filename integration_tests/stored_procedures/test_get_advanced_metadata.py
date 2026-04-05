"""
Unit Tests for Get_Advanced_Metadata Stored Procedure
======================================================

Tests the advanced configuration retrieval that returns
JSON-formatted settings for complex pipeline configurations.

Procedure Logic:
- Takes a Table_ID parameter
- Reads from Data_Pipeline_Metadata_Advanced_Configuration
- Groups by Category, Name, and Instance Number
- Aggregates attributes into JSON format
- Returns 'NoData' placeholder if no configs exist

Test Cases:
1. No config → Returns NoData placeholder
2. Single config → Returns JSON formatted result
3. Multiple instances → Returns ordered by instance number
4. Multiple categories → All categories returned

Author: Test Suite Generator
Date: 2026
"""

import pytest
import json
from helpers import exec_proc


class TestGetAdvancedMetadata:
    """Test suite for [dbo].[Get_Advanced_Metadata] stored procedure."""

    # ==========================================================================
    # NO DATA CASES
    # ==========================================================================
    
    def test_no_config_returns_nodata_placeholder(self, db_cursor, test_table_id):
        """
        GIVEN: No advanced configuration exists for Table_ID
        WHEN: Get_Advanced_Metadata is called
        THEN: Returns 'NoData' placeholder row
        """
        results = exec_proc(db_cursor, 'Get_Advanced_Metadata',
                           table_id=str(test_table_id))
        
        assert len(results) == 1
        # First column is Configuration_Category
        assert results[0][0] == 'NoData'
        # Third column is advanced_settings JSON
        assert results[0][2] == 'NoData'

    # ==========================================================================
    # SINGLE CONFIGURATION
    # ==========================================================================
    
    def test_single_config_returns_json(self, db_cursor, test_table_id, setup_advanced_config):
        """
        GIVEN: One advanced configuration with attributes
        WHEN: Get_Advanced_Metadata is called
        THEN: Returns JSON formatted configuration
        """
        # Setup a transformation config
        setup_advanced_config(test_table_id, 'Transformations', 'Rename', 1, 
                             'source_column', 'old_name')
        setup_advanced_config(test_table_id, 'Transformations', 'Rename', 1, 
                             'target_column', 'new_name')
        
        results = exec_proc(db_cursor, 'Get_Advanced_Metadata',
                           table_id=str(test_table_id))
        
        # Should have at least one result (excluding NoData)
        non_nodata = [r for r in results if r[0] != 'NoData']
        assert len(non_nodata) >= 1
        
        # Check JSON structure
        json_str = non_nodata[0][2]
        assert '"Category": "Rename"' in json_str
        assert 'source_column' in json_str or 'old_name' in json_str
    
    def test_config_category_in_result(self, db_cursor, test_table_id, setup_advanced_config):
        """
        GIVEN: Advanced configuration with a category
        WHEN: Get_Advanced_Metadata is called
        THEN: Configuration_Category is returned in first column
        """
        setup_advanced_config(test_table_id, 'DataQuality', 'NullCheck', 1,
                             'column_name', 'customer_id')
        
        results = exec_proc(db_cursor, 'Get_Advanced_Metadata',
                           table_id=str(test_table_id))
        
        non_nodata = [r for r in results if r[0] != 'NoData']
        assert len(non_nodata) >= 1
        assert non_nodata[0][0] == 'DataQuality'

    # ==========================================================================
    # MULTIPLE INSTANCES
    # ==========================================================================
    
    def test_multiple_instances_ordered(self, db_cursor, test_table_id, setup_advanced_config):
        """
        GIVEN: Multiple instances of same config type
        WHEN: Get_Advanced_Metadata is called
        THEN: Results are ordered by instance number
        """
        # First instance
        setup_advanced_config(test_table_id, 'Transformations', 'Rename', 1,
                             'source_column', 'col_a')
        setup_advanced_config(test_table_id, 'Transformations', 'Rename', 1,
                             'target_column', 'column_a')
        
        # Second instance
        setup_advanced_config(test_table_id, 'Transformations', 'Rename', 2,
                             'source_column', 'col_b')
        setup_advanced_config(test_table_id, 'Transformations', 'Rename', 2,
                             'target_column', 'column_b')
        
        results = exec_proc(db_cursor, 'Get_Advanced_Metadata',
                           table_id=str(test_table_id))
        
        non_nodata = [r for r in results if r[0] != 'NoData']
        assert len(non_nodata) >= 2
        
        # Should be ordered by instance number (column index 1)
        instance_numbers = [r[1] for r in non_nodata]
        assert instance_numbers == sorted(instance_numbers)
    
    def test_instance_number_in_result(self, db_cursor, test_table_id, setup_advanced_config):
        """
        GIVEN: Config with specific instance number
        WHEN: Get_Advanced_Metadata is called
        THEN: Instance number is returned in second column
        """
        setup_advanced_config(test_table_id, 'Cleansing', 'Trim', 5,
                             'column', 'description')
        
        results = exec_proc(db_cursor, 'Get_Advanced_Metadata',
                           table_id=str(test_table_id))
        
        non_nodata = [r for r in results if r[0] != 'NoData']
        assert len(non_nodata) >= 1
        assert non_nodata[0][1] == 5

    # ==========================================================================
    # MULTIPLE CATEGORIES
    # ==========================================================================
    
    def test_multiple_categories_returned(self, db_cursor, test_table_id, setup_advanced_config):
        """
        GIVEN: Configs from different categories
        WHEN: Get_Advanced_Metadata is called
        THEN: All categories are returned
        """
        # Transformation config
        setup_advanced_config(test_table_id, 'Transformations', 'Cast', 1,
                             'column', 'amount')
        setup_advanced_config(test_table_id, 'Transformations', 'Cast', 1,
                             'data_type', 'decimal(18,2)')
        
        # Data quality config
        setup_advanced_config(test_table_id, 'DataQuality', 'NotNull', 1,
                             'column', 'order_id')
        
        # Cleansing config
        setup_advanced_config(test_table_id, 'Cleansing', 'Upper', 1,
                             'column', 'country_code')
        
        results = exec_proc(db_cursor, 'Get_Advanced_Metadata',
                           table_id=str(test_table_id))
        
        non_nodata = [r for r in results if r[0] != 'NoData']
        categories = set(r[0] for r in non_nodata)
        
        assert 'Transformations' in categories
        assert 'DataQuality' in categories
        assert 'Cleansing' in categories

    # ==========================================================================
    # JSON FORMAT VALIDATION
    # ==========================================================================
    
    def test_json_contains_category_field(self, db_cursor, test_table_id, setup_advanced_config):
        """
        GIVEN: Advanced config
        WHEN: Get_Advanced_Metadata is called
        THEN: JSON output contains "Category" field with config name
        """
        setup_advanced_config(test_table_id, 'Transformations', 'Concat', 1,
                             'columns', 'first_name,last_name')
        
        results = exec_proc(db_cursor, 'Get_Advanced_Metadata',
                           table_id=str(test_table_id))
        
        non_nodata = [r for r in results if r[0] != 'NoData']
        json_str = non_nodata[0][2]
        
        assert '"Category": "Concat"' in json_str
    
    def test_json_contains_all_attributes(self, db_cursor, test_table_id, setup_advanced_config):
        """
        GIVEN: Config with multiple attributes
        WHEN: Get_Advanced_Metadata is called
        THEN: JSON contains all attribute name-value pairs
        """
        setup_advanced_config(test_table_id, 'Transformations', 'Expression', 1,
                             'column_name', 'full_address')
        setup_advanced_config(test_table_id, 'Transformations', 'Expression', 1,
                             'expression', "concat(street, ', ', city)")
        setup_advanced_config(test_table_id, 'Transformations', 'Expression', 1,
                             'data_type', 'string')
        
        results = exec_proc(db_cursor, 'Get_Advanced_Metadata',
                           table_id=str(test_table_id))
        
        non_nodata = [r for r in results if r[0] != 'NoData']
        json_str = non_nodata[0][2]
        
        assert 'column_name' in json_str
        assert 'expression' in json_str
        assert 'data_type' in json_str

    # ==========================================================================
    # ISOLATION
    # ==========================================================================
    
    def test_table_id_isolation(self, db_cursor, test_table_id_generator, setup_advanced_config):
        """
        GIVEN: Advanced configs exist for multiple Table_IDs
        WHEN: Get_Advanced_Metadata is called for specific Table_ID
        THEN: Only returns configs for that Table_ID
        """
        table_id_1 = test_table_id_generator()
        table_id_2 = test_table_id_generator()
        
        setup_advanced_config(table_id_1, 'Transform', 'TypeA', 1, 'attr', 'value_1')
        setup_advanced_config(table_id_2, 'Transform', 'TypeB', 1, 'attr', 'value_2')
        
        results = exec_proc(db_cursor, 'Get_Advanced_Metadata',
                           table_id=str(table_id_1))
        
        non_nodata = [r for r in results if r[0] != 'NoData']
        
        # Check only table_id_1 configs present
        all_json = ' '.join(str(r[2]) for r in non_nodata)
        assert 'value_1' in all_json
        assert 'value_2' not in all_json

    # ==========================================================================
    # REAL-WORLD PATTERNS
    # ==========================================================================
    
    def test_typical_transformation_pattern(self, db_cursor, test_table_id, setup_advanced_config):
        """
        GIVEN: Typical transformation configuration used in accelerator
        WHEN: Get_Advanced_Metadata is called
        THEN: Returns properly formatted transformation JSON
        """
        # Rename transformation
        setup_advanced_config(test_table_id, 'Transformations', 'Rename', 1,
                             'source_column', 'cust_id')
        setup_advanced_config(test_table_id, 'Transformations', 'Rename', 1,
                             'target_column', 'customer_id')
        
        # Cast transformation
        setup_advanced_config(test_table_id, 'Transformations', 'Cast', 2,
                             'column_name', 'order_amount')
        setup_advanced_config(test_table_id, 'Transformations', 'Cast', 2,
                             'data_type', 'decimal(18,2)')
        
        results = exec_proc(db_cursor, 'Get_Advanced_Metadata',
                           table_id=str(test_table_id))
        
        non_nodata = [r for r in results if r[0] != 'NoData']
        assert len(non_nodata) >= 2
        
        # Verify transformations are present
        all_json = ' '.join(str(r[2]) for r in non_nodata)
        assert 'Rename' in all_json
        assert 'Cast' in all_json
    
    def test_typical_data_quality_pattern(self, db_cursor, test_table_id, setup_advanced_config):
        """
        GIVEN: Typical data quality configuration
        WHEN: Get_Advanced_Metadata is called
        THEN: Returns properly formatted DQ config JSON
        """
        # Not null check
        setup_advanced_config(test_table_id, 'DataQuality', 'NotNull', 1,
                             'column_name', 'order_id')
        setup_advanced_config(test_table_id, 'DataQuality', 'NotNull', 1,
                             'action', 'quarantine')
        
        # Range check
        setup_advanced_config(test_table_id, 'DataQuality', 'Range', 2,
                             'column_name', 'quantity')
        setup_advanced_config(test_table_id, 'DataQuality', 'Range', 2,
                             'min_value', '0')
        setup_advanced_config(test_table_id, 'DataQuality', 'Range', 2,
                             'max_value', '10000')
        
        results = exec_proc(db_cursor, 'Get_Advanced_Metadata',
                           table_id=str(test_table_id))
        
        non_nodata = [r for r in results if r[0] != 'NoData']
        all_json = ' '.join(str(r[2]) for r in non_nodata)
        
        assert 'NotNull' in all_json
        assert 'Range' in all_json
        assert 'quarantine' in all_json
