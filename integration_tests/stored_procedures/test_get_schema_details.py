"""
Unit Tests for Get_Schema_Details Stored Procedure
===================================================

Tests the schema retrieval functionality for tracking
table schema snapshots.

Procedure Logic:
- Takes a Table_ID parameter
- Returns TOP 1 schema from Schema_Logs ordered by arrival time DESC
- Returns 'NoData' placeholder if no schema exists

Test Cases:
1. No schema → Returns NoData placeholder
2. Single schema → Returns that schema
3. Multiple schemas → Returns most recent
4. Schema details preserved

Author: Test Suite Generator
Date: 2026
"""

import pytest
from helpers import exec_proc


class TestGetSchemaDetails:
    """Test suite for [dbo].[Get_Schema_Details] stored procedure."""

    # ==========================================================================
    # NO DATA CASES
    # ==========================================================================
    
    def test_no_schema_returns_nodata(self, db_cursor, test_table_id):
        """
        GIVEN: No schema log exists for Table_ID
        WHEN: Get_Schema_Details is called
        THEN: Returns 'NoData' placeholder
        """
        results = exec_proc(db_cursor, 'Get_Schema_Details',
                           table_id=str(test_table_id))
        
        assert len(results) == 1
        assert results[0][0] == 'NoData'  # Schema_ID
        assert results[0][1] == 'NoData'  # Schema_Details

    # ==========================================================================
    # SINGLE SCHEMA
    # ==========================================================================
    
    def test_single_schema_returns_details(self, db_cursor, test_table_id, setup_schema_log):
        """
        GIVEN: One schema log exists for Table_ID
        WHEN: Get_Schema_Details is called
        THEN: Returns that schema's details
        """
        schema_details = '{"columns": [{"name": "id", "type": "int"}]}'
        setup_schema_log(
            table_id=test_table_id,
            datastore='Bronze',
            table_name='test_table',
            schema_id='SCHEMA_001',
            schema_details=schema_details,
            arrival_time='2025-06-15 10:00:00'
        )
        
        results = exec_proc(db_cursor, 'Get_Schema_Details',
                           table_id=str(test_table_id))
        
        # Filter out NoData placeholder if both returned
        actual_results = [r for r in results if r[0] != 'NoData']
        
        assert len(actual_results) >= 1
        result = actual_results[0]
        assert result[0] == 'SCHEMA_001'
        assert 'columns' in result[1]
    
    def test_schema_id_returned(self, db_cursor, test_table_id, setup_schema_log):
        """
        GIVEN: Schema log with specific ID
        WHEN: Get_Schema_Details is called
        THEN: Schema_ID is returned in first column
        """
        setup_schema_log(
            table_id=test_table_id,
            datastore='Silver',
            table_name='dim_customer',
            schema_id='SCH_DIM_CUST_V1',
            schema_details='{}',
            arrival_time='2025-06-15 10:00:00'
        )
        
        results = exec_proc(db_cursor, 'Get_Schema_Details',
                           table_id=str(test_table_id))
        
        actual_results = [r for r in results if r[0] != 'NoData']
        assert actual_results[0][0] == 'SCH_DIM_CUST_V1'

    # ==========================================================================
    # MULTIPLE SCHEMAS - RETURNS MOST RECENT
    # ==========================================================================
    
    def test_multiple_schemas_returns_latest(self, db_cursor, test_table_id, setup_schema_log):
        """
        GIVEN: Multiple schema logs exist for Table_ID
        WHEN: Get_Schema_Details is called
        THEN: Returns the most recent schema (by arrival time)
        """
        # Older schema
        setup_schema_log(
            table_id=test_table_id,
            datastore='Bronze',
            table_name='orders',
            schema_id='SCHEMA_OLD',
            schema_details='{"version": 1}',
            arrival_time='2025-01-01 00:00:00'
        )
        
        # Newer schema
        setup_schema_log(
            table_id=test_table_id,
            datastore='Bronze',
            table_name='orders',
            schema_id='SCHEMA_NEW',
            schema_details='{"version": 2}',
            arrival_time='2025-06-15 12:00:00'
        )
        
        results = exec_proc(db_cursor, 'Get_Schema_Details',
                           table_id=str(test_table_id))
        
        actual_results = [r for r in results if r[0] != 'NoData']
        
        # Should return the newer schema
        assert actual_results[0][0] == 'SCHEMA_NEW'
        assert '"version": 2' in actual_results[0][1]
    
    def test_returns_only_one_schema(self, db_cursor, test_table_id, setup_schema_log):
        """
        GIVEN: Multiple schema logs exist
        WHEN: Get_Schema_Details is called
        THEN: Returns only TOP 1 (plus potential NoData row from UNION)
        """
        setup_schema_log(test_table_id, 'Bronze', 't1', 'S1', '{}', '2025-01-01 00:00:00')
        setup_schema_log(test_table_id, 'Bronze', 't1', 'S2', '{}', '2025-02-01 00:00:00')
        setup_schema_log(test_table_id, 'Bronze', 't1', 'S3', '{}', '2025-03-01 00:00:00')
        
        results = exec_proc(db_cursor, 'Get_Schema_Details',
                           table_id=str(test_table_id))
        
        # Should have at most 2 rows (1 actual + 1 NoData from UNION ALL)
        # But due to WHERE NOT EXISTS, if data exists, NoData won't appear
        actual_results = [r for r in results if r[0] != 'NoData']
        assert len(actual_results) == 1
        assert actual_results[0][0] == 'S3'  # Most recent

    # ==========================================================================
    # SCHEMA DETAILS CONTENT
    # ==========================================================================
    
    def test_complex_schema_details_preserved(self, db_cursor, test_table_id, setup_schema_log):
        """
        GIVEN: Schema with complex JSON details
        WHEN: Get_Schema_Details is called
        THEN: Full JSON is preserved in output
        """
        complex_schema = '''{"columns": [
            {"name": "order_id", "type": "bigint", "nullable": false},
            {"name": "customer_id", "type": "int", "nullable": false},
            {"name": "order_date", "type": "date", "nullable": true},
            {"name": "total_amount", "type": "decimal(18,2)", "nullable": true}
        ]}'''
        
        setup_schema_log(
            table_id=test_table_id,
            datastore='Silver',
            table_name='fact_orders',
            schema_id='SCHEMA_COMPLEX',
            schema_details=complex_schema,
            arrival_time='2025-06-15 10:00:00'
        )
        
        results = exec_proc(db_cursor, 'Get_Schema_Details',
                           table_id=str(test_table_id))
        
        actual_results = [r for r in results if r[0] != 'NoData']
        schema_json = actual_results[0][1]
        
        assert 'order_id' in schema_json
        assert 'bigint' in schema_json
        assert 'decimal(18,2)' in schema_json

    # ==========================================================================
    # ARRIVAL TIME
    # ==========================================================================
    
    def test_arrival_time_returned(self, db_cursor, test_table_id, setup_schema_log):
        """
        GIVEN: Schema log with arrival time
        WHEN: Get_Schema_Details is called
        THEN: Schema_Arrival_Time is returned in third column
        """
        setup_schema_log(
            table_id=test_table_id,
            datastore='Bronze',
            table_name='test',
            schema_id='SCH_1',
            schema_details='{}',
            arrival_time='2025-06-15 14:30:45'
        )
        
        results = exec_proc(db_cursor, 'Get_Schema_Details',
                           table_id=str(test_table_id))
        
        actual_results = [r for r in results if r[0] != 'NoData']
        arrival_time = actual_results[0][2]
        
        # Should have the arrival time
        assert arrival_time is not None
        assert '2025' in str(arrival_time)

    # ==========================================================================
    # ISOLATION
    # ==========================================================================
    
    def test_table_id_isolation(self, db_cursor, test_table_id_generator, setup_schema_log):
        """
        GIVEN: Schema logs exist for multiple Table_IDs
        WHEN: Get_Schema_Details is called for specific Table_ID
        THEN: Only returns schema for that Table_ID
        """
        table_id_1 = test_table_id_generator()
        table_id_2 = test_table_id_generator()
        
        setup_schema_log(table_id_1, 'Bronze', 't1', 'SCHEMA_T1', '{"table": 1}', '2025-06-15 10:00:00')
        setup_schema_log(table_id_2, 'Bronze', 't2', 'SCHEMA_T2', '{"table": 2}', '2025-06-15 11:00:00')
        
        results = exec_proc(db_cursor, 'Get_Schema_Details',
                           table_id=str(table_id_1))
        
        actual_results = [r for r in results if r[0] != 'NoData']
        
        assert len(actual_results) == 1
        assert actual_results[0][0] == 'SCHEMA_T1'
        assert '"table": 1' in actual_results[0][1]

    # ==========================================================================
    # RETURN STRUCTURE
    # ==========================================================================
    
    def test_returns_three_columns(self, db_cursor, test_table_id, setup_schema_log):
        """
        GIVEN: Schema log exists
        WHEN: Get_Schema_Details is called
        THEN: Returns (Schema_ID, Schema_Details, Schema_Arrival_Time)
        """
        setup_schema_log(
            table_id=test_table_id,
            datastore='Bronze',
            table_name='test',
            schema_id='SCH',
            schema_details='{}',
            arrival_time='2025-06-15 10:00:00'
        )
        
        results = exec_proc(db_cursor, 'Get_Schema_Details',
                           table_id=str(test_table_id))
        
        # Each row should have 3 columns
        for row in results:
            assert len(row) == 3
