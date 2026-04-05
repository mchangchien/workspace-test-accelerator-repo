"""
Unit Tests for Log_New_Schema Stored Procedure
===============================================

Tests the schema logging and change tracking functionality.

Procedure Logic:
- Inserts new schema snapshot into Schema_Logs table
- If schema_updates JSON provided, parses and inserts into Schema_Changes
- Computes Date_Key from end_time

Test Cases:
1. Basic schema log → Creates Schema_Logs entry
2. Schema with updates → Creates Schema_Changes entries
3. Empty updates → No Schema_Changes entries
4. Multiple changes → All changes logged

Author: Test Suite Generator
Date: 2026
"""

import pytest
import json
from helpers import exec_proc, assert_row_count, build_schema_updates_json


class TestLogNewSchema:
    """Test suite for [dbo].[Log_New_Schema] stored procedure."""

    # ==========================================================================
    # BASIC SCHEMA LOGGING
    # ==========================================================================
    
    def test_creates_schema_log_entry(self, db_cursor, test_table_id):
        """
        GIVEN: Schema details for a table
        WHEN: Log_New_Schema is called
        THEN: Creates entry in Schema_Logs table
        """
        schema_id = f'TEST_SCHEMA_{test_table_id}'
        schema_details = '{"columns": [{"name": "id", "type": "int"}]}'
        
        exec_proc(db_cursor, 'Log_New_Schema',
                 table_id=test_table_id,
                 datastore_name='Bronze',
                 table_name='test_table',
                 schema_id=schema_id,
                 schema_details=schema_details,
                 schema_updates='',
                 fabric_monitor_url='https://fabric.microsoft.com/monitor/123',
                 end_time='2025-06-15 10:30:00')
        
        # Verify log was created
        db_cursor.execute("""
            SELECT Table_ID, Datastore_Name, Table_Name, Schema_ID, Schema_Details
            FROM [dbo].[Schema_Logs]
            WHERE Schema_ID = ?
        """, schema_id)
        
        result = db_cursor.fetchone()
        assert result is not None
        assert result[0] == test_table_id
        assert result[1] == 'Bronze'
        assert result[2] == 'test_table'
        assert result[3] == schema_id
        assert 'columns' in result[4]
    
    def test_date_key_computed(self, db_cursor, test_table_id):
        """
        GIVEN: An end_time timestamp
        WHEN: Log_New_Schema is called
        THEN: Date_Key is computed as YYYYMMDD integer
        """
        schema_id = f'DATEKEY_SCHEMA_{test_table_id}'
        
        exec_proc(db_cursor, 'Log_New_Schema',
                 table_id=test_table_id,
                 datastore_name='Silver',
                 table_name='dim_test',
                 schema_id=schema_id,
                 schema_details='{}',
                 schema_updates='',
                 fabric_monitor_url=None,
                 end_time='2025-06-15 14:30:00')
        
        db_cursor.execute("""
            SELECT Date_Key FROM [dbo].[Schema_Logs] WHERE Schema_ID = ?
        """, schema_id)
        
        result = db_cursor.fetchone()
        assert result[0] == 20250615
    
    def test_arrival_time_set(self, db_cursor, test_table_id):
        """
        GIVEN: An end_time timestamp
        WHEN: Log_New_Schema is called
        THEN: Schema_Arrival_Time is set to end_time
        """
        schema_id = f'ARRIVAL_SCHEMA_{test_table_id}'
        
        exec_proc(db_cursor, 'Log_New_Schema',
                 table_id=test_table_id,
                 datastore_name='Bronze',
                 table_name='test',
                 schema_id=schema_id,
                 schema_details='{}',
                 schema_updates='',
                 fabric_monitor_url=None,
                 end_time='2025-06-15 14:30:45')
        
        db_cursor.execute("""
            SELECT Schema_Arrival_Time FROM [dbo].[Schema_Logs] WHERE Schema_ID = ?
        """, schema_id)
        
        result = db_cursor.fetchone()
        assert '2025' in str(result[0])

    # ==========================================================================
    # SCHEMA CHANGES - WITH UPDATES
    # ==========================================================================
    
    def test_schema_updates_creates_changes(self, db_cursor, test_table_id):
        """
        GIVEN: Schema updates JSON with column changes
        WHEN: Log_New_Schema is called
        THEN: Creates entries in Schema_Changes table
        """
        schema_id = f'CHANGES_SCHEMA_{test_table_id}'
        
        updates = [
            {'column': 'new_column', 'data_type': 'varchar(100)', 'change_type': 'Added'},
            {'column': 'old_column', 'data_type': 'int', 'change_type': 'Removed'}
        ]
        
        exec_proc(db_cursor, 'Log_New_Schema',
                 table_id=test_table_id,
                 datastore_name='Bronze',
                 table_name='test_table',
                 schema_id=schema_id,
                 schema_details='{}',
                 schema_updates=json.dumps(updates),
                 fabric_monitor_url='https://monitor/456',
                 end_time='2025-06-15 10:30:00')
        
        # Verify Schema_Changes entries
        db_cursor.execute("""
            SELECT Column_Name, Data_Type_Details, Change_Type
            FROM [dbo].[Schema_Changes]
            WHERE Table_ID = ?
            ORDER BY Column_Name
        """, test_table_id)
        
        results = db_cursor.fetchall()
        assert len(results) == 2
        
        # Check for added column
        added = [r for r in results if r[0] == 'new_column'][0]
        assert added[1] == 'varchar(100)'
        assert added[2] == 'Added'
        
        # Check for removed column
        removed = [r for r in results if r[0] == 'old_column'][0]
        assert removed[2] == 'Removed'
    
    def test_single_change_logged(self, db_cursor, test_table_id):
        """
        GIVEN: Schema updates with single column change
        WHEN: Log_New_Schema is called
        THEN: Creates one Schema_Changes entry
        """
        schema_id = f'SINGLE_CHANGE_{test_table_id}'
        
        updates = [
            {'column': 'modified_col', 'data_type': 'decimal(18,2)', 'change_type': 'Modified'}
        ]
        
        exec_proc(db_cursor, 'Log_New_Schema',
                 table_id=test_table_id,
                 datastore_name='Silver',
                 table_name='fact_sales',
                 schema_id=schema_id,
                 schema_details='{}',
                 schema_updates=json.dumps(updates),
                 fabric_monitor_url=None,
                 end_time='2025-06-15 10:30:00')
        
        count = assert_row_count(
            db_cursor, 'Schema_Changes',
            f"Table_ID = {test_table_id}",
            expected=1
        )
    
    def test_change_metadata_captured(self, db_cursor, test_table_id):
        """
        GIVEN: Schema change
        WHEN: Log_New_Schema is called
        THEN: All metadata (datastore, table, time, URL) is captured
        """
        schema_id = f'METADATA_CHANGE_{test_table_id}'
        
        updates = [{'column': 'test_col', 'data_type': 'int', 'change_type': 'Added'}]
        
        exec_proc(db_cursor, 'Log_New_Schema',
                 table_id=test_table_id,
                 datastore_name='Gold',
                 table_name='dim_product',
                 schema_id=schema_id,
                 schema_details='{}',
                 schema_updates=json.dumps(updates),
                 fabric_monitor_url='https://fabric/monitor/789',
                 end_time='2025-06-15 16:45:30')
        
        db_cursor.execute("""
            SELECT Datastore_Name, Table_Name, Fabric_Monitor_URL, Date_Key
            FROM [dbo].[Schema_Changes]
            WHERE Table_ID = ?
        """, test_table_id)
        
        result = db_cursor.fetchone()
        assert result[0] == 'Gold'
        assert result[1] == 'dim_product'
        assert 'fabric' in result[2].lower()
        assert result[3] == 20250615

    # ==========================================================================
    # EMPTY UPDATES - NO CHANGES
    # ==========================================================================
    
    def test_empty_updates_no_changes(self, db_cursor, test_table_id):
        """
        GIVEN: schema_updates is empty string
        WHEN: Log_New_Schema is called
        THEN: No Schema_Changes entries created
        """
        schema_id = f'NO_CHANGES_{test_table_id}'
        
        exec_proc(db_cursor, 'Log_New_Schema',
                 table_id=test_table_id,
                 datastore_name='Bronze',
                 table_name='test',
                 schema_id=schema_id,
                 schema_details='{}',
                 schema_updates='',  # Empty
                 fabric_monitor_url=None,
                 end_time='2025-06-15 10:30:00')
        
        count = assert_row_count(
            db_cursor, 'Schema_Changes',
            f"Table_ID = {test_table_id}",
            expected=0
        )
    
    def test_empty_json_array_no_changes(self, db_cursor, test_table_id):
        """
        GIVEN: schema_updates is '[]' (empty JSON array)
        WHEN: Log_New_Schema is called
        THEN: Schema_Changes parsing doesn't fail
        """
        schema_id = f'EMPTY_ARR_{test_table_id}'
        
        # This should not error - procedure checks for empty string
        exec_proc(db_cursor, 'Log_New_Schema',
                 table_id=test_table_id,
                 datastore_name='Bronze',
                 table_name='test',
                 schema_id=schema_id,
                 schema_details='{}',
                 schema_updates='[]',
                 fabric_monitor_url=None,
                 end_time='2025-06-15 10:30:00')
        
        # Verify schema log was still created
        db_cursor.execute("""
            SELECT COUNT(*) FROM [dbo].[Schema_Logs] WHERE Schema_ID = ?
        """, schema_id)
        
        assert db_cursor.fetchone()[0] == 1

    # ==========================================================================
    # MULTIPLE CHANGES
    # ==========================================================================
    
    def test_multiple_changes_all_logged(self, db_cursor, test_table_id):
        """
        GIVEN: Schema updates with many column changes
        WHEN: Log_New_Schema is called
        THEN: All changes are logged
        """
        schema_id = f'MULTI_CHANGE_{test_table_id}'
        
        updates = [
            {'column': 'col_1', 'data_type': 'int', 'change_type': 'Added'},
            {'column': 'col_2', 'data_type': 'varchar(50)', 'change_type': 'Added'},
            {'column': 'col_3', 'data_type': 'decimal(10,2)', 'change_type': 'Added'},
            {'column': 'old_col', 'data_type': 'char(10)', 'change_type': 'Removed'},
            {'column': 'mod_col', 'data_type': 'bigint', 'change_type': 'Modified'},
        ]
        
        exec_proc(db_cursor, 'Log_New_Schema',
                 table_id=test_table_id,
                 datastore_name='Bronze',
                 table_name='wide_table',
                 schema_id=schema_id,
                 schema_details='{}',
                 schema_updates=json.dumps(updates),
                 fabric_monitor_url=None,
                 end_time='2025-06-15 10:30:00')
        
        count = assert_row_count(
            db_cursor, 'Schema_Changes',
            f"Table_ID = {test_table_id}",
            expected=5
        )

    # ==========================================================================
    # RETURN VALUE
    # ==========================================================================
    
    def test_returns_one(self, db_cursor, test_table_id):
        """
        GIVEN: Valid parameters
        WHEN: Log_New_Schema is called
        THEN: Returns SELECT 1 (success indicator)
        """
        schema_id = f'RETURN_TEST_{test_table_id}'
        
        results = exec_proc(db_cursor, 'Log_New_Schema',
                           table_id=test_table_id,
                           datastore_name='Bronze',
                           table_name='test',
                           schema_id=schema_id,
                           schema_details='{}',
                           schema_updates='',
                           fabric_monitor_url=None,
                           end_time='2025-06-15 10:30:00')
        
        assert len(results) == 1
        assert results[0][0] == 1

    # ==========================================================================
    # REAL-WORLD PATTERNS
    # ==========================================================================
    
    def test_typical_schema_evolution_pattern(self, db_cursor, test_table_id):
        """
        GIVEN: Typical schema evolution (new columns added to source)
        WHEN: Log_New_Schema is called
        THEN: Both schema and changes are properly logged
        """
        schema_id = f'EVOLUTION_{test_table_id}'
        
        # Complex schema details
        schema_details = json.dumps({
            'columns': [
                {'name': 'order_id', 'type': 'bigint', 'nullable': False},
                {'name': 'customer_id', 'type': 'int', 'nullable': False},
                {'name': 'order_date', 'type': 'date', 'nullable': True},
                {'name': 'total_amount', 'type': 'decimal(18,2)', 'nullable': True},
                {'name': 'new_shipping_method', 'type': 'varchar(50)', 'nullable': True}  # New
            ]
        })
        
        # Schema changes
        updates = [
            {'column': 'new_shipping_method', 'data_type': 'varchar(50)', 'change_type': 'Added'}
        ]
        
        exec_proc(db_cursor, 'Log_New_Schema',
                 table_id=test_table_id,
                 datastore_name='Bronze',
                 table_name='orders',
                 schema_id=schema_id,
                 schema_details=schema_details,
                 schema_updates=json.dumps(updates),
                 fabric_monitor_url='https://fabric.microsoft.com/groups/abc/pipelines/xyz',
                 end_time='2025-06-15 10:30:00')
        
        # Verify schema log
        db_cursor.execute("""
            SELECT Schema_Details FROM [dbo].[Schema_Logs] WHERE Schema_ID = ?
        """, schema_id)
        
        log_result = db_cursor.fetchone()
        assert 'new_shipping_method' in log_result[0]
        
        # Verify change log
        db_cursor.execute("""
            SELECT Column_Name, Change_Type FROM [dbo].[Schema_Changes]
            WHERE Table_ID = ?
        """, test_table_id)
        
        change_result = db_cursor.fetchone()
        assert change_result[0] == 'new_shipping_method'
        assert change_result[1] == 'Added'
