"""
Unit Tests for Log_Data_Movement Stored Procedure
=================================================

Tests the pipeline logging functionality for tracking ingestion events.

Procedure Logic:
- Inserts log entries based on status: 'Started', 'Processed', or 'Failed'
- Computes Date_Key from event timestamps
- Handles data quality warnings and failures (JSON parsing)
- Inserts into Data_Quality_Notifications when DQ issues present

Test Cases:
1. Started status → Creates log with start time
2. Processed status → Creates log with end time
3. Failed status → Creates log with failure info
4. Data quality warnings → Inserts into notifications table
5. Data quality failures → Inserts into notifications table
6. Target_Datastore normalized to lowercase on insert (case variants)
7. Mixed-case datastore stored as lowercase, queryable by Get_Watermark_Value

Author: Test Suite Generator
Date: 2026
"""

import pytest
import json
from helpers import (
    exec_proc, utc_now_str, utc_hours_ago, generate_log_id,
    assert_row_count, build_dq_warnings_json, build_dq_failures_json
)


class TestLogDataMovement:
    """Test suite for [dbo].[Log_Data_Movement] stored procedure."""

    # ==========================================================================
    # STARTED STATUS
    # ==========================================================================
    
    def test_started_status_creates_log_entry(self, db_cursor, test_table_id):
        """
        GIVEN: Parameters for a new pipeline run
        WHEN: Log_Data_Movement called with status='Started'
        THEN: Creates a log entry with start time and Started status
        """
        log_id = generate_log_id('START')
        start_time = utc_now_str()
        
        exec_proc(db_cursor, 'Log_Data_Movement',
                 log_id=log_id,
                 table_id=test_table_id,
                 status='Started',
                 event_start_time=start_time,
                 target_datastore='Bronze',
                 target_entity='test_table',
                 processing_phase='Staging')
        
        # Verify log was created
        db_cursor.execute("""
            SELECT Log_ID, Table_ID, Ingestion_Status, Processing_Phase, Target_Datastore
            FROM [dbo].[Data_Pipeline_Logs]
            WHERE Log_ID = ?
        """, log_id)
        
        result = db_cursor.fetchone()
        assert result is not None
        assert result[0] == log_id
        assert result[1] == test_table_id
        assert result[2] == 'Started'
        assert result[3] == 'Staging'
        assert result[4] == 'bronze'  # SP normalizes to lowercase via LOWER()
    
    def test_started_status_sets_date_key(self, db_cursor, test_table_id):
        """
        GIVEN: A start time
        WHEN: Log_Data_Movement called with status='Started'
        THEN: Date_Key is computed from event_start_time as YYYYMMDD
        """
        log_id = generate_log_id('DATEKEY')
        start_time = '2025-06-15 10:30:00'
        
        exec_proc(db_cursor, 'Log_Data_Movement',
                 log_id=log_id,
                 table_id=test_table_id,
                 status='Started',
                 event_start_time=start_time,
                 target_datastore='Bronze',
                 processing_phase='Batch')
        
        db_cursor.execute("""
            SELECT Date_Key FROM [dbo].[Data_Pipeline_Logs] WHERE Log_ID = ?
        """, log_id)
        
        result = db_cursor.fetchone()
        assert result[0] == 20250615  # YYYYMMDD format
    
    def test_started_includes_lineage_fields(self, db_cursor, test_table_id):
        """
        GIVEN: Lineage parameters provided
        WHEN: Log_Data_Movement called with status='Started'
        THEN: Lineage fields are populated
        """
        log_id = generate_log_id('LINEAGE')
        
        exec_proc(db_cursor, 'Log_Data_Movement',
                 log_id=log_id,
                 table_id=test_table_id,
                 status='Started',
                 event_start_time=utc_now_str(),
                 target_datastore='Bronze',
                 source_medallion_layer='External',
                 source_type='SQL Server',
                 target_medallion_layer='Bronze',
                 target_type='Delta',
                 processing_phase='Staging')
        
        db_cursor.execute("""
            SELECT Source_Medallion_Layer, Source_Type, Target_Medallion_Layer, Target_Type
            FROM [dbo].[Data_Pipeline_Logs] WHERE Log_ID = ?
        """, log_id)
        
        result = db_cursor.fetchone()
        assert result[0] == 'External'
        assert result[1] == 'SQL Server'
        assert result[2] == 'Bronze'
        assert result[3] == 'Delta'

    # ==========================================================================
    # PROCESSED STATUS
    # ==========================================================================
    
    def test_processed_status_creates_log_entry(self, db_cursor, test_table_id):
        """
        GIVEN: A pipeline run completed successfully
        WHEN: Log_Data_Movement called with status='Processed'
        THEN: Creates a log entry with Processed status and records count
        """
        log_id = generate_log_id('PROCESSED')
        
        exec_proc(db_cursor, 'Log_Data_Movement',
                 log_id=log_id,
                 table_id=test_table_id,
                 status='Processed',
                 event_start_time=utc_hours_ago(1),
                 event_end_time=utc_now_str(),
                 target_datastore='Bronze',
                 target_entity='test_table',
                 records_processed='1000',
                 watermark_value='2025-06-15 10:30:00',
                 processing_phase='Batch')
        
        db_cursor.execute("""
            SELECT Ingestion_Status, Records_Processed, Watermark_Value
            FROM [dbo].[Data_Pipeline_Logs] WHERE Log_ID = ?
        """, log_id)
        
        result = db_cursor.fetchone()
        assert result[0] == 'Processed'
        assert result[1] == 1000
        assert '2025-06-15' in result[2]
    
    def test_processed_status_date_key_from_end_time(self, db_cursor, test_table_id):
        """
        GIVEN: An end time
        WHEN: Log_Data_Movement called with status='Processed'
        THEN: Date_Key is computed from event_end_time
        """
        log_id = generate_log_id('ENDDATE')
        
        exec_proc(db_cursor, 'Log_Data_Movement',
                 log_id=log_id,
                 table_id=test_table_id,
                 status='Processed',
                 event_start_time='2025-06-14 23:00:00',
                 event_end_time='2025-06-15 01:00:00',  # Next day
                 target_datastore='Bronze',
                 processing_phase='Batch')
        
        db_cursor.execute("""
            SELECT Date_Key FROM [dbo].[Data_Pipeline_Logs] WHERE Log_ID = ?
        """, log_id)
        
        result = db_cursor.fetchone()
        assert result[0] == 20250615  # Based on end time, not start

    # ==========================================================================
    # FAILED STATUS
    # ==========================================================================
    
    def test_failed_status_creates_log_entry(self, db_cursor, test_table_id):
        """
        GIVEN: A pipeline run failed
        WHEN: Log_Data_Movement called with status='Failed'
        THEN: Creates a log entry with Failed status
        """
        log_id = generate_log_id('FAILED')
        
        exec_proc(db_cursor, 'Log_Data_Movement',
                 log_id=log_id,
                 table_id=test_table_id,
                 status='Failed',
                 event_start_time=utc_hours_ago(1),
                 event_end_time=utc_now_str(),
                 target_datastore='Bronze',
                 processing_phase='Staging')
        
        db_cursor.execute("""
            SELECT Ingestion_Status FROM [dbo].[Data_Pipeline_Logs] WHERE Log_ID = ?
        """, log_id)
        
        result = db_cursor.fetchone()
        assert result[0] == 'Failed'
    
    def test_failed_status_records_default_to_zero(self, db_cursor, test_table_id):
        """
        GIVEN: A failed run with NULL records_processed
        WHEN: Log_Data_Movement called with status='Failed'
        THEN: Records_Processed defaults to 0
        """
        log_id = generate_log_id('FAIL_ZERO')
        
        exec_proc(db_cursor, 'Log_Data_Movement',
                 log_id=log_id,
                 table_id=test_table_id,
                 status='Failed',
                 event_start_time=utc_hours_ago(1),
                 event_end_time=utc_now_str(),
                 target_datastore='Bronze',
                 processing_phase='Batch')
        
        db_cursor.execute("""
            SELECT Records_Processed FROM [dbo].[Data_Pipeline_Logs] WHERE Log_ID = ?
        """, log_id)
        
        result = db_cursor.fetchone()
        assert result[0] == 0

    # ==========================================================================
    # DATA QUALITY WARNINGS
    # ==========================================================================
    
    def test_dq_warnings_creates_notifications(self, db_cursor, test_table_id):
        """
        GIVEN: Data quality warnings JSON is provided
        WHEN: Log_Data_Movement is called
        THEN: Inserts records into Data_Quality_Notifications table
        """
        log_id = generate_log_id('DQ_WARN')
        
        warnings = [
            {
                'category': 'Null Values',
                'message': 'Column X has 5% null values',
                'outcome': 'Warning',
                'quarantined': 'No',
                'rows_quarantined': '0'
            }
        ]
        
        exec_proc(db_cursor, 'Log_Data_Movement',
                 log_id=log_id,
                 table_id=test_table_id,
                 status='Processed',
                 event_start_time=utc_hours_ago(1),
                 event_end_time=utc_now_str(),
                 target_datastore='Bronze',
                 target_entity='test_table',
                 processing_phase='Batch',
                 data_quality_warnings=json.dumps(warnings))
        
        db_cursor.execute("""
            SELECT Data_Quality_Category, Data_Quality_Result, Data_Quality_Message
            FROM [dbo].[Data_Quality_Notifications] WHERE Log_ID = ?
        """, log_id)
        
        result = db_cursor.fetchone()
        assert result is not None
        assert result[0] == 'Null Values'
        assert result[1] == 'Warning'
        assert 'Column X' in result[2]
    
    def test_dq_warnings_with_quarantine(self, db_cursor, test_table_id):
        """
        GIVEN: Data quality warnings with quarantined rows
        WHEN: Log_Data_Movement is called
        THEN: Quarantine information is captured
        """
        log_id = generate_log_id('DQ_QUAR')
        
        warnings = [
            {
                'category': 'Invalid Format',
                'message': 'Date format invalid',
                'outcome': 'Warning',
                'quarantined': 'Yes',
                'rows_quarantined': '15'
            }
        ]
        
        exec_proc(db_cursor, 'Log_Data_Movement',
                 log_id=log_id,
                 table_id=test_table_id,
                 status='Processed',
                 event_start_time=utc_hours_ago(1),
                 event_end_time=utc_now_str(),
                 target_datastore='Bronze',
                 target_entity='test_table',
                 processing_phase='Batch',
                 data_quality_warnings=json.dumps(warnings))
        
        db_cursor.execute("""
            SELECT Data_Quarantined, Rows_Quarantined
            FROM [dbo].[Data_Quality_Notifications] WHERE Log_ID = ?
        """, log_id)
        
        result = db_cursor.fetchone()
        assert result[0] == 'Yes'
        assert result[1] == 15

    # ==========================================================================
    # DATA QUALITY FAILURES
    # ==========================================================================
    
    def test_dq_failures_creates_notifications(self, db_cursor, test_table_id):
        """
        GIVEN: Data quality failures JSON is provided
        WHEN: Log_Data_Movement is called
        THEN: Inserts failure records into Data_Quality_Notifications
        """
        log_id = generate_log_id('DQ_FAIL')
        
        failures = [
            {
                'category': 'Schema Mismatch',
                'message': 'Expected column Y not found',
                'rows_impacted': '5000'
            }
        ]
        
        exec_proc(db_cursor, 'Log_Data_Movement',
                 log_id=log_id,
                 table_id=test_table_id,
                 status='Failed',
                 event_start_time=utc_hours_ago(1),
                 event_end_time=utc_now_str(),
                 target_datastore='Bronze',
                 target_entity='test_table',
                 processing_phase='Batch',
                 data_quality_failures=json.dumps(failures))
        
        db_cursor.execute("""
            SELECT Data_Quality_Category, Data_Quality_Result, Rows_Impacted
            FROM [dbo].[Data_Quality_Notifications] WHERE Log_ID = ?
        """, log_id)
        
        result = db_cursor.fetchone()
        assert result is not None
        assert result[0] == 'Schema Mismatch'
        assert result[1] == 'Failure'
        assert result[2] == 5000

    # ==========================================================================
    # EMPTY/NULL DQ HANDLING
    # ==========================================================================
    
    def test_empty_dq_warnings_no_notifications(self, db_cursor, test_table_id):
        """
        GIVEN: data_quality_warnings is empty string
        WHEN: Log_Data_Movement is called
        THEN: No notifications are created
        """
        log_id = generate_log_id('NO_DQ')
        
        exec_proc(db_cursor, 'Log_Data_Movement',
                 log_id=log_id,
                 table_id=test_table_id,
                 status='Processed',
                 event_start_time=utc_hours_ago(1),
                 event_end_time=utc_now_str(),
                 target_datastore='Bronze',
                 processing_phase='Batch',
                 data_quality_warnings='')
        
        count = assert_row_count(
            db_cursor, 'Data_Quality_Notifications',
            f"Log_ID = '{log_id}'",
            expected=0
        )
    
    def test_empty_json_array_no_notifications(self, db_cursor, test_table_id):
        """
        GIVEN: data_quality_warnings is '[]' (empty JSON array)
        WHEN: Log_Data_Movement is called
        THEN: No notifications are created
        """
        log_id = generate_log_id('EMPTY_ARR')
        
        exec_proc(db_cursor, 'Log_Data_Movement',
                 log_id=log_id,
                 table_id=test_table_id,
                 status='Processed',
                 event_start_time=utc_hours_ago(1),
                 event_end_time=utc_now_str(),
                 target_datastore='Bronze',
                 processing_phase='Batch',
                 data_quality_warnings='[]')
        
        count = assert_row_count(
            db_cursor, 'Data_Quality_Notifications',
            f"Log_ID = '{log_id}'",
            expected=0
        )

    # ==========================================================================
    # TRIGGER METADATA
    # ==========================================================================
    
    def test_trigger_metadata_captured(self, db_cursor, test_table_id):
        """
        GIVEN: Trigger metadata parameters provided
        WHEN: Log_Data_Movement is called
        THEN: Trigger fields are populated in the log
        """
        log_id = generate_log_id('TRIGGER')
        trigger_time = utc_now_str()
        
        exec_proc(db_cursor, 'Log_Data_Movement',
                 log_id=log_id,
                 table_id=test_table_id,
                 status='Started',
                 event_start_time=trigger_time,
                 target_datastore='Bronze',
                 processing_phase='Staging',
                 trigger_name='Daily_Bronze_Load',
                 trigger_step=1,
                 trigger_id='EXEC_123456',
                 trigger_time=trigger_time)
        
        db_cursor.execute("""
            SELECT Trigger_Name, Trigger_Step, Trigger_Execution_ID
            FROM [dbo].[Data_Pipeline_Logs] WHERE Log_ID = ?
        """, log_id)
        
        result = db_cursor.fetchone()
        assert result[0] == 'Daily_Bronze_Load'
        assert result[1] == 1
        assert result[2] == 'EXEC_123456'

    # ==========================================================================
    # RETURN VALUE
    # ==========================================================================
    
    def test_returns_one(self, db_cursor, test_table_id):
        """
        GIVEN: Valid parameters
        WHEN: Log_Data_Movement is called
        THEN: Returns SELECT 1 (success indicator)
        """
        log_id = generate_log_id('RETURN')
        
        results = exec_proc(db_cursor, 'Log_Data_Movement',
                           log_id=log_id,
                           table_id=test_table_id,
                           status='Started',
                           event_start_time=utc_now_str(),
                           target_datastore='Bronze',
                           processing_phase='Batch')
        
        # Procedure returns SELECT 1
        assert len(results) == 1
        assert results[0][0] == 1

    # ==========================================================================
    # CASE NORMALIZATION
    # ==========================================================================

    def test_target_datastore_normalized_to_lowercase(self, db_cursor, test_table_id):
        """
        GIVEN: target_datastore passed as 'Bronze' (mixed case)
        WHEN: Log_Data_Movement is called with status='Started'
        THEN: Target_Datastore is stored as 'bronze' (lowercase)

        Regression test for case-sensitivity bug. The SP normalizes
        target_datastore to lowercase before INSERT to ensure consistent
        matching in Get_Watermark_Value under BIN2 collation.
        """
        log_id = generate_log_id('LOWER_1')

        exec_proc(db_cursor, 'Log_Data_Movement',
                 log_id=log_id,
                 table_id=test_table_id,
                 status='Started',
                 event_start_time=utc_now_str(),
                 target_datastore='Bronze',
                 processing_phase='Staging')

        db_cursor.execute("""
            SELECT Target_Datastore
            FROM [dbo].[Data_Pipeline_Logs]
            WHERE Log_ID = ?
        """, log_id)

        result = db_cursor.fetchone()
        assert result[0] == 'bronze', "Mixed-case input 'Bronze' should be stored as 'bronze'"

    def test_uppercase_datastore_normalized_to_lowercase(self, db_cursor, test_table_id):
        """
        GIVEN: target_datastore passed as 'SILVER' (all uppercase)
        WHEN: Log_Data_Movement is called with status='Processed'
        THEN: Target_Datastore is stored as 'silver' (lowercase)
        """
        log_id = generate_log_id('LOWER_2')

        exec_proc(db_cursor, 'Log_Data_Movement',
                 log_id=log_id,
                 table_id=test_table_id,
                 status='Processed',
                 event_start_time=utc_hours_ago(1),
                 event_end_time=utc_now_str(),
                 target_datastore='SILVER',
                 processing_phase='Batch')

        db_cursor.execute("""
            SELECT Target_Datastore
            FROM [dbo].[Data_Pipeline_Logs]
            WHERE Log_ID = ?
        """, log_id)

        result = db_cursor.fetchone()
        assert result[0] == 'silver', "Uppercase input 'SILVER' should be stored as 'silver'"

    def test_failed_status_datastore_normalized(self, db_cursor, test_table_id):
        """
        GIVEN: target_datastore passed as 'Gold' (mixed case)
        WHEN: Log_Data_Movement is called with status='Failed'
        THEN: Target_Datastore is stored as 'gold' (lowercase)

        Verifies normalization applies to all three status code paths.
        """
        log_id = generate_log_id('LOWER_3')

        exec_proc(db_cursor, 'Log_Data_Movement',
                 log_id=log_id,
                 table_id=test_table_id,
                 status='Failed',
                 event_start_time=utc_hours_ago(1),
                 event_end_time=utc_now_str(),
                 target_datastore='Gold',
                 processing_phase='Batch')

        db_cursor.execute("""
            SELECT Target_Datastore
            FROM [dbo].[Data_Pipeline_Logs]
            WHERE Log_ID = ?
        """, log_id)

        result = db_cursor.fetchone()
        assert result[0] == 'gold', "Mixed-case input 'Gold' should be stored as 'gold'"

    def test_lowercase_datastore_unchanged(self, db_cursor, test_table_id):
        """
        GIVEN: target_datastore passed as 'bronze' (already lowercase)
        WHEN: Log_Data_Movement is called
        THEN: Target_Datastore is stored as 'bronze' (unchanged)
        """
        log_id = generate_log_id('LOWER_4')

        exec_proc(db_cursor, 'Log_Data_Movement',
                 log_id=log_id,
                 table_id=test_table_id,
                 status='Started',
                 event_start_time=utc_now_str(),
                 target_datastore='bronze',
                 processing_phase='Staging')

        db_cursor.execute("""
            SELECT Target_Datastore
            FROM [dbo].[Data_Pipeline_Logs]
            WHERE Log_ID = ?
        """, log_id)

        result = db_cursor.fetchone()
        assert result[0] == 'bronze', "Lowercase input should remain lowercase"

    # ==========================================================================
    # LARGE VARCHAR(MAX) FIELDS
    # ==========================================================================

    def test_large_dq_warnings_stored_successfully(self, db_cursor, test_table_id):
        """
        GIVEN: data_quality_warnings containing a large JSON payload (>8000 chars)
        WHEN: Log_Data_Movement is called with status='Processed'
        THEN: All warning rows are parsed and inserted into Data_Quality_Notifications

        Regression test for: ODBC Driver 18 sends large strings as legacy
        text/ntext types which fail with Latin1_General_100_BIN2_UTF8 collation.
        The SP receives the large JSON, parses it via OPENJSON, and inserts
        expanded rows into Data_Quality_Notifications.
        """
        log_id = generate_log_id('BIGDQ')
        # Build a large DQ warnings JSON (~50KB)
        warnings = [
            {
                'category': f'Null Values in column_{i}',
                'message': f'Column column_{i} has {i}% null values — threshold exceeded for data quality gate',
                'outcome': 'Warning',
                'quarantined': 'No',
                'rows_quarantined': '0'
            }
            for i in range(200)
        ]
        large_dq_json = json.dumps(warnings)
        assert len(large_dq_json) > 8000, "Test payload must exceed 8000 chars to trigger LOB path"

        exec_proc(db_cursor, 'Log_Data_Movement',
                 log_id=log_id,
                 table_id=test_table_id,
                 status='Processed',
                 event_start_time=utc_hours_ago(1),
                 event_end_time=utc_now_str(),
                 target_datastore='Bronze',
                 target_entity='test_table',
                 processing_phase='Batch',
                 data_quality_warnings=large_dq_json)

        # Verify all 200 warning rows were expanded into Data_Quality_Notifications
        assert_row_count(
            db_cursor, 'Data_Quality_Notifications',
            f"Log_ID = '{log_id}'",
            expected=200
        )

        # Verify a sample row retained the full message text
        db_cursor.execute("""
            SELECT Data_Quality_Category, Data_Quality_Result, Data_Quality_Message
            FROM [dbo].[Data_Quality_Notifications]
            WHERE Log_ID = ? AND Data_Quality_Category = 'Null Values in column_199'
        """, log_id)

        result = db_cursor.fetchone()
        assert result is not None, "Last warning row should exist"
        assert result[1] == 'Warning'
        assert 'threshold exceeded' in result[2], "Full message text should be stored"

    def test_large_dq_failures_stored_successfully(self, db_cursor, test_table_id):
        """
        GIVEN: data_quality_failures containing a large JSON payload (>8000 chars)
        WHEN: Log_Data_Movement is called with status='Failed'
        THEN: All failure rows are parsed and inserted into Data_Quality_Notifications

        Regression test for: ODBC Driver 18 sends large strings as legacy
        text/ntext types which fail with Latin1_General_100_BIN2_UTF8 collation.
        The SP receives the large JSON, parses it via OPENJSON, and inserts
        expanded rows into Data_Quality_Notifications.
        """
        log_id = generate_log_id('BIGFAIL')
        failures = [
            {
                'category': f'Schema Mismatch on entity_{i}',
                'message': f'Entity entity_{i} expected 50 columns but received 48 — missing col_a_{i}, col_b_{i}',
                'rows_impacted': str(i * 10)
            }
            for i in range(200)
        ]
        large_dq_json = json.dumps(failures)
        assert len(large_dq_json) > 8000

        exec_proc(db_cursor, 'Log_Data_Movement',
                 log_id=log_id,
                 table_id=test_table_id,
                 status='Failed',
                 event_start_time=utc_hours_ago(1),
                 event_end_time=utc_now_str(),
                 target_datastore='Bronze',
                 target_entity='test_table',
                 processing_phase='Batch',
                 data_quality_failures=large_dq_json)

        # Verify all 200 failure rows were expanded into Data_Quality_Notifications
        assert_row_count(
            db_cursor, 'Data_Quality_Notifications',
            f"Log_ID = '{log_id}'",
            expected=200
        )

        # Verify a sample row retained the full message and correct result type
        db_cursor.execute("""
            SELECT Data_Quality_Category, Data_Quality_Result, Data_Quality_Message, Rows_Impacted
            FROM [dbo].[Data_Quality_Notifications]
            WHERE Log_ID = ? AND Data_Quality_Category = 'Schema Mismatch on entity_199'
        """, log_id)

        result = db_cursor.fetchone()
        assert result is not None, "Last failure row should exist"
        assert result[1] == 'Failure'
        assert 'missing col_a_199' in result[2], "Full message text should be stored"
        assert result[3] == 1990, "Rows_Impacted should match input"
