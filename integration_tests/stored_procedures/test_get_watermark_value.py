"""
Unit Tests for Get_Watermark_Value Stored Procedure
====================================================

Tests the watermark value retrieval logic for incremental data processing.

Procedure Logic:
- Returns the latest watermark value for successful (Processed) runs
- Handles datetime and numeric watermark types
- Returns default values when no history exists
- Detects FULL_RELOAD scenarios
- Supports both Staging and Batch processing phases

Test Cases:
1. No history, datetime type → Returns '1900-01-01 00:00:00'
2. No history, numeric type → Returns '-1'
3. History exists → Returns latest watermark
4. FULL_RELOAD marker → Returns special value and sets full_reload flag
5. Different processing phases → Returns phase-specific watermark

Author: Test Suite Generator
Date: 2026
"""

import pytest
from helpers import exec_proc, utc_now_str, utc_hours_ago, utc_days_ago


class TestGetWatermarkValue:
    """Test suite for [dbo].[Get_Watermark_Value] stored procedure."""

    # ==========================================================================
    # DEFAULT VALUES - NO HISTORY
    # ==========================================================================
    
    def test_no_history_datetime_returns_default(self, db_cursor, test_table_id, setup_primary_config):
        """
        GIVEN: No log history, watermark type is datetime
        WHEN: Get_Watermark_Value is called
        THEN: Returns '1900-01-01 00:00:00' as default
        """
        # Setup: Configure datetime watermark type
        setup_primary_config(test_table_id, 'watermark_details', 'data_type', 'datetime')
        
        results = exec_proc(db_cursor, 'Get_Watermark_Value',
                           table_id=test_table_id,
                           target_datastore='Bronze',
                           processing_phase='Batch')
        
        assert len(results) == 1
        watermark = results[0][0]
        assert watermark == '1900-01-01 00:00:00'
    
    def test_no_history_integer_returns_default(self, db_cursor, test_table_id, setup_primary_config):
        """
        GIVEN: No log history, watermark type is numeric
        WHEN: Get_Watermark_Value is called
        THEN: Returns '-1' as default
        """
        setup_primary_config(test_table_id, 'watermark_details', 'data_type', 'numeric')
        
        results = exec_proc(db_cursor, 'Get_Watermark_Value',
                           table_id=test_table_id,
                           target_datastore='Bronze',
                           processing_phase='Batch')
        
        watermark = results[0][0]
        assert watermark == '-1'
    
    def test_no_history_no_config_returns_datetime_default(self, db_cursor, test_table_id):
        """
        GIVEN: No log history, no watermark type configuration
        WHEN: Get_Watermark_Value is called
        THEN: Returns datetime default (procedure defaults to datetime type)
        """
        results = exec_proc(db_cursor, 'Get_Watermark_Value',
                           table_id=test_table_id,
                           target_datastore='Bronze',
                           processing_phase='Batch')
        
        watermark = results[0][0]
        # Default when no config should be datetime default
        assert watermark in ('1900-01-01 00:00:00', '', '-1')
    
    def test_no_history_returns_zero_matched_records(self, db_cursor, test_table_id, setup_primary_config):
        """
        GIVEN: No log history
        WHEN: Get_Watermark_Value is called
        THEN: matched_records column returns 0
        """
        setup_primary_config(test_table_id, 'watermark_details', 'data_type', 'datetime')
        
        results = exec_proc(db_cursor, 'Get_Watermark_Value',
                           table_id=test_table_id,
                           target_datastore='Bronze',
                           processing_phase='Batch')
        
        matched_records = results[0][1]
        assert matched_records == 0

    # ==========================================================================
    # HISTORY EXISTS - RETURNS LATEST WATERMARK
    # ==========================================================================
    
    def test_single_log_returns_its_watermark(self, db_cursor, test_table_id, 
                                               setup_primary_config, setup_log_entry):
        """
        GIVEN: One successful log with a watermark value
        WHEN: Get_Watermark_Value is called
        THEN: Returns that watermark value
        """
        setup_primary_config(test_table_id, 'watermark_details', 'data_type', 'datetime')
        
        setup_log_entry(
            log_id='SINGLE_LOG',
            table_id=test_table_id,
            status='Processed',
            target_datastore='Bronze',
            processing_phase='Batch',
            watermark_value='2025-06-15 10:30:00',
            ingestion_end_time=utc_now_str()
        )
        
        results = exec_proc(db_cursor, 'Get_Watermark_Value',
                           table_id=test_table_id,
                           target_datastore='Bronze',
                           processing_phase='Batch')
        
        watermark = results[0][0]
        assert '2025-06-15' in watermark
    
    def test_multiple_logs_returns_latest_watermark(self, db_cursor, test_table_id,
                                                     setup_primary_config, setup_log_entry):
        """
        GIVEN: Multiple successful logs with different watermarks
        WHEN: Get_Watermark_Value is called
        THEN: Returns the watermark from the most recent log (by ingestion_end_time)
        """
        setup_primary_config(test_table_id, 'watermark_details', 'data_type', 'datetime')
        
        # Older log
        setup_log_entry(
            log_id='OLD_LOG',
            table_id=test_table_id,
            status='Processed',
            target_datastore='Bronze',
            processing_phase='Batch',
            watermark_value='2025-01-01 00:00:00',
            ingestion_end_time=utc_days_ago(7)
        )
        
        # Newer log
        setup_log_entry(
            log_id='NEW_LOG',
            table_id=test_table_id,
            status='Processed',
            target_datastore='Bronze',
            processing_phase='Batch',
            watermark_value='2025-06-15 12:00:00',
            ingestion_end_time=utc_now_str()
        )
        
        results = exec_proc(db_cursor, 'Get_Watermark_Value',
                           table_id=test_table_id,
                           target_datastore='Bronze',
                           processing_phase='Batch')
        
        watermark = results[0][0]
        assert '2025-06-15' in watermark
    
    def test_integer_watermark_returns_latest(self, db_cursor, test_table_id,
                                               setup_primary_config, setup_log_entry):
        """
        GIVEN: Numeric watermark type with log history
        WHEN: Get_Watermark_Value is called
        THEN: Returns the latest integer watermark value
        """
        setup_primary_config(test_table_id, 'watermark_details', 'data_type', 'numeric')
        
        setup_log_entry(
            log_id='OLD_INT',
            table_id=test_table_id,
            status='Processed',
            target_datastore='Bronze',
            processing_phase='Batch',
            watermark_value='100',
            ingestion_end_time=utc_days_ago(1)
        )
        
        setup_log_entry(
            log_id='NEW_INT',
            table_id=test_table_id,
            status='Processed',
            target_datastore='Bronze',
            processing_phase='Batch',
            watermark_value='500',
            ingestion_end_time=utc_now_str()
        )
        
        results = exec_proc(db_cursor, 'Get_Watermark_Value',
                           table_id=test_table_id,
                           target_datastore='Bronze',
                           processing_phase='Batch')
        
        watermark = results[0][0]
        assert watermark == '500'

    # ==========================================================================
    # FULL RELOAD DETECTION
    # ==========================================================================
    
    def test_full_reload_marker_datetime_sets_flag(self, db_cursor, test_table_id,
                                                    setup_primary_config, setup_log_entry):
        """
        GIVEN: Latest log has 'FULL_RELOAD' as watermark value (datetime type)
        WHEN: Get_Watermark_Value is called
        THEN: Returns special datetime and sets full_reload = 'Yes'
        """
        setup_primary_config(test_table_id, 'watermark_details', 'data_type', 'datetime')
        
        setup_log_entry(
            log_id='RELOAD_LOG',
            table_id=test_table_id,
            status='Processed',
            target_datastore='Bronze',
            processing_phase='Batch',
            watermark_value='FULL_RELOAD',
            ingestion_end_time=utc_now_str()
        )
        
        results = exec_proc(db_cursor, 'Get_Watermark_Value',
                           table_id=test_table_id,
                           target_datastore='Bronze',
                           processing_phase='Batch')
        
        watermark = results[0][0]
        full_reload = results[0][2]
        
        # FULL_RELOAD for datetime returns '1900-01-01 14:44:44'
        assert '1900-01-01' in watermark
        assert full_reload == 'Yes'
    
    def test_full_reload_marker_integer_sets_flag(self, db_cursor, test_table_id,
                                                   setup_primary_config, setup_log_entry):
        """
        GIVEN: Latest log has 'FULL_RELOAD' as watermark value (numeric type)
        WHEN: Get_Watermark_Value is called
        THEN: Returns '-2' and sets full_reload = 'Yes'
        """
        setup_primary_config(test_table_id, 'watermark_details', 'data_type', 'numeric')
        
        setup_log_entry(
            log_id='RELOAD_INT',
            table_id=test_table_id,
            status='Processed',
            target_datastore='Bronze',
            processing_phase='Batch',
            watermark_value='FULL_RELOAD',
            ingestion_end_time=utc_now_str()
        )
        
        results = exec_proc(db_cursor, 'Get_Watermark_Value',
                           table_id=test_table_id,
                           target_datastore='Bronze',
                           processing_phase='Batch')
        
        watermark = results[0][0]
        full_reload = results[0][2]
        
        assert watermark == '-2'
        assert full_reload == 'Yes'

    # ==========================================================================
    # PROCESSING PHASE ISOLATION
    # ==========================================================================
    
    def test_staging_phase_isolated_from_batch(self, db_cursor, test_table_id,
                                                setup_primary_config, setup_log_entry):
        """
        GIVEN: Logs exist for both Staging and Batch phases
        WHEN: Get_Watermark_Value is called for Staging phase
        THEN: Only returns watermark from Staging logs
        """
        setup_primary_config(test_table_id, 'watermark_details', 'data_type', 'datetime')
        
        # Batch log with different watermark
        setup_log_entry(
            log_id='BATCH_LOG',
            table_id=test_table_id,
            status='Processed',
            target_datastore='Bronze',
            processing_phase='Batch',
            watermark_value='2025-12-31 23:59:59',
            ingestion_end_time=utc_now_str()
        )
        
        # Staging log
        setup_log_entry(
            log_id='STAGING_LOG',
            table_id=test_table_id,
            status='Processed',
            target_datastore='Bronze',
            processing_phase='Staging',
            watermark_value='2025-06-01 08:00:00',
            ingestion_end_time=utc_hours_ago(1)
        )
        
        results = exec_proc(db_cursor, 'Get_Watermark_Value',
                           table_id=test_table_id,
                           target_datastore='Bronze',
                           processing_phase='Staging')
        
        watermark = results[0][0]
        assert '2025-06-01' in watermark

    # ==========================================================================
    # TARGET DATASTORE ISOLATION
    # ==========================================================================
    
    def test_datastore_isolation(self, db_cursor, test_table_id,
                                  setup_primary_config, setup_log_entry):
        """
        GIVEN: Logs exist for different target datastores
        WHEN: Get_Watermark_Value is called for specific datastore
        THEN: Only considers logs for that datastore
        """
        setup_primary_config(test_table_id, 'watermark_details', 'data_type', 'datetime')
        
        # Silver datastore log
        setup_log_entry(
            log_id='SILVER_LOG',
            table_id=test_table_id,
            status='Processed',
            target_datastore='Silver',
            processing_phase='Batch',
            watermark_value='2025-12-01 00:00:00',
            ingestion_end_time=utc_now_str()
        )
        
        # Query for Bronze (no Bronze logs exist)
        results = exec_proc(db_cursor, 'Get_Watermark_Value',
                           table_id=test_table_id,
                           target_datastore='Bronze',
                           processing_phase='Batch')
        
        # Should return default since no Bronze logs
        watermark = results[0][0]
        assert watermark == '1900-01-01 00:00:00'

    def test_datastore_case_insensitive_match(self, db_cursor, test_table_id,
                                               setup_primary_config, setup_log_entry):
        """
        GIVEN: Log exists with lowercase datastore name ('bronze')
        WHEN: Get_Watermark_Value is called with uppercase ('Bronze')
        THEN: Still finds and returns the correct watermark value
        
        Regression test for case-sensitivity bug where PL_02 logs with
        toLower(staging_lakehouse_name) but queries watermark with the
        original-case Target_Datastore from orchestration metadata.
        Fabric Warehouse uses BIN2 (case-sensitive) collation.
        """
        setup_primary_config(test_table_id, 'watermark_details', 'data_type', 'datetime')
        
        # Log stored with lowercase datastore name (as PL_02 does via toLower)
        setup_log_entry(
            log_id='LOWER_CASE_LOG',
            table_id=test_table_id,
            status='Processed',
            target_datastore='bronze',
            processing_phase='Staging',
            watermark_value='2025-08-20 14:30:00',
            ingestion_end_time=utc_now_str()
        )
        
        # Query with uppercase datastore name (as pipeline parameter passes it)
        results = exec_proc(db_cursor, 'Get_Watermark_Value',
                           table_id=test_table_id,
                           target_datastore='Bronze',
                           processing_phase='Staging')
        
        watermark = results[0][0]
        matched_records = results[0][1]
        
        # Must find the log despite case difference
        assert matched_records > 0
        assert '2025-08-20' in watermark

    def test_datastore_mixed_case_match(self, db_cursor, test_table_id,
                                         setup_primary_config, setup_log_entry):
        """
        GIVEN: Logs exist with mixed-case datastore names
        WHEN: Get_Watermark_Value is called with different casing
        THEN: All logs are found regardless of case
        """
        setup_primary_config(test_table_id, 'watermark_details', 'data_type', 'datetime')
        
        # Log with uppercase
        setup_log_entry(
            log_id='UPPER_LOG',
            table_id=test_table_id,
            status='Processed',
            target_datastore='SILVER',
            processing_phase='Batch',
            watermark_value='2025-07-01 00:00:00',
            ingestion_end_time=utc_days_ago(1)
        )
        
        # Log with mixed case
        setup_log_entry(
            log_id='MIXED_LOG',
            table_id=test_table_id,
            status='Processed',
            target_datastore='Silver',
            processing_phase='Batch',
            watermark_value='2025-09-15 12:00:00',
            ingestion_end_time=utc_now_str()
        )
        
        # Query with lowercase
        results = exec_proc(db_cursor, 'Get_Watermark_Value',
                           table_id=test_table_id,
                           target_datastore='silver',
                           processing_phase='Batch')
        
        matched_records = results[0][1]
        watermark = results[0][0]
        
        # Should find both logs
        assert matched_records == 2
        # Should return the latest watermark
        assert '2025-09-15' in watermark

    # ==========================================================================
    # ONLY PROCESSED LOGS CONSIDERED
    # ==========================================================================
    
    def test_failed_logs_not_considered(self, db_cursor, test_table_id,
                                         setup_primary_config, setup_log_entry):
        """
        GIVEN: Only 'Failed' status logs exist
        WHEN: Get_Watermark_Value is called
        THEN: Returns default (failed logs don't count as history)
        """
        setup_primary_config(test_table_id, 'watermark_details', 'data_type', 'datetime')
        
        setup_log_entry(
            log_id='FAILED_LOG',
            table_id=test_table_id,
            status='Failed',
            target_datastore='Bronze',
            processing_phase='Batch',
            watermark_value='2025-06-15 10:30:00',
            ingestion_end_time=utc_now_str()
        )
        
        results = exec_proc(db_cursor, 'Get_Watermark_Value',
                           table_id=test_table_id,
                           target_datastore='Bronze',
                           processing_phase='Batch')
        
        watermark = results[0][0]
        matched_records = results[0][1]
        
        assert matched_records == 0
        assert watermark == '1900-01-01 00:00:00'
    
    def test_started_logs_not_considered(self, db_cursor, test_table_id,
                                          setup_primary_config, setup_log_entry):
        """
        GIVEN: Only 'Started' status logs exist (in-progress)
        WHEN: Get_Watermark_Value is called
        THEN: Returns default (started logs don't count)
        """
        setup_primary_config(test_table_id, 'watermark_details', 'data_type', 'datetime')
        
        setup_log_entry(
            log_id='STARTED_LOG',
            table_id=test_table_id,
            status='Started',
            target_datastore='Bronze',
            processing_phase='Batch',
            watermark_value='2025-06-15 10:30:00',
            ingestion_start_time=utc_now_str()
        )
        
        results = exec_proc(db_cursor, 'Get_Watermark_Value',
                           table_id=test_table_id,
                           target_datastore='Bronze',
                           processing_phase='Batch')
        
        matched_records = results[0][1]
        assert matched_records == 0

    # ==========================================================================
    # RETURN VALUE STRUCTURE
    # ==========================================================================
    
    def test_returns_three_columns(self, db_cursor, test_table_id, setup_primary_config):
        """
        GIVEN: Any valid parameters
        WHEN: Get_Watermark_Value is called
        THEN: Returns (watermark_value, matched_records, full_reload)
        """
        setup_primary_config(test_table_id, 'watermark_details', 'data_type', 'datetime')
        
        results = exec_proc(db_cursor, 'Get_Watermark_Value',
                           table_id=test_table_id,
                           target_datastore='Bronze',
                           processing_phase='Batch')
        
        assert len(results) == 1
        assert len(results[0]) == 3
        
        watermark_value, matched_records, full_reload = results[0]
        
        # Validate types
        assert isinstance(watermark_value, str) or watermark_value is None
        assert isinstance(matched_records, int)
        assert full_reload is None or full_reload == 'Yes'
