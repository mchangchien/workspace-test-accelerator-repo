"""
Unit Tests for FIFO_Status Stored Procedure
============================================

Tests the concurrency check logic that prevents overlapping pipeline runs
for the same Table_ID.

Procedure Logic:
- If no 'Started' status logs exist for the Table_ID in last 24h → Returns 'Yes'
- If 'Started' status logs exist (active run) → Raises RAISERROR

Test Cases:
1. No log history → Returns 'Yes' (proceed)
2. Only completed logs → Returns 'Yes' (proceed)
3. Active run exists (Started, no end) → Raises error
4. Old active run (>24h ago) → Returns 'Yes' (expired)
5. Multiple Table_IDs, one active → Only that one blocked

Author: Test Suite Generator
Date: 2026
"""

import pytest
import pyodbc
from helpers import exec_proc, exec_proc_expect_error, utc_now_str, utc_hours_ago


class TestFIFOStatus:
    """Test suite for [dbo].[FIFO_Status] stored procedure."""

    # ==========================================================================
    # SUCCESS CASES - Should return 'Yes' (proceed)
    # ==========================================================================
    
    def test_no_log_history_returns_yes(self, db_cursor, test_table_id):
        """
        GIVEN: No log entries exist for the Table_ID
        WHEN: FIFO_Status is called
        THEN: Returns 'Yes' indicating pipeline can proceed
        """
        # No setup needed - table_id has no logs
        
        results = exec_proc(db_cursor, 'FIFO_Status',
                           table_id=test_table_id,
                           target_datastore='Bronze')
        
        assert len(results) == 1
        assert results[0][0] == 'Yes'
    
    def test_completed_logs_only_returns_yes(self, db_cursor, test_table_id, setup_log_entry):
        """
        GIVEN: Only 'Processed' status logs exist (no active runs)
        WHEN: FIFO_Status is called
        THEN: Returns 'Yes' indicating pipeline can proceed
        """
        # Setup: Insert completed log entries
        setup_log_entry(
            log_id='COMPLETED_1',
            table_id=test_table_id,
            status='Processed',
            processing_phase='Staging',
            ingestion_start_time=utc_hours_ago(2),
            ingestion_end_time=utc_hours_ago(1)
        )
        setup_log_entry(
            log_id='COMPLETED_1',
            table_id=test_table_id,
            status='Processed',
            processing_phase='Batch',
            ingestion_start_time=utc_hours_ago(1),
            ingestion_end_time=utc_now_str()
        )
        
        results = exec_proc(db_cursor, 'FIFO_Status',
                           table_id=test_table_id,
                           target_datastore='Bronze')
        
        assert results[0][0] == 'Yes'
    
    def test_failed_logs_only_returns_yes(self, db_cursor, test_table_id, setup_log_entry):
        """
        GIVEN: Only 'Failed' status logs exist (no active runs)
        WHEN: FIFO_Status is called
        THEN: Returns 'Yes' - failed runs don't block new runs
        
        Note: This tests that failed runs are properly cleared.
        In practice, failed runs should have their log entries cleaned up.
        """
        # Setup: Insert a failed log that has both Started and Failed
        setup_log_entry(
            log_id='FAILED_1',
            table_id=test_table_id,
            status='Started',
            processing_phase='Staging',
            ingestion_start_time=utc_hours_ago(2)
        )
        setup_log_entry(
            log_id='FAILED_1',
            table_id=test_table_id,
            status='Failed',
            processing_phase='Staging',
            ingestion_start_time=utc_hours_ago(2),
            ingestion_end_time=utc_hours_ago(1)
        )
        
        results = exec_proc(db_cursor, 'FIFO_Status',
                           table_id=test_table_id,
                           target_datastore='Bronze')
        
        # The HAVING MIN(Status) = 'Started' will return 'Failed' due to alphabetical
        # ordering, so this should allow proceeding
        assert results[0][0] == 'Yes'
    
    def test_old_active_run_expired_returns_yes(self, db_cursor, test_table_id, setup_log_entry):
        """
        GIVEN: A 'Started' log exists but is older than 24 hours
        WHEN: FIFO_Status is called
        THEN: Returns 'Yes' - expired active runs don't block
        
        The procedure has a 24-hour window for active run detection.
        """
        # Setup: Insert a started log from 25 hours ago
        setup_log_entry(
            log_id='OLD_STARTED',
            table_id=test_table_id,
            status='Started',
            processing_phase='Staging',
            ingestion_start_time=utc_hours_ago(25)
        )
        
        results = exec_proc(db_cursor, 'FIFO_Status',
                           table_id=test_table_id,
                           target_datastore='Bronze')
        
        assert results[0][0] == 'Yes'
    
    def test_different_table_id_active_returns_yes(self, db_cursor, test_table_id_generator, setup_log_entry):
        """
        GIVEN: An active run exists for a DIFFERENT Table_ID
        WHEN: FIFO_Status is called for our Table_ID
        THEN: Returns 'Yes' - other table's runs don't affect us
        """
        our_table_id = test_table_id_generator()
        other_table_id = test_table_id_generator()
        
        # Setup: Active run for different table
        setup_log_entry(
            log_id='OTHER_ACTIVE',
            table_id=other_table_id,
            status='Started',
            processing_phase='Staging',
            ingestion_start_time=utc_now_str()
        )
        
        results = exec_proc(db_cursor, 'FIFO_Status',
                           table_id=our_table_id,
                           target_datastore='Bronze')
        
        assert results[0][0] == 'Yes'

    # ==========================================================================
    # BLOCKING CASES - Should raise RAISERROR
    # ==========================================================================
    
    def test_active_run_started_raises_error(self, db_cursor, test_table_id, setup_log_entry):
        """
        GIVEN: A 'Started' status log exists with no completion (active run)
        WHEN: FIFO_Status is called
        THEN: Raises error with descriptive message about concurrency
        """
        # Setup: Insert an active (Started-only) log entry
        setup_log_entry(
            log_id='ACTIVE_RUN',
            table_id=test_table_id,
            status='Started',
            processing_phase='Staging',
            ingestion_start_time=utc_now_str()
        )
        
        error_msg = exec_proc_expect_error(
            db_cursor, 'FIFO_Status',
            table_id=test_table_id,
            target_datastore='Bronze'
        )
        
        assert 'currently in progress' in error_msg or 'recently interrupted' in error_msg
        assert str(test_table_id) in error_msg
    
    def test_active_run_recent_raises_error(self, db_cursor, test_table_id, setup_log_entry):
        """
        GIVEN: A 'Started' log from 1 hour ago (within 24h window)
        WHEN: FIFO_Status is called
        THEN: Raises error - active runs within 24h block new runs
        """
        setup_log_entry(
            log_id='RECENT_ACTIVE',
            table_id=test_table_id,
            status='Started',
            processing_phase='Staging',
            ingestion_start_time=utc_hours_ago(1)
        )
        
        error_msg = exec_proc_expect_error(
            db_cursor, 'FIFO_Status',
            table_id=test_table_id,
            target_datastore='Bronze'
        )
        
        assert 'currently in progress' in error_msg or 'recently interrupted' in error_msg
    
    def test_active_run_at_23_hours_raises_error(self, db_cursor, test_table_id, setup_log_entry):
        """
        GIVEN: A 'Started' log from 23 hours ago (just within 24h window)
        WHEN: FIFO_Status is called
        THEN: Raises error - still within the blocking window
        """
        setup_log_entry(
            log_id='BOUNDARY_ACTIVE',
            table_id=test_table_id,
            status='Started',
            processing_phase='Staging',
            ingestion_start_time=utc_hours_ago(23)
        )
        
        error_msg = exec_proc_expect_error(
            db_cursor, 'FIFO_Status',
            table_id=test_table_id,
            target_datastore='Bronze'
        )
        
        assert str(test_table_id) in error_msg

    # ==========================================================================
    # ERROR MESSAGE VALIDATION
    # ==========================================================================
    
    def test_error_message_contains_remediation_query(self, db_cursor, test_table_id, setup_log_entry):
        """
        GIVEN: An active run exists
        WHEN: FIFO_Status raises an error
        THEN: Error message contains a query to help identify blocking log entries
        """
        setup_log_entry(
            log_id='BLOCKING_RUN',
            table_id=test_table_id,
            status='Started',
            processing_phase='Staging',
            ingestion_start_time=utc_now_str()
        )
        
        error_msg = exec_proc_expect_error(
            db_cursor, 'FIFO_Status',
            table_id=test_table_id,
            target_datastore='Bronze'
        )
        
        # Error message should contain helpful remediation info
        assert 'SELECT' in error_msg  # Contains remediation query
        assert 'Log_ID' in error_msg  # References the Log_ID to delete
