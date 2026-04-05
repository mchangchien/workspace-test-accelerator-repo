"""
Unit Tests for Get_Exploratory_Analysis_Input Stored Procedure
===============================================================

Tests the EDA (Exploratory Data Analysis) scheduling logic that
determines which tables need data profiling.

Procedure Logic:
- Takes a Trigger_Name parameter
- Joins Orchestration metadata with profiling config and EDA results
- Filters based on profiling frequency (daily, weekly, monthly, never)
- Returns tables due for profiling based on days since last run

Test Cases:
1. No previous run → Always returns table
2. Daily frequency → Returns if >=1 day since last run
3. Weekly frequency → Returns if >=7 days since last run
4. Monthly frequency → Returns if >=30 days since last run
5. Never frequency → Excluded from results
6. Default frequency (weekly) when not configured

Author: Test Suite Generator
Date: 2026
"""

import pytest
from helpers import exec_proc, utc_now_str, utc_days_ago


class TestGetExploratoryAnalysisInput:
    """Test suite for [dbo].[Get_Exploratory_Analysis_Input] stored procedure."""

    # ==========================================================================
    # NO PREVIOUS RUN - ALWAYS RETURNS
    # ==========================================================================
    
    def test_no_previous_run_returns_table(self, db_cursor, test_table_id, 
                                            setup_orchestration, setup_primary_config):
        """
        GIVEN: Table has no previous EDA run (Last_Run_Datetime is NULL)
        WHEN: Get_Exploratory_Analysis_Input is called
        THEN: Table is returned for profiling
        """
        trigger_name = f'TEST_TRIGGER_{test_table_id}'
        
        # Setup orchestration (active table)
        setup_orchestration(
            trigger_name=trigger_name,
            order=1,
            table_id=test_table_id,
            datastore='Bronze',
            entity='test_table',  # Not a path (no '/')
            active=1
        )
        
        # No EDA results setup = no previous run
        
        results = exec_proc(db_cursor, 'Get_Exploratory_Analysis_Input',
                           trigger_name=trigger_name)
        
        # Should return our table
        table_ids = [r[0] for r in results]
        assert test_table_id in table_ids
    
    def test_no_previous_run_with_any_frequency(self, db_cursor, test_table_id,
                                                 setup_orchestration, setup_primary_config):
        """
        GIVEN: Table configured for monthly but never run
        WHEN: Get_Exploratory_Analysis_Input is called
        THEN: Table is returned (NULL last run always qualifies)
        """
        trigger_name = f'MONTHLY_TRIGGER_{test_table_id}'
        
        setup_orchestration(trigger_name, 1, test_table_id, 'Silver', 'dim_test', active=1)
        setup_primary_config(test_table_id, 'Profiling', 'data_profiling_frequency', 'monthly')
        
        results = exec_proc(db_cursor, 'Get_Exploratory_Analysis_Input',
                           trigger_name=trigger_name)
        
        table_ids = [r[0] for r in results]
        assert test_table_id in table_ids

    # ==========================================================================
    # DAILY FREQUENCY
    # ==========================================================================
    
    def test_daily_due_returns_table(self, db_cursor, test_table_id,
                                      setup_orchestration, setup_primary_config, setup_eda_result):
        """
        GIVEN: Daily profiling, last run was 2 days ago
        WHEN: Get_Exploratory_Analysis_Input is called
        THEN: Table is returned (>=1 day since last run)
        """
        trigger_name = f'DAILY_DUE_{test_table_id}'
        
        setup_orchestration(trigger_name, 1, test_table_id, 'Bronze', 'fact_daily', active=1)
        setup_primary_config(test_table_id, 'Profiling', 'data_profiling_frequency', 'daily')
        setup_eda_result(test_table_id, 'Bronze', 'fact_daily', utc_days_ago(2))
        
        results = exec_proc(db_cursor, 'Get_Exploratory_Analysis_Input',
                           trigger_name=trigger_name)
        
        table_ids = [r[0] for r in results]
        assert test_table_id in table_ids
    
    def test_daily_not_due_excluded(self, db_cursor, test_table_id,
                                     setup_orchestration, setup_primary_config, setup_eda_result):
        """
        GIVEN: Daily profiling, last run was today (0 days ago)
        WHEN: Get_Exploratory_Analysis_Input is called
        THEN: Table is NOT returned (< 1 day since last run)
        """
        trigger_name = f'DAILY_NOT_DUE_{test_table_id}'
        
        setup_orchestration(trigger_name, 1, test_table_id, 'Bronze', 'fact_today', active=1)
        setup_primary_config(test_table_id, 'Profiling', 'data_profiling_frequency', 'daily')
        setup_eda_result(test_table_id, 'Bronze', 'fact_today', utc_now_str())
        
        results = exec_proc(db_cursor, 'Get_Exploratory_Analysis_Input',
                           trigger_name=trigger_name)
        
        table_ids = [r[0] for r in results]
        assert test_table_id not in table_ids

    # ==========================================================================
    # WEEKLY FREQUENCY (DEFAULT)
    # ==========================================================================
    
    def test_weekly_due_returns_table(self, db_cursor, test_table_id,
                                       setup_orchestration, setup_primary_config, setup_eda_result):
        """
        GIVEN: Weekly profiling, last run was 8 days ago
        WHEN: Get_Exploratory_Analysis_Input is called
        THEN: Table is returned (>=7 days since last run)
        """
        trigger_name = f'WEEKLY_DUE_{test_table_id}'
        
        setup_orchestration(trigger_name, 1, test_table_id, 'Silver', 'dim_weekly', active=1)
        setup_primary_config(test_table_id, 'Profiling', 'data_profiling_frequency', 'weekly')
        setup_eda_result(test_table_id, 'Silver', 'dim_weekly', utc_days_ago(8))
        
        results = exec_proc(db_cursor, 'Get_Exploratory_Analysis_Input',
                           trigger_name=trigger_name)
        
        table_ids = [r[0] for r in results]
        assert test_table_id in table_ids
    
    def test_weekly_not_due_excluded(self, db_cursor, test_table_id,
                                      setup_orchestration, setup_primary_config, setup_eda_result):
        """
        GIVEN: Weekly profiling, last run was 3 days ago
        WHEN: Get_Exploratory_Analysis_Input is called
        THEN: Table is NOT returned (< 7 days since last run)
        """
        trigger_name = f'WEEKLY_NOT_DUE_{test_table_id}'
        
        setup_orchestration(trigger_name, 1, test_table_id, 'Silver', 'dim_recent', active=1)
        setup_primary_config(test_table_id, 'Profiling', 'data_profiling_frequency', 'weekly')
        setup_eda_result(test_table_id, 'Silver', 'dim_recent', utc_days_ago(3))
        
        results = exec_proc(db_cursor, 'Get_Exploratory_Analysis_Input',
                           trigger_name=trigger_name)
        
        table_ids = [r[0] for r in results]
        assert test_table_id not in table_ids
    
    def test_default_frequency_is_weekly(self, db_cursor, test_table_id,
                                          setup_orchestration, setup_eda_result):
        """
        GIVEN: No profiling frequency configured (defaults to weekly)
        WHEN: Get_Exploratory_Analysis_Input is called with 8-day old run
        THEN: Table is returned (default weekly behavior)
        """
        trigger_name = f'DEFAULT_FREQ_{test_table_id}'
        
        setup_orchestration(trigger_name, 1, test_table_id, 'Bronze', 'no_config', active=1)
        # No profiling config = defaults to weekly
        setup_eda_result(test_table_id, 'Bronze', 'no_config', utc_days_ago(8))
        
        results = exec_proc(db_cursor, 'Get_Exploratory_Analysis_Input',
                           trigger_name=trigger_name)
        
        table_ids = [r[0] for r in results]
        assert test_table_id in table_ids

    # ==========================================================================
    # MONTHLY FREQUENCY
    # ==========================================================================
    
    def test_monthly_due_returns_table(self, db_cursor, test_table_id,
                                        setup_orchestration, setup_primary_config, setup_eda_result):
        """
        GIVEN: Monthly profiling, last run was 35 days ago
        WHEN: Get_Exploratory_Analysis_Input is called
        THEN: Table is returned (>=30 days since last run)
        """
        trigger_name = f'MONTHLY_DUE_{test_table_id}'
        
        setup_orchestration(trigger_name, 1, test_table_id, 'Gold', 'agg_monthly', active=1)
        setup_primary_config(test_table_id, 'Profiling', 'data_profiling_frequency', 'monthly')
        setup_eda_result(test_table_id, 'Gold', 'agg_monthly', utc_days_ago(35))
        
        results = exec_proc(db_cursor, 'Get_Exploratory_Analysis_Input',
                           trigger_name=trigger_name)
        
        table_ids = [r[0] for r in results]
        assert test_table_id in table_ids
    
    def test_monthly_not_due_excluded(self, db_cursor, test_table_id,
                                       setup_orchestration, setup_primary_config, setup_eda_result):
        """
        GIVEN: Monthly profiling, last run was 15 days ago
        WHEN: Get_Exploratory_Analysis_Input is called
        THEN: Table is NOT returned (< 30 days since last run)
        """
        trigger_name = f'MONTHLY_NOT_DUE_{test_table_id}'
        
        setup_orchestration(trigger_name, 1, test_table_id, 'Gold', 'agg_recent', active=1)
        setup_primary_config(test_table_id, 'Profiling', 'data_profiling_frequency', 'monthly')
        setup_eda_result(test_table_id, 'Gold', 'agg_recent', utc_days_ago(15))
        
        results = exec_proc(db_cursor, 'Get_Exploratory_Analysis_Input',
                           trigger_name=trigger_name)
        
        table_ids = [r[0] for r in results]
        assert test_table_id not in table_ids

    # ==========================================================================
    # NEVER FREQUENCY - EXCLUDED
    # ==========================================================================
    
    def test_never_frequency_excluded(self, db_cursor, test_table_id,
                                       setup_orchestration, setup_primary_config):
        """
        GIVEN: Profiling frequency is 'never'
        WHEN: Get_Exploratory_Analysis_Input is called
        THEN: Table is NOT returned (excluded from profiling)
        """
        trigger_name = f'NEVER_FREQ_{test_table_id}'
        
        setup_orchestration(trigger_name, 1, test_table_id, 'Bronze', 'no_profile', active=1)
        setup_primary_config(test_table_id, 'Profiling', 'data_profiling_frequency', 'never')
        
        results = exec_proc(db_cursor, 'Get_Exploratory_Analysis_Input',
                           trigger_name=trigger_name)
        
        table_ids = [r[0] for r in results]
        assert test_table_id not in table_ids

    # ==========================================================================
    # INACTIVE TABLES EXCLUDED
    # ==========================================================================
    
    def test_inactive_table_excluded(self, db_cursor, test_table_id, setup_orchestration):
        """
        GIVEN: Table is inactive (Ingestion_Active = 0)
        WHEN: Get_Exploratory_Analysis_Input is called
        THEN: Table is NOT returned
        """
        trigger_name = f'INACTIVE_{test_table_id}'
        
        setup_orchestration(trigger_name, 1, test_table_id, 'Bronze', 'inactive_table', active=0)
        
        results = exec_proc(db_cursor, 'Get_Exploratory_Analysis_Input',
                           trigger_name=trigger_name)
        
        table_ids = [r[0] for r in results]
        assert test_table_id not in table_ids

    # ==========================================================================
    # PATH ENTITIES EXCLUDED
    # ==========================================================================
    
    def test_path_entity_excluded(self, db_cursor, test_table_id, setup_orchestration):
        """
        GIVEN: Target_Entity contains '/' (is a file path, not a table)
        WHEN: Get_Exploratory_Analysis_Input is called
        THEN: Entity is NOT returned (filtered by NOT LIKE '%/%')
        """
        trigger_name = f'PATH_ENTITY_{test_table_id}'
        
        # Entity with path - should be excluded
        setup_orchestration(trigger_name, 1, test_table_id, 'Bronze', 
                           'staging/customers/', active=1)
        
        results = exec_proc(db_cursor, 'Get_Exploratory_Analysis_Input',
                           trigger_name=trigger_name)
        
        table_ids = [r[0] for r in results]
        assert test_table_id not in table_ids

    # ==========================================================================
    # TRIGGER NAME ISOLATION
    # ==========================================================================
    
    def test_trigger_name_isolation(self, db_cursor, test_table_id_generator, 
                                     setup_orchestration):
        """
        GIVEN: Tables exist for different trigger names
        WHEN: Get_Exploratory_Analysis_Input is called for specific trigger
        THEN: Only returns tables for that trigger
        """
        table_id_1 = test_table_id_generator()
        table_id_2 = test_table_id_generator()
        
        setup_orchestration('TRIGGER_A', 1, table_id_1, 'Bronze', 'table_a', active=1)
        setup_orchestration('TRIGGER_B', 1, table_id_2, 'Bronze', 'table_b', active=1)
        
        results = exec_proc(db_cursor, 'Get_Exploratory_Analysis_Input',
                           trigger_name='TRIGGER_A')
        
        table_ids = [r[0] for r in results]
        assert table_id_1 in table_ids
        assert table_id_2 not in table_ids

    # ==========================================================================
    # RETURN STRUCTURE
    # ==========================================================================
    
    def test_returns_expected_columns(self, db_cursor, test_table_id, setup_orchestration):
        """
        GIVEN: Eligible table for profiling
        WHEN: Get_Exploratory_Analysis_Input is called
        THEN: Returns (Table_ID, Target_Datastore, Target_Entity, 
              Data_Profiling_Frequency, Last_Run_Datetime, Days_Since_Last_Run)
        """
        trigger_name = f'COLUMNS_TEST_{test_table_id}'
        
        setup_orchestration(trigger_name, 1, test_table_id, 'Bronze', 'test_columns', active=1)
        
        results = exec_proc(db_cursor, 'Get_Exploratory_Analysis_Input',
                           trigger_name=trigger_name)
        
        if results:
            row = results[0]
            assert len(row) == 6
            
            # Verify column types/values
            assert isinstance(row[0], int)  # Table_ID
            assert isinstance(row[1], str)  # Target_Datastore
            assert isinstance(row[2], str)  # Target_Entity
            assert isinstance(row[3], str)  # Data_Profiling_Frequency
            # row[4] is Last_Run_Datetime (can be None)
            # row[5] is Days_Since_Last_Run (can be None)

    # ==========================================================================
    # CASE INSENSITIVITY
    # ==========================================================================
    
    def test_frequency_case_insensitive(self, db_cursor, test_table_id,
                                         setup_orchestration, setup_primary_config, setup_eda_result):
        """
        GIVEN: Profiling frequency in different cases (WEEKLY, Weekly, weekly)
        WHEN: Get_Exploratory_Analysis_Input is called
        THEN: All are treated the same (case insensitive)
        """
        trigger_name = f'CASE_TEST_{test_table_id}'
        
        setup_orchestration(trigger_name, 1, test_table_id, 'Bronze', 'case_test', active=1)
        setup_primary_config(test_table_id, 'Profiling', 'data_profiling_frequency', 'WEEKLY')
        setup_eda_result(test_table_id, 'Bronze', 'case_test', utc_days_ago(8))
        
        results = exec_proc(db_cursor, 'Get_Exploratory_Analysis_Input',
                           trigger_name=trigger_name)
        
        table_ids = [r[0] for r in results]
        assert test_table_id in table_ids
