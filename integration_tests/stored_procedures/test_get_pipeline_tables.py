"""
Unit Tests for Get_Pipeline_Tables Stored Procedure
====================================================

Tests the logic for retrieving tables to process for a given trigger,
grouped by Order_Of_Operations with source datastore name enrichment.

Procedure Logic:
- Filters Orchestration table by trigger_name, start_with_step, table_ids, and Ingestion_Active
- LEFT JOINs Primary Configuration for source_details/datastore_name
- LEFT JOINs Primary Configuration for source_details/staging_lakehouse_name
- LEFT JOINs Primary Configuration for other_settings/spark_environment_id
- Groups by Trigger_Name and Order_Of_Operations
- Returns STRING_AGG of 'Table_ID:Processing_Method:Target_Datastore:Target_Entity:Source_Datastore:Staging_Lakehouse:Spark_Environment_ID:Log_ID'

Test Cases:
1. Single table, single step → Returns one row with one entry
2. Multiple tables in same step → Returns aggregated string
3. Multiple steps → Returns multiple rows ordered correctly
4. start_with_step filters out earlier steps
5. table_ids filter → Only matching tables returned
6. table_ids = '0' → All tables returned
7. Inactive tables excluded (Ingestion_Active = 0)
8. Source datastore included when primary config exists
9. Source datastore empty when no primary config
10. Default parameters → Only trigger_name required
11. Default start_with_step=0 → All steps returned
12. Default table_ids='0' → All tables returned
13. Spark environment ID included when configured
14. Spark environment ID empty when not configured
15. Mixed tables with and without spark environment ID
16. Log_ID is a valid GUID at position 7 for non-batch methods
17. Each table gets a unique Log_ID
18. Batch method has empty Log_ID
19. Mixed batch and non-batch tables in same step → Conditional Log_ID

Author: Test Suite Generator
Date: 2026
"""

import pytest
import re
from helpers import exec_proc


class TestGetPipelineTables:
    """Test suite for [dbo].[Get_Pipeline_Tables] stored procedure."""

    TRIGGER = 'TEST_TRIGGER_SP'

    # ==========================================================================
    # BASIC FUNCTIONALITY
    # ==========================================================================

    def test_single_table_single_step(self, db_cursor, test_table_id,
                                       setup_orchestration):
        """
        GIVEN: One active table in orchestration for the trigger
        WHEN: Get_Pipeline_Tables is called
        THEN: Returns one row with one table entry
        """
        setup_orchestration(
            trigger_name=self.TRIGGER, order=1, table_id=test_table_id,
            datastore='bronze', entity='dbo.customers', method='Full_Merge'
        )

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=1,
                           table_ids='0')

        assert len(results) == 1
        row = results[0]
        assert row[0] == self.TRIGGER       # Trigger_Name
        assert row[1] == 1                  # Order_Of_Operations
        # table_ids string should contain the table details
        table_ids_str = row[2]
        assert str(test_table_id) in table_ids_str
        assert 'Full_Merge' in table_ids_str
        assert 'bronze' in table_ids_str
        assert 'dbo.customers' in table_ids_str

    def test_multiple_tables_same_step_aggregated(self, db_cursor, test_table_id_generator,
                                                    setup_orchestration):
        """
        GIVEN: Two tables in the same Order_Of_Operations step
        WHEN: Get_Pipeline_Tables is called
        THEN: Returns one row with both tables aggregated
        """
        tid1 = test_table_id_generator()
        tid2 = test_table_id_generator()

        setup_orchestration(self.TRIGGER, 1, tid1, 'bronze', 'dbo.orders', method='Full_Merge')
        setup_orchestration(self.TRIGGER, 1, tid2, 'bronze', 'dbo.products', method='Append')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=1,
                           table_ids='0')

        assert len(results) == 1
        table_ids_str = results[0][2]
        assert str(tid1) in table_ids_str
        assert str(tid2) in table_ids_str
        assert 'dbo.orders' in table_ids_str
        assert 'dbo.products' in table_ids_str

    def test_multiple_steps_returned_in_order(self, db_cursor, test_table_id_generator,
                                               setup_orchestration):
        """
        GIVEN: Tables across three Order_Of_Operations steps
        WHEN: Get_Pipeline_Tables is called
        THEN: Returns rows ordered by Order_Of_Operations
        """
        tid1 = test_table_id_generator()
        tid2 = test_table_id_generator()
        tid3 = test_table_id_generator()

        setup_orchestration(self.TRIGGER, 3, tid3, 'silver', 'dbo.dim_product')
        setup_orchestration(self.TRIGGER, 1, tid1, 'bronze', 'dbo.raw_orders')
        setup_orchestration(self.TRIGGER, 2, tid2, 'bronze', 'dbo.raw_customers')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=1,
                           table_ids='0')

        assert len(results) == 3
        assert results[0][1] == 1
        assert results[1][1] == 2
        assert results[2][1] == 3

    # ==========================================================================
    # FILTERING
    # ==========================================================================

    def test_start_with_step_filters_earlier_steps(self, db_cursor, test_table_id_generator,
                                                     setup_orchestration):
        """
        GIVEN: Tables in steps 1, 2, and 3
        WHEN: Get_Pipeline_Tables is called with start_with_step=2
        THEN: Only steps 2 and 3 are returned
        """
        tid1 = test_table_id_generator()
        tid2 = test_table_id_generator()
        tid3 = test_table_id_generator()

        setup_orchestration(self.TRIGGER, 1, tid1, 'bronze', 'dbo.step1')
        setup_orchestration(self.TRIGGER, 2, tid2, 'bronze', 'dbo.step2')
        setup_orchestration(self.TRIGGER, 3, tid3, 'silver', 'dbo.step3')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=2,
                           table_ids='0')

        assert len(results) == 2
        assert results[0][1] == 2
        assert results[1][1] == 3

    def test_table_ids_filter_specific_tables(self, db_cursor, test_table_id_generator,
                                                setup_orchestration):
        """
        GIVEN: Three tables exist for the trigger
        WHEN: Get_Pipeline_Tables is called with specific table_ids
        THEN: Only matching tables are returned
        """
        tid1 = test_table_id_generator()
        tid2 = test_table_id_generator()
        tid3 = test_table_id_generator()

        setup_orchestration(self.TRIGGER, 1, tid1, 'bronze', 'dbo.include_me')
        setup_orchestration(self.TRIGGER, 1, tid2, 'bronze', 'dbo.exclude_me')
        setup_orchestration(self.TRIGGER, 2, tid3, 'bronze', 'dbo.include_too')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=1,
                           table_ids=f'{tid1},{tid3}')

        # Should return 2 rows (one per step) with only the matching tables
        all_text = ' '.join(str(r[2]) for r in results)
        assert 'dbo.include_me' in all_text
        assert 'dbo.include_too' in all_text
        assert 'dbo.exclude_me' not in all_text

    def test_table_ids_zero_returns_all(self, db_cursor, test_table_id_generator,
                                          setup_orchestration):
        """
        GIVEN: Multiple tables exist
        WHEN: Get_Pipeline_Tables is called with table_ids='0'
        THEN: All active tables are returned
        """
        tid1 = test_table_id_generator()
        tid2 = test_table_id_generator()

        setup_orchestration(self.TRIGGER, 1, tid1, 'bronze', 'dbo.table_a')
        setup_orchestration(self.TRIGGER, 1, tid2, 'bronze', 'dbo.table_b')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=1,
                           table_ids='0')

        assert len(results) == 1
        table_ids_str = results[0][2]
        assert 'dbo.table_a' in table_ids_str
        assert 'dbo.table_b' in table_ids_str

    def test_table_ids_with_spaces_handled(self, db_cursor, test_table_id_generator,
                                             setup_orchestration):
        """
        GIVEN: table_ids parameter has spaces around commas
        WHEN: Get_Pipeline_Tables is called with '  tid1 , tid2  '
        THEN: TRIM handles whitespace and correct tables are returned
        """
        tid1 = test_table_id_generator()
        tid2 = test_table_id_generator()
        tid3 = test_table_id_generator()

        setup_orchestration(self.TRIGGER, 1, tid1, 'bronze', 'dbo.first')
        setup_orchestration(self.TRIGGER, 1, tid2, 'bronze', 'dbo.second')
        setup_orchestration(self.TRIGGER, 1, tid3, 'bronze', 'dbo.third')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=1,
                           table_ids=f' {tid1} , {tid2} ')

        all_text = results[0][2]
        assert 'dbo.first' in all_text
        assert 'dbo.second' in all_text
        assert 'dbo.third' not in all_text

    def test_inactive_tables_excluded(self, db_cursor, test_table_id_generator,
                                        setup_orchestration):
        """
        GIVEN: One active and one inactive table
        WHEN: Get_Pipeline_Tables is called
        THEN: Only active table is returned
        """
        tid_active = test_table_id_generator()
        tid_inactive = test_table_id_generator()

        setup_orchestration(self.TRIGGER, 1, tid_active, 'bronze', 'dbo.active_table', active=1)
        setup_orchestration(self.TRIGGER, 1, tid_inactive, 'bronze', 'dbo.inactive_table', active=0)

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=1,
                           table_ids='0')

        assert len(results) == 1
        assert 'dbo.active_table' in results[0][2]
        assert 'dbo.inactive_table' not in results[0][2]

    def test_wrong_trigger_returns_nothing(self, db_cursor, test_table_id,
                                            setup_orchestration):
        """
        GIVEN: Tables exist for 'TEST_TRIGGER_SP'
        WHEN: Get_Pipeline_Tables is called with 'WRONG_TRIGGER'
        THEN: No rows returned
        """
        setup_orchestration(self.TRIGGER, 1, test_table_id, 'bronze', 'dbo.table')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name='WRONG_TRIGGER',
                           start_with_step=1,
                           table_ids='0')

        assert len(results) == 0

    # ==========================================================================
    # SOURCE DATASTORE ENRICHMENT
    # ==========================================================================

    def test_source_datastore_included_when_configured(self, db_cursor, test_table_id,
                                                         setup_orchestration,
                                                         setup_primary_config):
        """
        GIVEN: A table has source_details/datastore_name in primary config
        WHEN: Get_Pipeline_Tables is called
        THEN: Source datastore name appears at the end of the colon-delimited string
        """
        setup_orchestration(self.TRIGGER, 1, test_table_id, 'bronze', 'dbo.orders',
                           method='Full_Merge')
        setup_primary_config(test_table_id, 'source_details', 'datastore_name', 'oracle_sales')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=1,
                           table_ids='0')

        assert len(results) == 1
        table_ids_str = results[0][2]
        assert 'oracle_sales' in table_ids_str
        # Verify format: Table_ID:Method:Datastore:Entity:SourceDatastore:StagingLakehouse:SparkEnvID:LogID
        # Source datastore is at index 4 (8-part colon-delimited string)
        parts = table_ids_str.strip("'").split(':')
        assert parts[4] == 'oracle_sales'

    def test_source_datastore_empty_when_not_configured(self, db_cursor, test_table_id,
                                                          setup_orchestration):
        """
        GIVEN: A table has NO source_details/datastore_name in primary config
        WHEN: Get_Pipeline_Tables is called
        THEN: Source datastore position is empty in the colon-delimited string
        """
        setup_orchestration(self.TRIGGER, 1, test_table_id, 'bronze', 'dbo.file_table',
                           method='Append')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=1,
                           table_ids='0')

        assert len(results) == 1
        table_ids_str = results[0][2]
# Format: 'Table_ID:Append:bronze:dbo.file_table::::LogID'
        parts = table_ids_str.strip("'").split(':')
        assert parts[4] == ''  # empty source datastore
        assert parts[5] == ''  # empty staging lakehouse
        assert parts[6] == ''  # empty spark environment id
        assert len(parts[7]) == 36  # Log_ID is a GUID

    def test_spark_environment_id_guid_included_when_configured(self, db_cursor, test_table_id,
                                                                 setup_orchestration,
                                                                 setup_primary_config):
        """
        GIVEN: A table has other_settings/spark_environment_id in primary config
        WHEN: Get_Pipeline_Tables is called
        THEN: Spark environment ID is appended to the colon-delimited payload
        """
        setup_orchestration(self.TRIGGER, 1, test_table_id, 'bronze', 'dbo.custom_stage',
               method='pipeline_stage_and_batch')
        setup_primary_config(test_table_id, 'other_settings', 'spark_environment_id', 'spark-env-123')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=1,
                           table_ids='0')

        assert len(results) == 1
        parts = results[0][2].strip("'").split(':')
        assert parts[6] == 'spark-env-123'

    def test_mixed_tables_with_and_without_source_datastore(self, db_cursor,
                                                              test_table_id_generator,
                                                              setup_orchestration,
                                                              setup_primary_config):
        """
        GIVEN: Two tables - one with source_details/datastore_name, one without
        WHEN: Get_Pipeline_Tables is called
        THEN: Each table entry has correct source datastore (or empty)
        """
        tid_with = test_table_id_generator()
        tid_without = test_table_id_generator()

        setup_orchestration(self.TRIGGER, 1, tid_with, 'bronze', 'dbo.db_table', method='Full_Merge')
        setup_orchestration(self.TRIGGER, 1, tid_without, 'bronze', 'dbo.file_table', method='Append')
        setup_primary_config(tid_with, 'source_details', 'datastore_name', 'sql_server_prod')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=1,
                           table_ids='0')

        assert len(results) == 1
        table_ids_str = results[0][2]
        assert 'sql_server_prod' in table_ids_str
        assert 'dbo.db_table' in table_ids_str
        assert 'dbo.file_table' in table_ids_str

    # ==========================================================================
    # DEFAULT PARAMETER TESTS
    # ==========================================================================

    def test_defaults_only_trigger_name_required(self, db_cursor, test_table_id,
                                                   setup_orchestration):
        """
        GIVEN: Tables exist for the trigger starting at step 1
        WHEN: Get_Pipeline_Tables is called with only trigger_name
        THEN: Returns all steps and all tables (defaults: start_with_step=0, table_ids='0')
        """
        setup_orchestration(self.TRIGGER, 1, test_table_id, 'bronze', 'dbo.default_test')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER)

        assert len(results) == 1
        assert 'dbo.default_test' in results[0][2]

    def test_default_start_with_step_returns_all_steps(self, db_cursor,
                                                        test_table_id_generator,
                                                        setup_orchestration):
        """
        GIVEN: Tables in steps 0, 1, and 2
        WHEN: Get_Pipeline_Tables is called without start_with_step (default=0)
        THEN: All steps including step 0 are returned
        """
        tid0 = test_table_id_generator()
        tid1 = test_table_id_generator()
        tid2 = test_table_id_generator()

        setup_orchestration(self.TRIGGER, 0, tid0, 'bronze', 'dbo.step_zero')
        setup_orchestration(self.TRIGGER, 1, tid1, 'bronze', 'dbo.step_one')
        setup_orchestration(self.TRIGGER, 2, tid2, 'silver', 'dbo.step_two')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER)

        assert len(results) == 3
        assert results[0][1] == 0
        assert results[1][1] == 1
        assert results[2][1] == 2

    def test_default_table_ids_returns_all_tables(self, db_cursor,
                                                    test_table_id_generator,
                                                    setup_orchestration):
        """
        GIVEN: Multiple tables exist for the trigger
        WHEN: Get_Pipeline_Tables is called without table_ids (default='0')
        THEN: All active tables are returned
        """
        tid1 = test_table_id_generator()
        tid2 = test_table_id_generator()

        setup_orchestration(self.TRIGGER, 1, tid1, 'bronze', 'dbo.all_a')
        setup_orchestration(self.TRIGGER, 1, tid2, 'bronze', 'dbo.all_b')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=1)

        assert len(results) == 1
        assert 'dbo.all_a' in results[0][2]
        assert 'dbo.all_b' in results[0][2]

    # ==========================================================================
    # SPARK ENVIRONMENT ID ENRICHMENT
    # ==========================================================================

    def test_spark_environment_id_included_when_configured(self, db_cursor, test_table_id,
                                                            setup_orchestration,
                                                            setup_primary_config):
        """
        GIVEN: A table has other_settings/spark_environment_id in primary config
        WHEN: Get_Pipeline_Tables is called
        THEN: Spark environment ID appears at the end of the colon-delimited string
        """
        setup_orchestration(self.TRIGGER, 1, test_table_id, 'bronze', 'dbo.spark_table',
                           method='Full_Merge')
        setup_primary_config(test_table_id, 'other_settings', 'spark_environment_id',
                           '9d67b02b-ef3c-42c0-ba0e-07e7d91068d0')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=1,
                           table_ids='0')

        assert len(results) == 1
        table_ids_str = results[0][2]
        assert '9d67b02b-ef3c-42c0-ba0e-07e7d91068d0' in table_ids_str
        # Spark env ID is at index 6 (8-part colon-delimited string)
        parts = table_ids_str.strip("'").split(':')
        assert parts[6] == '9d67b02b-ef3c-42c0-ba0e-07e7d91068d0'

    def test_spark_environment_id_empty_when_not_configured(self, db_cursor, test_table_id,
                                                             setup_orchestration):
        """
        GIVEN: A table has NO other_settings/spark_environment_id in primary config
        WHEN: Get_Pipeline_Tables is called
        THEN: Spark environment ID position is empty in the colon-delimited string
        """
        setup_orchestration(self.TRIGGER, 1, test_table_id, 'bronze', 'dbo.no_env_table',
                           method='Append')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=1,
                           table_ids='0')

        assert len(results) == 1
        parts = results[0][2].strip("'").split(':')
        assert parts[6] == ''  # empty spark environment id
        assert len(parts[7]) == 36  # Log_ID is still generated

    def test_mixed_tables_with_and_without_spark_environment_id(self, db_cursor,
                                                                 test_table_id_generator,
                                                                 setup_orchestration,
                                                                 setup_primary_config):
        """
        GIVEN: Two tables - one with spark_environment_id, one without
        WHEN: Get_Pipeline_Tables is called
        THEN: Each table entry has correct spark env ID (or empty)
        """
        tid_with = test_table_id_generator()
        tid_without = test_table_id_generator()

        setup_orchestration(self.TRIGGER, 1, tid_with, 'bronze', 'dbo.with_env', method='Full_Merge')
        setup_orchestration(self.TRIGGER, 1, tid_without, 'bronze', 'dbo.without_env', method='Append')
        setup_primary_config(tid_with, 'other_settings', 'spark_environment_id',
                           'aaaabbbb-cccc-dddd-eeee-ffffffffffff')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=1,
                           table_ids='0')

        assert len(results) == 1
        table_ids_str = results[0][2]
        assert 'aaaabbbb-cccc-dddd-eeee-ffffffffffff' in table_ids_str
        assert 'dbo.with_env' in table_ids_str
        assert 'dbo.without_env' in table_ids_str

    # ==========================================================================
    # LOG_ID (GUID) GENERATION
    # ==========================================================================

    _GUID_PATTERN = re.compile(
        r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
    )

    def test_log_id_is_valid_guid(self, db_cursor, test_table_id,
                                   setup_orchestration):
        """
        GIVEN: One active non-batch table in orchestration
        WHEN: Get_Pipeline_Tables is called
        THEN: The 8th colon-delimited field is a valid lowercase GUID
        """
        setup_orchestration(self.TRIGGER, 1, test_table_id, 'bronze', 'dbo.guid_check',
                           method='Full_Merge')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=1,
                           table_ids='0')

        assert len(results) == 1
        parts = results[0][2].strip("'").split(':')
        assert len(parts) == 8, f"Expected 8 colon-delimited parts, got {len(parts)}"
        log_id = parts[7]
        assert self._GUID_PATTERN.match(log_id), f"Log_ID '{log_id}' is not a valid lowercase GUID"

    def test_each_table_gets_unique_log_id(self, db_cursor, test_table_id_generator,
                                            setup_orchestration):
        """
        GIVEN: Two tables in the same Order_Of_Operations step
        WHEN: Get_Pipeline_Tables is called
        THEN: Each table entry has a different Log_ID
        """
        tid1 = test_table_id_generator()
        tid2 = test_table_id_generator()

        setup_orchestration(self.TRIGGER, 1, tid1, 'bronze', 'dbo.unique_a', method='Full_Merge')
        setup_orchestration(self.TRIGGER, 1, tid2, 'bronze', 'dbo.unique_b', method='Append')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=1,
                           table_ids='0')

        assert len(results) == 1
        # Parse each table entry from the aggregated string
        entries = results[0][2].split(',')
        log_ids = [entry.strip().strip("'").split(':')[7] for entry in entries]
        assert len(log_ids) == 2
        assert log_ids[0] != log_ids[1], "Each table should get a unique Log_ID"
        for log_id in log_ids:
            assert self._GUID_PATTERN.match(log_id), f"Log_ID '{log_id}' is not a valid GUID"

    def test_log_id_differs_across_invocations(self, db_cursor, test_table_id,
                                                setup_orchestration):
        """
        GIVEN: One active table
        WHEN: Get_Pipeline_Tables is called twice
        THEN: Different Log_IDs are generated each time
        """
        setup_orchestration(self.TRIGGER, 1, test_table_id, 'bronze', 'dbo.idempotent_check',
                           method='Full_Merge')

        results1 = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                            trigger_name=self.TRIGGER,
                            start_with_step=1,
                            table_ids='0')
        results2 = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                            trigger_name=self.TRIGGER,
                            start_with_step=1,
                            table_ids='0')

        log_id_1 = results1[0][2].strip("'").split(':')[7]
        log_id_2 = results2[0][2].strip("'").split(':')[7]
        assert log_id_1 != log_id_2, "Log_IDs should differ between invocations"

    def test_batch_method_has_empty_log_id(self, db_cursor, test_table_id,
                                           setup_orchestration):
        """
        GIVEN: One active table with processing_method = 'batch'
        WHEN: Get_Pipeline_Tables is called
        THEN: Log_ID position is empty (batch notebook generates its own)
        """
        setup_orchestration(self.TRIGGER, 1, test_table_id, 'bronze', 'dbo.batch_table',
                           method='batch')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=1,
                           table_ids='0')

        assert len(results) == 1
        parts = results[0][2].strip("'").split(':')
        assert len(parts) == 8, f"Expected 8 colon-delimited parts, got {len(parts)}"
        assert parts[7] == '', "Batch method should have empty Log_ID"

    def test_non_batch_has_guid_batch_has_empty(self, db_cursor, test_table_id_generator,
                                                 setup_orchestration):
        """
        GIVEN: Two tables - one batch, one non-batch - in the same step
        WHEN: Get_Pipeline_Tables is called
        THEN: Non-batch entry has a GUID Log_ID, batch entry has empty Log_ID
        """
        tid_batch = test_table_id_generator()
        tid_merge = test_table_id_generator()

        setup_orchestration(self.TRIGGER, 1, tid_batch, 'bronze', 'dbo.batch_only', method='batch')
        setup_orchestration(self.TRIGGER, 1, tid_merge, 'bronze', 'dbo.merge_table', method='Full_Merge')

        results = exec_proc(db_cursor, 'Get_Pipeline_Tables',
                           trigger_name=self.TRIGGER,
                           start_with_step=1,
                           table_ids='0')

        assert len(results) == 1
        entries = results[0][2].split(',')
        for entry in entries:
            parts = entry.strip().strip("'").split(':')
            if parts[1] == 'batch':
                assert parts[7] == '', "Batch entry should have empty Log_ID"
            else:
                assert self._GUID_PATTERN.match(parts[7]), f"Non-batch Log_ID '{parts[7]}' should be a valid GUID"
