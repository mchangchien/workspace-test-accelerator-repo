"""
Unit Tests for Get_Datastore_Details Stored Procedure
=====================================================

Tests the datastore name resolution logic that maps a logical name
to its full Datastore_Configuration row.

Procedure Logic:
- If datastore_name exists in Datastore_Configuration → Returns full row
- If datastore_name does NOT exist → Throws error listing available datastores

Test Cases:
1. Valid datastore name → Returns full configuration row
2. Invalid datastore name → Throws error with available datastores listed
3. Multiple datastores exist, query one → Returns only the matching row
4. Case sensitivity check - lowercase stored, mixed-case query → match found
5. Case sensitivity check - uppercase stored, lowercase query → match found
6. Case sensitivity check - all variants (gold/Gold/GOLD/gOlD) → match found
7. Empty Datastore_Configuration table → Throws error with empty list

Author: Test Suite Generator
Date: 2026
"""

import pytest
import pyodbc
from helpers import exec_proc, exec_proc_expect_error


class TestGetDatastoreDetails:
    """Test suite for [dbo].[Get_Datastore_Details] stored procedure."""

    # ==========================================================================
    # SUCCESS CASES
    # ==========================================================================

    def test_valid_datastore_returns_full_row(self, db_cursor, setup_datastore):
        """
        GIVEN: A datastore 'bronze' exists in Datastore_Configuration
        WHEN: Get_Datastore_Details is called with 'bronze'
        THEN: Returns the full configuration row with all columns
        """
        setup_datastore(
            name='bronze',
            datastore_type='Lakehouse',
            datastore_id='ds-001',
            workspace_id='ws-001',
            workspace_name='dev-workspace',
            medallion_layer='Bronze',
            endpoint='bronze-endpoint.fabric.microsoft.com',
            connection_id='conn-001'
        )

        results = exec_proc(db_cursor, 'Get_Datastore_Details',
                           datastore_name='bronze')

        assert len(results) == 1
        row = results[0]
        assert row[0] == 'bronze'           # Datastore_Name
        assert row[1] == 'Lakehouse'        # Datastore_Type
        assert row[2] == 'ds-001'           # Datastore_ID
        assert row[3] == 'ws-001'           # Workspace_ID
        assert row[4] == 'dev-workspace'    # Workspace_Name
        assert row[5] == 'Bronze'           # Medallion_Layer
        assert row[6] == 'bronze-endpoint.fabric.microsoft.com'  # Endpoint
        assert row[7] == 'conn-001'         # Connection_ID

    def test_returns_correct_datastore_among_multiple(self, db_cursor, setup_datastore):
        """
        GIVEN: Multiple datastores exist (bronze, silver, gold)
        WHEN: Get_Datastore_Details is called with 'silver'
        THEN: Returns only the 'silver' row
        """
        setup_datastore(name='bronze', medallion_layer='Bronze', datastore_id='ds-bronze')
        setup_datastore(name='silver', medallion_layer='Silver', datastore_id='ds-silver')
        setup_datastore(name='gold', medallion_layer='Gold', datastore_id='ds-gold')

        results = exec_proc(db_cursor, 'Get_Datastore_Details',
                           datastore_name='silver')

        assert len(results) == 1
        assert results[0][0] == 'silver'
        assert results[0][5] == 'Silver'
        assert results[0][2] == 'ds-silver'

    def test_warehouse_datastore_type(self, db_cursor, setup_datastore):
        """
        GIVEN: A Warehouse-type datastore exists
        WHEN: Get_Datastore_Details is called
        THEN: Returns the row with Datastore_Type = 'Warehouse'
        """
        setup_datastore(
            name='metadata_warehouse',
            datastore_type='Warehouse',
            medallion_layer='Gold',
            endpoint='warehouse-endpoint.fabric.microsoft.com'
        )

        results = exec_proc(db_cursor, 'Get_Datastore_Details',
                           datastore_name='metadata_warehouse')

        assert len(results) == 1
        assert results[0][1] == 'Warehouse'

    # ==========================================================================
    # CASE-INSENSITIVE MATCHING
    # ==========================================================================

    def test_datastore_case_insensitive_match(self, db_cursor, setup_datastore):
        """
        GIVEN: A datastore 'bronze' exists (lowercase) in Datastore_Configuration
        WHEN: Get_Datastore_Details is called with 'Bronze' (mixed case)
        THEN: Returns the matching row despite case difference

        Regression test for case-sensitivity bug. Fabric Warehouse uses
        BIN2 (case-sensitive) collation, so the SP must normalize with
        LOWER() to ensure reliable matching.
        """
        setup_datastore(name='bronze', datastore_id='ds-lower')

        results = exec_proc(db_cursor, 'Get_Datastore_Details',
                           datastore_name='Bronze')

        assert len(results) == 1
        assert results[0][0] == 'bronze'
        assert results[0][2] == 'ds-lower'

    def test_datastore_uppercase_match(self, db_cursor, setup_datastore):
        """
        GIVEN: A datastore 'SILVER' exists (uppercase) in Datastore_Configuration
        WHEN: Get_Datastore_Details is called with 'silver' (lowercase)
        THEN: Returns the matching row despite case difference
        """
        setup_datastore(name='SILVER', medallion_layer='Silver', datastore_id='ds-upper')

        results = exec_proc(db_cursor, 'Get_Datastore_Details',
                           datastore_name='silver')

        assert len(results) == 1
        assert results[0][0] == 'SILVER'
        assert results[0][2] == 'ds-upper'

    def test_datastore_all_case_variants_match(self, db_cursor, setup_datastore):
        """
        GIVEN: A datastore 'gold' exists in Datastore_Configuration
        WHEN: Get_Datastore_Details is called with 'gold', 'Gold', 'GOLD'
        THEN: All variants return the same row
        """
        setup_datastore(name='gold', medallion_layer='Gold', datastore_id='ds-gold')

        for variant in ['gold', 'Gold', 'GOLD', 'gOlD']:
            results = exec_proc(db_cursor, 'Get_Datastore_Details',
                               datastore_name=variant)
            assert len(results) == 1, f"Case variant '{variant}' should match"
            assert results[0][0] == 'gold'
            assert results[0][2] == 'ds-gold'

    # ==========================================================================
    # ERROR CASES
    # ==========================================================================

    def test_invalid_datastore_throws_error(self, db_cursor, setup_datastore):
        """
        GIVEN: Datastores 'bronze' and 'silver' exist
        WHEN: Get_Datastore_Details is called with 'nonexistent'
        THEN: Throws error listing available datastores
        """
        setup_datastore(name='bronze')
        setup_datastore(name='silver')

        error_msg = exec_proc_expect_error(
            db_cursor, 'Get_Datastore_Details',
            datastore_name='nonexistent'
        )

        assert 'not found in Datastore_Configuration' in error_msg
        assert 'bronze' in error_msg
        assert 'silver' in error_msg

    def test_empty_table_throws_error(self, db_cursor, empty_datastore_table):
        """
        GIVEN: No datastores exist in Datastore_Configuration
        WHEN: Get_Datastore_Details is called with any name
        THEN: Throws error (available datastores will be empty/NULL)
        """
        error_msg = exec_proc_expect_error(
            db_cursor, 'Get_Datastore_Details',
            datastore_name='bronze'
        )

        assert 'not found in Datastore_Configuration' in error_msg

    def test_similar_name_does_not_match(self, db_cursor, setup_datastore):
        """
        GIVEN: A datastore 'bronze' exists
        WHEN: Get_Datastore_Details is called with 'bronze_2'
        THEN: Throws error - exact match required
        """
        setup_datastore(name='bronze')

        error_msg = exec_proc_expect_error(
            db_cursor, 'Get_Datastore_Details',
            datastore_name='bronze_2'
        )

        assert 'not found in Datastore_Configuration' in error_msg
        assert 'bronze' in error_msg
