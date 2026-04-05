"""
Integration Tests for Warehouse Connection, Logging, and Cleanup Functions
==========================================================================

Tests for the refactored warehouse/logging functions in NB_Helper_Functions_3
that replace pipeline Script activities with in-notebook pyodbc calls.

These are TRUE integration tests that:
- Create REAL pyodbc connections to the Fabric warehouse
- Execute REAL stored procedure calls (Log_Data_Movement, Log_New_Schema)
- Query the REAL Data_Pipeline_Logs, Schema_Logs, and Data_Quality_Notifications tables
- Use NEGATIVE Table_IDs (-99990) for isolation from production data
- Clean up all test data in setUp/tearDown

CRITICAL SCENARIOS TESTED:
=========================

1. TestWarehouseConnection - Real connection lifecycle:
   - create_warehouse_connection returns a usable pyodbc connection
   - Connection can execute queries against the real warehouse
   - close_warehouse_connection safely closes a live connection
   - close_warehouse_connection handles None safely
   - Closing an already-closed connection does not raise

2. TestRowConversionHelpers - Real cursor result conversion:
   - _rows_to_list_of_dicts converts real query results to list of dicts
   - _rows_to_single_dict converts a single-row result to a dict
   - Empty result sets produce empty list/dict

3. TestFetchMetadata - Real stored procedure calls:
   - fetch_metadata_from_warehouse returns dict with all 5 expected keys
   - Unknown Table_ID returns empty sub-dicts without error

4. TestFetchLoggingDetails - Real stored procedure calls:
   - fetch_logging_details returns dict with schema_details and watermark_details keys
   - Unknown Table_ID returns empty sub-dicts

5. TestLogDataMovement - Real Log_Data_Movement SP calls:
   - Started status creates a row in Data_Pipeline_Logs
   - Processed status creates a row with records count
   - Failed status creates a row with Failed status
   - Lineage fields are persisted to the database
   - All 22 parameters accepted by the SP

6. TestLogNewSchema - Real Log_New_Schema SP calls:
   - Creates a row in Schema_Logs with correct fields
   - Schema updates JSON is persisted

7. TestDataMovementLogEntry - DataMovementLogEntry dataclass:
   - Default construction produces sensible defaults
   - Incremental field population works correctly
   - Dict-style access via _ConfigBase mixin
   - _terminal_status_logged flag settable via setattr

8. TestExtractLineageValue - _extract_lineage_value helper:
   - Extracts values from dict-based lineage_info
   - Extracts values from object-based lineage_info
   - Returns None for None input, missing keys, empty containers

9. TestCustomExceptions - NoDataFoundError / DataQualityFailureError:
   - Exceptions carry all expected attributes
   - Catchable by type and as Exception
   - Lineage info dict preserved after catch

10. TestLogFailureAndCleanup - Real failure logging with cleanup:
    - Generic error creates a 'Failed' row in Data_Pipeline_Logs
    - DataQualityFailureError populates DQ notification fields
    - Lineage from exception persisted to DB
    - Idempotency: second call does NOT create a duplicate row
    - Connection is actually closed after cleanup

11. TestLogNoDataAndCleanup - Real no-data logging with cleanup:
    - NoDataFoundError creates a 'Processed' row with 0 records
    - Watermark value persisted to DB
    - Lineage from exception persisted to DB
    - Idempotency: second call does NOT create a duplicate row
    - Connection is actually closed after cleanup

12. TestExitGracefullyRaisesNoDataFoundError - Updated exit behavior:
    - First run raises plain Exception with FIRST RUN FAILURE
    - Subsequent run raises NoDataFoundError (not notebook.exit)
    - NoDataFoundError carries watermark, source_details, lineage_info

13. TestFinalizeProcessingDQFailure - finalize_processing behavior:
    - Raises DataQualityFailureError when dq_force_failures is non-empty
    - Returns DataFrame normally when no failures

14. TestEndToEndFlow - Full lifecycle across multiple functions:
    - Started -> Processed flow creates two real DB rows
    - Started -> log_failure_and_cleanup flow creates Started + Failed rows
    - Started -> log_no_data_and_cleanup flow creates Started + Processed rows
    - Idempotency: no-data then failure on same entry doesn't double-log

SETUP INSTRUCTIONS:
==================
1. Run this in NB_Integration_Tests which %run loads all helper functions
2. The Fabric workspace must have the metadata_warehouse deployed
3. NB_Integration_Tests must pass metadata_warehouse_endpoint and metadata_warehouse_name
   as notebook-scoped variables (no Variable Library HTTP call needed)
4. Tests use Table_ID = -99990 (negative for isolation) and clean up after themselves

Author: Test Suite
Date: March 2026
Version: 2.0
"""

import json
import unittest
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace
from pyspark.sql import SparkSession
from pyspark.sql import functions as f


# =============================================================================
# CONSTANTS
# =============================================================================

# Negative Table_ID guarantees no conflict with production data
TEST_TABLE_ID = -99990
TEST_LOG_PREFIX = "test-wh-"


# =============================================================================
# HELPER: Test data generators
# =============================================================================

def _generate_log_id(suffix=""):
    """Generate a unique test log ID with a recognizable prefix."""
    short_uuid = str(uuid.uuid4())[:8]
    return f"{TEST_LOG_PREFIX}{suffix}-{short_uuid}"


def _make_lineage_dict(**overrides):
    """Create a standard lineage_info dict for tests."""
    base = {
        "source_medallion_layer": "Bronze",
        "source_type": "Files",
        "target_medallion_layer": "Silver",
        "target_type": "Table",
    }
    base.update(overrides)
    return base


def _make_lineage_object(**overrides):
    """Create a standard lineage_info as a SimpleNamespace (object with attributes)."""
    base = {
        "source_medallion_layer": "Bronze",
        "source_type": "Files",
        "target_medallion_layer": "Silver",
        "target_type": "Table",
    }
    base.update(overrides)
    return SimpleNamespace(**base)


def _make_log_entry(log_id=None, **overrides):
    """Create a pre-populated DataMovementLogEntry for tests."""
    if log_id is None:
        log_id = _generate_log_id("entry")
    defaults = dict(
        log_id=log_id,
        table_id=TEST_TABLE_ID,
        target_datastore="bronze",
        target_entity="dbo.test_orders",
        event_start_time=datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S'),
        trigger_name="TR_Integration_Test",
    )
    defaults.update(overrides)
    return DataMovementLogEntry(**defaults)


# =============================================================================
# BASE TEST CLASS - shared warehouse connection setup + cleanup
# =============================================================================

class WarehouseTestBase(unittest.TestCase):
    """
    Base class providing a real Fabric warehouse connection and automatic
    cleanup of test data using negative Table_IDs.
    """

    @classmethod
    def setUpClass(cls):
        """Create a shared warehouse connection for all tests in this class."""
        cls.spark = SparkSession.getActiveSession()

        # These variables are passed into the notebook by NB_Integration_Tests
        cls.warehouse_endpoint = metadata_warehouse_endpoint
        cls.warehouse_name = metadata_warehouse_name
        cls.logging_endpoint = metadata_warehouse_endpoint

        # Create a persistent connection for verification queries
        cls.verify_conn = create_warehouse_connection(cls.warehouse_endpoint, cls.warehouse_name)

    @classmethod
    def tearDownClass(cls):
        """Clean up ALL test data and close the verification connection."""
        cls._cleanup_all_test_data()
        close_warehouse_connection(cls.verify_conn)

    def setUp(self):
        """Clean up any leftover test data before each test."""
        self._cleanup_all_test_data()

    def tearDown(self):
        """Clean up test data after each test."""
        self._cleanup_all_test_data()

    @classmethod
    def _cleanup_all_test_data(cls):
        """Delete all rows created by this test class using negative Table_ID and test log prefix."""
        try:
            cursor = cls.verify_conn.cursor()
            cursor.execute(
                "DELETE FROM [dbo].[Activity_Run_Logs] WHERE Log_ID LIKE ?",
                f"{TEST_LOG_PREFIX}%"
            )
            # Delete DQ notifications for test log_ids
            cursor.execute(
                "DELETE FROM [dbo].[Data_Quality_Notifications] WHERE Log_ID LIKE ?",
                f"{TEST_LOG_PREFIX}%"
            )
            # Delete pipeline logs for test Table_ID
            cursor.execute(
                "DELETE FROM [dbo].[Data_Pipeline_Logs] WHERE Table_ID = ?",
                TEST_TABLE_ID
            )
            # Delete schema logs for test Table_ID
            cursor.execute(
                "DELETE FROM [dbo].[Schema_Logs] WHERE Table_ID = ?",
                TEST_TABLE_ID
            )
            cursor.close()
        except Exception as e:
            print(f"Warning during test data cleanup: {e}")

    def _query_log_row(self, log_id, columns="*"):
        """Query a single row from Data_Pipeline_Logs by Log_ID and return as dict."""
        cursor = self.verify_conn.cursor()
        cursor.execute(
            f"SELECT {columns} FROM [dbo].[Data_Pipeline_Logs] WHERE Log_ID = ?",
            log_id
        )
        result = _rows_to_single_dict(cursor)
        cursor.close()
        return result

    def _count_log_rows(self, log_id):
        """Count rows in Data_Pipeline_Logs for a given Log_ID."""
        cursor = self.verify_conn.cursor()
        cursor.execute(
            "SELECT COUNT(*) AS cnt FROM [dbo].[Data_Pipeline_Logs] WHERE Log_ID = ?",
            log_id
        )
        row = cursor.fetchone()
        cursor.close()
        return row[0] if row else 0

    def _query_dq_notifications(self, log_id):
        """Query Data_Quality_Notifications rows for a given Log_ID."""
        cursor = self.verify_conn.cursor()
        cursor.execute(
            "SELECT * FROM [dbo].[Data_Quality_Notifications] WHERE Log_ID = ?",
            log_id
        )
        result = _rows_to_list_of_dicts(cursor)
        cursor.close()
        return result

    def _query_schema_logs(self, table_id):
        """Query Schema_Logs for a given Table_ID."""
        cursor = self.verify_conn.cursor()
        cursor.execute(
            "SELECT * FROM [dbo].[Schema_Logs] WHERE Table_ID = ?",
            table_id
        )
        result = _rows_to_list_of_dicts(cursor)
        cursor.close()
        return result

    def _query_activity_run_logs(self, log_id):
        """Query Activity_Run_Logs rows for a given Log_ID."""
        cursor = self.verify_conn.cursor()
        cursor.execute(
            "SELECT [Message], [Log_Level], [Step_Name], [Step_Number] "
            "FROM [dbo].[Activity_Run_Logs] WHERE Log_ID = ? ORDER BY Sequence_Number ASC",
            log_id
        )
        result = _rows_to_list_of_dicts(cursor)
        cursor.close()
        return result

    def _create_test_connection(self):
        """Create a fresh connection for tests that consume/close the connection."""
        return create_warehouse_connection(self.warehouse_endpoint, self.warehouse_name)


# =============================================================================
# TEST: create_warehouse_connection / close_warehouse_connection
# =============================================================================

class TestWarehouseConnection(WarehouseTestBase):
    """Integration tests for real warehouse connection lifecycle."""

    def test_create_connection_returns_usable_connection(self):
        """create_warehouse_connection should return a pyodbc connection that can execute queries."""
        conn = self._create_test_connection()
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT 1 AS test_value")
            row = cursor.fetchone()
            cursor.close()
            self.assertIsNotNone(row)
            self.assertEqual(row[0], 1)
        finally:
            close_warehouse_connection(conn)

    def test_connection_can_query_system_tables(self):
        """Connection should be able to query Fabric Warehouse system views."""
        conn = self._create_test_connection()
        try:
            cursor = conn.cursor()
            cursor.execute(
                "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES "
                "WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = 'Data_Pipeline_Logs'"
            )
            row = cursor.fetchone()
            cursor.close()
            self.assertIsNotNone(row, "Data_Pipeline_Logs table should exist")
            self.assertEqual(row[0], 'Data_Pipeline_Logs')
        finally:
            close_warehouse_connection(conn)

    def test_close_warehouse_connection_real(self):
        """close_warehouse_connection should close a real connection so it can no longer execute queries."""
        conn = self._create_test_connection()
        close_warehouse_connection(conn)

        # Verify connection is actually closed by trying to use it
        with self.assertRaises(Exception):
            cursor = conn.cursor()
            cursor.execute("SELECT 1")

    def test_close_warehouse_connection_none(self):
        """close_warehouse_connection(None) should not raise."""
        close_warehouse_connection(None)

    def test_close_warehouse_connection_already_closed(self):
        """Closing an already-closed connection should not raise."""
        conn = self._create_test_connection()
        close_warehouse_connection(conn)
        close_warehouse_connection(conn)


# =============================================================================
# TEST: _rows_to_list_of_dicts / _rows_to_single_dict with real cursors
# =============================================================================

class TestRowConversionHelpers(WarehouseTestBase):
    """Integration tests for cursor row conversion using real query results."""

    def test_list_of_dicts_real_query(self):
        """_rows_to_list_of_dicts should convert real system table results to list of dicts."""
        cursor = self.verify_conn.cursor()
        cursor.execute(
            "SELECT TABLE_NAME, TABLE_SCHEMA FROM INFORMATION_SCHEMA.TABLES "
            "WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME IN ('Data_Pipeline_Logs', 'Schema_Logs') "
            "ORDER BY TABLE_NAME"
        )
        result = _rows_to_list_of_dicts(cursor)
        cursor.close()

        self.assertIsInstance(result, list)
        self.assertGreaterEqual(len(result), 2)
        self.assertIsInstance(result[0], dict)
        self.assertIn('TABLE_NAME', result[0])
        table_names = [r['TABLE_NAME'] for r in result]
        self.assertIn('Data_Pipeline_Logs', table_names)
        self.assertIn('Schema_Logs', table_names)

    def test_single_dict_real_query(self):
        """_rows_to_single_dict should convert a single-row real result to a dict."""
        cursor = self.verify_conn.cursor()
        cursor.execute(
            "SELECT TABLE_NAME, TABLE_SCHEMA FROM INFORMATION_SCHEMA.TABLES "
            "WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = 'Data_Pipeline_Logs'"
        )
        result = _rows_to_single_dict(cursor)
        cursor.close()

        self.assertIsInstance(result, dict)
        self.assertEqual(result['TABLE_NAME'], 'Data_Pipeline_Logs')
        self.assertEqual(result['TABLE_SCHEMA'], 'dbo')

    def test_list_of_dicts_empty_result(self):
        """_rows_to_list_of_dicts should return empty list for no-match query."""
        cursor = self.verify_conn.cursor()
        cursor.execute(
            "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES "
            "WHERE TABLE_NAME = 'nonexistent_table_xyz_99999'"
        )
        result = _rows_to_list_of_dicts(cursor)
        cursor.close()
        self.assertEqual(result, [])

    def test_single_dict_empty_result(self):
        """_rows_to_single_dict should return empty dict for no-match query."""
        cursor = self.verify_conn.cursor()
        cursor.execute(
            "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES "
            "WHERE TABLE_NAME = 'nonexistent_table_xyz_99999'"
        )
        result = _rows_to_single_dict(cursor)
        cursor.close()
        self.assertEqual(result, {})


# =============================================================================
# TEST: fetch_metadata_from_warehouse (real SP calls)
# =============================================================================

class TestFetchMetadata(WarehouseTestBase):
    """Integration tests for fetch_metadata_from_warehouse against real warehouse."""

    def test_returns_expected_keys(self):
        """fetch_metadata_from_warehouse should return a dict with all 5 expected keys."""
        conn = self._create_test_connection()
        try:
            result = fetch_metadata_from_warehouse(
                conn=conn,
                table_id=TEST_TABLE_ID,
                target_datastore=metadata_lakehouse_name
            )
        finally:
            close_warehouse_connection(conn)

        self.assertIsInstance(result, dict)
        expected_keys = [
            "primary_config", "advanced_config", "orchestration_metadata",
            "target_datastore_config", "all_datastore_config"
        ]
        for key in expected_keys:
            self.assertIn(key, result, f"Result should contain '{key}'")

    def test_unknown_table_returns_empty_sub_dicts(self):
        """Unknown Table_ID should return empty primary_config and orchestration_metadata."""
        conn = self._create_test_connection()
        try:
            result = fetch_metadata_from_warehouse(
                conn=conn,
                table_id=TEST_TABLE_ID,
                target_datastore=metadata_lakehouse_name
            )
        finally:
            close_warehouse_connection(conn)

        self.assertEqual(result["primary_config"], {})
        self.assertEqual(result["orchestration_metadata"], {})

    def test_all_datastore_config_returns_list(self):
        """all_datastore_config should return a list (may be non-empty from production data)."""
        conn = self._create_test_connection()
        try:
            result = fetch_metadata_from_warehouse(
                conn=conn,
                table_id=TEST_TABLE_ID,
                target_datastore=metadata_lakehouse_name
            )
        finally:
            close_warehouse_connection(conn)

        self.assertIsInstance(result["all_datastore_config"], list)

    def test_leaves_connection_reusable(self):
        """fetch_metadata_from_warehouse should drain any leftover result sets before returning."""
        conn = self._create_test_connection()
        try:
            fetch_metadata_from_warehouse(
                conn=conn,
                table_id=TEST_TABLE_ID,
                target_datastore=metadata_lakehouse_name
            )

            cursor = conn.cursor()
            cursor.execute("SELECT 1 AS still_usable")
            row = cursor.fetchone()
            cursor.close()
        finally:
            close_warehouse_connection(conn)

        self.assertIsNotNone(row)
        self.assertEqual(row[0], 1)


# =============================================================================
# TEST: fetch_logging_details (real SP calls)
# =============================================================================

class TestFetchLoggingDetails(WarehouseTestBase):
    """Integration tests for fetch_logging_details against real warehouse."""

    def test_returns_expected_keys(self):
        """fetch_logging_details should return a dict with schema_details and watermark_details."""
        conn = self._create_test_connection()
        try:
            result = fetch_logging_details(
                conn=conn,
                table_id=TEST_TABLE_ID,
                target_datastore="nonexistent_ds"
            )
        finally:
            close_warehouse_connection(conn)

        self.assertIsInstance(result, dict)
        self.assertIn("schema_details", result)
        self.assertIn("watermark_details", result)

    def test_unknown_table_returns_empty(self):
        """Unknown Table_ID should return sentinel 'NoData' values from the SP."""
        conn = self._create_test_connection()
        try:
            result = fetch_logging_details(
                conn=conn,
                table_id=TEST_TABLE_ID,
                target_datastore="nonexistent_ds"
            )
        finally:
            close_warehouse_connection(conn)

        # The SP returns sentinel rows with 'NoData' for unknown Table_IDs
        if result["schema_details"]:
            self.assertEqual(result["schema_details"].get("Schema_ID"), "NoData")
        if result["watermark_details"]:
            self.assertIn(result["watermark_details"].get("Watermark_Value", "NoData"), ("", None, "NoData"))


# =============================================================================
# TEST: log_data_movement (real SP calls + DB verification)
# =============================================================================

class TestLogDataMovement(WarehouseTestBase):
    """Integration tests for log_data_movement calling the real Log_Data_Movement SP."""

    def test_started_status_creates_row(self):
        """log_data_movement(status='Started') should create a row in Data_Pipeline_Logs."""
        log_id = _generate_log_id("started")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()

        try:
            log_data_movement(conn, entry, status="Started")
        finally:
            close_warehouse_connection(conn)

        row = self._query_log_row(log_id)
        self.assertNotEqual(row, {}, "Row should exist in Data_Pipeline_Logs")
        self.assertEqual(row['Log_ID'], log_id)
        self.assertEqual(row['Table_ID'], TEST_TABLE_ID)
        self.assertEqual(row['Ingestion_Status'], 'Started')

    def test_started_status_leaves_connection_reusable(self):
        """log_data_movement should drain its success result so the same connection can run another command."""
        log_id = _generate_log_id("started-reuse")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()

        try:
            log_data_movement(conn, entry, status="Started")

            cursor = conn.cursor()
            cursor.execute("SELECT 1 AS still_usable")
            row = cursor.fetchone()
            cursor.close()
        finally:
            close_warehouse_connection(conn)

        self.assertIsNotNone(row)
        self.assertEqual(row[0], 1)

    def test_processed_status_creates_row_with_records(self):
        """log_data_movement(status='Processed') should create a row with record counts."""
        log_id = _generate_log_id("processed")
        entry = _make_log_entry(log_id=log_id)
        entry.records_processed = "1500"
        entry.quarantined_records = "3"
        entry.watermark_value = "2026-03-05 12:00:00.000000"
        entry.event_end_time = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S')
        conn = self._create_test_connection()

        try:
            log_data_movement(conn, entry, status="Processed")
        finally:
            close_warehouse_connection(conn)

        row = self._query_log_row(log_id)
        self.assertEqual(row['Ingestion_Status'], 'Processed')
        self.assertEqual(row['Records_Processed'], 1500)
        self.assertIn('2026-03-05', row['Watermark_Value'])

    def test_failed_status_creates_row(self):
        """log_data_movement(status='Failed') should create a row with Failed status."""
        log_id = _generate_log_id("failed")
        entry = _make_log_entry(log_id=log_id)
        entry.event_end_time = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S')
        conn = self._create_test_connection()

        try:
            log_data_movement(conn, entry, status="Failed")
        finally:
            close_warehouse_connection(conn)

        row = self._query_log_row(log_id)
        self.assertEqual(row['Ingestion_Status'], 'Failed')

    def test_lineage_fields_persisted(self):
        """Lineage fields on the entry should be persisted in the database."""
        log_id = _generate_log_id("lineage")
        entry = _make_log_entry(log_id=log_id)
        entry.source_medallion_layer = "External"
        entry.source_type = "SQL Server"
        entry.target_medallion_layer = "Bronze"
        entry.target_type = "Delta"
        conn = self._create_test_connection()

        try:
            log_data_movement(conn, entry, status="Started")
        finally:
            close_warehouse_connection(conn)

        row = self._query_log_row(log_id)
        self.assertEqual(row['Source_Medallion_Layer'], 'External')
        self.assertEqual(row['Source_Type'], 'SQL Server')
        self.assertEqual(row['Target_Medallion_Layer'], 'Bronze')
        self.assertEqual(row['Target_Type'], 'Delta')

    def test_target_datastore_normalized_to_lowercase(self):
        """Target_Datastore should be stored as lowercase by the SP."""
        log_id = _generate_log_id("lower")
        entry = _make_log_entry(log_id=log_id, target_datastore="Bronze")
        conn = self._create_test_connection()

        try:
            log_data_movement(conn, entry, status="Started")
        finally:
            close_warehouse_connection(conn)

        row = self._query_log_row(log_id)
        self.assertEqual(row['Target_Datastore'], 'bronze',
                        "SP should normalize 'Bronze' to 'bronze'")

    def test_dq_warnings_create_notifications(self):
        """Data quality warnings JSON should create rows in Data_Quality_Notifications."""
        log_id = _generate_log_id("dqwarn")
        entry = _make_log_entry(log_id=log_id)
        entry.event_end_time = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S')
        entry.records_processed = "1000"
        entry.data_quality_warnings = json.dumps([{
            "category": "Null Values",
            "message": "Column email has 5% null values",
            "outcome": "Warning",
            "quarantined": "No",
            "rows_quarantined": "0"
        }])
        conn = self._create_test_connection()

        try:
            log_data_movement(conn, entry, status="Processed")
        finally:
            close_warehouse_connection(conn)

        notifications = self._query_dq_notifications(log_id)
        self.assertGreaterEqual(len(notifications), 1, "Should have at least 1 DQ notification")
        self.assertEqual(notifications[0]['Data_Quality_Category'], 'Null Values')

    def test_dq_failures_create_notifications(self):
        """Data quality failures JSON should create failure rows in Data_Quality_Notifications."""
        log_id = _generate_log_id("dqfail")
        entry = _make_log_entry(log_id=log_id)
        entry.event_end_time = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S')
        entry.data_quality_failures = json.dumps([{
            "category": "Schema Mismatch",
            "message": "Expected column phone not found",
            "rows_impacted": "5000"
        }])
        conn = self._create_test_connection()

        try:
            log_data_movement(conn, entry, status="Failed")
        finally:
            close_warehouse_connection(conn)

        notifications = self._query_dq_notifications(log_id)
        self.assertGreaterEqual(len(notifications), 1)
        self.assertEqual(notifications[0]['Data_Quality_Category'], 'Schema Mismatch')
        self.assertEqual(notifications[0]['Data_Quality_Result'], 'Failure')


# =============================================================================
# TEST: log_new_schema (real SP calls + DB verification)
# =============================================================================

class TestLogNewSchema(WarehouseTestBase):
    """Integration tests for log_new_schema calling the real Log_New_Schema SP."""

    def test_creates_schema_log_row(self):
        """log_new_schema should create a row in Schema_Logs."""
        schema_id = f"test-hash-{uuid.uuid4().hex[:12]}"
        conn = self._create_test_connection()

        try:
            log_new_schema(
                conn=conn,
                table_id=TEST_TABLE_ID,
                datastore_name="bronze",
                table_name="dbo.test_orders",
                schema_id=schema_id,
                schema_details_dict={
                    "schema_details": '{"columns": ["id", "name", "amount"]}',
                    "schema_changes": [{"added": ["phone"]}]
                },
                fabric_monitor_url="https://app.fabric.microsoft.com/test",
                end_time=datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S')
            )
        finally:
            close_warehouse_connection(conn)

        schema_rows = self._query_schema_logs(TEST_TABLE_ID)
        self.assertGreaterEqual(len(schema_rows), 1, "Should have at least 1 schema log row")
        matching = [r for r in schema_rows if r.get('Schema_ID') == schema_id]
        self.assertEqual(len(matching), 1, f"Should find exactly 1 row with schema_id={schema_id}")

    def test_empty_schema_updates_accepted(self):
        """log_new_schema with empty schema_changes should not error."""
        schema_id = f"test-empty-{uuid.uuid4().hex[:12]}"
        conn = self._create_test_connection()

        try:
            log_new_schema(
                conn=conn,
                table_id=TEST_TABLE_ID,
                datastore_name="bronze",
                table_name="dbo.test_orders",
                schema_id=schema_id,
                schema_details_dict={
                    "schema_details": '{"columns": ["id"]}',
                    "schema_changes": ""
                },
            )
        finally:
            close_warehouse_connection(conn)

        schema_rows = self._query_schema_logs(TEST_TABLE_ID)
        matching = [r for r in schema_rows if r.get('Schema_ID') == schema_id]
        self.assertEqual(len(matching), 1)


# =============================================================================
# TEST: DataMovementLogEntry (runs in real Fabric runtime context)
# =============================================================================

class TestDataMovementLogEntry(WarehouseTestBase):
    """Tests for DataMovementLogEntry dataclass behavior in the real Fabric runtime."""

    def test_default_construction(self):
        """All fields should have sensible defaults."""
        entry = DataMovementLogEntry()
        self.assertEqual(entry.log_id, "")
        self.assertEqual(entry.table_id, 0)
        self.assertEqual(entry.target_datastore, "")
        self.assertIsNone(entry.records_processed)
        self.assertIsNone(entry.source_medallion_layer)

    def test_incremental_population(self):
        """Fields should be settable incrementally after construction."""
        entry = _make_log_entry()
        entry.source_medallion_layer = "Bronze"
        entry.source_type = "Files"
        entry.target_medallion_layer = "Silver"
        entry.target_type = "Table"
        entry.source_details = "/Files/staging/orders"
        entry.records_processed = "1500"
        entry.quarantined_records = "3"

        self.assertEqual(entry.source_medallion_layer, "Bronze")
        self.assertEqual(entry.records_processed, "1500")
        self.assertEqual(entry.quarantined_records, "3")

    def test_dict_style_access(self):
        """_ConfigBase mixin should enable dict-style access."""
        entry = _make_log_entry()
        # get()
        self.assertEqual(entry.get("table_id"), TEST_TABLE_ID)
        self.assertEqual(entry.get("nonexistent", "default"), "default")
        # bracket access
        self.assertEqual(entry["table_id"], TEST_TABLE_ID)
        # bracket assignment
        entry["records_processed"] = "500"
        self.assertEqual(entry.records_processed, "500")
        # 'in' operator
        self.assertIn("log_id", entry)
        # keys()
        self.assertIn("table_id", entry.keys())
        # items()
        items = dict(entry.items())
        self.assertEqual(items["table_id"], TEST_TABLE_ID)

    def test_terminal_status_logged_flag(self):
        """_terminal_status_logged should default to False and be dynamically settable."""
        entry = _make_log_entry()
        self.assertFalse(getattr(entry, "_terminal_status_logged", False))
        setattr(entry, "_terminal_status_logged", True)
        self.assertTrue(getattr(entry, "_terminal_status_logged", False))


# =============================================================================
# TEST: _extract_lineage_value (runs in real Fabric runtime context)
# =============================================================================

class TestExtractLineageValue(WarehouseTestBase):
    """Tests for _extract_lineage_value in the real Fabric runtime."""

    def test_extract_from_dict(self):
        """Should extract values from a dict using dict.get()."""
        lineage = _make_lineage_dict()
        self.assertEqual(_extract_lineage_value(lineage, "source_medallion_layer"), "Bronze")
        self.assertEqual(_extract_lineage_value(lineage, "source_type"), "Files")
        self.assertEqual(_extract_lineage_value(lineage, "target_medallion_layer"), "Silver")
        self.assertEqual(_extract_lineage_value(lineage, "target_type"), "Table")

    def test_extract_from_object(self):
        """Should extract values from a SimpleNamespace using getattr()."""
        lineage = _make_lineage_object()
        self.assertEqual(_extract_lineage_value(lineage, "source_medallion_layer"), "Bronze")
        self.assertEqual(_extract_lineage_value(lineage, "source_type"), "Files")

    def test_none_lineage_returns_none(self):
        """None lineage_info should return None for all keys."""
        self.assertIsNone(_extract_lineage_value(None, "source_medallion_layer"))
        self.assertIsNone(_extract_lineage_value(None, "anything"))

    def test_missing_key_dict(self):
        """Missing key in dict should return None."""
        self.assertIsNone(_extract_lineage_value({"source_type": "Files"}, "nonexistent_key"))

    def test_missing_key_object(self):
        """Missing attribute should return None."""
        self.assertIsNone(_extract_lineage_value(SimpleNamespace(source_type="Files"), "nonexistent_key"))

    def test_empty_containers(self):
        """Empty dict and empty SimpleNamespace should return None."""
        self.assertIsNone(_extract_lineage_value({}, "source_type"))
        self.assertIsNone(_extract_lineage_value(SimpleNamespace(), "source_type"))

    def test_explicit_none_values(self):
        """Explicitly None values should return None."""
        self.assertIsNone(_extract_lineage_value({"source_type": None}, "source_type"))
        self.assertIsNone(_extract_lineage_value(SimpleNamespace(source_type=None), "source_type"))


# =============================================================================
# TEST: Custom Exceptions (runs in real Fabric runtime context)
# =============================================================================

class TestCustomExceptions(WarehouseTestBase):
    """Tests for NoDataFoundError and DataQualityFailureError exception classes."""

    def test_no_data_error_carries_attributes(self):
        """NoDataFoundError should carry watermark_value, source_details, lineage_info."""
        error = NoDataFoundError("No data found", "2026-01-01", "/Files/orders", _make_lineage_dict())
        self.assertEqual(str(error), "No data found")
        self.assertEqual(error.watermark_value, "2026-01-01")
        self.assertEqual(error.source_details, "/Files/orders")
        self.assertIsInstance(error.lineage_info, dict)

    def test_dq_error_carries_all_fields(self):
        """DataQualityFailureError should carry all DQ fields."""
        error = DataQualityFailureError(
            "DQ failed", ["warn1"], ["fail1"], "/Files/orders", _make_lineage_dict()
        )
        self.assertEqual(str(error), "DQ failed")
        self.assertEqual(error.dq_warnings, ["warn1"])
        self.assertEqual(error.dq_failures, ["fail1"])
        self.assertEqual(error.source_details, "/Files/orders")
        self.assertIsInstance(error.lineage_info, dict)

    def test_no_data_error_catchable_by_type(self):
        """NoDataFoundError should be catchable as its own type and as Exception."""
        with self.assertRaises(NoDataFoundError):
            raise NoDataFoundError("test", "", "/path", {})
        with self.assertRaises(Exception):
            raise NoDataFoundError("test", "", "/path", {})

    def test_dq_error_catchable_by_type(self):
        """DataQualityFailureError should be catchable as its own type."""
        with self.assertRaises(DataQualityFailureError):
            raise DataQualityFailureError("msg", [], [], "", {})

    def test_lineage_preserved_after_catch(self):
        """Lineage info dict should be accessible after catching the exception."""
        lineage = _make_lineage_dict(source_type="SFTP")
        try:
            raise NoDataFoundError("test", "", "/path", lineage)
        except NoDataFoundError as e:
            self.assertEqual(e.lineage_info["source_type"], "SFTP")

    def test_no_data_error_datetime_watermark(self):
        """datetime watermark should be preserved as-is on the error."""
        dt = datetime(2026, 3, 5, 12, 0, 0)
        error = NoDataFoundError("test", dt, "/path", {})
        self.assertEqual(error.watermark_value, dt)


# =============================================================================
# TEST: log_failure_and_cleanup (real SP call + DB verification + real conn close)
# =============================================================================

class TestLogFailureAndCleanup(WarehouseTestBase):
    """Integration tests for log_failure_and_cleanup against the real warehouse."""

    def test_generic_error_logs_failed_row(self):
        """Generic RuntimeError should create a 'Failed' row in Data_Pipeline_Logs."""
        log_id = _generate_log_id("cleanup-fail")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()
        error = RuntimeError("Something went wrong in processing")

        log_failure_and_cleanup(conn, entry, error)

        row = self._query_log_row(log_id)
        self.assertNotEqual(row, {}, "Failed row should exist in Data_Pipeline_Logs")
        self.assertEqual(row['Ingestion_Status'], 'Failed')

    def test_dq_error_populates_dq_fields_in_db(self):
        """DataQualityFailureError should create DQ notifications in the database."""
        log_id = _generate_log_id("cleanup-dq")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()
        dq_error = DataQualityFailureError(
            message="DQ check failed",
            dq_warnings=[{
                "category": "Null Values",
                "message": "Column email has nulls",
                "outcome": "Warning",
                "quarantined": "No",
                "rows_quarantined": "0"
            }],
            dq_failures=[{
                "category": "Duplicate Keys",
                "message": "Primary key duplicates found",
                "rows_impacted": "12"
            }],
            source_details="/Files/staging/orders",
            lineage_info=_make_lineage_dict()
        )

        log_failure_and_cleanup(conn, entry, dq_error)

        row = self._query_log_row(log_id)
        self.assertEqual(row['Ingestion_Status'], 'Failed')
        self.assertEqual(entry.source_details, "/Files/staging/orders")

        # Verify DQ notifications were created in the database
        notifications = self._query_dq_notifications(log_id)
        self.assertGreaterEqual(len(notifications), 2,
                               "Should have at least 2 DQ notifications (1 warning + 1 failure)")

    def test_lineage_from_error_persisted_to_db(self):
        """Lineage fields extracted from the exception should be stored in the database row."""
        log_id = _generate_log_id("cleanup-lin")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()
        error = DataQualityFailureError(
            "DQ fail", [], ["fail"],
            source_details="/path",
            lineage_info=_make_lineage_dict(
                source_medallion_layer="External",
                source_type="API"
            )
        )

        log_failure_and_cleanup(conn, entry, error)

        row = self._query_log_row(log_id)
        self.assertEqual(row['Source_Medallion_Layer'], 'External')
        self.assertEqual(row['Source_Type'], 'API')
        self.assertEqual(row['Target_Medallion_Layer'], 'Silver')
        self.assertEqual(row['Target_Type'], 'Table')

    def test_lineage_from_object_on_generic_error(self):
        """Lineage as SimpleNamespace on a generic error should be extracted and persisted."""
        log_id = _generate_log_id("cleanup-obj")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()
        error = RuntimeError("generic error")
        error.lineage_info = _make_lineage_object(
            source_medallion_layer="Gold",
            source_type="Table"
        )

        log_failure_and_cleanup(conn, entry, error)

        row = self._query_log_row(log_id)
        self.assertEqual(row['Source_Medallion_Layer'], 'Gold')
        self.assertEqual(row['Source_Type'], 'Table')

    def test_idempotency_prevents_duplicate_row(self):
        """Second call to log_failure_and_cleanup should NOT create another DB row."""
        log_id = _generate_log_id("cleanup-idem")
        entry = _make_log_entry(log_id=log_id)
        error = RuntimeError("fail")

        # First call
        conn1 = self._create_test_connection()
        log_failure_and_cleanup(conn1, entry, error)
        self.assertTrue(getattr(entry, "_terminal_status_logged", False))
        count_after_first = self._count_log_rows(log_id)
        self.assertEqual(count_after_first, 1, "Should have exactly 1 row after first call")

        # Second call — should short-circuit
        conn2 = self._create_test_connection()
        log_failure_and_cleanup(conn2, entry, error)
        count_after_second = self._count_log_rows(log_id)
        self.assertEqual(count_after_second, 1, "Should still have exactly 1 row after second call")

    def test_connection_closed_after_cleanup(self):
        """The logging connection should be actually closed after log_failure_and_cleanup."""
        log_id = _generate_log_id("cleanup-close")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()
        error = RuntimeError("fail")

        log_failure_and_cleanup(conn, entry, error)

        # Verify connection is closed by trying to use it
        with self.assertRaises(Exception):
            cursor = conn.cursor()
            cursor.execute("SELECT 1")

    def test_event_end_time_set(self):
        """event_end_time should be populated as a UTC timestamp string after cleanup."""
        log_id = _generate_log_id("cleanup-time")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()
        error = RuntimeError("fail")

        log_failure_and_cleanup(conn, entry, error)

        self.assertIsNotNone(entry.event_end_time)
        self.assertRegex(entry.event_end_time, r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}")

    def test_no_lineage_on_error_leaves_entry_unchanged(self):
        """Exception without lineage_info should not overwrite pre-set lineage on the entry."""
        log_id = _generate_log_id("cleanup-nolin")
        entry = _make_log_entry(log_id=log_id)
        entry.source_medallion_layer = "Bronze"
        entry.source_type = "Files"
        conn = self._create_test_connection()
        error = RuntimeError("no lineage here")

        log_failure_and_cleanup(conn, entry, error)

        self.assertEqual(entry.source_medallion_layer, "Bronze")
        self.assertEqual(entry.source_type, "Files")

    def test_step_parameter_prepends_to_error_message(self):
        """When step is provided, Activity_Run_Logs should contain an ERROR entry with the [Step N: ...] prefix."""
        log_id = _generate_log_id("cleanup-step")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()
        error = RuntimeError("Column 'email' not found in DataFrame")

        log_failure_and_cleanup(conn, entry, error, step="Step 7: Schema Alignment")

        row = self._query_log_row(log_id)
        self.assertNotEqual(row, {}, "Failed row should exist in Data_Pipeline_Logs")
        self.assertEqual(row['Ingestion_Status'], 'Failed')

        # Verify structured log entries in Activity_Run_Logs
        cursor = self.verify_conn.cursor()
        cursor.execute(
            "SELECT [Message], [Log_Level] FROM [dbo].[Activity_Run_Logs] "
            "WHERE [Log_ID] = ? AND [Log_Level] = 'ERROR' ORDER BY [Sequence_Number] DESC",
            log_id
        )
        error_rows = cursor.fetchall()
        cursor.close()
        self.assertTrue(len(error_rows) > 0, "Should have ERROR entries in Activity_Run_Logs")
        self.assertTrue(
            any("[Step 7: Schema Alignment] Column 'email' not found in DataFrame" in row[0] for row in error_rows),
            "Activity_Run_Logs should contain the step-prefixed exception text"
        )

    def test_no_step_parameter_preserves_original_behavior(self):
        """When step is omitted, Activity_Run_Logs should contain an ERROR entry with the raw exception text."""
        log_id = _generate_log_id("cleanup-nostep")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()
        error = RuntimeError("KeyError: 'missing_col'")

        log_failure_and_cleanup(conn, entry, error)

        row = self._query_log_row(log_id)
        self.assertNotEqual(row, {}, "Failed row should exist in Data_Pipeline_Logs")

        # Verify structured log entries in Activity_Run_Logs
        cursor = self.verify_conn.cursor()
        cursor.execute(
            "SELECT [Message], [Log_Level] FROM [dbo].[Activity_Run_Logs] "
            "WHERE [Log_ID] = ? AND [Log_Level] = 'ERROR' ORDER BY [Sequence_Number] DESC",
            log_id
        )
        error_rows = cursor.fetchall()
        cursor.close()
        self.assertTrue(len(error_rows) > 0, "Should have ERROR entries in Activity_Run_Logs")
        self.assertTrue(
            any("KeyError: 'missing_col'" in row[0] for row in error_rows),
            "Activity_Run_Logs should contain the raw exception text when no step is provided"
        )


# =============================================================================
# TEST: log_no_data_and_cleanup (real SP call + DB verification + real conn close)
# =============================================================================

class TestLogNoDataAndCleanup(WarehouseTestBase):
    """Integration tests for log_no_data_and_cleanup against the real warehouse."""

    def test_logs_processed_with_zero_records(self):
        """NoDataFoundError should create a 'Processed' row with 0 records."""
        log_id = _generate_log_id("nodata-proc")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()
        error = NoDataFoundError(
            "No new data found", "2026-01-15", "/Files/staging/orders", _make_lineage_dict()
        )

        log_no_data_and_cleanup(conn, entry, error)

        row = self._query_log_row(log_id)
        self.assertNotEqual(row, {}, "Processed row should exist in Data_Pipeline_Logs")
        self.assertEqual(row['Ingestion_Status'], 'Processed')
        self.assertEqual(row['Records_Processed'], 0)

    def test_watermark_value_persisted(self):
        """Watermark value from NoDataFoundError should be persisted in the database."""
        log_id = _generate_log_id("nodata-wm")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()
        error = NoDataFoundError(
            "No data", "2026-03-01 08:30:00.000000", "/path", _make_lineage_dict()
        )

        log_no_data_and_cleanup(conn, entry, error)

        row = self._query_log_row(log_id)
        self.assertIn("2026-03-01", row['Watermark_Value'])

    def test_source_details_persisted(self):
        """Source details from NoDataFoundError should be persisted in the database."""
        log_id = _generate_log_id("nodata-src")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()
        error = NoDataFoundError(
            "No data", "", "/Files/sftp/uploads/*.csv", _make_lineage_dict()
        )

        log_no_data_and_cleanup(conn, entry, error)

        row = self._query_log_row(log_id)
        self.assertIn("sftp/uploads", row.get('Data_Source_Details', ''))

    def test_lineage_from_dict_persisted(self):
        """Dict lineage_info on NoDataFoundError should be persisted in the database."""
        log_id = _generate_log_id("nodata-lind")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()
        error = NoDataFoundError(
            "No data", "", "/path",
            _make_lineage_dict(source_medallion_layer="External", source_type="SFTP")
        )

        log_no_data_and_cleanup(conn, entry, error)

        row = self._query_log_row(log_id)
        self.assertEqual(row['Source_Medallion_Layer'], 'External')
        self.assertEqual(row['Source_Type'], 'SFTP')
        self.assertEqual(row['Target_Medallion_Layer'], 'Silver')

    def test_lineage_from_object_persisted(self):
        """Object lineage_info on NoDataFoundError should be persisted in the database."""
        log_id = _generate_log_id("nodata-lino")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()
        error = NoDataFoundError(
            "No data", "", "/path",
            _make_lineage_object(source_medallion_layer="Gold", target_type="Warehouse")
        )

        log_no_data_and_cleanup(conn, entry, error)

        row = self._query_log_row(log_id)
        self.assertEqual(row['Source_Medallion_Layer'], 'Gold')
        self.assertEqual(row['Target_Type'], 'Warehouse')

    def test_idempotency_prevents_duplicate_row(self):
        """Second call to log_no_data_and_cleanup should NOT create a duplicate DB row."""
        log_id = _generate_log_id("nodata-idem")
        entry = _make_log_entry(log_id=log_id)
        error = NoDataFoundError("No data", "", "/path", _make_lineage_dict())

        # First call
        conn1 = self._create_test_connection()
        log_no_data_and_cleanup(conn1, entry, error)
        self.assertTrue(getattr(entry, "_terminal_status_logged", False))
        count_after_first = self._count_log_rows(log_id)
        self.assertEqual(count_after_first, 1, "Should have exactly 1 row after first call")

        # Second call — should short-circuit
        conn2 = self._create_test_connection()
        log_no_data_and_cleanup(conn2, entry, error)
        count_after_second = self._count_log_rows(log_id)
        self.assertEqual(count_after_second, 1, "Should still have exactly 1 row after second call")

    def test_connection_closed_after_cleanup(self):
        """The logging connection should be actually closed after log_no_data_and_cleanup."""
        log_id = _generate_log_id("nodata-close")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()
        error = NoDataFoundError("No data", "", "/path", _make_lineage_dict())

        log_no_data_and_cleanup(conn, entry, error)

        with self.assertRaises(Exception):
            cursor = conn.cursor()
            cursor.execute("SELECT 1")

    def test_event_end_time_set(self):
        """event_end_time should be populated as a UTC timestamp after no-data cleanup."""
        log_id = _generate_log_id("nodata-time")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()
        error = NoDataFoundError("No data", "", "/path", _make_lineage_dict())

        log_no_data_and_cleanup(conn, entry, error)

        self.assertIsNotNone(entry.event_end_time)
        self.assertRegex(entry.event_end_time, r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}")

    def test_none_watermark_handled(self):
        """None watermark value should not crash."""
        log_id = _generate_log_id("nodata-nwm")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()
        error = NoDataFoundError("No data", None, "/path", _make_lineage_dict())

        log_no_data_and_cleanup(conn, entry, error)

        row = self._query_log_row(log_id)
        self.assertEqual(row['Records_Processed'], 0)

    def test_none_lineage_info_handled(self):
        """NoDataFoundError with None lineage_info should not crash."""
        log_id = _generate_log_id("nodata-nlin")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()
        error = NoDataFoundError("No data", "", "/path", None)

        log_no_data_and_cleanup(conn, entry, error)

        row = self._query_log_row(log_id)
        self.assertEqual(row['Records_Processed'], 0)

    def test_persists_structured_notebook_logs_for_no_data_exit(self):
        """Graceful no-data exits should flush the structured run-log buffer to Activity_Run_Logs."""
        log_id = _generate_log_id("nodata-runlog")
        entry = _make_log_entry(log_id=log_id)
        conn = self._create_test_connection()
        error = NoDataFoundError(
            "No new data found. No staged files matched watermark.",
            "2026-03-20T00:00:00",
            "/Files/staging/orders",
            _make_lineage_dict()
        )

        clear_run_log_buffer()
        set_current_step(6, "Data Ingestion")
        log_and_print("No new data found. No staged files matched watermark.")

        log_no_data_and_cleanup(conn, entry, error)

        run_log_rows = self._query_activity_run_logs(log_id)
        messages = [row['Message'] for row in run_log_rows]

        self.assertGreater(len(run_log_rows), 0, "Activity_Run_Logs should contain entries for graceful no-data exits")
        self.assertTrue(
            any("No staged files matched watermark" in message for message in messages),
            "Activity_Run_Logs should retain the original no-data context message"
        )
        self.assertTrue(
            any("logged as Processed with 0 records" in message for message in messages),
            "Activity_Run_Logs should include the terminal no-data summary message"
        )
        self.assertTrue(
            any(row['Step_Name'] == 'Data Ingestion' and row['Step_Number'] == 6 for row in run_log_rows),
            "Structured run-log entries should preserve the active step context"
        )


# =============================================================================
# TEST: exit_gracefully_no_data raises NoDataFoundError
# =============================================================================

class TestExitGracefullyRaisesNoDataFoundError(WarehouseTestBase):
    """Tests for the updated exit_gracefully_no_data in the real Fabric runtime."""

    def test_first_run_raises_plain_exception(self):
        """First run with no data should raise a plain Exception (not NoDataFoundError)."""
        with self.assertRaises(Exception) as ctx:
            exit_gracefully_no_data(
                source_details="/Files/staging/orders",
                watermark_value="",
                lineage_info=_make_lineage_dict(),
                first_run=True,
                context_message="No files found"
            )
        self.assertNotIsInstance(ctx.exception, NoDataFoundError)
        self.assertIn("FIRST RUN FAILURE", str(ctx.exception))

    def test_subsequent_run_raises_no_data_found_error(self):
        """Subsequent run should raise NoDataFoundError (not call notebook.exit)."""
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details="/Files/staging/orders",
                watermark_value="2026-01-15",
                lineage_info=_make_lineage_dict(),
                first_run=False,
                context_message="No new data since last load"
            )
        error = ctx.exception
        self.assertEqual(error.source_details, "/Files/staging/orders")
        self.assertEqual(error.watermark_value, "2026-01-15")
        self.assertIsInstance(error.lineage_info, dict)

    def test_no_data_error_carries_lineage(self):
        """NoDataFoundError should carry the lineage_info dict from the function."""
        lineage = _make_lineage_dict(source_type="SFTP", source_medallion_layer="External")
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details="/sftp/uploads",
                watermark_value="",
                lineage_info=lineage,
                first_run=False,
            )
        self.assertEqual(ctx.exception.lineage_info["source_type"], "SFTP")
        self.assertEqual(ctx.exception.lineage_info["source_medallion_layer"], "External")

    def test_datetime_watermark_preserved(self):
        """datetime watermark should be preserved on the NoDataFoundError."""
        dt = datetime(2026, 3, 5, 10, 30, 0)
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details="/path",
                watermark_value=dt,
                lineage_info=_make_lineage_dict(),
                first_run=False,
            )
        self.assertEqual(ctx.exception.watermark_value, dt)

    def test_none_watermark_subsequent_run(self):
        """None watermark on subsequent run should not crash."""
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details="/path",
                watermark_value=None,
                lineage_info=_make_lineage_dict(),
                first_run=False,
            )
        self.assertIsNone(ctx.exception.watermark_value)

    def test_context_message_in_error(self):
        """Context message should appear in the NoDataFoundError message."""
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details="/path",
                watermark_value="",
                lineage_info=_make_lineage_dict(),
                first_run=False,
                context_message="No new data exists in staging path since last data load."
            )
        self.assertIn("No new data", str(ctx.exception))

    def test_empty_context_message_default(self):
        """Empty context_message should produce default log message."""
        with self.assertRaises(NoDataFoundError) as ctx:
            exit_gracefully_no_data(
                source_details="/path",
                watermark_value="",
                lineage_info=_make_lineage_dict(),
                first_run=False,
                context_message=""
            )
        self.assertIn("No new data found since last data load", str(ctx.exception))


# =============================================================================
# TEST: finalize_processing raises DataQualityFailureError
# =============================================================================

class TestFinalizeProcessingDQFailure(WarehouseTestBase):
    """Tests for finalize_processing raising DataQualityFailureError on DQ failures."""

    def test_raises_dq_failure_error_when_failures_exist(self):
        """finalize_processing should raise DataQualityFailureError when dq_force_failures is non-empty."""
        df = self.spark.createDataFrame([(1, "A")], ["id", "name"])
        lineage = _make_lineage_dict()

        with self.assertRaises(DataQualityFailureError) as ctx:
            finalize_processing(
                dq_force_failures=["Duplicate primary keys detected"],
                source_details="/Files/staging/orders",
                dq_warnings=["Null values in email column"],
                new_schema=False,
                new_data=df,
                target_datastore_medallion_name="silver",
                new_data_schema_hash="hash123",
                lineage_info=lineage
            )

        error = ctx.exception
        self.assertEqual(error.dq_failures, ["Duplicate primary keys detected"])
        self.assertEqual(error.dq_warnings, ["Null values in email column"])
        self.assertEqual(error.source_details, "/Files/staging/orders")
        self.assertEqual(error.lineage_info, lineage)

    def test_no_exception_when_no_failures(self):
        """finalize_processing should return DataFrame when dq_force_failures is empty."""
        df = self.spark.createDataFrame([(1, "A")], ["id", "name"])
        result = finalize_processing(
            dq_force_failures=[],
            source_details="/Files/staging/orders",
            dq_warnings=[],
            new_schema=False,
            new_data=df,
            target_datastore_medallion_name="bronze",
            new_data_schema_hash="hash456",
            lineage_info=_make_lineage_dict()
        )
        self.assertIn("id", result.columns)
        self.assertIn("name", result.columns)

    def test_multiple_dq_failures_all_carried(self):
        """Multiple DQ failures should all be on the exception."""
        df = self.spark.createDataFrame([(1, "A")], ["id", "name"])
        failures = ["Duplicate PKs", "Null required field", "Value out of range"]

        with self.assertRaises(DataQualityFailureError) as ctx:
            finalize_processing(
                dq_force_failures=failures,
                source_details="{}",
                dq_warnings=["warn1"],
                new_schema=False,
                new_data=df,
                target_datastore_medallion_name="silver",
                new_data_schema_hash="hash",
                lineage_info=_make_lineage_dict()
            )
        self.assertEqual(len(ctx.exception.dq_failures), 3)
        self.assertEqual(ctx.exception.dq_failures, failures)


# =============================================================================
# TEST: End-to-End Flow (real SP calls across multiple lifecycle stages)
# =============================================================================

class TestEndToEndFlow(WarehouseTestBase):
    """
    End-to-end integration tests simulating real NB_Batch_Processing lifecycle:
    create connection -> log Started -> process -> log Processed/Failed/NoData.
    All verified against the actual database.
    """

    def test_started_then_processed_flow(self):
        """
        Full success path: log Started, then log Processed.
        Both rows should exist in Data_Pipeline_Logs for the same Log_ID.
        """
        log_id = _generate_log_id("e2e-success")
        entry = _make_log_entry(log_id=log_id)

        # Step 1: Log Started
        conn1 = self._create_test_connection()
        log_data_movement(conn1, entry, status="Started")
        close_warehouse_connection(conn1)

        # Step 2: Simulate processing
        entry.records_processed = "2500"
        entry.quarantined_records = "5"
        entry.watermark_value = "2026-03-05 12:00:00.000000"
        entry.source_details = "/Files/staging/orders/20260305"
        entry.source_medallion_layer = "Bronze"
        entry.source_type = "Files"
        entry.target_medallion_layer = "Silver"
        entry.target_type = "Table"
        entry.event_end_time = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S')

        # Step 3: Log Processed
        conn2 = self._create_test_connection()
        log_data_movement(conn2, entry, status="Processed")
        close_warehouse_connection(conn2)

        # Verify: should have 2 rows (Started + Processed)
        cursor = self.verify_conn.cursor()
        cursor.execute(
            "SELECT Ingestion_Status FROM [dbo].[Data_Pipeline_Logs] "
            "WHERE Log_ID = ? ORDER BY Ingestion_Status",
            log_id
        )
        rows = cursor.fetchall()
        cursor.close()
        statuses = [r[0] for r in rows]
        self.assertIn("Started", statuses)
        self.assertIn("Processed", statuses)

    def test_started_then_failure_cleanup_flow(self):
        """
        Failure path: log Started, then log_failure_and_cleanup.
        Should have 2 rows: Started + Failed.
        """
        log_id = _generate_log_id("e2e-fail")
        entry = _make_log_entry(log_id=log_id)

        # Step 1: Log Started
        conn1 = self._create_test_connection()
        log_data_movement(conn1, entry, status="Started")
        close_warehouse_connection(conn1)

        # Step 2: Simulate failure
        error = DataQualityFailureError(
            "DQ check failed",
            dq_warnings=["warn"],
            dq_failures=[{
                "category": "Schema Mismatch",
                "message": "Column missing",
                "rows_impacted": "5000"
            }],
            source_details="/Files/staging/orders",
            lineage_info=_make_lineage_dict()
        )

        # Step 3: Failure cleanup (logs Failed + closes conn)
        conn2 = self._create_test_connection()
        log_failure_and_cleanup(conn2, entry, error)

        # Verify: Started + Failed rows
        cursor = self.verify_conn.cursor()
        cursor.execute(
            "SELECT Ingestion_Status FROM [dbo].[Data_Pipeline_Logs] WHERE Log_ID = ?",
            log_id
        )
        statuses = [r[0] for r in cursor.fetchall()]
        cursor.close()
        self.assertIn("Started", statuses)
        self.assertIn("Failed", statuses)

    def test_started_then_no_data_cleanup_flow(self):
        """
        No-data path: log Started, then exit_gracefully_no_data raises NoDataFoundError,
        then log_no_data_and_cleanup. Should have Started + Processed/0 rows.
        """
        log_id = _generate_log_id("e2e-nodata")
        entry = _make_log_entry(log_id=log_id)

        # Step 1: Log Started
        conn1 = self._create_test_connection()
        log_data_movement(conn1, entry, status="Started")
        close_warehouse_connection(conn1)

        # Step 2: Simulate exit_gracefully_no_data raising NoDataFoundError
        try:
            exit_gracefully_no_data(
                source_details="/Files/staging/orders",
                watermark_value="2026-01-15",
                lineage_info=_make_lineage_dict(),
                first_run=False,
                context_message="No new data since last load"
            )
            self.fail("Should have raised NoDataFoundError")
        except NoDataFoundError as e:
            # Step 3: No-data cleanup (logs Processed/0 + closes conn)
            conn2 = self._create_test_connection()
            log_no_data_and_cleanup(conn2, entry, e)

        # Verify: Started + Processed rows
        cursor = self.verify_conn.cursor()
        cursor.execute(
            "SELECT Ingestion_Status, Records_Processed "
            "FROM [dbo].[Data_Pipeline_Logs] WHERE Log_ID = ?",
            log_id
        )
        rows = _rows_to_list_of_dicts(cursor)
        cursor.close()

        statuses = [r['Ingestion_Status'] for r in rows]
        self.assertIn("Started", statuses)
        self.assertIn("Processed", statuses)

        # Verify 0 records on the Processed row
        processed_row = next(r for r in rows if r['Ingestion_Status'] == 'Processed')
        self.assertEqual(processed_row['Records_Processed'], 0)

    def test_idempotency_across_cleanup_types(self):
        """
        If log_no_data_and_cleanup runs first, a subsequent log_failure_and_cleanup
        on the same entry should short-circuit (shared _terminal_status_logged flag).
        """
        log_id = _generate_log_id("e2e-idem")
        entry = _make_log_entry(log_id=log_id)

        # First: no-data cleanup
        no_data_error = NoDataFoundError("no data", "", "/path", _make_lineage_dict())
        conn1 = self._create_test_connection()
        log_no_data_and_cleanup(conn1, entry, no_data_error)
        count_after_nodata = self._count_log_rows(log_id)

        # Second: failure cleanup on the same entry — should short-circuit
        failure_error = RuntimeError("unexpected")
        conn2 = self._create_test_connection()
        log_failure_and_cleanup(conn2, entry, failure_error)
        count_after_failure = self._count_log_rows(log_id)

        self.assertEqual(count_after_nodata, count_after_failure,
                        "Failure cleanup should NOT create an additional row after no-data already logged")

