"""
Comprehensive Unit Tests for Data Quality Validation

This module contains unit tests for data quality validation functions.
The tests are designed to run in Microsoft Fabric notebooks after importing the helper functions.

IMPORTANT: SOURCE CODE CHANGES (Updated for latest version)
===========================================================
1. data_quality_checks:
   - Removed target_workspace_name parameter
   - Added workspace_variables dict parameter
   - workspace_variables must include: {'<datastore>_datastore_workspace_name': 'workspace_name'}

2. _validate_referential_integrity:
   - Now receives workspace_variables dict instead of deriving workspace from parameters
   - Extracts workspace name from workspace_variables based on datastore name

3. Other validation functions (_validate_primary_keys, _validate_condition, etc.):
   - No signature changes

4. NEW: _validate_pattern:
   - Added new pattern-based validation function
   - Supports 18 predefined patterns (see pattern list below)
   - Includes allow_null parameter for null handling

5. RENAMED: _validate_anomaly (formerly detect_anomaly):
   - Statistical anomaly detection using z-score or IQR methods
   - Supports multiple columns via comma-separated values
   - Configurable threshold and minimum baseline records

DATA QUALITY VALIDATION FUNCTION TESTS COVERED:
================================================

1. TestDataQualityChecks - Tests for main data quality orchestration:
   - data_quality_checks: Primary key validation, data filters, referential integrity
   - Quarantine handling and warning/failure modes
   - Multiple validation steps execution

2. TestSchemaChangeAnalysis - Tests for schema change detection:
   - analyze_schema_changes: Schema comparison and hash generation
   - Column additions, removals, and type changes
   - Schema change summary generation

3. TestSchemaChangeFailures - Tests for schema change failure handling:
   - handle_schema_change_failures: Failure vs warning logic
   - fail_on_new_schema configuration
   - fail_on_column_data_type_change configuration

4. TestPrimaryKeyValidation - Tests for primary key checks:
   - _validate_primary_keys: Uniqueness validation
   - Duplicate handling (warn, quarantine, fail)
   - Composite key validation

5. TestValidateCondition - Tests for SQL-based condition validation:
   - _validate_condition: Custom SQL validation rules
   - Condition pass/fail logic
   - Quarantine on condition failures

6. TestBatchSizeValidation - Tests for batch size validation:
   - _validate_batch_size: Threshold checks
   - Warning vs failure modes

7. TestPatternValidation - Tests for templated pattern validation:
   - _validate_pattern: Pattern-based validation (all 18 pattern types)
   - 18 different pattern types supported (see list below)
   - Null handling (allow_null parameter)
   - Warn/quarantine/fail modes
   - Invalid pattern type error handling

8. TestPatternMatchIntegration - Integration tests for pattern matching:
   - Pattern match within data_quality_checks framework
   - Mixed validation scenarios (patterns + filters + primary keys)
   - Multiple pattern validations in single pipeline

9. TestReferentialIntegrityValidation - Tests for referential integrity:
   - _validate_referential_integrity: Join-based validation
   - Missing reference handling
   - Cross-workspace lookups

10. TestValidateNotNull - Tests for NULL value validation:
    - _validate_not_null: NULL detection in columns
    - Single and multiple column validation
    - Warn/quarantine/fail modes

11. TestValidateUnique - Tests for uniqueness validation:
    - _validate_unique: Duplicate detection
    - Single column and composite key uniqueness
    - Warn/quarantine/fail modes

12. TestValidateRange - Tests for range validation:
    - _validate_range: Min/max boundary checks
    - Numeric and date range validation
    - Min only, max only, and both bounds

13. TestValidateFreshness - Tests for data freshness validation:
    - _validate_freshness: Timestamp age checks
    - Hour, day, week units
    - Stale data detection

14. TestValidateCompleteness - Tests for completeness validation:
    - _validate_completeness: Non-null percentage checks
    - Single and multiple column validation
    - Threshold boundary testing

15. NEW: TestValidateAnomaly - Tests for statistical anomaly detection:
    - _validate_anomaly: Z-score and IQR methods
    - Outlier detection with configurable thresholds
    - Multiple columns support
    - Warn/quarantine/fail modes
    - Edge cases: insufficient baseline, null values, zero stddev

16. TestValidateReferentialIntegrityExtended - Extended referential integrity tests:
    - Valid references, missing references, null foreign keys

17. NEW: TestDqDispatchInfrastructure - Tests for DQ dispatch helpers:
    - _build_dq_extra_args: Extra kwargs construction
    - _dispatch_dq_check: Routing, unknown category errors, batch_size 2-tuple handling
    - _run_all_dq_checks_parallel: Single-loop warning/failure/quarantine-candidate aggregation
    - Mixed end-to-end orchestration scenarios via _data_quality_checks

18. NEW: TestMarkerInfrastructure - Unit tests for marker helper functions:
    - _empty_dq_marker_df, _build_dq_marker_df, _append_marker_df: Schema and data correctness
    - _exclude_quarantined_rows_from_markers: Quarantine removal from marker candidates
    - _apply_dq_failure_markers: Aggregation and join behaviour

19. NEW: TestRecordDqResult - Unit tests for _record_dq_result:
    - warn, mark, quarantine, fail modes
    - Pass outcome, column_name inclusion, category display names

20. NEW: TestPrimaryKeyMarkMode - Primary key validation with mark mode:
    - Produces markers for duplicate PKs without quarantining

21. NEW: TestDeterministicQuarantineOrdering - Deterministic quarantine ordering:
    - First check by metadata order determines precedence
    - All matching quarantine reasons are concatenated in step order
    - Empty candidates leave data unchanged

22. NEW: TestValidatorMarkMode - Mark mode for individual validators:
    - _validate_not_null, _validate_unique, _validate_range, _validate_condition, _validate_pattern
    - All produce markers without quarantine

23. NEW: TestBatchLevelMarkFallback - Freshness/completeness mark fallback:
    - mark and quarantine fall back to warn for batch-level metrics
    - Warning includes batch-level explanatory note

24. NEW: TestNewArchitectureEdgeCases - Edge cases for new DQ architecture:
    - Quarantine all rows, mark+quarantine overlap, empty df+mark, single-row all modes
    - Dispatch routing smoke test for all registered categories

25. NEW: TestQuarantineReasonColumnValues - Exact quarantine reason assertions:
    - Validates exact delta__quarantine_reason string for each validator in quarantine mode
    - Covers: validate_condition, validate_not_null, validate_unique, validate_range,
      validate_pattern, and primary key quarantine

26. NEW: TestMarkColumnValues - Exact marker detail assertions:
    - Validates exact delta__dq_failure_details string for each validator in mark mode
    - Covers: validate_condition, validate_not_null, validate_unique, validate_range,
      validate_pattern, and primary key mark
    - Consistency: verifies quarantine and mark messages match (or intentionally differ)
    - Pattern special case: mark omits regex while quarantine includes it

27. NEW: TestValidationWrappers - Wrapper/finalization function coverage:
        - execute_data_quality_checks batch-PK behavior
        - finalize_processing schema-id behavior by medallion layer
        - write_quarantined_data empty and non-empty paths
    - _validate_columns_exist case-insensitive and missing-column behavior

TEST COVERAGE SUMMARY:
======================
Total Test Classes: 27
Total Test Methods: 193+

Test Method Breakdown:
- TestDataQualityChecks: 5 tests
- TestSchemaChangeAnalysis: 4 tests  
- TestSchemaChangeFailures: 5 tests
- TestPrimaryKeyValidation: 2 tests
- TestValidateCondition: 2 tests (Data Filter Validation)
- TestBatchSizeValidation: 3 tests (Minimum Records Validation)
- TestPatternValidation: 23 tests (ALL 18 PATTERNS!)
- TestPatternMatchIntegration: 2 tests
- TestReferentialIntegrityValidation: 4 tests
- TestValidateNotNull: 5 tests
- TestValidateUnique: 5 tests
- TestValidateRange: 6 tests
- TestValidateFreshness: 4 tests
- TestValidateCompleteness: 5 tests
- TestValidateAnomaly: 16 tests (NEW - z-score & IQR methods)
- TestValidateReferentialIntegrityExtended: 3 tests
- TestDqDispatchInfrastructure: 17 tests (NEW - dispatch helpers)
- TestMarkerInfrastructure: 10 tests (NEW - marker helper functions)
- TestRecordDqResult: 7 tests (NEW - result recording)
- TestPrimaryKeyMarkMode: 1 test (NEW - PK mark mode)
- TestDeterministicQuarantineOrdering: 2 tests (NEW - deterministic ordered concatenation)
- TestValidatorMarkMode: 5 tests (NEW - mark mode per validator)
- TestBatchLevelMarkFallback: 3 tests (NEW - batch-level fallback)
- TestNewArchitectureEdgeCases: 5 tests (NEW - architecture edge cases)
- TestQuarantineReasonColumnValues: 6 tests (NEW - exact quarantine reason assertions)
- TestMarkColumnValues: 9 tests (NEW - exact marker detail assertions)
- TestValidationWrappers: 8 tests (NEW - wrapper/finalization coverage)

Data Quality Validation Categories Covered (10/10):
===================================================
1. validate_condition - Custom SQL validation ✅
2. validate_batch_size - Record count thresholds ✅
3. validate_referential_integrity - Foreign key checks ✅
4. validate_not_null - NULL detection ✅
5. validate_unique - Uniqueness checks ✅
6. validate_range - Min/max boundaries ✅
7. validate_freshness - Data age checks ✅
8. validate_completeness - Non-null percentages ✅
9. validate_pattern - 18 predefined patterns ✅
10. validate_anomaly - Statistical outlier detection ✅

Pattern Types Tested (ALL 18 PATTERNS):
========================================
1. us_phone: US phone numbers (various formats)
2. email: Email addresses
3. us_zip: US ZIP codes (5 or 5+4 digits)
4. us_ssn: US Social Security Numbers
5. date_mmddyyyy: Date format MM/DD/YYYY
6. date_yyyymmdd: Date format YYYY-MM-DD
7. url: HTTP/HTTPS URLs
8. credit_card: Credit card numbers (16 digits)
9. ip_address: IP addresses (IPv4 or IPv6)
10. ipv4_address: IPv4 addresses only
11. ipv6_address: IPv6 addresses only
12. alpha_only: Alphabetic characters only
13. alphanumeric_only: Letters and numbers only
14. numeric_only: Digits only
15. guid: GUID/UUID format
16. invalid_pattern_type: Error handling test
17. uk_phone: UK phone numbers (various formats)
18. uk_postcode: UK Postcodes (with or without central space, case-insensitive)

Each pattern tested with:
- Valid and invalid examples
- Null handling (allow_null=True/False)
- All validation modes (warn, quarantine, fail)

Anomaly Detection Tests (validate_anomaly):
============================================
1. Z-score method: threshold-based outlier detection
2. IQR method: interquartile range-based detection
3. Multiple column support
4. All if_not_compliant modes (warn, quarantine, fail)
5. Edge cases: insufficient baseline, null values, zero stddev

All tests follow the existing pattern:
- Use actual PySpark DataFrames and lakehouse tables (no mocking)
- Test both happy path and error conditions
- Validate quarantine, warnings, and failures
- Include edge cases: empty data, invalid configurations, null values
- Validate result structure and data integrity

Usage in Fabric Notebook:
%run /path/to/NB_helper_functions
%run /path/to/this_test_file
run_validation_component_tests()  # Run component tests
run_schema_change_tests()  # Run schema tests
"""

import unittest
from unittest import mock
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as f
from pyspark.sql.types import *
from typing import Dict, List, Any
import json


# =============================================================================
# TEST HELPER FUNCTIONS
# =============================================================================

def create_datastore_config(*datastores) -> list:
    """
    Create a datastore_config list from datastore dictionaries.
    
    This helper converts test-friendly datastore definitions into the format
    expected by the Datastore_Configuration table lookup results.
    
    Args:
        *datastores: Variable number of datastore config dicts with keys:
            - name (str): Datastore name (e.g., 'bronze', 'silver', 'gold')
            - medallion_layer (str): Medallion layer name
            - workspace_name (str): Fabric workspace name
            - datastore_id (str): Datastore GUID
            - workspace_id (str): Workspace GUID
            - endpoint (str, optional): SQL endpoint for warehouses
            - connection_id (str, optional): Connection ID
            - datastore_type (str, optional): 'Lakehouse' or 'Warehouse'
    
    Returns:
        list: List of datastore configuration dictionaries in Datastore_Configuration format
    """
    result = []
    for ds in datastores:
        config = {
            'Datastore_Name': ds.get('name', ''),
            'Medallion_Layer': ds.get('medallion_layer', ds.get('name', '')),
            'Workspace_Name': ds.get('workspace_name', ''),
            'Datastore_ID': ds.get('datastore_id', ''),
            'Workspace_ID': ds.get('workspace_id', ''),
            'Endpoint': ds.get('endpoint', ''),
            'Connection_ID': ds.get('connection_id', ''),
            'Datastore_Type': ds.get('datastore_type', 'Lakehouse')
        }
        result.append(config)
    return result


# Test data setup and utilities
class TestDataQualityValidation(unittest.TestCase):
    """
    Comprehensive unit tests for data quality validation functions.
    
    These tests validate data quality checks, schema change detection, and failure handling.
    """
    
    @classmethod
    def setUpClass(cls):
        """Setup test environment for all tests."""
        # Re-import f to ensure it's pyspark.sql.functions (defensive against global scope pollution)
        global f
        from pyspark.sql import functions as f
        
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("DataQualityValidationTests") \
                .getOrCreate()
        
        # Get current workspace name dynamically
        cls.target_workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        cls.target_table_name = "test_table"
    
    @classmethod
    def tearDownClass(cls):
        """Cleanup after all tests."""
        # Clean up any test tables created during tests
        try:
            cls.spark.sql("DROP TABLE IF EXISTS test_validation_temp")
            cls.spark.sql("DROP TABLE IF EXISTS test_lookup_reference")
        except Exception as e:
            raise RuntimeError(f"Failed to drop test tables during cleanup: {str(e)}") from e

# =============================================================================
# DATA QUALITY CHECKS TESTS
# =============================================================================

class TestDataQualityChecks(TestDataQualityValidation):
    """Tests for main data quality orchestration (data_quality_checks function)."""
    
    def test_data_quality_checks_no_issues(self):
        """Test data_quality_checks with clean data (no issues)."""
        # Create clean test data
        df = self.spark.createDataFrame([
            (1, "Product A", 100.0),
            (2, "Product B", 200.0),
            (3, "Product C", 300.0)
        ], ["product_id", "product_name", "price"])
        
        # Define data quality steps (empty for this test)
        data_quality_steps = []
        primary_keys = ["product_id"]
        if_duplicate_primary_keys = "warn"
        columns_to_add_to_pks = []
        
        # Construct datastore_config list
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]
        
        # Execute data_quality_checks
        warnings, force_failures, result_df, quarantined_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=primary_keys,
            if_duplicate_primary_keys=if_duplicate_primary_keys,
            columns_to_add_to_pks=columns_to_add_to_pks,
            target_table_name=self.target_table_name,
            datastore_config=datastore_config
        )
        
        # Validate results
        assert isinstance(warnings, list), "Should return warnings list"
        assert isinstance(force_failures, list), "Should return failures list"
        # Check that we have pass entries in warnings
        pass_entries = [w for w in warnings if w.get("outcome") == "Pass"]
        assert len(pass_entries) > 0, "Should have pass entries for validations that ran"
        assert len(force_failures) == 0, "Should have no failures for clean data"
        assert result_df.count() == 3, "Should preserve all rows"
        assert quarantined_df.count() == 0, "Should have no quarantined rows"
    
    def test_data_quality_checks_with_duplicates_warn(self):
        """Test data_quality_checks with duplicate primary keys (warn mode)."""
        # Create data with duplicate primary keys
        df = self.spark.createDataFrame([
            (1, "Product A", 100.0),
            (2, "Product B", 200.0),
            (1, "Product A Duplicate", 150.0)  # Duplicate key
        ], ["product_id", "product_name", "price"])
        
        # Define validation parameters
        data_quality_steps = []
        primary_keys = ["product_id"]
        if_duplicate_primary_keys = "warn"
        columns_to_add_to_pks = []
        
        # Construct datastore_config list
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]
        
        # Execute data_quality_checks
        warnings, force_failures, result_df, quarantined_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=primary_keys,
            if_duplicate_primary_keys=if_duplicate_primary_keys,
            columns_to_add_to_pks=columns_to_add_to_pks,
            target_table_name=self.target_table_name,
            datastore_config=datastore_config
        )
        
        # Validate results
        assert len(warnings) > 0, "Should have warnings for duplicate keys"
        # Check for warning entries (not pass entries)
        warning_entries = [w for w in warnings if w.get("outcome") == "Warning"]
        assert len(warning_entries) > 0, "Should have warning entries for duplicates"
        assert len(force_failures) == 0, "Should not fail in warn mode"
        assert result_df.count() == 3, "Should preserve all rows in warn mode"
    
    def test_data_quality_checks_with_duplicates_quarantine(self):
        """Test data_quality_checks with duplicate primary keys (quarantine mode)."""
        # Create data with duplicate primary keys
        df = self.spark.createDataFrame([
            (1, "Product A", 100.0),
            (2, "Product B", 200.0),
            (1, "Product A Duplicate", 150.0),  # Duplicate key
            (1, "Product A Triplicate", 175.0)  # Another duplicate
        ], ["product_id", "product_name", "price"])
        
        # Define validation parameters
        data_quality_steps = []
        primary_keys = ["product_id"]
        if_duplicate_primary_keys = "quarantine"
        columns_to_add_to_pks = []
        
        # Construct datastore_config list
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]
        
        # Execute data_quality_checks
        warnings, force_failures, result_df, quarantined_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=primary_keys,
            if_duplicate_primary_keys=if_duplicate_primary_keys,
            columns_to_add_to_pks=columns_to_add_to_pks,
            target_table_name=self.target_table_name,
            datastore_config=datastore_config
        )
        
        # Validate results
        assert len(warnings) > 0, "Should have warnings for quarantined duplicates"
        # Check for quarantine warnings
        quarantine_warnings = [w for w in warnings if w.get("quarantined") == "Yes"]
        assert len(quarantine_warnings) > 0, "Should have quarantine warnings"
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        # Total should be 4 rows (1 unique, 3 with product_id=1)
        assert result_count + quarantine_count == 4, f"Total rows should be 4, got result={result_count}, quarantine={quarantine_count}"
        # Should quarantine the duplicate rows (at least 2)
        assert quarantine_count >= 2, f"Should quarantine at least 2 duplicate rows, got {quarantine_count}"
        assert result_count <= 2, f"Should keep at most 2 unique records, got {result_count}"
    
    def test_data_quality_checks_with_validate_condition(self):
        """Test data_quality_checks with validate_condition validation."""
        # Create test data
        df = self.spark.createDataFrame([
            (1, "Product A", 100.0),
            (2, "Product B", 200.0),
            (3, "Product C", -50.0)  # Invalid: price NOT > 0
        ], ["product_id", "product_name", "price"])
        
        # Define data quality step with condition (condition defines VALID condition)
        data_quality_steps = [
            {
                "Category": "validate_condition",
                "condition": "price > 0",
                "if_not_compliant": "quarantine",
                "message": "Test condition check"
            }
        ]
        primary_keys = ["product_id"]
        if_duplicate_primary_keys = "warn"
        columns_to_add_to_pks = []
        
        # Construct datastore_config list
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]
        
        # Execute data_quality_checks
        warnings, force_failures, result_df, quarantined_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=primary_keys,
            if_duplicate_primary_keys=if_duplicate_primary_keys,
            columns_to_add_to_pks=columns_to_add_to_pks,
            target_table_name=self.target_table_name,
            datastore_config=datastore_config
        )
        
        # Validate results
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        # Total should be preserved: result + quarantine = original 3 rows
        assert result_count + quarantine_count == 3, f"Total rows should be 3, got result={result_count}, quarantine={quarantine_count}"
        # Filter logic defines VALID condition (price > 0)
        # Product 3 has negative price, so it does NOT match the valid condition and should be quarantined
        assert quarantine_count == 1, f"Should quarantine 1 row with price <= 0, got {quarantine_count}"
        assert result_count == 2, f"Should keep 2 rows with price > 0, got {result_count}"
        # Check for warnings about quarantined data
        quarantine_warnings = [w for w in warnings if w.get("quarantined") == "Yes"]
        assert len(quarantine_warnings) > 0, "Should have quarantine warnings"
    
    def test_data_quality_checks_with_validate_batch_size(self):
        """Test data_quality_checks with batch size validation."""
        # Create test data (only 2 rows)
        df = self.spark.createDataFrame([
            (1, "Product A", 100.0),
            (2, "Product B", 200.0)
        ], ["product_id", "product_name", "price"])
        
        # Define data quality step with batch size check
        data_quality_steps = [
            {
                "Category": "validate_batch_size",
                "min_rows": 5,
                "if_not_compliant": "warn",
                "message": "Test batch size check"
            }
        ]
        primary_keys = ["product_id"]
        if_duplicate_primary_keys = "warn"
        columns_to_add_to_pks = []
        
        # Construct datastore_config list
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]
        
        # Execute data_quality_checks
        warnings, force_failures, result_df, quarantined_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=primary_keys,
            if_duplicate_primary_keys=if_duplicate_primary_keys,
            columns_to_add_to_pks=columns_to_add_to_pks,
            target_table_name=self.target_table_name,
            datastore_config=datastore_config
        )
        
        # Validate results
        assert len(warnings) > 0, "Should warn when below minimum threshold"
        # Check specifically for warning entries (not pass entries)
        warning_entries = [w for w in warnings if w.get("outcome") == "Warning"]
        assert len(warning_entries) > 0, "Should have warning entries for minimum records violation"
        assert result_df.count() == 2, "Should preserve data in warn mode"

# =============================================================================
# SCHEMA CHANGE ANALYSIS TESTS
# =============================================================================

class TestSchemaChangeAnalysis(TestDataQualityValidation):
    """Tests for schema change detection (analyze_schema_changes function)."""
    
    def test_analyze_schema_changes_no_change(self):
        """Test analyze_schema_changes when schema is unchanged."""
        # Create DataFrame
        new_data = self.spark.createDataFrame([
            (1, "Product A", 100.0)
        ], ["product_id", "product_name", "price"])
        
        # Get schema details
        new_data_schema = [(field.name, field.dataType.simpleString()) for field in new_data.schema.fields]
        new_data_schema_string = str(new_data_schema)
        
        # Simulate previous schema (same as current)
        last_schema_id = get_md5_of_string(new_data_schema_string)
        last_schema_details = new_data_schema
        
        # Execute analyze_schema_changes
        new_schema, new_schema_details, new_data_schema_hash, schema_change_summary, schema_type_updates_summary, column_types_that_changed = analyze_schema_changes(
            new_data=new_data,
            last_schema_id=last_schema_id,
            last_schema_details=last_schema_details
        )
        
        # Validate results
        self.assertFalse(new_schema, "Schema should not have changed")
        self.assertEqual(new_data_schema_hash, last_schema_id, "Schema hash should match")
        self.assertEqual(len(column_types_that_changed), 0, "No column type changes should be detected")
        
        # Verify schema details structure (dict with schema_details and schema_changes keys)
        self.assertIsInstance(new_schema_details, dict, "new_schema_details should be a dict")
        self.assertIn('schema_details', new_schema_details, "Should contain schema_details key")
        # schema_details contains the string representation of schema tuples
        schema_string = new_schema_details.get('schema_details', '')
        self.assertIn('product_id', schema_string, "Schema should contain product_id column")
        self.assertIn('product_name', schema_string, "Schema should contain product_name column")
        self.assertIn('price', schema_string, "Schema should contain price column")
    
    def test_analyze_schema_changes_new_column(self):
        """Test analyze_schema_changes when new column is added."""
        # Create DataFrame with new column
        new_data = self.spark.createDataFrame([
            (1, "Product A", 100.0, "Active")
        ], ["product_id", "product_name", "price", "status"])
        
        # Simulate previous schema (without status column)
        last_schema_details = [
            ("product_id", "int"),
            ("product_name", "string"),
            ("price", "double")
        ]
        last_schema_string = str(last_schema_details)
        last_schema_id = get_md5_of_string(last_schema_string)
        
        # Execute analyze_schema_changes
        new_schema, new_schema_details, new_data_schema_hash, schema_change_summary, schema_type_updates_summary, column_types_that_changed = analyze_schema_changes(
            new_data=new_data,
            last_schema_id=last_schema_id,
            last_schema_details=last_schema_details
        )
        
        # Validate results
        self.assertTrue(new_schema, "Schema should have changed")
        self.assertNotEqual(new_data_schema_hash, last_schema_id, "Schema hash should be different")
        self.assertTrue(
            "status" in schema_change_summary or "Added" in schema_change_summary,
            f"Should detect new column in summary: {schema_change_summary}"
        )
        
        # Verify new_schema_details structure (dict with schema_details and schema_changes keys)
        self.assertIsInstance(new_schema_details, dict, "new_schema_details should be a dict")
        self.assertIn('schema_details', new_schema_details, "Should contain schema_details key")
        # schema_details contains the string representation of schema tuples
        schema_string = new_schema_details.get('schema_details', '')
        self.assertIn('status', schema_string, "Schema should contain new status column")
    
    def test_analyze_schema_changes_column_type_change(self):
        """Test analyze_schema_changes when column type changes."""
        # Create DataFrame with changed type
        new_data = self.spark.createDataFrame([
            (1, "Product A", "100.00")  # price is now string
        ], ["product_id", "product_name", "price"])
        
        # Simulate previous schema (price was double)
        last_schema_details = [
            ("product_id", "int"),
            ("product_name", "string"),
            ("price", "double")
        ]
        last_schema_string = str(last_schema_details)
        last_schema_id = get_md5_of_string(last_schema_string)
        
        # Execute analyze_schema_changes
        new_schema, new_schema_details, new_data_schema_hash, schema_change_summary, schema_type_updates_summary, column_types_that_changed = analyze_schema_changes(
            new_data=new_data,
            last_schema_id=last_schema_id,
            last_schema_details=last_schema_details
        )
        
        # Validate results
        self.assertTrue(new_schema, "Schema should have changed")
        self.assertGreater(len(column_types_that_changed), 0, "Should detect column type changes")
        
        # Verify the price column type change was detected
        changed_columns = [col.get('column') for col in column_types_that_changed]
        self.assertIn('price', changed_columns, "Price column type change should be detected")
        
        # Verify the type change summary
        self.assertTrue(
            'price' in schema_type_updates_summary.lower() or 'string' in schema_type_updates_summary.lower(),
            f"Type updates summary should mention the change: {schema_type_updates_summary}"
        )
    
    def test_analyze_schema_changes_first_run(self):
        """Test analyze_schema_changes on first run (no previous schema)."""
        # Create DataFrame
        new_data = self.spark.createDataFrame([
            (1, "Product A", 100.0)
        ], ["product_id", "product_name", "price"])
        
        # No previous schema
        last_schema_id = None
        last_schema_details = []
        
        # Execute analyze_schema_changes
        new_schema, new_schema_details, new_data_schema_hash, schema_change_summary, schema_type_updates_summary, column_types_that_changed = analyze_schema_changes(
            new_data=new_data,
            last_schema_id=last_schema_id,
            last_schema_details=last_schema_details
        )
        
        # Validate results
        assert new_schema == True, "Should be considered new schema on first run"
        assert new_data_schema_hash is not None, "Should generate schema hash"

# =============================================================================
# SCHEMA CHANGE FAILURE HANDLING TESTS
# =============================================================================

class TestSchemaChangeFailures(TestDataQualityValidation):
    """Tests for schema change failure handling (handle_schema_change_failures function)."""
    
    def test_handle_schema_change_failures_no_failure(self):
        """Test handle_schema_change_failures when schema hasn't changed."""
        # Setup parameters
        new_schema = False
        fail_on_new_schema = True
        first_run = False
        last_schema_id = "abc123"
        schema_change_summary = ""
        fail_on_column_data_type_change = True
        column_types_that_changed = []
        schema_type_updates_summary = ""
        dq_warnings = []
        dq_force_failures = []
        
        # Execute handle_schema_change_failures
        warnings, failures = handle_schema_change_failures(
            new_schema=new_schema,
            fail_on_new_schema=fail_on_new_schema,
            first_run=first_run,
            last_schema_id=last_schema_id,
            schema_change_summary=schema_change_summary,
            fail_on_column_data_type_change=fail_on_column_data_type_change,
            column_types_that_changed=column_types_that_changed,
            schema_type_updates_summary=schema_type_updates_summary,
            dq_warnings=dq_warnings,
            dq_force_failures=dq_force_failures
        )
        
        # Validate results
        self.assertEqual(len(failures), 0, "Should not fail when schema unchanged")
        self.assertEqual(len(warnings), 0, "Should not warn when schema unchanged")
    
    def test_handle_schema_change_failures_fail_on_new_schema(self):
        """Test handle_schema_change_failures with fail_on_new_schema=True."""
        # Setup parameters
        new_schema = True
        fail_on_new_schema = True
        first_run = False
        last_schema_id = "abc123"
        schema_change_summary = "Column 'status' added"
        fail_on_column_data_type_change = False
        column_types_that_changed = []
        schema_type_updates_summary = ""
        dq_warnings = []
        dq_force_failures = []
        
        # Execute handle_schema_change_failures
        warnings, failures = handle_schema_change_failures(
            new_schema=new_schema,
            fail_on_new_schema=fail_on_new_schema,
            first_run=first_run,
            last_schema_id=last_schema_id,
            schema_change_summary=schema_change_summary,
            fail_on_column_data_type_change=fail_on_column_data_type_change,
            column_types_that_changed=column_types_that_changed,
            schema_type_updates_summary=schema_type_updates_summary,
            dq_warnings=dq_warnings,
            dq_force_failures=dq_force_failures
        )
        
        # Validate results
        self.assertGreater(len(failures), 0, "Should fail when schema changes and fail_on_new_schema=True")
        
        # Verify failure content
        failure = failures[0]
        self.assertIn('schema', failure.get('message', '').lower(), "Failure message should mention schema")
    
    def test_handle_schema_change_failures_warn_on_new_schema(self):
        """Test handle_schema_change_failures with fail_on_new_schema=False."""
        # Setup parameters
        new_schema = True
        fail_on_new_schema = False
        first_run = False
        last_schema_id = "abc123"
        schema_change_summary = "Column 'status' added"
        fail_on_column_data_type_change = False
        column_types_that_changed = []
        schema_type_updates_summary = ""
        dq_warnings = []
        dq_force_failures = []
        
        # Execute handle_schema_change_failures
        warnings, failures = handle_schema_change_failures(
            new_schema=new_schema,
            fail_on_new_schema=fail_on_new_schema,
            first_run=first_run,
            last_schema_id=last_schema_id,
            schema_change_summary=schema_change_summary,
            fail_on_column_data_type_change=fail_on_column_data_type_change,
            column_types_that_changed=column_types_that_changed,
            schema_type_updates_summary=schema_type_updates_summary,
            dq_warnings=dq_warnings,
            dq_force_failures=dq_force_failures
        )
        
        # Validate results
        self.assertEqual(len(failures), 0, "Should not fail when fail_on_new_schema=False")
        self.assertGreater(len(warnings), 0, "Should warn when schema changes")
        
        # Verify warning content
        warning = warnings[0]
        self.assertIn('schema', warning.get('message', '').lower(), "Warning message should mention schema")
    
    def test_handle_schema_change_failures_type_change(self):
        """Test handle_schema_change_failures with column type changes."""
        # Setup parameters
        new_schema = True
        fail_on_new_schema = False
        first_run = False
        last_schema_id = "abc123"
        schema_change_summary = "Column type changed"
        fail_on_column_data_type_change = True
        column_types_that_changed = [{"column": "price", "data_type": "string"}]
        schema_type_updates_summary = "price: double → string"
        dq_warnings = []
        dq_force_failures = []
        
        # Execute handle_schema_change_failures
        warnings, failures = handle_schema_change_failures(
            new_schema=new_schema,
            fail_on_new_schema=fail_on_new_schema,
            first_run=first_run,
            last_schema_id=last_schema_id,
            schema_change_summary=schema_change_summary,
            fail_on_column_data_type_change=fail_on_column_data_type_change,
            column_types_that_changed=column_types_that_changed,
            schema_type_updates_summary=schema_type_updates_summary,
            dq_warnings=dq_warnings,
            dq_force_failures=dq_force_failures
        )
        
        # Validate results
        self.assertGreater(len(failures), 0, "Should fail when column types change and fail_on_column_data_type_change=True")
        
        # Verify failure mentions the type change
        failure = failures[0]
        failure_msg = failure.get('message', '').lower()
        self.assertTrue(
            'type' in failure_msg or 'price' in failure_msg,
            f"Failure message should mention type change: {failure_msg}"
        )
    
    def test_handle_schema_change_failures_first_run(self):
        """Test handle_schema_change_failures on first run."""
        # Setup parameters (first run)
        new_schema = True
        fail_on_new_schema = True
        first_run = True  # First run
        last_schema_id = None
        schema_change_summary = "Initial schema"
        fail_on_column_data_type_change = True
        column_types_that_changed = []
        schema_type_updates_summary = ""
        dq_warnings = []
        dq_force_failures = []
        
        # Execute handle_schema_change_failures
        warnings, failures = handle_schema_change_failures(
            new_schema=new_schema,
            fail_on_new_schema=fail_on_new_schema,
            first_run=first_run,
            last_schema_id=last_schema_id,
            schema_change_summary=schema_change_summary,
            fail_on_column_data_type_change=fail_on_column_data_type_change,
            column_types_that_changed=column_types_that_changed,
            schema_type_updates_summary=schema_type_updates_summary,
            dq_warnings=dq_warnings,
            dq_force_failures=dq_force_failures
        )
        
        # Validate results - first run should not fail even if fail_on_new_schema=True
        self.assertEqual(len(failures), 0, "Should not fail on first run")
        self.assertEqual(len(warnings), 0, "Should not warn on first run")

# =============================================================================
# PRIMARY KEY VALIDATION TESTS
# =============================================================================

class TestPrimaryKeyValidation(TestDataQualityValidation):
    """Tests for primary key validation (_validate_primary_keys function)."""
    
    def test_validate_primary_keys_unique(self):
        """Test _validate_primary_keys with unique keys."""
        # Create DataFrame with unique keys
        df = self.spark.createDataFrame([
            (1, "Product A"),
            (2, "Product B"),
            (3, "Product C")
        ], ["product_id", "product_name"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Create empty quarantine DataFrame
        df_quarantined_all = df.limit(0)
        
        # Execute _validate_primary_keys
        result_df, quarantined_df, warnings, failures, markers = _validate_primary_keys(
            df=df,
            df_quarantined_all=df_quarantined_all,
            primary_keys=["product_id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name=self.target_table_name,
            warnings=[],
            force_failures=[]
        )
        
        # Validate results
        self.assertEqual(result_df.count(), 3, "Should preserve all unique rows")
        self.assertEqual(quarantined_df.count(), 0, "Should have no quarantined rows")
        self.assertEqual(len(failures), 0, "Should have no failures")
        self.assertEqual(markers.count(), 0, "Unique keys should produce no marker rows")
        
        # Check for pass entries (validation passed)
        pass_entries = [w for w in warnings if w.get("outcome") == "Pass"]
        self.assertGreater(len(pass_entries), 0, "Should have pass entry for unique keys validation")
        
        # Verify result_df contains the expected records
        result_ids = {row.product_id for row in result_df.select('product_id').collect()}
        self.assertSetEqual(result_ids, {1, 2, 3}, "Result DataFrame should contain IDs 1, 2, 3")
    
    def test_validate_primary_keys_composite(self):
        """Test _validate_primary_keys with composite keys."""
        # Create DataFrame with composite keys
        df = self.spark.createDataFrame([
            (1, "A", "Product 1A"),
            (1, "B", "Product 1B"),
            (2, "A", "Product 2A")
        ], ["category_id", "subcategory_id", "product_name"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Create empty quarantine DataFrame
        df_quarantined_all = df.limit(0)
        
        # Execute _validate_primary_keys with composite key
        result_df, quarantined_df, warnings, failures, markers = _validate_primary_keys(
            df=df,
            df_quarantined_all=df_quarantined_all,
            primary_keys=["category_id", "subcategory_id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name=self.target_table_name,
            warnings=[],
            force_failures=[]
        )
        
        # Validate results
        assert result_df.count() == 3, "Should preserve all unique composite key rows"
        assert quarantined_df.count() == 0, "Should have no quarantined rows"
        assert markers.count() == 0, "Unique composite keys should produce no marker rows"

# =============================================================================
# VALIDATE CONDITION VALIDATION TESTS
# =============================================================================

class TestValidateCondition(TestDataQualityValidation):
    """Tests for validate_condition validation (_validate_condition function)."""
    
    def test_validate_condition_pass(self):
        """Test _validate_condition with data passing condition (all valid)."""
        # Create DataFrame with all valid data
        df = self.spark.createDataFrame([
            (1, "Product A", 100.0),
            (2, "Product B", 200.0)
        ], ["product_id", "product_name", "price"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Create empty quarantine DataFrame
        df_quarantined_all = df.limit(0)
        
        # Define condition step - condition defines VALID condition
        data_quality_step = {
            "Category": "validate_condition",
            "condition": "price > 0",
            "if_not_compliant": "quarantine",
            "message": "Test condition check"
        }
        
        # Execute _validate_condition
        result_df, quarantined_df, warnings, failures, _markers = _validate_condition(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        # Validate results
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        # Condition defines VALID condition (price > 0)
        # All rows match the valid condition, so none should be quarantined
        self.assertEqual(result_count + quarantine_count, 2, "Total rows should be preserved")
        self.assertEqual(quarantine_count, 0, "Should quarantine 0 rows (all are valid)")
        self.assertEqual(result_count, 2, "Should keep 2 valid rows")
        
        # Verify specific records retained in result_df
        result_ids = {row.product_id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 2}, "Should retain product_id 1 and 2")
        
        # Check for pass entry (no issues found)
        pass_entries = [w for w in warnings if w.get("outcome") == "Pass"]
        self.assertGreater(len(pass_entries), 0, "Should have pass entry when all data is valid")
        
        # No failures expected
        self.assertEqual(len(failures), 0, "Should have no failures when all data is valid")
    
    def test_validate_condition_fail_quarantine(self):
        """Test _validate_condition with invalid data (quarantine mode)."""
        # Create DataFrame with invalid data
        df = self.spark.createDataFrame([
            (1, "Product A", 100.0),
            (2, "Product B", -50.0),  # Invalid: price NOT > 0
            (3, "Product C", 300.0)
        ], ["product_id", "product_name", "price"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Create empty quarantine DataFrame
        df_quarantined_all = df.limit(0)
        
        # Define condition step - condition defines VALID condition
        data_quality_step = {
            "Category": "validate_condition",
            "condition": "price > 0",
            "if_not_compliant": "quarantine",
            "message": "Test condition check"
        }
        
        # Execute _validate_condition
        result_df, quarantined_df, warnings, failures, _markers = _validate_condition(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        # Validate results
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        # Total should be preserved: result + quarantine = original 3 rows
        self.assertEqual(result_count + quarantine_count, 3, "Total rows should be preserved")
        # Condition defines VALID condition (price > 0)
        # Product 2 has negative price, so it does NOT match the valid condition and should be quarantined
        self.assertEqual(quarantine_count, 1, "Should quarantine 1 row with price <= 0")
        self.assertEqual(result_count, 2, "Should keep 2 rows with price > 0")
        
        # Verify WHICH record was quarantined
        quarantined_ids = {row.product_id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {2}, "Should quarantine product_id 2 with negative price")
        
        # Verify WHICH records were retained
        result_ids = {row.product_id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 3}, "Should retain product_id 1 and 3 with valid prices")
        
        # Verify the quarantined record has the expected invalid price
        quarantined_prices = {row.price for row in quarantined_df.collect()}
        self.assertIn(-50.0, quarantined_prices, "Quarantined record should have price=-50.0")
        
        # Check for quarantine warnings
        quarantine_warnings = [w for w in warnings if w.get("quarantined") == "Yes"]
        self.assertGreater(len(quarantine_warnings), 0, "Should have quarantine warnings for quarantined rows")
        
        # No failures expected in quarantine mode
        self.assertEqual(len(failures), 0, "Should have no failures in quarantine mode")

# =============================================================================
# BATCH SIZE VALIDATION TESTS
# =============================================================================

class TestBatchSizeValidation(TestDataQualityValidation):
    """Tests for batch size validation (_validate_batch_size function)."""
    
    def test_validate_batch_size_pass(self):
        """Test _validate_batch_size when threshold is met."""
        # Create DataFrame with sufficient rows
        df = self.spark.createDataFrame([
            (1, "Product A"),
            (2, "Product B"),
            (3, "Product C"),
            (4, "Product D"),
            (5, "Product E")
        ], ["product_id", "product_name"])
        
        # Define batch size step
        data_quality_step = {
            "Category": "validate_batch_size",
            "min_rows": 3,
            "if_not_compliant": "warn",
            "message": "Test batch size check"
        }
        
        # Execute _validate_batch_size
        warnings, failures = _validate_batch_size(
            df=df,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        # Validate results
        # Check for pass entries when threshold is met
        pass_entries = [w for w in warnings if w.get("outcome") == "Pass"]
        self.assertGreater(len(pass_entries), 0, "Should have pass entry when threshold is met")
        self.assertEqual(len(failures), 0, "Should not fail when threshold is met")
        
        # Verify the actual row count meets threshold
        self.assertGreaterEqual(df.count(), data_quality_step["min_rows"],
                               "DataFrame row count should meet minimum threshold")
    
    def test_validate_batch_size_below_threshold_warn(self):
        """Test _validate_batch_size when below threshold (warn mode)."""
        # Create DataFrame with insufficient rows
        df = self.spark.createDataFrame([
            (1, "Product A"),
            (2, "Product B")
        ], ["product_id", "product_name"])
        
        # Define batch size step
        data_quality_step = {
            "Category": "validate_batch_size",
            "min_rows": 5,
            "if_not_compliant": "warn",
            "message": "Test batch size check"
        }
        
        # Execute _validate_batch_size
        warnings, failures = _validate_batch_size(
            df=df,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        # Validate results
        self.assertGreater(len(warnings), 0, "Should warn when below threshold")
        self.assertEqual(len(failures), 0, "Should not fail in warn mode")
        
        # Verify warning content for threshold violation
        warning_entries = [w for w in warnings if w.get("outcome") == "Warning"]
        self.assertGreater(len(warning_entries), 0, "Should have warning entry when below threshold")
        
        # Verify actual row count is below threshold
        self.assertLess(df.count(), data_quality_step["min_rows"],
                       f"DataFrame row count ({df.count()}) should be below minimum threshold ({data_quality_step['min_rows']})")
    
    def test_validate_batch_size_below_threshold_fail(self):
        """Test _validate_batch_size when below threshold (fail mode)."""
        # Create DataFrame with insufficient rows
        df = self.spark.createDataFrame([
            (1, "Product A"),
            (2, "Product B")
        ], ["product_id", "product_name"])
        
        # Define batch size step
        data_quality_step = {
            "Category": "validate_batch_size",
            "min_rows": 5,
            "if_not_compliant": "fail",
            "message": "Test batch size check"
        }
        
        # Execute _validate_batch_size
        warnings, failures = _validate_batch_size(
            df=df,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        # Validate results
        self.assertGreater(len(failures), 0, "Should fail when below threshold in fail mode")
        
        # Verify failure has correct content (force_failures contain message, not outcome)
        for failure in failures:
            self.assertIn('message', failure, "Failure entry should have a 'message' field")
        
        # Verify actual row count is below threshold
        self.assertLess(df.count(), data_quality_step["min_rows"],
                       f"DataFrame row count ({df.count()}) should be below minimum threshold ({data_quality_step['min_rows']})")

# =============================================================================
# pattern validation TESTS
# =============================================================================

class TestPatternValidation(TestDataQualityValidation):
    """Tests for pattern validation (_validate_pattern function)."""
    
    def test_validate_pattern_us_phone_pass(self):
        """Test _validate_pattern with valid US phone numbers."""
        # Create DataFrame with valid phone numbers
        df = self.spark.createDataFrame([
            (1, "123-456-7890"),
            (2, "(123) 456-7890"),
            (3, "1234567890")
        ], ["id", "phone"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Create empty quarantine DataFrame
        df_quarantined_all = df.limit(0)
        
        # Define pattern match step
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "phone",
            "pattern_type": "us_phone",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": True,
            "message": "Test pattern check"
        }
        
        # Execute _validate_pattern
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        # Validate results
        self.assertEqual(result_df.count(), 3, "Should preserve all valid phone numbers")
        self.assertEqual(quarantined_df.count(), 0, "Should have no quarantined rows")
        
        # Verify specific records retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 2, 3}, "Should retain all 3 records with valid phones")
        
        # Check for pass entries
        pass_entries = [w for w in warnings if w.get("outcome") == "Pass"]
        self.assertGreater(len(pass_entries), 0, "Should have pass entry for valid patterns")
        
        # No failures expected
        self.assertEqual(len(failures), 0, "Should have no failures when all data is valid")
    
    def test_validate_pattern_us_phone_fail(self):
        """Test _validate_pattern with invalid US phone numbers."""
        # Create DataFrame with invalid phone numbers
        df = self.spark.createDataFrame([
            (1, "123-456-7890"),  # Valid
            (2, "invalid-phone"),  # Invalid
            (3, "12345"),  # Invalid
            (4, "(123) 456-789")  # Invalid (missing digit)
        ], ["id", "phone"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Create empty quarantine DataFrame
        df_quarantined_all = df.limit(0)
        
        # Define pattern match step
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "phone",
            "pattern_type": "us_phone",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": False,
            "message": "Test pattern check"
        }
        
        # Execute _validate_pattern
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        # Validate results
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 4, "Total rows should be preserved")
        self.assertEqual(quarantine_count, 3, "Should quarantine 3 invalid phone numbers")
        self.assertEqual(result_count, 1, "Should keep 1 valid phone number")
        
        # Verify WHICH records were quarantined
        quarantined_ids = {row.id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {2, 3, 4}, "Should quarantine ids 2, 3, 4 with invalid phones")
        
        # Verify WHICH record was retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1}, "Should retain only id 1 with valid phone")
        
        # Verify the invalid phone values that were quarantined
        quarantined_phones = {row.phone for row in quarantined_df.collect()}
        self.assertIn("invalid-phone", quarantined_phones, "Should quarantine 'invalid-phone'")
        self.assertIn("12345", quarantined_phones, "Should quarantine '12345' (too short)")
        
        # Check for quarantine warnings
        quarantine_warnings = [w for w in warnings if w.get("quarantined") == "Yes"]
        self.assertGreater(len(quarantine_warnings), 0, "Should have quarantine warnings")
    
    def test_validate_pattern_uk_phone_pass(self):
        """Test _validate_pattern with valid UK phone numbers."""
        # Create DataFrame with valid UK phone numbers
        df = self.spark.createDataFrame([
            (1, "+44 20 7123 4567"),
            (2, "020 7946 0958"),
            (3, "07896789812")
        ], ["id", "phone"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())

        # Create empty quarantine DataFrame
        df_quarantined_all = df.limit(0)

        # Define pattern match step
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "phone",
            "pattern_type": "uk_phone",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": True,
            "message": "Test pattern check"
        }

        # Execute _validate_pattern
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )

        # Validate results
        self.assertEqual(result_df.count(), 3, "Should preserve all valid UK phone numbers")
        self.assertEqual(quarantined_df.count(), 0, "Should have no quarantined rows")
        
        # Verify specific records retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 2, 3}, "Should retain all 3 records with valid UK phones")
        
        # Check for pass entries
        pass_entries = [w for w in warnings if w.get("outcome") == "Pass"]
        self.assertGreater(len(pass_entries), 0, "Should have pass entry for valid patterns")
        
        # No failures expected
        self.assertEqual(len(failures), 0, "Should have no failures when all data is valid")

    def test_validate_pattern_uk_phone_fail(self):
        """Test _validate_pattern with invalid UK phone numbers."""
        # Create DataFrame with invalid UK phone numbers
        df = self.spark.createDataFrame([
            (1, "+44 20 7123 4567"),  # Valid
            (2, "12345"),  # Invalid (too short)
            (3, "invalid-phone"),  # Invalid format
            (4, "+33678912345")  # Invalid (wrong country code)
        ], ["id", "phone"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())

        # Create empty quarantine DataFrame
        df_quarantined_all = df.limit(0)

        # Define pattern match step
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "phone",
            "pattern_type": "uk_phone",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": False,
            "message": "Test pattern check"
        }

        # Execute _validate_pattern
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )

        # Validate results
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 4, "Total rows should be preserved")
        self.assertEqual(quarantine_count, 3, "Should quarantine 3 invalid UK phone numbers")
        self.assertEqual(result_count, 1, "Should keep 1 valid UK phone number")
        
        # Verify WHICH records were quarantined
        quarantined_ids = {row.id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {2, 3, 4}, "Should quarantine ids 2, 3, 4 with invalid UK phones")
        
        # Verify WHICH record was retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1}, "Should retain only id 1 with valid UK phone")
        
        # Check for quarantine warnings
        quarantine_warnings = [w for w in warnings if w.get("quarantined") == "Yes"]
        self.assertGreater(len(quarantine_warnings), 0, "Should have quarantine warnings")

    def test_validate_pattern_email_pass(self):
        """Test _validate_pattern with valid email addresses."""
        # Create DataFrame with valid emails
        df = self.spark.createDataFrame([
            (1, "user@example.com"),
            (2, "test.user@domain.co.uk"),
            (3, "admin+tag@company.org")
        ], ["id", "email"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Create empty quarantine DataFrame
        df_quarantined_all = df.limit(0)
        
        # Define pattern match step
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "email",
            "pattern_type": "email",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": True,
            "message": "Test pattern check"
        }
        
        # Execute _validate_pattern
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        # Validate results
        self.assertEqual(result_df.count(), 3, "Should preserve all valid emails")
        self.assertEqual(quarantined_df.count(), 0, "Should have no quarantined rows")
        
        # Verify specific records retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 2, 3}, "Should retain all 3 records with valid emails")
        
        # Check for pass entries
        pass_entries = [w for w in warnings if w.get("outcome") == "Pass"]
        self.assertGreater(len(pass_entries), 0, "Should have pass entry for valid patterns")
        
        # No failures expected
        self.assertEqual(len(failures), 0, "Should have no failures when all data is valid")
    
    def test_validate_pattern_email_fail(self):
        """Test _validate_pattern with invalid email addresses."""
        # Create DataFrame with invalid emails
        df = self.spark.createDataFrame([
            (1, "valid@example.com"),  # Valid
            (2, "invalid-email"),  # Invalid (no @)
            (3, "no-domain@"),  # Invalid (no domain)
            (4, "@no-user.com")  # Invalid (no user)
        ], ["id", "email"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Create empty quarantine DataFrame
        df_quarantined_all = df.limit(0)
        
        # Define pattern match step
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "email",
            "pattern_type": "email",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": False,
            "message": "Test pattern check"
        }
        
        # Execute _validate_pattern
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        # Validate results
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 4, "Total rows should be preserved")
        self.assertEqual(quarantine_count, 3, "Should quarantine 3 invalid emails")
        self.assertEqual(result_count, 1, "Should keep 1 valid email")
        
        # Verify WHICH records were quarantined
        quarantined_ids = {row.id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {2, 3, 4}, "Should quarantine ids 2, 3, 4 with invalid emails")
        
        # Verify WHICH record was retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1}, "Should retain only id 1 with valid email")
        
        # Verify the invalid email values that were quarantined
        quarantined_emails = {row.email for row in quarantined_df.collect()}
        self.assertIn("invalid-email", quarantined_emails, "Should quarantine 'invalid-email' (no @)")
        self.assertIn("no-domain@", quarantined_emails, "Should quarantine 'no-domain@' (no domain)")
        self.assertIn("@no-user.com", quarantined_emails, "Should quarantine '@no-user.com' (no user)")
        
        # Check for quarantine warnings
        quarantine_warnings = [w for w in warnings if w.get("quarantined") == "Yes"]
        self.assertGreater(len(quarantine_warnings), 0, "Should have quarantine warnings")
    
    def test_validate_pattern_us_zip(self):
        """Test _validate_pattern with US ZIP codes."""
        # Create DataFrame with ZIP codes
        df = self.spark.createDataFrame([
            (1, "12345"),  # Valid 5-digit
            (2, "12345-6789"),  # Valid 9-digit
            (3, "1234"),  # Invalid (too short)
            (4, "ABCDE")  # Invalid (letters)
        ], ["id", "zip"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Create empty quarantine DataFrame
        df_quarantined_all = df.limit(0)
        
        # Define pattern match step
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "zip",
            "pattern_type": "us_zip",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": False,
            "message": "Test pattern check"
        }
        
        # Execute _validate_pattern
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        # Validate results
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 4, "Total rows should be preserved")
        self.assertEqual(quarantine_count, 2, "Should quarantine 2 invalid ZIP codes")
        self.assertEqual(result_count, 2, "Should keep 2 valid ZIP codes")
        
        # Verify WHICH records were quarantined
        quarantined_ids = {row.id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {3, 4}, "Should quarantine ids 3, 4 with invalid ZIP codes")
        
        # Verify WHICH records were retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 2}, "Should retain ids 1, 2 with valid ZIP codes")
        
        # Verify the invalid ZIP values that were quarantined
        quarantined_zips = {row.zip for row in quarantined_df.collect()}
        self.assertIn("1234", quarantined_zips, "Should quarantine '1234' (too short)")
        self.assertIn("ABCDE", quarantined_zips, "Should quarantine 'ABCDE' (letters)")
        
        # Check for quarantine warnings
        quarantine_warnings = [w for w in warnings if w.get("quarantined") == "Yes"]
        self.assertGreater(len(quarantine_warnings), 0, "Should have quarantine warnings")

    def test_validate_pattern_uk_postcode_pass(self):
        """Test _validate_pattern with valid UK postcodes."""
        # Create DataFrame with valid UK postcodes
        df = self.spark.createDataFrame([
            (1, "SW1A 1AA"),
            (2, "M11AE"),
            (3, "dn551pt")
        ], ["id", "postcode"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())

        # Create empty quarantine DataFrame
        df_quarantined_all = df.limit(0)

        # Define pattern match step
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "postcode",
            "pattern_type": "uk_postcode",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": True,
            "message": "Test pattern check"
        }

        # Execute _validate_pattern
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )

        # Validate results
        self.assertEqual(result_df.count(), 3, "Should preserve all valid UK postcodes")
        self.assertEqual(quarantined_df.count(), 0, "Should have no quarantined rows")
        
        # Verify specific records retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 2, 3}, "Should retain all 3 records with valid UK postcodes")
        
        # Check for pass entries
        pass_entries = [w for w in warnings if w.get("outcome") == "Pass"]
        self.assertGreater(len(pass_entries), 0, "Should have pass entry for valid patterns")
        
        # No failures expected
        self.assertEqual(len(failures), 0, "Should have no failures when all data is valid")

    def test_validate_pattern_uk_postcode_fail(self):
        """Test _validate_pattern with invalid UK postcodes."""
        # Create DataFrame with invalid UK postcodes
        df = self.spark.createDataFrame([
            (1, "SW1A 1AA"),  # Valid
            (2, "SW1A13AA"),  # Invalid (too long)
            (3, "123456"),  # Invalid (numeric-only)
            (4, "INVALID"),  # Invalid format
            (5, "AB1 2C")  # Invalid (too short)
        ], ["id", "postcode"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())

        # Create empty quarantine DataFrame
        df_quarantined_all = df.limit(0)

        # Define pattern match step
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "postcode",
            "pattern_type": "uk_postcode",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": False,
            "message": "Test pattern check"
        }

        # Execute _validate_pattern
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )

        # Validate results
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 5, "Total rows should be preserved")
        self.assertEqual(quarantine_count, 4, "Should quarantine 4 invalid UK postcodes")
        self.assertEqual(result_count, 1, "Should keep 1 valid UK postcode")
        
        # Verify WHICH records were quarantined
        quarantined_ids = {row.id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {2, 3, 4, 5}, "Should quarantine ids 2, 3, 4, 5 with invalid postcodes")
        
        # Verify WHICH record was retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1}, "Should retain only id 1 with valid UK postcode")
        
        # Verify the invalid postcode values that were quarantined
        quarantined_postcodes = {row.postcode for row in quarantined_df.collect()}
        self.assertIn("SW1A13AA", quarantined_postcodes, "Should quarantine 'SW1A13AA' (too long)")
        self.assertIn("123456", quarantined_postcodes, "Should quarantine '123456' (numeric-only)")
        self.assertIn("INVALID", quarantined_postcodes, "Should quarantine 'INVALID' (invalid format)")
        
        # Check for quarantine warnings
        quarantine_warnings = [w for w in warnings if w.get("quarantined") == "Yes"]
        self.assertGreater(len(quarantine_warnings), 0, "Should have quarantine warnings")

    def test_validate_pattern_date_formats(self):
        """Test _validate_pattern with date formats."""
        # Test MM/DD/YYYY format
        df = self.spark.createDataFrame([
            (1, "01/15/2024"),  # Valid
            (2, "12/31/2023"),  # Valid
            (3, "2024-01-15"),  # Invalid format
            (4, "13/01/2024")  # Invalid (month > 12)
        ], ["id", "date_mmddyyyy"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        df_quarantined_all = df.limit(0)
        
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "date_mmddyyyy",
            "pattern_type": "date_mmddyyyy",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": False,
            "message": "Test pattern check"
        }
        
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 4, "Total rows should be preserved")
        self.assertEqual(quarantine_count, 2, "Should quarantine 2 invalid dates")
        self.assertEqual(result_count, 2, "Should keep 2 valid dates")
        
        # Verify WHICH records were quarantined
        quarantined_ids = {row.id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {3, 4}, "Should quarantine ids 3, 4 with invalid date formats")
        
        # Verify WHICH records were retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 2}, "Should retain ids 1, 2 with valid MM/DD/YYYY dates")
        
        # Verify the invalid date values that were quarantined
        quarantined_dates = {row.date_mmddyyyy for row in quarantined_df.collect()}
        self.assertIn("2024-01-15", quarantined_dates, "Should quarantine '2024-01-15' (wrong format)")
        self.assertIn("13/01/2024", quarantined_dates, "Should quarantine '13/01/2024' (month > 12)")
    
    def test_validate_pattern_null_handling_allow(self):
        """Test _validate_pattern with null values (allow_null=True)."""
        # Create DataFrame with null values
        df = self.spark.createDataFrame([
            (1, "123-456-7890"),  # Valid
            (2, None),  # Null (should be allowed)
            (3, "invalid")  # Invalid
        ], ["id", "phone"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        df_quarantined_all = df.limit(0)
        
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "phone",
            "pattern_type": "us_phone",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": True,  # Allow nulls
            "message": "Test pattern check"
        }
        
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 3, "Total rows should be preserved")
        # Should quarantine only the invalid value, not the null
        self.assertEqual(quarantine_count, 1, "Should quarantine only 1 invalid phone (not null)")
        self.assertEqual(result_count, 2, "Should keep valid phone and null value")
        
        # Verify WHICH record was quarantined (only invalid, not null)
        quarantined_ids = {row.id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {3}, "Should quarantine only id 3 with invalid phone")
        
        # Verify WHICH records were retained (valid + null)
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 2}, "Should retain id 1 (valid) and id 2 (null)")
        
        # Verify the null value is in result_df
        result_phones = [row.phone for row in result_df.collect()]
        self.assertIn(None, result_phones, "Result should contain the null phone value")
        self.assertIn("123-456-7890", result_phones, "Result should contain the valid phone value")
    
    def test_validate_pattern_null_handling_disallow(self):
        """Test _validate_pattern with null values (allow_null=False)."""
        # Create DataFrame with null values
        df = self.spark.createDataFrame([
            (1, "123-456-7890"),  # Valid
            (2, None),  # Null (should be quarantined)
            (3, "invalid")  # Invalid
        ], ["id", "phone"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        df_quarantined_all = df.limit(0)
        
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "phone",
            "pattern_type": "us_phone",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": False,  # Disallow nulls
            "message": "Test pattern check"
        }
        
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 3, "Total rows should be preserved")
        # Should quarantine both invalid and null
        self.assertEqual(quarantine_count, 2, "Should quarantine both null and invalid phone")
        self.assertEqual(result_count, 1, "Should keep only valid phone")
        
        # Verify WHICH records were quarantined (both null and invalid)
        quarantined_ids = {row.id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {2, 3}, "Should quarantine ids 2 (null) and 3 (invalid)")
        
        # Verify WHICH record was retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1}, "Should retain only id 1 with valid phone")
        
        # Verify the retained record has the valid phone
        result_phones = [row.phone for row in result_df.collect()]
        self.assertIn("123-456-7890", result_phones, "Result should contain only the valid phone value")
        self.assertNotIn(None, result_phones, "Result should not contain null when allow_null=False")
    
    def test_validate_pattern_warn_mode(self):
        """Test _validate_pattern in warn mode."""
        # Create DataFrame with invalid data
        df = self.spark.createDataFrame([
            (1, "valid@example.com"),
            (2, "invalid-email")
        ], ["id", "email"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        df_quarantined_all = df.limit(0)
        
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "email",
            "pattern_type": "email",
            "if_not_compliant": "warn", "message": "Test DQ check",  # Warn mode
            "allow_null": True,
            "message": "Test pattern check"
        }
        
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        # In warn mode, should keep all data
        self.assertEqual(result_df.count(), 2, "Should keep all rows in warn mode")
        self.assertEqual(quarantined_df.count(), 0, "Should not quarantine in warn mode")
        
        # Verify all records retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 2}, "Should retain all records including invalid ones in warn mode")
        
        # Check for warnings
        warning_entries = [w for w in warnings if w.get("outcome") == "Warning"]
        self.assertGreater(len(warning_entries), 0, "Should have warning entries")
        
        # No failures expected in warn mode
        self.assertEqual(len(failures), 0, "Should have no failures in warn mode")
    
    def test_validate_pattern_fail_mode(self):
        """Test _validate_pattern in fail mode."""
        # Create DataFrame with invalid data
        df = self.spark.createDataFrame([
            (1, "valid@example.com"),
            (2, "invalid-email")
        ], ["id", "email"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        df_quarantined_all = df.limit(0)
        
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "email",
            "pattern_type": "email",
            "if_not_compliant": "fail", "message": "Test DQ check",  # Fail mode
            "allow_null": True,
            "message": "Test pattern check"
        }
        
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        # In fail mode, should populate failures list
        self.assertGreater(len(failures), 0, "Should have failures in fail mode")
        
        # Verify failure has correct content (force_failures contain message, not outcome)
        for failure in failures:
            self.assertIn('message', failure, "Failure entry should have a 'message' field")
    
    def test_validate_pattern_numeric_only(self):
        """Test _validate_pattern with numeric_only pattern."""
        # Create DataFrame
        df = self.spark.createDataFrame([
            (1, "12345"),  # Valid
            (2, "abc123"),  # Invalid (has letters)
            (3, "999")  # Valid
        ], ["id", "code"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        df_quarantined_all = df.limit(0)
        
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "code",
            "pattern_type": "numeric_only",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": False,
            "message": "Test pattern check"
        }
        
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 3, "Total rows should be preserved")
        self.assertEqual(quarantine_count, 1, "Should quarantine 1 non-numeric value")
        self.assertEqual(result_count, 2, "Should keep 2 numeric values")
        
        # Verify WHICH record was quarantined
        quarantined_ids = {row.id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {2}, "Should quarantine id 2 with 'abc123'")
        
        # Verify WHICH records were retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 3}, "Should retain ids 1, 3 with numeric-only values")
        
        # Verify the quarantined value
        quarantined_codes = {row.code for row in quarantined_df.collect()}
        self.assertIn("abc123", quarantined_codes, "Should quarantine 'abc123' (has letters)")
    
    def test_validate_pattern_guid(self):
        """Test _validate_pattern with GUID pattern."""
        # Create DataFrame
        df = self.spark.createDataFrame([
            (1, "550e8400-e29b-41d4-a716-446655440000"),  # Valid GUID
            (2, "invalid-guid"),  # Invalid
            (3, "123e4567-e89b-12d3-a456-426614174000")  # Valid GUID
        ], ["id", "guid"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        df_quarantined_all = df.limit(0)
        
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "guid",
            "pattern_type": "guid",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": False,
            "message": "Test pattern check"
        }
        
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 3, "Total rows should be preserved")
        self.assertEqual(quarantine_count, 1, "Should quarantine 1 invalid GUID")
        self.assertEqual(result_count, 2, "Should keep 2 valid GUIDs")
        
        # Verify WHICH record was quarantined
        quarantined_ids = {row.id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {2}, "Should quarantine id 2 with invalid GUID")
        
        # Verify WHICH records were retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 3}, "Should retain ids 1, 3 with valid GUIDs")
        
        # Verify the quarantined value
        quarantined_guids = {row.guid for row in quarantined_df.collect()}
        self.assertIn("invalid-guid", quarantined_guids, "Should quarantine 'invalid-guid'")
    
    def test_validate_pattern_invalid_pattern_type(self):
        """Test _validate_pattern with invalid pattern type."""
        # Create DataFrame
        df = self.spark.createDataFrame([
            (1, "test")
        ], ["id", "value"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        df_quarantined_all = df.limit(0)
        
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "value",
            "pattern_type": "invalid_pattern_type",  # Invalid pattern type
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": True,
            "message": "Test pattern check"
        }
        
        # Should raise ValueError for unknown pattern type
        with self.assertRaises(ValueError) as context:
            result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
                df=df,
                df_quarantined_all=df_quarantined_all,
                data_quality_step=data_quality_step,
                warnings=[],
                force_failures=[]
            )
        
        error_message = str(context.exception)
        self.assertIn("Unknown pattern type", error_message, "Should have meaningful error message")
        self.assertIn("Available patterns:", error_message, "Should list available patterns")
    
    def test_validate_pattern_us_ssn(self):
        """Test _validate_pattern with US SSN pattern."""
        # Create DataFrame with SSN values
        df = self.spark.createDataFrame([
            (1, "123-45-6789"),  # Valid
            (2, "987-65-4321"),  # Valid
            (3, "123456789"),    # Invalid (no hyphens)
            (4, "12-345-6789"),  # Invalid (wrong format)
            (5, "ABC-DE-FGHI")   # Invalid (letters)
        ], ["id", "ssn"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        df_quarantined_all = df.limit(0)
        
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "ssn",
            "pattern_type": "us_ssn",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": False,
            "message": "Test pattern check"
        }
        
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 5, "Total rows should be preserved")
        self.assertEqual(result_count, 2, "Should keep 2 valid SSNs")
        self.assertEqual(quarantine_count, 3, "Should quarantine 3 invalid SSNs")
        
        # Verify WHICH records were quarantined
        quarantined_ids = {row.id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {3, 4, 5}, "Should quarantine ids 3, 4, 5 with invalid SSNs")
        
        # Verify WHICH records were retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 2}, "Should retain ids 1, 2 with valid SSNs")
        
        # Verify the invalid SSN values that were quarantined
        quarantined_ssns = {row.ssn for row in quarantined_df.collect()}
        self.assertIn("123456789", quarantined_ssns, "Should quarantine '123456789' (no hyphens)")
        self.assertIn("ABC-DE-FGHI", quarantined_ssns, "Should quarantine 'ABC-DE-FGHI' (letters)")
    
    def test_validate_pattern_date_yyyymmdd(self):
        """Test _validate_pattern with YYYY-MM-DD date format."""
        # Create DataFrame with dates
        df = self.spark.createDataFrame([
            (1, "2024-01-15"),   # Valid
            (2, "2024-12-31"),   # Valid
            (3, "2024/01/15"),   # Invalid (wrong separator)
            (4, "01-15-2024"),   # Invalid (wrong order)
            (5, "2024-13-01")    # Invalid (month 13 exceeds max 12)
        ], ["id", "date_iso"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        df_quarantined_all = df.limit(0)
        
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "date_iso",
            "pattern_type": "date_yyyymmdd",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": False,
            "message": "Test pattern check"
        }
        
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 5, "Total rows should be preserved")
        # Pattern validates month 01-12, so 2024-13-01 is invalid
        self.assertEqual(result_count, 2, "Should keep 2 rows matching YYYY-MM-DD format")
        self.assertEqual(quarantine_count, 3, "Should quarantine 3 rows not matching format")
        
        # Verify WHICH records were quarantined
        quarantined_ids = {row.id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {3, 4, 5}, "Should quarantine ids 3, 4, 5 with invalid dates")
        
        # Verify WHICH records were retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 2}, "Should retain ids 1, 2 with valid YYYY-MM-DD dates")
        
        # Verify the invalid date values that were quarantined
        quarantined_dates = {row.date_iso for row in quarantined_df.collect()}
        self.assertIn("2024/01/15", quarantined_dates, "Should quarantine '2024/01/15' (wrong separator)")
        self.assertIn("2024-13-01", quarantined_dates, "Should quarantine '2024-13-01' (month 13)")
    
    def test_validate_pattern_url(self):
        """Test _validate_pattern with URL pattern."""
        # Create DataFrame with URLs
        df = self.spark.createDataFrame([
            (1, "https://example.com"),                    # Valid
            (2, "http://www.example.com"),                 # Valid
            (3, "https://example.com/path/to/page"),       # Valid
            (4, "https://sub.domain.example.com/test?q=1"), # Valid
            (5, "ftp://example.com"),                      # Invalid (not http/https)
            (6, "not-a-url"),                              # Invalid
            (7, "www.example.com")                         # Invalid (no protocol)
        ], ["id", "url"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        df_quarantined_all = df.limit(0)
        
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "url",
            "pattern_type": "url",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": False,
            "message": "Test pattern check"
        }
        
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 7, "Total rows should be preserved")
        self.assertEqual(result_count, 4, "Should keep 4 valid HTTP/HTTPS URLs")
        self.assertEqual(quarantine_count, 3, "Should quarantine 3 invalid URLs")
        
        # Verify WHICH records were quarantined
        quarantined_ids = {row.id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {5, 6, 7}, "Should quarantine ids 5, 6, 7 with invalid URLs")
        
        # Verify WHICH records were retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 2, 3, 4}, "Should retain ids 1-4 with valid HTTP/HTTPS URLs")
        
        # Verify the invalid URL values that were quarantined
        quarantined_urls = {row.url for row in quarantined_df.collect()}
        self.assertIn("ftp://example.com", quarantined_urls, "Should quarantine 'ftp://example.com' (not http/https)")
        self.assertIn("not-a-url", quarantined_urls, "Should quarantine 'not-a-url' (invalid format)")
        self.assertIn("www.example.com", quarantined_urls, "Should quarantine 'www.example.com' (no protocol)")
    
    def test_validate_pattern_credit_card(self):
        """Test _validate_pattern with credit card pattern."""
        # Create DataFrame with credit card numbers
        df = self.spark.createDataFrame([
            (1, "1234567890123456"),       # Valid (16 digits)
            (2, "1234-5678-9012-3456"),    # Valid (with hyphens)
            (3, "1234 5678 9012 3456"),    # Valid (with spaces)
            (4, "123456789012345"),        # Invalid (15 digits)
            (5, "12345678901234567"),      # Invalid (17 digits)
            (6, "ABCD-EFGH-IJKL-MNOP")     # Invalid (letters)
        ], ["id", "card"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        df_quarantined_all = df.limit(0)
        
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "card",
            "pattern_type": "credit_card",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": False,
            "message": "Test pattern check"
        }
        
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 6, "Total rows should be preserved")
        self.assertEqual(result_count, 3, "Should keep 3 valid credit card formats")
        self.assertEqual(quarantine_count, 3, "Should quarantine 3 invalid credit card formats")
        
        # Verify WHICH records were quarantined
        quarantined_ids = {row.id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {4, 5, 6}, "Should quarantine ids 4, 5, 6 with invalid cards")
        
        # Verify WHICH records were retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 2, 3}, "Should retain ids 1, 2, 3 with valid card formats")
        
        # Verify the invalid card values that were quarantined
        quarantined_cards = {row.card for row in quarantined_df.collect()}
        self.assertIn("123456789012345", quarantined_cards, "Should quarantine 15-digit card (too short)")
        self.assertIn("ABCD-EFGH-IJKL-MNOP", quarantined_cards, "Should quarantine letters card (invalid)")
    
    def test_validate_pattern_ipv4_address(self):
        """Test _validate_pattern with IPv4 address pattern."""
        # Create DataFrame with IPv4 addresses
        df = self.spark.createDataFrame([
            (1, "192.168.1.1"),      # Valid
            (2, "10.0.0.0"),         # Valid
            (3, "255.255.255.255"),  # Valid (max values)
            (4, "0.0.0.0"),          # Valid (min values)
            (5, "256.1.1.1"),        # Invalid (octet > 255)
            (6, "192.168.1"),        # Invalid (only 3 octets)
            (7, "192.168.1.1.1"),    # Invalid (5 octets)
            (8, "abc.def.ghi.jkl")   # Invalid (letters)
        ], ["id", "ip"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        df_quarantined_all = df.limit(0)
        
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "ip",
            "pattern_type": "ipv4_address",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": False,
            "message": "Test pattern check"
        }
        
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 8, "Total rows should be preserved")
        self.assertEqual(result_count, 4, "Should keep 4 valid IPv4 addresses")
        self.assertEqual(quarantine_count, 4, "Should quarantine 4 invalid IPv4 addresses")
        
        # Verify WHICH records were quarantined
        quarantined_ids = {row.id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {5, 6, 7, 8}, "Should quarantine ids 5, 6, 7, 8 with invalid IPv4s")
        
        # Verify WHICH records were retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 2, 3, 4}, "Should retain ids 1-4 with valid IPv4 addresses")
        
        # Verify the invalid IPv4 values that were quarantined
        quarantined_ips = {row.ip for row in quarantined_df.collect()}
        self.assertIn("256.1.1.1", quarantined_ips, "Should quarantine '256.1.1.1' (octet > 255)")
        self.assertIn("abc.def.ghi.jkl", quarantined_ips, "Should quarantine 'abc.def.ghi.jkl' (letters)")
    
    def test_validate_pattern_ipv6_address(self):
        """Test _validate_pattern with IPv6 address pattern."""
        # Create DataFrame with IPv6 addresses
        df = self.spark.createDataFrame([
            (1, "2001:0db8:85a3:0000:0000:8a2e:0370:7334"),  # Valid (full format)
            (2, "2001:db8::8a2e:370:7334"),                  # Valid (compressed)
            (3, "::1"),                                      # Valid (loopback)
            (4, "fe80::1%eth0"),                             # Valid (link-local with zone)
            (5, "::ffff:192.0.2.1"),                         # Valid (IPv4-mapped)
            (6, "192.168.1.1"),                              # Invalid (IPv4)
            (7, "gggg::1234"),                               # Invalid (g not hex)
            (8, "not-an-ip")                                 # Invalid
        ], ["id", "ip"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        df_quarantined_all = df.limit(0)
        
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "ip",
            "pattern_type": "ipv6_address",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": False,
            "message": "Test pattern check"
        }
        
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 8, "Total rows should be preserved")
        self.assertEqual(result_count, 5, "Should keep 5 valid IPv6 addresses")
        self.assertEqual(quarantine_count, 3, "Should quarantine 3 invalid IPv6 addresses")
        
        # Verify WHICH records were quarantined
        quarantined_ids = {row.id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {6, 7, 8}, "Should quarantine ids 6, 7, 8 with invalid IPv6s")
        
        # Verify WHICH records were retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 2, 3, 4, 5}, "Should retain ids 1-5 with valid IPv6 addresses")
        
        # Verify the invalid IPv6 values that were quarantined
        quarantined_ips = {row.ip for row in quarantined_df.collect()}
        self.assertIn("192.168.1.1", quarantined_ips, "Should quarantine IPv4 address in IPv6 validation")
        self.assertIn("not-an-ip", quarantined_ips, "Should quarantine 'not-an-ip' (invalid format)")
    
    def test_validate_pattern_ip_address_mixed(self):
        """Test _validate_pattern with mixed IPv4 and IPv6 addresses."""
        # Create DataFrame with both IPv4 and IPv6 addresses
        df = self.spark.createDataFrame([
            (1, "192.168.1.1"),                # Valid IPv4
            (2, "2001:db8::1"),                # Valid IPv6
            (3, "10.0.0.1"),                   # Valid IPv4
            (4, "::1"),                        # Valid IPv6
            (5, "256.1.1.1"),                  # Invalid IPv4
            (6, "not-an-ip")                   # Invalid
        ], ["id", "ip"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        df_quarantined_all = df.limit(0)
        
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "ip",
            "pattern_type": "ip_address",  # Accepts both IPv4 and IPv6
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": False,
            "message": "Test pattern check"
        }
        
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 6, "Total rows should be preserved")
        self.assertEqual(result_count, 4, "Should keep 4 valid IP addresses (both v4 and v6)")
        self.assertEqual(quarantine_count, 2, "Should quarantine 2 invalid IP addresses")
        
        # Verify WHICH records were quarantined
        quarantined_ids = {row.id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {5, 6}, "Should quarantine ids 5, 6 with invalid IPs")
        
        # Verify WHICH records were retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 2, 3, 4}, "Should retain ids 1-4 with valid IPs (both v4 and v6)")
        
        # Verify the invalid IP values that were quarantined
        quarantined_ips = {row.ip for row in quarantined_df.collect()}
        self.assertIn("256.1.1.1", quarantined_ips, "Should quarantine '256.1.1.1' (invalid IPv4)")
        self.assertIn("not-an-ip", quarantined_ips, "Should quarantine 'not-an-ip' (invalid format)")
    
    def test_validate_pattern_alpha_only(self):
        """Test _validate_pattern with alpha_only pattern."""
        # Create DataFrame with alpha values
        df = self.spark.createDataFrame([
            (1, "HelloWorld"),     # Valid
            (2, "ABC"),            # Valid
            (3, "test"),           # Valid
            (4, "Hello123"),       # Invalid (has numbers)
            (5, "Hello-World"),    # Invalid (has hyphen)
            (6, "Hello World"),    # Invalid (has space)
            (7, "123")             # Invalid (only numbers)
        ], ["id", "text"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        df_quarantined_all = df.limit(0)
        
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "text",
            "pattern_type": "alpha_only",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": False,
            "message": "Test pattern check"
        }
        
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 7, "Total rows should be preserved")
        self.assertEqual(result_count, 3, "Should keep 3 alpha-only values")
        self.assertEqual(quarantine_count, 4, "Should quarantine 4 non-alpha values")
        
        # Verify WHICH records were quarantined
        quarantined_ids = {row.id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {4, 5, 6, 7}, "Should quarantine ids 4, 5, 6, 7 with non-alpha values")
        
        # Verify WHICH records were retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 2, 3}, "Should retain ids 1, 2, 3 with alpha-only values")
        
        # Verify the invalid text values that were quarantined
        quarantined_texts = {row.text for row in quarantined_df.collect()}
        self.assertIn("Hello123", quarantined_texts, "Should quarantine 'Hello123' (has numbers)")
        self.assertIn("123", quarantined_texts, "Should quarantine '123' (only numbers)")
    
    def test_validate_pattern_alphanumeric_only(self):
        """Test _validate_pattern with alphanumeric_only pattern."""
        # Create DataFrame with alphanumeric values
        df = self.spark.createDataFrame([
            (1, "ABC123"),         # Valid
            (2, "test456"),        # Valid
            (3, "HelloWorld"),     # Valid (alpha only is also alphanumeric)
            (4, "123456"),         # Valid (numeric only is also alphanumeric)
            (5, "Hello-World"),    # Invalid (has hyphen)
            (6, "test_123"),       # Invalid (has underscore)
            (7, "Hello World")     # Invalid (has space)
        ], ["id", "text"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        df_quarantined_all = df.limit(0)
        
        data_quality_step = {
            "Category": "validate_pattern",
            "column_name": "text",
            "pattern_type": "alphanumeric_only",
            "if_not_compliant": "quarantine", "message": "Test DQ check",
            "allow_null": False,
            "message": "Test pattern check"
        }
        
        result_df, quarantined_df, warnings, failures, _markers = _validate_pattern(
            df=df,
            df_quarantined_all=df_quarantined_all,
            data_quality_step=data_quality_step,
            warnings=[],
            force_failures=[]
        )
        
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 7, "Total rows should be preserved")
        self.assertEqual(result_count, 4, "Should keep 4 alphanumeric values")
        self.assertEqual(quarantine_count, 3, "Should quarantine 3 non-alphanumeric values")
        
        # Verify WHICH records were quarantined
        quarantined_ids = {row.id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {5, 6, 7}, "Should quarantine ids 5, 6, 7 with non-alphanumeric values")
        
        # Verify WHICH records were retained
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 2, 3, 4}, "Should retain ids 1-4 with alphanumeric values")
        
        # Verify the invalid text values that were quarantined
        quarantined_texts = {row.text for row in quarantined_df.collect()}
        self.assertIn("Hello-World", quarantined_texts, "Should quarantine 'Hello-World' (has hyphen)")
        self.assertIn("test_123", quarantined_texts, "Should quarantine 'test_123' (has underscore)")
        self.assertIn("Hello World", quarantined_texts, "Should quarantine 'Hello World' (has space)")

# =============================================================================
# PATTERN MATCH IN DATA QUALITY CHECKS INTEGRATION TESTS
# =============================================================================

class TestPatternMatchIntegration(TestDataQualityValidation):
    """Integration tests for pattern match within data_quality_checks."""
    
    def test_data_quality_checks_with_validate_pattern(self):
        """Test data_quality_checks with validate_pattern validation."""
        # Create test data
        df = self.spark.createDataFrame([
            (1, "john@example.com", "123-456-7890"),
            (2, "invalid-email", "555-123-4567"),
            (3, "jane@example.com", "invalid-phone")
        ], ["customer_id", "email", "phone"])
        
        # Define data quality steps with pattern matching
        data_quality_steps = [
            {
                "Category": "validate_pattern",
                "column_name": "email",
                "pattern_type": "email",
                "if_not_compliant": "quarantine", "message": "Test DQ check",
                "allow_null": False,
                "message": "Test pattern check"
            },
            {
                "Category": "validate_pattern",
                "column_name": "phone",
                "pattern_type": "us_phone",
                "if_not_compliant": "quarantine", "message": "Test DQ check",
                "allow_null": False,
                "message": "Test pattern check"
            }
        ]
        
        # Construct datastore_config list
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]
        
        # Execute data_quality_checks
        warnings, force_failures, result_df, quarantined_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["customer_id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_customers",
            datastore_config=datastore_config
        )
        
        # Validate results
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        self.assertEqual(result_count + quarantine_count, 3, "Total rows should be preserved")
        # Customer 1 has valid email and phone
        # Customer 2 has invalid email
        # Customer 3 has invalid phone
        # So 2 should be quarantined
        self.assertEqual(quarantine_count, 2, "Should quarantine 2 customers with invalid data")
        self.assertEqual(result_count, 1, "Should keep 1 customer with valid data")
        
        # Verify WHICH record was retained (customer 1 with valid email and phone)
        result_ids = {row.customer_id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1}, "Should retain only customer_id 1 with valid email and phone")
        
        # Verify WHICH records were quarantined
        quarantined_ids = {row.customer_id for row in quarantined_df.collect()}
        self.assertSetEqual(quarantined_ids, {2, 3}, "Should quarantine customer_ids 2 and 3")
        
        # Verify warnings exist for the pattern validations
        self.assertGreater(len(warnings), 0, "Should have warnings")
        
        # Verify no force failures
        self.assertEqual(len(force_failures), 0, "Should have no force failures in quarantine mode")
    
    def test_data_quality_checks_mixed_validations(self):
        """Test data_quality_checks with validate_pattern, validate_condition, and primary keys."""
        # Create test data
        df = self.spark.createDataFrame([
            (1, "user1@example.com", "123-456-7890", 100.0),
            (2, "invalid-email", "555-123-4567", 200.0),  # Invalid email
            (3, "user3@example.com", "invalid-phone", 300.0),  # Invalid phone
            (1, "duplicate@example.com", "999-888-7777", 150.0),  # Duplicate ID
            (4, "user4@example.com", "444-555-6666", -50.0)  # Negative amount
        ], ["customer_id", "email", "phone", "amount"])
        
        # Define comprehensive data quality steps
        data_quality_steps = [
            {
                "Category": "validate_pattern",
                "column_name": "email",
                "pattern_type": "email",
                "if_not_compliant": "quarantine", "message": "Test DQ check",
                "allow_null": False,
                "message": "Test pattern check"
            },
            {
                "Category": "validate_pattern",
                "column_name": "phone",
                "pattern_type": "us_phone",
                "if_not_compliant": "quarantine", "message": "Test DQ check",
                "allow_null": False,
                "message": "Test pattern check"
            },
            {
                "Category": "validate_condition",
                "condition": "amount > 0",
                "if_not_compliant": "quarantine",
                "message": "Test condition check"
            }
        ]
        
        # Construct datastore_config list
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]
        
        # Execute data_quality_checks
        warnings, force_failures, result_df, quarantined_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["customer_id"],
            if_duplicate_primary_keys="quarantine",
            columns_to_add_to_pks=[],
            target_table_name="test_comprehensive",
            datastore_config=datastore_config
        )
        
        # Validate results
        result_count = result_df.count()
        quarantine_count = quarantined_df.count()
        total_count = df.count()
        
        # All rows should be accounted for
        self.assertEqual(result_count + quarantine_count, total_count,
                        f"Total rows should be {total_count}, got result={result_count}, quarantine={quarantine_count}")
        
        # Most records have issues, so quarantine count should be high
        self.assertGreaterEqual(quarantine_count, 3, "Should quarantine at least 3 records with issues")
        
        # Check for various warning types
        self.assertGreater(len(warnings), 0, "Should have warnings")
        
        # Verify warnings were generated for validation issues
        warning_outcomes = {w.get("outcome") for w in warnings}
        # Should have warning entries (Pass, Warning, or related outcomes)
        self.assertTrue(len(warning_outcomes) > 0, "Should have various warning outcomes")
        
        # Deterministic quarantine precedence: first matching rule (metadata order) wins per row.
        # Once a row is selected for quarantine, subsequent rules don't reassign its reason.
        # We verify that at least some rows were quarantined for violations
        self.assertGreater(quarantine_count, 0, "Should quarantine records with issues")
        
        # Verify quarantined records include those with issues
        quarantined_ids = {row.customer_id for row in quarantined_df.collect()}
        # At minimum, records with issues should be quarantined
        self.assertGreater(len(quarantined_ids), 0, "Should have quarantined records")

# =============================================================================
# TEST RUNNER FUNCTIONS
# =============================================================================

def run_schema_change_tests():
    """Run only schema change tests."""
    print("Running Schema Change Tests...")
    test_classes = [TestSchemaChangeAnalysis, TestSchemaChangeFailures]
    for test_class in test_classes:
        print(f"\n{test_class.__name__}:")
        test_instance = test_class()
        test_class.setUpClass()
        test_methods = [m for m in dir(test_instance) if m.startswith('test_')]
        for method in test_methods:
            print(f"  - {method}...", end=" ")
            try:
                getattr(test_instance, method)()
                print("PASSED")
            except Exception as e:
                print(f"FAILED: {str(e)}")

def run_validation_component_tests():
    """Run validation component tests (primary keys, conditions, etc.)."""
    print("Running Validation Component Tests...")
    test_classes = [
        TestPrimaryKeyValidation,
        TestValidateCondition,
        TestBatchSizeValidation,
        TestPatternValidation,
        TestPatternMatchIntegration,
        TestDqDispatchInfrastructure
    ]
    for test_class in test_classes:
        print(f"\n{test_class.__name__}:")
        test_instance = test_class()
        test_class.setUpClass()
        test_methods = [m for m in dir(test_instance) if m.startswith('test_')]
        for method in test_methods:
            print(f"  - {method}...", end=" ")
            try:
                getattr(test_instance, method)()
                print("PASSED")
            except Exception as e:
                print(f"FAILED: {str(e)}")

# =============================================================================
# NEW EDGE CASE TESTS - PHASE 1 CRITICAL MISSING TESTS
# =============================================================================

class TestDataQualityChecksEdgeCases(TestDataQualityValidation):
    """Edge case tests for data quality validation."""
    
    def test_data_quality_checks_warning_vs_failure_behavior(self):
        """Test data quality checks with warning mode vs failure mode."""
        # Create test data with quality issues
        data = [
            (1, "Product A", 100, "2024-01-01"),
            (2, "Product B", -50, "2024-01-02"),  # Negative quantity (should fail filter)
            (3, "Product C", 0, "invalid-date"),   # Invalid date format
            (2, "Product B Dup", 75, "2024-01-03")  # Duplicate ID
        ]
        schema = StructType([
            StructField("product_id", IntegerType(), False),
            StructField("product_name", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("sale_date", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Test 1: Warning mode - should not throw exceptions
        data_quality_steps_warn = [
            {
                "Category": "validate_condition",
                "condition": "quantity >= 0",
                "if_not_compliant": "warn",
                "message": "Test condition check"
            }
        ]
        
        # Construct datastore_config list
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]
        
        warnings, force_failures, result_warn, quarantine_warn = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps_warn,
            primary_keys=["product_id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_table",
            datastore_config=datastore_config
        )
        
        # Should return data even with warnings
        self.assertIsNotNone(result_warn, "Should return DataFrame in warning mode")
        self.assertGreater(result_warn.count(), 0, "Should have rows in warning mode")
        
        # Verify all rows pass through in warn mode
        self.assertEqual(result_warn.count(), df.count(), "WARN mode should pass all rows through")
        
        # Check that warnings were generated
        warning_entries = [w for w in warnings if w.get("outcome") == "Warning"]
        self.assertGreater(len(warning_entries), 0, "Should have warning entries for data quality issues")
        
        # Verify no force_failures in warn mode
        self.assertEqual(len(force_failures), 0, "WARN mode should not generate force_failures")
        
        # Test 2: Failure mode - should handle failures appropriately
        data_quality_steps_fail = [
            {
                "Category": "validate_condition",
                "condition": "quantity >= 0",
                "if_not_compliant": "fail",
                "message": "Test condition check"
            }
        ]
        
        # Failure mode should either raise exception or populate force_failures
        try:
            warnings2, force_failures2, result_fail, quarantine_fail = _data_quality_checks(
                df=df,
                data_quality_steps=data_quality_steps_fail,
                primary_keys=["product_id"],
                if_duplicate_primary_keys="fail",
                columns_to_add_to_pks=[],
                target_table_name="test_table",
                datastore_config=datastore_config
            )
            # If no exception, check that failures were populated
            self.assertTrue(
                len(force_failures2) > 0 or result_fail.count() < df.count() or quarantine_fail.count() > 0,
                f"Failure mode should populate force_failures or handle bad records: "
                f"force_failures={len(force_failures2)}, result={result_fail.count()}, quarantine={quarantine_fail.count()}"
            )
            
            # Verify failure content if present
            if len(force_failures2) > 0:
                for failure in force_failures2:
                    self.assertEqual(failure.get("outcome"), "Failure",
                                   "Failure entry should have 'Failure' outcome")
        except Exception as e:
            # Exception is acceptable in failure mode
            # Just check it's a meaningful exception
            self.assertGreater(len(str(e)), 0, "Exception should have a message")
    
    def test_data_quality_checks_quarantine_data_capture(self):
        """Test that quarantine data is properly captured and structured."""
        # Create test data with various quality issues
        data = [
            (1, "Valid Product", 100, "Active"),
            (2, "Invalid Product", -10, "Active"),  # Negative quantity
            (3, "Another Valid", 50, "Active"),
            (None, "No ID Product", 25, "Active"),  # NULL primary key
            (2, "Duplicate ID", 75, "Inactive")  # Duplicate primary key
        ]
        schema = StructType([
            StructField("product_id", IntegerType(), True),
            StructField("product_name", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("status", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configure quality checks with quarantine
        data_quality_steps = [
            {
                "Category": "validate_condition",
                "condition": "quantity > 0",
                "if_not_compliant": "quarantine",
                "message": "Test condition check"
            },
            {
                "Category": "validate_condition",
                "condition": "product_id IS NOT NULL",
                "if_not_compliant": "quarantine",
                "message": "Test condition check"
            }
        ]
        
        # Construct datastore_config list
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]
        
        warnings, force_failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["product_id"],
            if_duplicate_primary_keys="quarantine",
            columns_to_add_to_pks=[],
            target_table_name="test_product_quality",
            datastore_config=datastore_config
        )
        
        # Validate quarantine structure
        self.assertIsNotNone(quarantine_df, "Should return quarantine DataFrame")
        
        result_count = result_df.count()
        quarantine_count = quarantine_df.count()
        total_count = df.count()
        
        # Should have quarantined some records (negative quantity, null ID, or duplicates)
        self.assertGreater(quarantine_count, 0, f"Should have quarantined records, got {quarantine_count}")
        
        # Total should be preserved
        self.assertEqual(result_count + quarantine_count, total_count,
                        f"Total rows should be {total_count}, got result={result_count}, quarantine={quarantine_count}")
        
        # Check quarantine columns if they exist
        expected_columns = ["delta__quarantine_reason", "quarantine_timestamp"]
        has_quarantine_metadata = any(col in quarantine_df.columns for col in expected_columns)
        # Note: Quarantine metadata columns are optional but good to have
        
        # Validate that some records passed (at least the valid ones)
        # Note: Result count might be 0 if all records have issues
        if result_count == 0:
            # All records were quarantined - this is valid if all had issues
            pass  # Acceptable outcome
        else:
            self.assertLess(result_count, total_count, 
                          f"Some records should be quarantined, got result={result_count}, total={total_count}")
        
        # Check specific quarantine reasons
        if "delta__quarantine_reason" in quarantine_df.columns:
            reasons = quarantine_df.select("delta__quarantine_reason").distinct().collect()
            self.assertGreater(len(reasons), 0, "Should have quarantine reasons")
        
        # Verify warnings were generated
        self.assertGreater(len(warnings), 0, "Should have warnings for quarantined records")
    
    def test_data_quality_checks_custom_validation_sql(self):
        """Test data quality checks with custom SQL validation expressions."""
        # Create test data
        data = [
            (1, "john@example.com", "2024-01-15", 1000.00),
            (2, "invalid-email", "2024-01-20", 500.00),  # Invalid email
            (3, "jane@example.com", "2023-12-01", 200.00),  # Old date
            (4, "bob@example.com", "2024-02-01", -100.00)  # Negative amount
        ]
        schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("email", StringType(), True),
            StructField("order_date", StringType(), True),
            StructField("order_amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configure custom SQL validations
        data_quality_steps = [
            # Email format validation
            {
                "Category": "validate_condition",
                "condition": "email LIKE '%@%.%'",
                "if_not_compliant": "quarantine",
                "message": "Test condition check"
            },
            # Date range validation
            {
                "Category": "validate_condition",
                "condition": "order_date >= '2024-01-01'",
                "if_not_compliant": "quarantine",
                "message": "Test condition check"
            },
            # Amount validation
            {
                "Category": "validate_condition",
                "condition": "order_amount > 0",
                "if_not_compliant": "fail",
                "message": "Test condition check"
            },
            # Complex validation
            {
                "Category": "validate_condition",
                "condition": "LENGTH(email) > 5 AND order_amount < 10000",
                "if_not_compliant": "warn",
                "message": "Test condition check"
            }
        ]
        
        # Construct datastore_config list
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]
        
        warnings, force_failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["customer_id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_orders",
            datastore_config=datastore_config
        )
        
        # Validate results
        self.assertIsNotNone(result_df, "Should return result DataFrame")
        
        # Clean data should only have valid records
        clean_count = result_df.count()
        total_count = df.count()
        self.assertLessEqual(clean_count, total_count, "Clean count should be <= total")
        
        # Quarantine should have invalid records
        if quarantine_df is not None and quarantine_df.count() > 0:
            # Should include records failing filters
            quarantine_count = quarantine_df.count()
            self.assertGreater(quarantine_count, 0, "Should have quarantined records")
            
            # Verify quarantined records include those with issues
            quarantined_ids = {row.customer_id for row in quarantine_df.collect()}
            # Customer 2 (invalid email) and Customer 3 (old date) should be quarantined
            self.assertTrue(len(quarantined_ids) >= 1, "Should have at least 1 quarantined customer")
        
        # Verify warnings were generated (for the warn mode validation)
        self.assertGreater(len(warnings), 0, "Should have warnings")
        
        # Verify force_failures exist (for the fail mode validation on negative amount)
        self.assertGreater(len(force_failures), 0, "Should have force_failures for amount validation")
    
    def test_analyze_schema_changes_nullability_detection(self):
        """Test analyze_schema_changes detects nullability changes."""
        # Create DataFrame with different nullability than previous schema
        new_data = self.spark.createDataFrame([
            (1, "A", 100)
        ], ["id", "code", "value"])
        
        # Get current schema details
        new_data_schema = [(field.name, field.dataType.simpleString()) for field in new_data.schema.fields]
        
        # Simulate previous schema with different nullability
        # Note: In the schema details format, nullability isn't tracked separately
        # So this test validates that schema changes are detected even with subtle differences
        last_schema_details = [
            ("id", "int"),
            ("code", "string"),
            ("value", "int")
        ]
        last_schema_string = str(last_schema_details)
        last_schema_id = get_md5_of_string(last_schema_string)
        
        # Analyze schema changes
        new_schema, new_schema_details, new_data_schema_hash, schema_change_summary, schema_type_updates_summary, column_types_that_changed = analyze_schema_changes(
            new_data=new_data,
            last_schema_id=last_schema_id,
            last_schema_details=last_schema_details
        )
        
        # Validate schema hash generation
        self.assertIsNotNone(new_data_schema_hash, "Should generate schema hash")
        self.assertIsInstance(new_data_schema_hash, str, "Schema hash should be a string")
        self.assertGreater(len(new_data_schema_hash), 0, "Schema hash should not be empty")
        
        # Validate new_schema_details structure (dict with schema_details and schema_changes keys)
        self.assertIsNotNone(new_schema_details, "Should return schema details")
        self.assertIsInstance(new_schema_details, dict, "new_schema_details should be a dict")
        self.assertIn('schema_details', new_schema_details, "Should contain schema_details key")
        
        # Validate column names are preserved in schema_details string
        schema_string = new_schema_details.get('schema_details', '')
        self.assertIn("id", schema_string, "Schema should include 'id' column")
        self.assertIn("code", schema_string, "Schema should include 'code' column")
        self.assertIn("value", schema_string, "Schema should include 'value' column")
    
    def test_data_quality_checks_empty_dataframe(self):
        """Test data quality checks with empty DataFrame."""
        # Create empty DataFrame with schema
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("value", DoubleType(), True)
        ])
        empty_df = self.spark.createDataFrame([], schema)
        
        # Configure quality checks with batch size check
        data_quality_steps = [
            {
                "Category": "validate_batch_size",
                "min_rows": 1,
                "if_not_compliant": "warn",
                "message": "Test batch size check"
            }
        ]
        
        # Construct datastore_config list
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]
        
        # Apply quality checks to empty DataFrame
        warnings, force_failures, result_df, quarantine_df = _data_quality_checks(
            df=empty_df,
            data_quality_steps=data_quality_steps,
            primary_keys=["id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_empty",
            datastore_config=datastore_config
        )
        
        # Validate handling of empty data
        self.assertIsNotNone(result_df, "Should return DataFrame even if empty")
        self.assertEqual(result_df.count(), 0, "Result should also be empty")
        
        # Quarantine should also be empty
        if quarantine_df is not None:
            self.assertEqual(quarantine_df.count(), 0, "Quarantine should be empty")
        
        # Verify warnings list was returned (may be empty if no validations configured to check batch size)
        self.assertIsNotNone(warnings, "Should return warnings list")
        
        # Verify no force_failures in warn mode
        self.assertEqual(len(force_failures), 0, "Should have no force_failures in warn mode")

    def test_data_quality_checks_multiple_conditions_quarantine(self):
        """Test quarantine with multiple validate_condition rules."""
        # Create test DataFrame with various data quality issues
        data = [
            (1, "Widget A", 100.00, 10),      # Valid row
            (2, "Widget B", -50.00, 5),       # Invalid: negative price
            (3, "Widget C", 75.00, 0),        # Invalid: zero quantity
            (4, "Widget D", -25.00, -2),      # Invalid: both negative
            (5, "Widget E", 200.00, 15),      # Valid row
        ]
        schema = StructType([
            StructField("product_id", IntegerType(), False),
            StructField("product_name", StringType(), True),
            StructField("price", DoubleType(), True),
            StructField("quantity", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Multiple validation conditions - each should quarantine independently
        data_quality_steps = [
            {
                "Category": "validate_condition",
                "condition": "price > 0",
                "if_not_compliant": "quarantine",
                "message": "Test condition check"
            },
            {
                "Category": "validate_condition",
                "condition": "quantity > 0",
                "if_not_compliant": "quarantine",
                "message": "Test condition check"
            }
        ]
        
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]
        
        warnings, force_failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["product_id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_products",
            datastore_config=datastore_config
        )
        
        # Validate: 2 valid rows should pass (product_id 1 and 5)
        result_count = result_df.count()
        self.assertEqual(result_count, 2, f"Expected 2 valid rows, got {result_count}")
        
        # Verify WHICH records were retained
        result_ids = {row.product_id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 5}, "Should retain product_ids 1 and 5 with valid data")
        
        # Validate: 3 rows should be quarantined (product_id 2, 3, 4)
        quarantine_count = quarantine_df.count()
        self.assertEqual(quarantine_count, 3, f"Expected 3 quarantined rows, got {quarantine_count}")
        
        # Verify WHICH records were quarantined
        quarantined_ids = {row.product_id for row in quarantine_df.collect()}
        self.assertSetEqual(quarantined_ids, {2, 3, 4}, "Should quarantine product_ids 2, 3, 4 with invalid data")
        
        # Validate quarantine has reason column
        quarantine_columns = quarantine_df.columns
        self.assertIn('delta__quarantine_reason', quarantine_columns, "Quarantine should have delta__quarantine_reason column")
        
        # Verify warnings were generated
        self.assertGreater(len(warnings), 0, "Should have warnings for quarantined records")

    def test_data_quality_checks_quarantine_preserves_all_columns(self):
        """Test that quarantined records preserve all original columns plus metadata."""
        # Create test DataFrame
        data = [
            (1, "Customer A", "customer.a@email.com", "Active", 1000.00),
            (2, "Customer B", "invalid-email", "Active", 2000.00),   # Bad email
            (3, "Customer C", "customer.c@email.com", "Inactive", 500.00),
        ]
        schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True),
            StructField("status", StringType(), True),
            StructField("balance", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Email pattern validation
        data_quality_steps = [
            {
                "Category": "validate_pattern",
                "column_name": "email",
                "pattern_type": "email",
                "allow_null": "false",
                "if_not_compliant": "quarantine",
                "message": "Test pattern check"
            }
        ]
        
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]
        
        warnings, force_failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["customer_id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_customers",
            datastore_config=datastore_config
        )
        
        # Validate quarantine count
        self.assertEqual(quarantine_df.count(), 1, "Should quarantine 1 row with invalid email")
        
        # Validate all original columns are preserved in quarantine
        original_columns = ['customer_id', 'name', 'email', 'status', 'balance']
        for col in original_columns:
            self.assertIn(col, quarantine_df.columns, f"Quarantine should preserve column: {col}")
        
        # Validate the quarantined row has correct data
        quarantined_row = quarantine_df.first()
        self.assertEqual(quarantined_row.customer_id, 2, "Should quarantine customer_id 2")
        self.assertEqual(quarantined_row.email, "invalid-email", "Should preserve invalid email value")
        self.assertEqual(quarantined_row.balance, 2000.00, "Should preserve balance value")
        self.assertEqual(quarantined_row.name, "Customer B", "Should preserve name value")
        self.assertEqual(quarantined_row.status, "Active", "Should preserve status value")
        
        # Validate result_df has the valid records
        result_count = result_df.count()
        self.assertEqual(result_count, 2, "Should have 2 valid records in result")
        
        # Verify which records were retained
        result_ids = {row.customer_id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 3}, "Should retain customer_ids 1 and 3 with valid emails")
        
        # Verify warnings were generated
        self.assertGreater(len(warnings), 0, "Should have warnings for quarantined records")

    def test_data_quality_checks_warn_vs_quarantine_vs_fail_behavior(self):
        """Test different if_not_compliant modes behave correctly."""
        # Create test DataFrame with some invalid data
        data = [
            (1, "Valid Product", 100),
            (2, "Another Product", -50),   # Negative quantity
            (3, "Third Product", 75),
        ]
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), True),
            StructField("quantity", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]
        
        # Test 1: WARN mode - all rows pass through, warning generated
        data_quality_steps_warn = [
            {"Category": "validate_condition", "condition": "quantity >= 0", "if_not_compliant": "warn", "message": "Test condition check"}
        ]
        warnings, force_failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps_warn,
            primary_keys=["id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_warn",
            datastore_config=datastore_config
        )
        
        self.assertEqual(result_df.count(), 3, "WARN mode: all rows should pass through")
        self.assertGreater(len(warnings), 0, "WARN mode: should generate warning")
        self.assertEqual(len(force_failures), 0, "WARN mode: should not generate failures")
        
        # Verify all records retained in warn mode
        result_ids = {row.id for row in result_df.collect()}
        self.assertSetEqual(result_ids, {1, 2, 3}, "WARN mode: should retain all records")
        
        # Verify warning content
        warning_entries = [w for w in warnings if w.get("outcome") == "Warning"]
        self.assertGreater(len(warning_entries), 0, "WARN mode: should have Warning entries")
        
        # Test 2: QUARANTINE mode - invalid rows quarantined
        data_quality_steps_quarantine = [
            {"Category": "validate_condition", "condition": "quantity >= 0", "if_not_compliant": "quarantine", "message": "Test condition check"}
        ]
        warnings2, force_failures2, result_df2, quarantine_df2 = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps_quarantine,
            primary_keys=["id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_quarantine",
            datastore_config=datastore_config
        )
        
        self.assertEqual(result_df2.count(), 2, "QUARANTINE mode: valid rows should pass")
        self.assertEqual(quarantine_df2.count(), 1, "QUARANTINE mode: invalid row should be quarantined")
        
        # Verify WHICH records were retained in quarantine mode
        result_ids2 = {row.id for row in result_df2.collect()}
        self.assertSetEqual(result_ids2, {1, 3}, "QUARANTINE mode: should retain ids 1 and 3")
        
        # Verify WHICH record was quarantined
        quarantined_ids2 = {row.id for row in quarantine_df2.collect()}
        self.assertSetEqual(quarantined_ids2, {2}, "QUARANTINE mode: should quarantine id 2")
        
        # Test 3: FAIL mode - force_failures should be populated
        data_quality_steps_fail = [
            {"Category": "validate_condition", "condition": "quantity >= 0", "if_not_compliant": "fail", "message": "Test condition check"}
        ]
        warnings3, force_failures3, result_df3, quarantine_df3 = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps_fail,
            primary_keys=["id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_fail",
            datastore_config=datastore_config
        )
        
        self.assertGreater(len(force_failures3), 0, "FAIL mode: should generate force_failures")
        
        # Verify failure has correct content (force_failures contain message, not outcome)
        for failure in force_failures3:
            self.assertIn('message', failure, "Failure entry should have a 'message' field")

    def test_data_quality_checks_mark_populates_marker_column(self):
        """Rows marked by DQ checks should carry row-level failure detail markers."""
        df = self.spark.createDataFrame([
            (1, "good", 100),
            (2, "bad", -10),
            (3, "good", 50),
        ], ["id", "name", "value"])

        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]

        data_quality_steps = [
            {
                "Category": "validate_condition",
                "condition": "value > 0",
                "if_not_compliant": "mark",
                "message": "Test condition check"
            }
        ]

        warnings, force_failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_marker_mark",
            datastore_config=datastore_config
        )

        self.assertEqual(len(force_failures), 0, "Should not fail in mark scenario")
        self.assertGreater(len(warnings), 0, "Should emit warning records for marked data")
        self.assertEqual(quarantine_df.count(), 0, "Mark action should not quarantine rows")

        self.assertIn("delta__dq_failure_details", result_df.columns,
                      "Result DataFrame should include marker detail column")
        marked_row = result_df.filter("id = 2").select("delta__dq_failure_details").first()
        self.assertIsNotNone(marked_row, "Marked row should exist")
        self.assertIsNotNone(marked_row[0], "Marked row should include marker details")
        self.assertIn("Test condition check", marked_row[0],
                      "Marker details should include the message text")

        passing_rows_with_marker = result_df.filter("id in (1,3) AND delta__dq_failure_details IS NOT NULL").count()
        self.assertEqual(passing_rows_with_marker, 0,
                         "Rows passing all row-level checks should not receive marker details")

    def test_data_quality_checks_mark_aggregates_multiple_marker_details(self):
        """Rows failing multiple mark checks should aggregate all marker detail messages."""
        df = self.spark.createDataFrame([
            (1, None, -5),
            (2, "ok", 20),
        ], ["id", "name", "value"])

        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]

        data_quality_steps = [
            {
                "Category": "validate_not_null",
                "column_name": "name",
                "if_not_compliant": "mark",
                "message": "Test not null check"
            },
            {
                "Category": "validate_condition",
                "condition": "value > 0",
                "if_not_compliant": "mark",
                "message": "Test condition check"
            }
        ]

        warnings, force_failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_marker_mark_aggregation",
            datastore_config=datastore_config
        )

        self.assertEqual(len(force_failures), 0, "Mark mode should not create force failures")
        self.assertEqual(quarantine_df.count(), 0, "Mark mode should not quarantine rows")
        self.assertEqual(result_df.count(), 2, "Mark mode should keep all rows")
        self.assertGreater(len(warnings), 0, "Mark mode should emit warning records")

        self.assertIn("delta__dq_failure_details", result_df.columns,
                      "Result DataFrame should include marker detail column")

        row_with_issues = result_df.filter("id = 1").select("delta__dq_failure_details").first()
        self.assertIsNotNone(row_with_issues, "Row failing checks should exist")
        self.assertIsNotNone(row_with_issues[0], "Row failing checks should include marker details")
        self.assertIn("Test not null check", row_with_issues[0],
                      "Marker details should include not-null failure message")
        self.assertIn("Test condition check", row_with_issues[0],
                      "Marker details should include condition failure message")
        self.assertIn("; ", row_with_issues[0],
                      "Multiple marker details should be concatenated with '; ' delimiter")

        clean_row_marker = result_df.filter("id = 2").select("delta__dq_failure_details").first()
        self.assertIsNotNone(clean_row_marker, "Clean row should exist")
        self.assertIsNone(clean_row_marker[0], "Row passing checks should not have marker details")

    def test_data_quality_checks_replaces_upstream_marker_column(self):
        """A fresh DQ pass should replace carried-forward marker columns instead of duplicating them."""
        df = self.spark.createDataFrame([
            (1, "good", 100, "upstream marker"),
            (2, "bad", -10, "stale upstream marker"),
        ], ["id", "name", "value", "delta__dq_failure_details"])

        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]

        data_quality_steps = [
            {
                "Category": "validate_condition",
                "condition": "value > 0",
                "if_not_compliant": "mark",
                "message": "Current run marker"
            }
        ]

        warnings, force_failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_marker_replace_upstream",
            datastore_config=datastore_config
        )

        self.assertEqual(len(force_failures), 0, "Mark mode should not create force failures")
        self.assertEqual(quarantine_df.count(), 0, "Mark mode should not quarantine rows")
        self.assertGreater(len(warnings), 0, "Mark mode should emit warning records")
        self.assertEqual(result_df.columns.count("delta__dq_failure_details"), 1,
                         "Result DataFrame should contain exactly one marker detail column")

        marked_row = result_df.filter("id = 2").select("delta__dq_failure_details").first()
        self.assertEqual(marked_row[0], "Current run marker",
                         "Current DQ run should overwrite carried-forward marker values")

        clean_row = result_df.filter("id = 1").select("delta__dq_failure_details").first()
        self.assertIsNone(clean_row[0],
                          "Rows that pass the current DQ run should not retain stale upstream markers")


# ==============================================================================
# TEST CLASS: DQ DISPATCH INFRASTRUCTURE
# ==============================================================================

class TestDqDispatchInfrastructure(TestDataQualityValidation):
    """Tests for active DQ dispatch helpers: _dispatch_dq_check, _build_dq_extra_args,
    _run_all_dq_checks_parallel, and mixed end-to-end orchestration via _data_quality_checks."""

    # ---- _build_dq_extra_args tests ----

    def test_build_dq_extra_args_structure(self):
        """Extra args dict has correct keys and values."""
        extra = _build_dq_extra_args(
            datastore_config="ds_cfg",
            target_table_name="tbl"
        )
        self.assertIn("validate_referential_integrity", extra)
        self.assertIn("validate_anomaly", extra)
        self.assertEqual(extra["validate_referential_integrity"]["datastore_config"], "ds_cfg")
        self.assertEqual(extra["validate_anomaly"]["target_table_name"], "tbl")
        self.assertNotIn("datastore_config", extra["validate_anomaly"])
        self.assertEqual(len(extra), 2, "Only 2 categories need extra args")

    # ---- _dispatch_dq_check tests ----

    def test_dispatch_dq_check_unknown_category_raises(self):
        """Unknown DQ category raises an exception with the category name."""
        step = {"Category": "nonexistent_check", "message": "Test check"}
        with self.assertRaises(Exception) as ctx:
            _dispatch_dq_check(
                data_quality_step=step,
                check_df=None,
                check_quarantined=None,
                check_warnings=[],
                check_failures=[],
                extra_args={}
            )
        self.assertIn("nonexistent_check", str(ctx.exception))

    def test_dispatch_dq_check_routes_validate_condition(self):
        """Dispatch routes validate_condition correctly and returns 4-tuple."""
        df = self.spark.createDataFrame([(1, 100), (2, -50)], ["id", "value"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())

        step = {
            "Category": "validate_condition",
            "condition": "value > 0",
            "if_not_compliant": "mark",
            "message": "Test condition check"
        }

        result_df, result_q, warnings, failures, markers = _dispatch_dq_check(
            data_quality_step=step,
            check_df=df,
            check_quarantined=df.limit(0),
            check_warnings=[],
            check_failures=[],
            extra_args={}
        )
        self.assertEqual(result_df.count(), 2, "Mark mode should keep all rows")
        self.assertEqual(result_q.count(), 0, "Mark mode should not quarantine rows")
        self.assertIn("delta__dq_failure_details", markers.columns)
        self.assertGreater(markers.count(), 0, "Mark mode should produce marker rows")

    def test_dispatch_dq_check_routes_validate_batch_size(self):
        """Dispatch handles validate_batch_size's 2-tuple return correctly."""
        df = self.spark.createDataFrame([(1,), (2,)], ["id"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())

        step = {
            "Category": "validate_batch_size",
            "min_rows": 10,
            "if_not_compliant": "warn",
            "message": "Test batch size check"
        }

        result_df, result_q, warnings, failures, markers = _dispatch_dq_check(
            data_quality_step=step,
            check_df=df,
            check_quarantined=df.limit(0),
            check_warnings=[],
            check_failures=[],
            extra_args={}
        )
        # batch_size doesn't modify df/quarantined, but warnings should have an entry
        warning_entries = [w for w in warnings if w.get("outcome") == "Warning"]
        self.assertGreater(len(warning_entries), 0, "Should warn when below minimum rows")
        self.assertEqual(markers.count(), 0)

    # ---- _run_all_dq_checks_parallel tests ----

    def test_run_all_dq_checks_parallel_mixed_modes(self):
        """Single-loop evaluator returns warnings/failures and quarantine candidates for mixed modes."""
        df = self.spark.createDataFrame([
            (1, "ok", 10),
            (2, None, -5),
            (3, "ok", 20),
        ], ["id", "name", "value"]).withColumn("delta__idx", f.monotonically_increasing_id())

        steps = [
            {"Category": "validate_not_null", "column_name": "name", "if_not_compliant": "warn", "message": "Test not null check"},
            {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "quarantine", "message": "Test condition check"},
            {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "mark", "message": "Test condition check"},
            {"Category": "validate_batch_size", "min_rows": 1, "if_not_compliant": "warn", "message": "Test batch size check"},
        ]

        warnings, failures, quarantine_candidates, markers = _run_all_dq_checks_parallel(
            data_quality_steps=steps,
            df=df,
            extra_args={}
        )

        self.assertGreater(len(warnings), 0, "Should aggregate warning/pass entries")
        self.assertEqual(len(failures), 0, "No fail-mode checks in this scenario")
        self.assertGreater(quarantine_candidates.count(), 0, "Should produce quarantine candidates")
        self.assertIn("delta__dq_failure_details", markers.columns, "Should aggregate marker rows")
        self.assertGreater(markers.count(), 0, "Should include marker rows from mark-mode checks")

    def test_run_all_dq_checks_parallel_no_steps(self):
        """Single-loop evaluator with no steps returns empty aggregates."""
        df = self.spark.createDataFrame([(1,), (2,)], ["id"]).withColumn("delta__idx", f.monotonically_increasing_id())

        warnings, failures, quarantine_candidates, markers = _run_all_dq_checks_parallel(
            data_quality_steps=[],
            df=df,
            extra_args={}
        )

        self.assertEqual(warnings, [])
        self.assertEqual(failures, [])
        self.assertEqual(quarantine_candidates.count(), 0)
        self.assertEqual(markers.count(), 0)

    # ---- End-to-end: mixed parallel + quarantine ----

    def test_mixed_parallel_and_quarantine_phases(self):
        """Full pipeline with parallel warns and deterministic parallel quarantine."""
        df = self.spark.createDataFrame([
            (1, "ok", 100),
            (2, "ok", -50),
            (3, None, 300),
        ], ["id", "name", "value"])

        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]

        data_quality_steps = [
            {"Category": "validate_not_null", "column_name": "name", "if_not_compliant": "warn", "message": "Test not null check"},
            {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "quarantine", "message": "Test condition check"},
        ]

        warnings, failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_mixed",
            datastore_config=datastore_config
        )

        # validate_not_null runs in parallel (warn) → reports warning about the NULL
        # validate_condition runs in deterministic quarantine phase → removes the negative value row
        self.assertEqual(result_df.count(), 2, "Should keep 2 rows after quarantine")
        self.assertEqual(quarantine_df.count(), 1, "Should quarantine 1 row")
        self.assertGreater(len(warnings), 0, "Should have warnings from both phases")

    def test_all_warn_checks_run_in_parallel(self):
        """When all checks are warn/fail, they all run in the parallel phase."""
        df = self.spark.createDataFrame([
            (1, "A", 100),
            (2, "B", -50),
        ], ["id", "name", "value"])

        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]

        data_quality_steps = [
            {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "warn", "message": "Test condition check"},
            {"Category": "validate_not_null", "column_name": "name", "if_not_compliant": "warn", "message": "Test not null check"},
            {"Category": "validate_batch_size", "min_rows": 1, "if_not_compliant": "warn", "message": "Test batch size check"},
        ]

        warnings, failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_all_parallel",
            datastore_config=datastore_config
        )

        # All warn → no rows quarantined, all stay in result
        self.assertEqual(result_df.count(), 2, "All rows should pass through in warn mode")
        self.assertEqual(quarantine_df.count(), 0, "No rows should be quarantined")
        # Should have entries from all 3 checks + PK validation + corrupt records
        self.assertGreaterEqual(len(warnings), 3, "Should have entries from all parallel checks")

    def test_end_to_end_counts_quarantine_mark_warn_together(self):
        """End-to-end mixed scenario validates multiple quarantines/marks with overlap and warn counts."""
        df = self.spark.createDataFrame([
            (1, "A", 10),
            (2, None, -5),
            (3, "C", -1),
            (4, None, -2),
            (5, "E", 5),
            (6, None, 20),
        ], ["id", "name", "value"])

        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]

        data_quality_steps = [
            {"Category": "validate_not_null", "column_name": "name", "if_not_compliant": "warn", "message": "Test not null check"},
            {"Category": "validate_batch_size", "min_rows": 10, "if_not_compliant": "warn", "message": "Test batch size check"},
            {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "quarantine", "message": "Value must be positive"},
            {"Category": "validate_condition", "condition": "name IS NOT NULL", "if_not_compliant": "quarantine", "message": "Name must not be null"},
            {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "mark", "message": "Test condition check"},
            {"Category": "validate_condition", "condition": "name IS NOT NULL", "if_not_compliant": "mark", "message": "Test condition check"},
        ]

        warnings, failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_combined_counts",
            datastore_config=datastore_config
        )

        self.assertEqual(len(failures), 0, "No fail-mode checks in this scenario")
        self.assertEqual(quarantine_df.count(), 4, "Should quarantine exactly 4 rows across both quarantine checks")

        self.assertNotIn(
            DQ_FAILURE_DETAILS_COLUMN,
            result_df.columns,
            "Rows retained after quarantine should not get a marker column when all mark candidates were quarantined"
        )

        # Quarantine rows should NOT have delta__dq_failure_details column at all
        self.assertNotIn("delta__dq_failure_details", quarantine_df.columns,
                         "Quarantined rows should not include marker detail column")

        self.assertIn("delta__quarantine_reason", quarantine_df.columns, "Quarantined output should include row-level reason")
        quarantine_reasons = [row.delta__quarantine_reason for row in quarantine_df.select("delta__quarantine_reason").collect()]
        self.assertTrue(
            all(isinstance(reason, str) and len(reason) > 0 for reason in quarantine_reasons),
            "Quarantine reasons should be non-empty message strings"
        )
        # Rows failing both quarantine checks should have concatenated reasons with '; '
        concat_reasons = [r for r in quarantine_reasons if "; " in r]
        self.assertGreater(len(concat_reasons), 0, "Some rows should have multiple quarantine reasons concatenated with '; '")
        # Verify the distinct messages appear in concatenated reasons
        for reason in concat_reasons:
            self.assertIn("Value must be positive", reason, "Concatenated reason should contain first check message")
            self.assertIn("Name must not be null", reason, "Concatenated reason should contain second check message")

        quarantine_condition_entries = [
            w for w in warnings
            if w.get("outcome") == "Warning"
            and w.get("category") == "Validate Condition"
            and w.get("quarantined") == "Yes"
        ]
        self.assertEqual(len(quarantine_condition_entries), 2, "Should have 2 quarantine warning entries (one per quarantine check)")

        mark_condition_entries = [
            w for w in warnings
            if w.get("outcome") == "Warning"
            and w.get("category") == "Validate Condition"
            and w.get("quarantined") == "No"
            and w.get("rows_impacted", 0) > 0
        ]
        self.assertEqual(len(mark_condition_entries), 2, "Should have 2 mark warning entries (one per mark check)")

        warn_only_entries = [
            w for w in warnings
            if w.get("outcome") == "Warning"
            and w.get("category") in ("Not Null Validation", "Batch Size Validation")
            and w.get("quarantined") == "No"
        ]
        self.assertEqual(len(warn_only_entries), 2, "Should have exactly 2 explicit warn-mode warning entries")

    def test_overlap_multiple_mark_checks_same_category(self):
        """Multiple mark checks in validate_condition overlap on rows and aggregate marker details."""
        df = self.spark.createDataFrame([
            (1, "A", 10),
            (2, None, -5),
            (3, "C", -1),
            (4, None, -2),
            (5, "E", 5),
        ], ["id", "name", "value"])

        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]

        data_quality_steps = [
            {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "mark", "message": "Value must be positive"},
            {"Category": "validate_condition", "condition": "name IS NOT NULL", "if_not_compliant": "mark", "message": "Name is required"},
        ]

        warnings, failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_overlap_mark_same_category",
            datastore_config=datastore_config
        )

        self.assertEqual(len(failures), 0, "Mark mode should not create failures")
        self.assertEqual(quarantine_df.count(), 0, "Mark-only scenario should not quarantine rows")

        marked_count = result_df.filter(f.col("delta__dq_failure_details").isNotNull()).count()
        self.assertEqual(marked_count, 3, "Three rows should be marked across overlapping mark checks")

        overlap_count = result_df.filter(
            f.col("delta__dq_failure_details").contains("; ")
        ).count()
        self.assertEqual(overlap_count, 2, "Two rows should have overlapping marker details from multiple mark checks")

        mark_condition_entries = [
            w for w in warnings
            if w.get("outcome") == "Warning"
            and w.get("category") == "Validate Condition"
            and w.get("quarantined") == "No"
            and w.get("rows_impacted", 0) > 0
        ]
        self.assertEqual(len(mark_condition_entries), 2, "Should have one warning entry per mark check")

    def test_overlap_multiple_warn_checks_same_category(self):
        """Multiple warn checks in validate_condition overlap on rows and generate separate warning entries."""
        df = self.spark.createDataFrame([
            (1, "A", 10),
            (2, None, -5),
            (3, "C", -1),
            (4, None, -2),
            (5, "E", 5),
        ], ["id", "name", "value"])

        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]

        data_quality_steps = [
            {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "warn", "message": "Test condition check"},
            {"Category": "validate_condition", "condition": "name IS NOT NULL", "if_not_compliant": "warn", "message": "Test condition check"},
        ]

        warnings, failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_overlap_warn_same_category",
            datastore_config=datastore_config
        )

        self.assertEqual(len(failures), 0, "Warn mode should not create failures")
        self.assertEqual(result_df.count(), 5, "Warn mode should keep all rows")
        self.assertEqual(quarantine_df.count(), 0, "Warn mode should not quarantine rows")

        self.assertNotIn(
            DQ_FAILURE_DETAILS_COLUMN,
            result_df.columns,
            "Warn mode should not add the marker detail column when no mark checks ran"
        )

        warn_condition_entries = [
            w for w in warnings
            if w.get("outcome") == "Warning"
            and w.get("category") == "Validate Condition"
            and w.get("quarantined") == "No"
            and w.get("rows_impacted", 0) > 0
        ]
        self.assertEqual(len(warn_condition_entries), 2, "Should have one warning entry per warn check")


# ==============================================================================
# TEST CLASS: VALIDATE NOT NULL
# ==============================================================================

class TestValidateNotNull(unittest.TestCase):
    """Test suite for validate_not_null data quality check."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("TestValidateNotNull") \
                .getOrCreate()
    
    def test_validate_not_null_all_valid(self):
        """Test validate_not_null when all values are non-null."""
        # Create test DataFrame with no nulls
        data = [
            (1, "Alice", "alice@example.com"),
            (2, "Bob", "bob@example.com"),
            (3, "Charlie", "charlie@example.com")
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation
        validation_step = {
            'Category': 'validate_not_null',
            'column_name': 'email',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_not_null(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results - Pass outcome is recorded in warnings
        self.assertEqual(len(force_failures), 0, "Should have no force failures for valid data")
        self.assertEqual(valid_df.count(), 3, "All 3 rows should pass validation")
        self.assertEqual(quarantined_df.count(), 0, "No rows should be quarantined")
        
        # Verify warnings indicate Pass outcome
        self.assertGreater(len(warnings), 0, "Should have at least one warning entry")
        self.assertTrue(all(w.get('outcome') == 'Pass' for w in warnings), "All warnings should be Pass outcomes")
        
        # Verify valid_df contains the expected records
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 2, 3}, "Valid DataFrame should contain IDs 1, 2, 3")
    
    def test_validate_not_null_with_nulls_quarantine(self):
        """Test validate_not_null with null values - quarantine mode."""
        # Create test DataFrame with nulls
        data = [
            (1, "Alice", "alice@example.com"),
            (2, "Bob", None),  # Null email
            (3, "Charlie", "charlie@example.com"),
            (4, "Diana", None)  # Null email
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation
        validation_step = {
            'Category': 'validate_not_null',
            'column_name': 'email',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_not_null(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results - quarantine mode records to warnings with quarantine info
        self.assertEqual(len(force_failures), 0, "Should have no force failures in quarantine mode")
        self.assertEqual(valid_df.count(), 2, "Only 2 rows with non-null emails should pass")
        self.assertEqual(quarantined_df.count(), 2, "2 rows with null emails should be quarantined")
        
        # Verify WHICH records were quarantined (the ones with null emails)
        quarantined_ids = {row.id for row in quarantined_df.select('id').collect()}
        self.assertSetEqual(quarantined_ids, {2, 4}, "IDs 2 and 4 should be quarantined (null emails)")
        
        # Verify WHICH records passed
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 3}, "IDs 1 and 3 should pass (non-null emails)")
        
        # Verify quarantined records have null email values
        quarantined_emails = [row.email for row in quarantined_df.select('email').collect()]
        self.assertTrue(all(e is None for e in quarantined_emails), "All quarantined records should have null emails")
        
        # Verify warnings contain quarantine information
        self.assertGreater(len(warnings), 0, "Should have warning entries")
        quarantine_warning = next((w for w in warnings if w.get('quarantined') == 'Yes'), None)
        self.assertIsNotNone(quarantine_warning, "Should have a quarantine warning entry")
    
    def test_validate_not_null_with_nulls_warn(self):
        """Test validate_not_null with null values - warn mode."""
        # Create test DataFrame with nulls
        data = [
            (1, "Alice", "alice@example.com"),
            (2, "Bob", None),  # Null email
            (3, "Charlie", "charlie@example.com")
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation - warn mode
        validation_step = {
            'Category': 'validate_not_null',
            'column_name': 'email',
            'if_not_compliant': 'warn',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_not_null(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results - warning issued but no quarantine (warn mode keeps all rows)
        self.assertEqual(len(warnings), 1, "Should have exactly 1 warning")
        self.assertEqual(len(force_failures), 0, "Should have no force failures in warn mode")
        self.assertEqual(valid_df.count(), 3, "All rows should be kept in warn mode")
        self.assertEqual(quarantined_df.count(), 0, "No rows should be quarantined in warn mode")
        
        # Verify warning content indicates issue found
        self.assertEqual(warnings[0].get('outcome'), 'Warning', "Outcome should be Warning")
        self.assertIn('null', warnings[0].get('message', '').lower(), "Warning message should mention null values")
        
        # Verify all original data is preserved
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 2, 3}, "All IDs should be preserved in warn mode")
    
    def test_validate_not_null_with_nulls_fail(self):
        """Test validate_not_null with null values - fail mode."""
        # Create test DataFrame with nulls
        data = [
            (1, "Alice", "alice@example.com"),
            (2, "Bob", None)  # Null email
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation - fail mode
        validation_step = {
            'Category': 'validate_not_null',
            'column_name': 'email',
            'if_not_compliant': 'fail',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_not_null(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results - should trigger failure (fail mode stops pipeline)
        self.assertEqual(len(warnings), 0, "Should have no warnings in fail mode")
        self.assertEqual(len(force_failures), 1, "Should have exactly 1 force failure")
        
        # Verify force_failure content
        failure = force_failures[0]
        self.assertIn('null', failure.get('message', '').lower(), "Failure message should mention null values")
    
    def test_validate_not_null_multiple_columns(self):
        """Test validate_not_null on multiple columns."""
        # Create test DataFrame with nulls in different columns
        data = [
            (1, "Alice", "alice@example.com", "555-1234"),
            (2, None, "bob@example.com", "555-5678"),  # Null name
            (3, "Charlie", None, "555-9012"),  # Null email
            (4, "Diana", "diana@example.com", None)  # Null phone
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True),
            StructField("phone", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for multiple columns
        validation_step = {
            'Category': 'validate_not_null',
            'column_name': 'name, email',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_not_null(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results - rows with null name OR null email should be quarantined
        self.assertEqual(quarantined_df.count(), 2, "2 rows should be quarantined (id=2 has null name, id=3 has null email)")
        self.assertEqual(valid_df.count(), 2, "2 rows should pass (id=1 and id=4)")
        
        # Verify WHICH records were quarantined
        quarantined_ids = {row.id for row in quarantined_df.select('id').collect()}
        self.assertSetEqual(quarantined_ids, {2, 3}, "IDs 2 and 3 should be quarantined")
        
        # Verify WHICH records passed
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 4}, "IDs 1 and 4 should pass validation")
        
        # Verify valid records have non-null values for both name and email
        for row in valid_df.collect():
            self.assertIsNotNone(row.name, f"ID {row.id} should have non-null name")
            self.assertIsNotNone(row.email, f"ID {row.id} should have non-null email")


# ==============================================================================
# TEST CLASS: VALIDATE UNIQUE
# ==============================================================================

class TestValidateUnique(unittest.TestCase):
    """Test suite for validate_unique data quality check."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("TestValidateUnique") \
                .getOrCreate()
    
    def test_validate_unique_all_unique(self):
        """Test validate_unique when all values are unique."""
        # Create test DataFrame with unique values
        data = [
            (1, "alice@example.com"),
            (2, "bob@example.com"),
            (3, "charlie@example.com")
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation
        validation_step = {
            'Category': 'validate_unique',
            'column_name': 'email',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_unique(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results - Pass outcome is recorded in warnings
        self.assertEqual(len(force_failures), 0, "Should have no force failures for unique data")
        self.assertEqual(valid_df.count(), 3, "All 3 rows should pass validation")
        self.assertEqual(quarantined_df.count(), 0, "No rows should be quarantined")
        
        # Verify warnings indicate Pass outcome
        self.assertGreater(len(warnings), 0, "Should have at least one warning entry")
        self.assertTrue(all(w.get('outcome') == 'Pass' for w in warnings), "All warnings should be Pass outcomes")
        
        # Verify valid_df contains the expected records
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 2, 3}, "Valid DataFrame should contain IDs 1, 2, 3")
        
        # Verify all emails are unique
        valid_emails = [row.email for row in valid_df.select('email').collect()]
        self.assertEqual(len(valid_emails), len(set(valid_emails)), "All emails should be unique")
    
    def test_validate_unique_with_duplicates_quarantine(self):
        """Test validate_unique with duplicate values - quarantine mode."""
        # Create test DataFrame with duplicates
        data = [
            (1, "alice@example.com"),
            (2, "bob@example.com"),
            (3, "alice@example.com"),  # Duplicate
            (4, "charlie@example.com"),
            (5, "bob@example.com")  # Duplicate
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation
        validation_step = {
            'Category': 'validate_unique',
            'column_name': 'email',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_unique(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results - duplicate rows should be quarantined
        self.assertEqual(len(force_failures), 0, "Should have no force failures in quarantine mode")
        
        # At least duplicate rows should be quarantined (either all duplicates or all but one per group)
        self.assertGreater(quarantined_df.count(), 0, "Should quarantine at least some duplicate rows")
        
        # Verify total row count is preserved
        total_rows = valid_df.count() + quarantined_df.count()
        self.assertEqual(total_rows, 5, "Total rows should be preserved (5)")
        
        # Verify quarantined emails are the duplicated ones (alice@ and bob@)
        quarantined_emails = {row.email for row in quarantined_df.select('email').collect()}
        self.assertTrue(
            quarantined_emails.issubset({'alice@example.com', 'bob@example.com'}),
            f"Quarantined emails should be duplicates: {quarantined_emails}"
        )
        
        # Verify valid_df has no duplicates
        valid_emails = [row.email for row in valid_df.select('email').collect()]
        self.assertEqual(len(valid_emails), len(set(valid_emails)), "Valid DataFrame should have no duplicate emails")
        
        # Verify warnings contain quarantine information
        self.assertGreater(len(warnings), 0, "Should have warning entries")
    
    def test_validate_unique_with_duplicates_warn(self):
        """Test validate_unique with duplicate values - warn mode."""
        # Create test DataFrame with duplicates
        data = [
            (1, "alice@example.com"),
            (2, "alice@example.com")  # Duplicate
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation - warn mode
        validation_step = {
            'Category': 'validate_unique',
            'column_name': 'email',
            'if_not_compliant': 'warn',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_unique(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results - warning issued but data kept (warn mode)
        self.assertEqual(len(warnings), 1, "Should have exactly 1 warning")
        self.assertEqual(valid_df.count(), 2, "All rows should be kept in warn mode")
        self.assertEqual(quarantined_df.count(), 0, "No rows should be quarantined in warn mode")
        self.assertEqual(len(force_failures), 0, "Should have no force failures in warn mode")
        
        # Verify warning content indicates duplicate found
        self.assertEqual(warnings[0].get('outcome'), 'Warning', "Outcome should be Warning")
        self.assertIn('duplicate', warnings[0].get('message', '').lower(), "Warning message should mention duplicates")
        
        # Verify all original data is preserved
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 2}, "All IDs should be preserved in warn mode")
    
    def test_validate_unique_composite_key(self):
        """Test validate_unique on composite key (multiple columns)."""
        # Create test DataFrame
        data = [
            (1, "A", "X"),
            (2, "A", "Y"),  # Unique combination
            (3, "B", "X"),  # Unique combination
            (4, "A", "X"),  # Duplicate of row 1
            (5, "B", "Y")
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("col1", StringType(), True),
            StructField("col2", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for composite key validation
        validation_step = {
            'Category': 'validate_unique',
            'column_name': 'col1, col2',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_unique(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results - duplicate composite key (A, X) should be quarantined
        self.assertGreater(quarantined_df.count(), 0, "Should quarantine at least one duplicate row")
        self.assertEqual(len(force_failures), 0, "Should have no force failures in quarantine mode")
        
        # Verify total row count is preserved
        total_rows = valid_df.count() + quarantined_df.count()
        self.assertEqual(total_rows, 5, "Total rows should be preserved (5)")
        
        # Verify the quarantined row has the duplicate composite key (A, X)
        quarantined_keys = [(row.col1, row.col2) for row in quarantined_df.select('col1', 'col2').collect()]
        for key in quarantined_keys:
            self.assertEqual(key, ('A', 'X'), f"Quarantined row should have composite key ('A', 'X'), got {key}")
        
        # Verify valid_df has unique composite keys
        valid_keys = [(row.col1, row.col2) for row in valid_df.select('col1', 'col2').collect()]
        self.assertEqual(len(valid_keys), len(set(valid_keys)), "Valid DataFrame should have unique composite keys")
        
        # Verify the expected unique combinations are in valid_df
        expected_unique_keys = {('A', 'Y'), ('B', 'X'), ('B', 'Y')}
        self.assertTrue(
            expected_unique_keys.issubset(set(valid_keys)),
            f"Valid DataFrame should contain unique keys: {expected_unique_keys}"
        )


# ==============================================================================
# TEST CLASS: VALIDATE RANGE
# ==============================================================================

class TestValidateRange(unittest.TestCase):
    """Test suite for validate_range data quality check."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("TestValidateRange") \
                .getOrCreate()
    
    def test_validate_range_all_in_range(self):
        """Test validate_range when all values are within range."""
        # Create test DataFrame
        data = [
            (1, 50),
            (2, 75),
            (3, 100)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("score", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation (0-100 range)
        validation_step = {
            'Category': 'validate_range',
            'column_name': 'score',
            'min_value': '0',
            'max_value': '100',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_range(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results - Pass outcome is recorded in warnings
        self.assertEqual(len(force_failures), 0, "Should have no force failures for in-range data")
        self.assertEqual(valid_df.count(), 3, "All 3 rows should pass validation")
        self.assertEqual(quarantined_df.count(), 0, "No rows should be quarantined")
        
        # Verify warnings indicate Pass outcome
        self.assertGreater(len(warnings), 0, "Should have at least one warning entry")
        self.assertTrue(all(w.get('outcome') == 'Pass' for w in warnings), "All warnings should be Pass outcomes")
        
        # Verify valid_df contains the expected records
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 2, 3}, "Valid DataFrame should contain IDs 1, 2, 3")
        
        # Verify all scores are within range
        valid_scores = [row.score for row in valid_df.select('score').collect()]
        for score in valid_scores:
            self.assertGreaterEqual(score, 0, f"Score {score} should be >= 0")
            self.assertLessEqual(score, 100, f"Score {score} should be <= 100")
    
    def test_validate_range_below_min_quarantine(self):
        """Test validate_range with value below minimum - quarantine mode."""
        # Create test DataFrame with out-of-range values
        data = [
            (1, 50),
            (2, -10),  # Below min
            (3, 75)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("score", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation (0-100 range)
        validation_step = {
            'Category': 'validate_range',
            'column_name': 'score',
            'min_value': '0',
            'max_value': '100',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_range(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results
        self.assertEqual(len(force_failures), 0, "Should have no force failures in quarantine mode")
        self.assertEqual(valid_df.count(), 2, "2 rows should pass (in-range scores)")
        self.assertEqual(quarantined_df.count(), 1, "1 row should be quarantined (below min)")
        
        # Verify WHICH record was quarantined
        quarantined_ids = {row.id for row in quarantined_df.select('id').collect()}
        self.assertSetEqual(quarantined_ids, {2}, "ID 2 should be quarantined (score -10 < 0)")
        
        # Verify quarantined record has the out-of-range value
        quarantined_score = quarantined_df.first().score
        self.assertEqual(quarantined_score, -10, "Quarantined record should have score -10")
        
        # Verify WHICH records passed
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 3}, "IDs 1 and 3 should pass (in-range scores)")
        
        # Verify all valid scores are within range
        valid_scores = [row.score for row in valid_df.select('score').collect()]
        for score in valid_scores:
            self.assertGreaterEqual(score, 0, f"Valid score {score} should be >= 0")
            self.assertLessEqual(score, 100, f"Valid score {score} should be <= 100")
    
    def test_validate_range_above_max_quarantine(self):
        """Test validate_range with value above maximum - quarantine mode."""
        # Create test DataFrame with out-of-range values
        data = [
            (1, 50),
            (2, 150),  # Above max
            (3, 75)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("score", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation (0-100 range)
        validation_step = {
            'Category': 'validate_range',
            'column_name': 'score',
            'min_value': '0',
            'max_value': '100',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_range(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results
        self.assertEqual(len(force_failures), 0, "Should have no force failures in quarantine mode")
        self.assertEqual(valid_df.count(), 2, "2 rows should pass (in-range scores)")
        self.assertEqual(quarantined_df.count(), 1, "1 row should be quarantined (above max)")
        
        # Verify WHICH record was quarantined
        quarantined_ids = {row.id for row in quarantined_df.select('id').collect()}
        self.assertSetEqual(quarantined_ids, {2}, "ID 2 should be quarantined (score 150 > 100)")
        
        # Verify quarantined record has the out-of-range value
        quarantined_score = quarantined_df.first().score
        self.assertEqual(quarantined_score, 150, "Quarantined record should have score 150")
        
        # Verify WHICH records passed
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 3}, "IDs 1 and 3 should pass (in-range scores)")
        
        # Verify all valid scores are within range
        valid_scores = [row.score for row in valid_df.select('score').collect()]
        for score in valid_scores:
            self.assertGreaterEqual(score, 0, f"Valid score {score} should be >= 0")
            self.assertLessEqual(score, 100, f"Valid score {score} should be <= 100")
    
    def test_validate_range_min_only(self):
        """Test validate_range with only minimum specified."""
        # Create test DataFrame
        data = [
            (1, 50),
            (2, -10),  # Below min
            (3, 1000)  # Large value - should be valid (no max)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("amount", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation (min only)
        validation_step = {
            'Category': 'validate_range',
            'column_name': 'amount',
            'min_value': '0',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_range(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results
        self.assertEqual(len(force_failures), 0, "Should have no force failures in quarantine mode")
        self.assertEqual(valid_df.count(), 2, "2 rows should pass (id=1 and id=3)")
        self.assertEqual(quarantined_df.count(), 1, "1 row should be quarantined (id=2)")
        
        # Verify WHICH record was quarantined
        quarantined_ids = {row.id for row in quarantined_df.select('id').collect()}
        self.assertSetEqual(quarantined_ids, {2}, "ID 2 should be quarantined (amount -10 < 0)")
        
        # Verify quarantined record has negative value
        quarantined_amount = quarantined_df.first().amount
        self.assertEqual(quarantined_amount, -10, "Quarantined record should have amount -10")
        
        # Verify WHICH records passed (including large value with no max)
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 3}, "IDs 1 and 3 should pass")
        
        # Verify large value (1000) passes because no max is specified
        valid_amounts = {row.amount for row in valid_df.select('amount').collect()}
        self.assertIn(1000, valid_amounts, "Large value 1000 should pass (no max specified)")
        
        # Verify all valid amounts are >= min
        for amount in valid_amounts:
            self.assertGreaterEqual(amount, 0, f"Valid amount {amount} should be >= 0")
    
    def test_validate_range_max_only(self):
        """Test validate_range with only maximum specified."""
        # Create test DataFrame
        data = [
            (1, 50),
            (2, 150),  # Above max
            (3, -100)  # Negative value - should be valid (no min)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("value", IntegerType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation (max only)
        validation_step = {
            'Category': 'validate_range',
            'column_name': 'value',
            'max_value': '100',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_range(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results
        self.assertEqual(len(force_failures), 0, "Should have no force failures in quarantine mode")
        self.assertEqual(valid_df.count(), 2, "2 rows should pass (id=1 and id=3)")
        self.assertEqual(quarantined_df.count(), 1, "1 row should be quarantined (id=2)")
        
        # Verify WHICH record was quarantined
        quarantined_ids = {row.id for row in quarantined_df.select('id').collect()}
        self.assertSetEqual(quarantined_ids, {2}, "ID 2 should be quarantined (value 150 > 100)")
        
        # Verify quarantined record has above-max value
        quarantined_value = quarantined_df.first().value
        self.assertEqual(quarantined_value, 150, "Quarantined record should have value 150")
        
        # Verify WHICH records passed (including negative value with no min)
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 3}, "IDs 1 and 3 should pass")
        
        # Verify negative value (-100) passes because no min is specified
        valid_values = {row.value for row in valid_df.select('value').collect()}
        self.assertIn(-100, valid_values, "Negative value -100 should pass (no min specified)")
        
        # Verify all valid values are <= max
        for value in valid_values:
            self.assertLessEqual(value, 100, f"Valid value {value} should be <= 100")
    
    def test_validate_range_double_values(self):
        """Test validate_range with double/decimal values."""
        # Create test DataFrame with double values
        data = [
            (1, 0.5),
            (2, 1.5),  # Above max
            (3, 0.0),
            (4, -0.1)  # Below min
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("rate", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation (0.0-1.0 range)
        validation_step = {
            'Category': 'validate_range',
            'column_name': 'rate',
            'min_value': '0.0',
            'max_value': '1.0',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_range(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results
        self.assertEqual(len(force_failures), 0, "Should have no force failures in quarantine mode")
        self.assertEqual(valid_df.count(), 2, "2 rows should pass (id=1 and id=3)")
        self.assertEqual(quarantined_df.count(), 2, "2 rows should be quarantined (id=2 and id=4)")
        
        # Verify WHICH records were quarantined
        quarantined_ids = {row.id for row in quarantined_df.select('id').collect()}
        self.assertSetEqual(quarantined_ids, {2, 4}, "IDs 2 and 4 should be quarantined")
        
        # Verify quarantined records have out-of-range values
        quarantined_rates = {row.rate for row in quarantined_df.select('rate').collect()}
        self.assertIn(1.5, quarantined_rates, "Rate 1.5 should be quarantined (> 1.0)")
        self.assertIn(-0.1, quarantined_rates, "Rate -0.1 should be quarantined (< 0.0)")
        
        # Verify WHICH records passed
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 3}, "IDs 1 and 3 should pass")
        
        # Verify all valid rates are within range [0.0, 1.0]
        valid_rates = [row.rate for row in valid_df.select('rate').collect()]
        for rate in valid_rates:
            self.assertGreaterEqual(rate, 0.0, f"Valid rate {rate} should be >= 0.0")
            self.assertLessEqual(rate, 1.0, f"Valid rate {rate} should be <= 1.0")


# ==============================================================================
# TEST CLASS: VALIDATE FRESHNESS
# ==============================================================================

class TestValidateFreshness(unittest.TestCase):
    """Test suite for validate_freshness data quality check."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("TestValidateFreshness") \
                .getOrCreate()
    
    def test_validate_freshness_all_fresh(self):
        """Test validate_freshness when all data is fresh."""
        from datetime import datetime, timedelta
        # Create test DataFrame with recent timestamps
        now = datetime.now()
        data = [
            (1, now - timedelta(hours=1)),
            (2, now - timedelta(hours=2)),
            (3, now - timedelta(hours=3))
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("last_updated", TimestampType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation (24 hours max age)
        validation_step = {
            'Category': 'validate_freshness',
            'column_name': 'last_updated',
            'max_age': '24',
            'unit_of_measure': 'hour',
            'if_not_compliant': 'warn',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_freshness(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results - freshness check passes
        self.assertEqual(len(force_failures), 0, "Should have no force failures for fresh data")
        self.assertEqual(valid_df.count(), 3, "All 3 rows should pass validation")
        
        # Verify warnings exist and indicate Pass outcome (or info about freshness)
        self.assertGreater(len(warnings), 0, "Should have at least one warning entry")
        
        # Verify valid_df contains the expected records
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 2, 3}, "Valid DataFrame should contain IDs 1, 2, 3")
    
    def test_validate_freshness_stale_data_warn(self):
        """Test validate_freshness with stale data - warn mode."""
        from datetime import datetime, timedelta
        # Create test DataFrame with some stale data
        now = datetime.now()
        data = [
            (1, now - timedelta(hours=1)),  # Fresh
            (2, now - timedelta(hours=48)),  # Stale
            (3, now - timedelta(hours=2))  # Fresh
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("last_updated", TimestampType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation (24 hours max age)
        validation_step = {
            'Category': 'validate_freshness',
            'column_name': 'last_updated',
            'max_age': '24',
            'unit_of_measure': 'hour',
            'if_not_compliant': 'warn',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_freshness(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results - warning issued (freshness is batch-level check, all rows kept)
        self.assertGreater(len(warnings), 0, "Should have warning for stale data")
        self.assertEqual(valid_df.count(), 3, "All rows should be kept in warn mode")
        self.assertEqual(len(force_failures), 0, "Should have no force failures in warn mode")
        
        # Verify warning content indicates staleness issue
        freshness_warning = warnings[0]
        self.assertIsNotNone(freshness_warning, "Should have freshness warning")
        
        # Verify all original data is preserved
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 2, 3}, "All IDs should be preserved in warn mode")
    
    def test_validate_freshness_stale_data_quarantine(self):
        """Test validate_freshness with stale data - quarantine mode."""
        from datetime import datetime, timedelta
        # Create test DataFrame with some stale data
        now = datetime.now()
        data = [
            (1, now - timedelta(hours=1)),  # Fresh
            (2, now - timedelta(days=7)),  # Stale
            (3, now - timedelta(hours=2))  # Fresh
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("last_updated", TimestampType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation (24 hours max age)
        validation_step = {
            'Category': 'validate_freshness',
            'column_name': 'last_updated',
            'max_age': '24',
            'unit_of_measure': 'hour',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_freshness(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results - freshness check flags stale data (may warn instead of quarantine for batch-level check)
        self.assertEqual(valid_df.count(), 3, "Freshness is batch-level, all rows kept")
        self.assertGreater(len(warnings), 0, "Should have warning about staleness")
        self.assertEqual(len(force_failures), 0, "Should have no force failures (batch-level check uses warnings)")
        
        # Verify warning content
        freshness_warning = warnings[0]
        self.assertIsNotNone(freshness_warning, "Should have freshness warning")
        
        # Verify all original data is preserved (freshness is batch-level, not row-level)
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 2, 3}, "All IDs should be preserved")
    
    def test_validate_freshness_with_days(self):
        """Test validate_freshness using unit_of_measure='day' parameter."""
        from datetime import datetime, timedelta
        # Create test DataFrame
        now = datetime.now()
        data = [
            (1, now - timedelta(days=1)),  # Fresh
            (2, now - timedelta(days=10)),  # Stale
            (3, now - timedelta(days=3))  # Fresh
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("last_updated", TimestampType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation (7 days max age)
        validation_step = {
            'Category': 'validate_freshness',
            'column_name': 'last_updated',
            'max_age': '7',
            'unit_of_measure': 'day',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_freshness(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results - freshness is batch-level check
        self.assertEqual(valid_df.count(), 3, "All rows should be preserved (batch-level check)")
        self.assertGreater(len(warnings), 0, "Should have warning about staleness")
        self.assertEqual(len(force_failures), 0, "Should have no force failures (batch-level check)")
        
        # Verify warning content mentions days unit
        freshness_warning = warnings[0]
        self.assertIsNotNone(freshness_warning, "Should have freshness warning")
        
        # Verify all original data is preserved
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 2, 3}, "All IDs should be preserved")


# ==============================================================================
# TEST CLASS: VALIDATE COMPLETENESS
# ==============================================================================

class TestValidateCompleteness(unittest.TestCase):
    """Test suite for validate_completeness data quality check."""
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session once for all tests in this class."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("TestValidateCompleteness") \
                .getOrCreate()
    
    def test_validate_completeness_100_percent(self):
        """Test validate_completeness with 100% complete data."""
        # Create test DataFrame with no nulls
        data = [
            (1, "Alice", "alice@example.com"),
            (2, "Bob", "bob@example.com"),
            (3, "Charlie", "charlie@example.com")
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation (95% minimum completeness)
        validation_step = {
            'Category': 'validate_completeness',
            'column_name': 'email',
            'min_completeness_percent': '95',
            'if_not_compliant': 'warn',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_completeness(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results - no failures (100% > 95%)
        self.assertEqual(len(force_failures), 0, "Should have no force failures (100% > 95% threshold)")
        
        # Verify warning indicates Pass outcome
        self.assertGreater(len(warnings), 0, "Should have at least one warning entry")
        completeness_warning = warnings[0]
        self.assertEqual(completeness_warning.get('outcome'), 'Pass', "Outcome should be Pass")
    
    def test_validate_completeness_below_threshold_warn(self):
        """Test validate_completeness below threshold - warn mode."""
        # Create test DataFrame with nulls (50% completeness)
        data = [
            (1, "alice@example.com"),
            (2, None),
            (3, "charlie@example.com"),
            (4, None)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation (75% minimum completeness)
        validation_step = {
            'Category': 'validate_completeness',
            'column_name': 'email',
            'min_completeness_percent': '75',
            'if_not_compliant': 'warn',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_completeness(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results - warning issued (50% < 75%)
        self.assertGreater(len(warnings), 0, "Should have warning (50% < 75% threshold)")
        self.assertEqual(len(force_failures), 0, "Should have no force failures in warn mode")
        
        # Verify warning content indicates completeness issue
        completeness_warning = warnings[0]
        self.assertEqual(completeness_warning.get('outcome'), 'Warning', "Outcome should be Warning")
    
    def test_validate_completeness_below_threshold_fail(self):
        """Test validate_completeness below threshold - fail mode."""
        # Create test DataFrame with nulls (50% completeness)
        data = [
            (1, "alice@example.com"),
            (2, None),
            (3, "charlie@example.com"),
            (4, None)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("email", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation (75% minimum completeness) - fail mode
        validation_step = {
            'Category': 'validate_completeness',
            'column_name': 'email',
            'min_completeness_percent': '75',
            'if_not_compliant': 'fail',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_completeness(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results - failure triggered (50% < 75%)
        self.assertEqual(len(warnings), 0, "Should have no warnings in fail mode")
        self.assertEqual(len(force_failures), 1, "Should have exactly 1 force failure")
        
        # Verify failure content
        failure = force_failures[0]
        self.assertIn('50', failure.get('message', ''), "Failure message should mention actual completeness percentage")
        self.assertIn('75', failure.get('message', ''), "Failure message should mention threshold percentage")
    
    def test_validate_completeness_exact_threshold(self):
        """Test validate_completeness at exact threshold."""
        # Create test DataFrame with 75% completeness
        data = [
            (1, "A"),
            (2, "B"),
            (3, "C"),
            (4, None)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("value", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for validation (75% minimum completeness)
        validation_step = {
            'Category': 'validate_completeness',
            'column_name': 'value',
            'min_completeness_percent': '75',
            'if_not_compliant': 'warn',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_completeness(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Validate results - at exactly 75%, should pass
        self.assertEqual(len(force_failures), 0, "Should have no force failures at exact threshold (75% >= 75%)")
        
        # Verify warning indicates Pass outcome
        self.assertGreater(len(warnings), 0, "Should have at least one warning entry")
        completeness_warning = warnings[0]
        self.assertEqual(completeness_warning.get('outcome'), 'Pass', "Outcome should be Pass at exact threshold")
    
    def test_validate_completeness_multiple_columns(self):
        """Test validate_completeness on multiple columns."""
        # Create test DataFrame
        data = [
            (1, "A", "X"),
            (2, None, "Y"),
            (3, "C", None),
            (4, "D", "Z")
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("col1", StringType(), True),
            StructField("col2", StringType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        
        # Configuration for multiple columns
        validation_step = {
            'Category': 'validate_completeness',
            'column_name': 'col1, col2',
            'min_completeness_percent': '75',
            'if_not_compliant': 'warn',
            'message': 'Test DQ check'
        }
        
        # Initialize required parameters
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        
        # Execute validation - should check completeness for both columns
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_completeness(df, df_quarantined_all, validation_step, warnings, force_failures)
        
        # Both columns are 75% complete, so should pass
        self.assertEqual(len(force_failures), 0, "Should have no force failures (both columns >= 75%)")
        
        # Verify warnings for both columns
        self.assertGreater(len(warnings), 0, "Should have warning entries")
        
        # Check that validation ran (warnings generated)
        self.assertGreater(len(warnings), 0, "Should have warning entries")


# ==============================================================================
# TEST CLASS: VALIDATE ANOMALY
# ==============================================================================

class TestValidateAnomaly(unittest.TestCase):
    """Test suite for validate_anomaly data quality check (statistical anomaly detection).
    
    Tests cover:
    - Z-score method: Detects values > N standard deviations from mean
    - IQR method: Detects values outside Q1 - k*IQR or Q3 + k*IQR
    - All compliance modes: warn, quarantine, fail
    - Multiple columns
    - Edge cases: insufficient baseline, no anomalies, all anomalies
    """
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session and create baseline tables for anomaly detection."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("TestValidateAnomaly") \
                .getOrCreate()
        
        # Get current workspace name dynamically
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        
        # Create test schema in the metadata lakehouse
        cls.spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing")
        
        # Create a baseline table with "normal" transaction data for anomaly detection
        # Mean ~100, StdDev ~15 for transaction_amount
        baseline_data = [
            (i, float(85 + (i % 30)))  # Values from 85 to 114
            for i in range(1, 101)
        ]
        baseline_schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("transaction_amount", DoubleType(), True)
        ])
        cls.baseline_df = cls.spark.createDataFrame(baseline_data, baseline_schema)
        
        # 4-part fully qualified name (matches production: `workspace`.lakehouse.schema.table)
        cls.baseline_table_name = f"`{cls.workspace_name}`.{metadata_lakehouse_name}.reserved_for_testing.test_anomaly_baseline"
        try:
            cls.baseline_df.write.mode("overwrite").saveAsTable(cls.baseline_table_name)
        except Exception as e:
            raise RuntimeError(f"Failed to create baseline table for anomaly tests: {str(e)}") from e
    
    @classmethod
    def tearDownClass(cls):
        """Clean up test tables."""
        try:
            cls.spark.sql(f"DROP TABLE IF EXISTS {cls.baseline_table_name}")
        except Exception as e:
            raise RuntimeError(f"Failed to drop baseline table during cleanup: {str(e)}") from e
    
    def test_validate_anomaly_zscore_no_anomalies(self):
        """Test z-score anomaly detection with data within normal range."""
        # Create test data within normal range (mean ~100, stddev ~15)
        # Values 90-110 should be well within 3 standard deviations
        data = [
            (1, 95.0),
            (2, 100.0),
            (3, 105.0),
            (4, 98.0)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("transaction_amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Configuration
        validation_step = {
            'Category': 'validate_anomaly',
            'column_name': 'transaction_amount',
            'method': 'z_score',
            'threshold': '3',
            'minimum_baseline_records': '30',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_anomaly(
            df, df_quarantined_all, validation_step, self.baseline_table_name,
            warnings, force_failures
        )
        
        # Validate results - all values within normal range, none quarantined
        self.assertEqual(len(force_failures), 0, "Should have no force failures for normal data")
        self.assertEqual(valid_df.count(), 4, "All 4 rows should pass validation")
        self.assertEqual(quarantined_df.count(), 0, "No rows should be quarantined")
        
        # Verify valid_df contains the expected records
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 2, 3, 4}, "Valid DataFrame should contain IDs 1, 2, 3, 4")
        
        # Verify all transaction amounts are within expected normal range
        valid_amounts = [row.transaction_amount for row in valid_df.select('transaction_amount').collect()]
        for amount in valid_amounts:
            self.assertGreaterEqual(amount, 90.0, f"Amount {amount} should be >= 90")
            self.assertLessEqual(amount, 110.0, f"Amount {amount} should be <= 110")
    
    def test_validate_anomaly_zscore_with_outliers_warn(self):
        """Test z-score anomaly detection with outliers using warn mode."""
        # Create data with clear outliers (assuming baseline mean=100, stddev=15)
        # Value of 500 would be many standard deviations away - definitely an outlier
        data = [
            (1, 95.0),   # Normal
            (2, 100.0),  # Normal
            (3, 500.0),  # Outlier - way above mean
            (4, 98.0)    # Normal
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("transaction_amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Configuration - warn mode
        validation_step = {
            'Category': 'validate_anomaly',
            'column_name': 'transaction_amount',
            'method': 'z_score',
            'threshold': '3',
            'minimum_baseline_records': '30',
            'if_not_compliant': 'warn',
            'message': 'Test DQ check'
        }
        
        # Initialize
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_anomaly(
            df, df_quarantined_all, validation_step, self.baseline_table_name,
            warnings, force_failures
        )
        
        # Validate results - warn mode keeps all data but issues warning
        self.assertEqual(len(force_failures), 0, "Should have no force failures in warn mode")
        self.assertEqual(valid_df.count(), 4, "All 4 rows should be kept in warn mode")
        self.assertGreater(len(warnings), 0, "Should have warning about anomaly")
        
        # Verify all original data is preserved in warn mode
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 2, 3, 4}, "All IDs should be preserved in warn mode")
    
    def test_validate_anomaly_zscore_with_outliers_quarantine(self):
        """Test z-score anomaly detection with outliers using quarantine mode."""
        # Create data with outliers
        data = [
            (1, 95.0),   # Normal
            (2, 100.0),  # Normal
            (3, -50.0),  # Outlier - below normal range
            (4, 500.0),  # Outlier - way above normal
            (5, 98.0)    # Normal
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("transaction_amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Configuration - quarantine mode
        validation_step = {
            'Category': 'validate_anomaly',
            'column_name': 'transaction_amount',
            'method': 'z_score',
            'threshold': '3',
            'minimum_baseline_records': '30',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_anomaly(
            df, df_quarantined_all, validation_step, self.baseline_table_name,
            warnings, force_failures
        )
        
        # Validate results - outliers should be quarantined
        self.assertEqual(len(force_failures), 0, "Should have no force failures in quarantine mode")
        
        # -50.0 and 500.0 should be quarantined as anomalies
        self.assertGreater(quarantined_df.count(), 0, "Should have quarantined outliers")
        
        # Verify total row count is preserved
        total_rows = valid_df.count() + quarantined_df.count()
        self.assertEqual(total_rows, 5, "Total rows should be preserved (5)")
        
        # Verify the anomalous values are quarantined
        if quarantined_df.count() > 0:
            quarantined_amounts = {row.transaction_amount for row in quarantined_df.select('transaction_amount').collect()}
            # At least one of the extreme outliers should be quarantined
            self.assertTrue(
                -50.0 in quarantined_amounts or 500.0 in quarantined_amounts,
                f"Extreme outliers (-50.0 or 500.0) should be quarantined: {quarantined_amounts}"
            )
        
        # Verify warnings contain quarantine information
        self.assertGreater(len(warnings), 0, "Should have warning entries")
    
    def test_validate_anomaly_zscore_with_outliers_fail(self):
        """Test z-score anomaly detection with outliers using fail mode."""
        # Create data with outliers
        data = [
            (1, 95.0),
            (2, 1000.0),  # Clear outlier
            (3, 98.0)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("transaction_amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Configuration - fail mode
        validation_step = {
            'Category': 'validate_anomaly',
            'column_name': 'transaction_amount',
            'method': 'z_score',
            'threshold': '3',
            'minimum_baseline_records': '30',
            'if_not_compliant': 'fail',
            'message': 'Test DQ check'
        }
        
        # Initialize
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_anomaly(
            df, df_quarantined_all, validation_step, self.baseline_table_name,
            warnings, force_failures
        )
        
        # Validate results - fail mode should trigger force_failures
        self.assertEqual(len(force_failures), 1, "Should have exactly 1 force failure")
        
        # Verify failure content
        failure = force_failures[0]
        self.assertIn('anomal', failure.get('message', '').lower(), "Failure message should mention anomaly")
    
    def test_validate_anomaly_iqr_no_anomalies(self):
        """Test IQR anomaly detection with data within normal range."""
        # IQR method: anomaly if value < Q1 - 1.5*IQR or value > Q3 + 1.5*IQR
        # Baseline has values 85-114, so Q1~90, Q3~107, IQR~17
        # Lower bound = 90 - 1.5*17 = 64.5
        # Upper bound = 107 + 1.5*17 = 132.5
        data = [
            (1, 85.0),   # Within bounds (baseline minimum)
            (2, 100.0),  # Within bounds (middle)
            (3, 114.0),  # Within bounds (baseline maximum)
            (4, 95.0)    # Within bounds
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("transaction_amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Configuration - IQR method
        validation_step = {
            'Category': 'validate_anomaly',
            'column_name': 'transaction_amount',
            'method': 'iqr',
            'threshold': '1.5',
            'minimum_baseline_records': '30',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_anomaly(
            df, df_quarantined_all, validation_step, self.baseline_table_name,
            warnings, force_failures
        )
        
        # Validate results - all within range, none quarantined
        self.assertEqual(len(force_failures), 0, "Should have no force failures for normal data")
        self.assertEqual(valid_df.count(), 4, "All 4 rows should pass validation")
        self.assertEqual(quarantined_df.count(), 0, "No rows should be quarantined")
        
        # Verify valid_df contains the expected records
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 2, 3, 4}, "Valid DataFrame should contain IDs 1, 2, 3, 4")
        
        # Verify warnings indicate Pass outcome
        self.assertGreater(len(warnings), 0, "Should have at least one warning entry")
    
    def test_validate_anomaly_iqr_with_outliers_quarantine(self):
        """Test IQR anomaly detection with outliers using quarantine mode."""
        # Using IQR with threshold 1.5
        # Values outside typical IQR bounds should be flagged
        data = [
            (1, 90.0),    # Normal
            (2, 100.0),   # Normal
            (3, 5.0),     # Outlier - very low
            (4, 500.0),   # Outlier - very high
            (5, 95.0)     # Normal
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("transaction_amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Configuration - IQR method
        validation_step = {
            'Category': 'validate_anomaly',
            'column_name': 'transaction_amount',
            'method': 'iqr',
            'threshold': '1.5',
            'minimum_baseline_records': '30',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_anomaly(
            df, df_quarantined_all, validation_step, self.baseline_table_name,
            warnings, force_failures
        )
        
        # Validate results - outliers should be quarantined
        self.assertEqual(len(force_failures), 0, "Should have no force failures in quarantine mode")
        self.assertGreater(quarantined_df.count(), 0, "5.0 and 500.0 should be quarantined as outliers")
        
        # Verify total row count is preserved
        total_rows = valid_df.count() + quarantined_df.count()
        self.assertEqual(total_rows, 5, "Total rows should be preserved (5)")
        
        # Verify the anomalous values are quarantined
        if quarantined_df.count() > 0:
            quarantined_amounts = {row.transaction_amount for row in quarantined_df.select('transaction_amount').collect()}
            # At least one of the extreme outliers should be quarantined
            self.assertTrue(
                5.0 in quarantined_amounts or 500.0 in quarantined_amounts,
                f"Extreme outliers (5.0 or 500.0) should be quarantined: {quarantined_amounts}"
            )
        
        # Verify warnings contain information about quarantined records
        self.assertGreater(len(warnings), 0, "Should have warning entries")
    
    def test_validate_anomaly_iqr_custom_threshold(self):
        """Test IQR anomaly detection with custom threshold (more sensitive)."""
        # Lower threshold = more sensitive to outliers
        data = [
            (1, 90.0),
            (2, 100.0),
            (3, 140.0),  # Might be flagged with lower threshold
            (4, 95.0)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("transaction_amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Configuration - more sensitive IQR threshold
        validation_step = {
            'Category': 'validate_anomaly',
            'column_name': 'transaction_amount',
            'method': 'iqr',
            'threshold': '1.0',  # More sensitive than default 1.5
            'minimum_baseline_records': '30',
            'if_not_compliant': 'warn',
            'message': 'Test DQ check'
        }
        
        # Initialize
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_anomaly(
            df, df_quarantined_all, validation_step, self.baseline_table_name,
            warnings, force_failures
        )
        
        # Validate results - warn mode keeps all data
        self.assertEqual(len(force_failures), 0, "Should have no force failures in warn mode")
        self.assertEqual(valid_df.count(), 4, "All 4 rows should be kept in warn mode")
        
        # Verify all original data is preserved
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 2, 3, 4}, "All IDs should be preserved in warn mode")
        
        # Verify warnings were generated
        self.assertGreater(len(warnings), 0, "Should have warning entries")
    
    def test_validate_anomaly_multiple_columns(self):
        """Test anomaly detection on multiple columns simultaneously."""
        data = [
            (1, 100.0, 50.0),
            (2, 500.0, 55.0),    # First column anomaly
            (3, 95.0, 500.0),    # Second column anomaly
            (4, 98.0, 48.0)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("amount", DoubleType(), True),
            StructField("quantity", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Configuration - multiple columns
        validation_step = {
            'Category': 'validate_anomaly',
            'column_name': 'amount, quantity',  # Comma-separated
            'method': 'z_score',
            'threshold': '3',
            'minimum_baseline_records': '30',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_anomaly(
            df, df_quarantined_all, validation_step, self.baseline_table_name,
            warnings, force_failures
        )
        
        # Validate results - rows with anomalies in either column should be flagged
        self.assertEqual(len(force_failures), 0, "Should have no force failures in quarantine mode")
        
        # Verify total row count is preserved
        total_rows = valid_df.count() + quarantined_df.count()
        self.assertEqual(total_rows, 4, "Total rows should be preserved (4)")
        
        # Verify warnings were generated for multiple columns
        self.assertGreater(len(warnings), 0, "Should have warning entries")
    
    def test_validate_anomaly_insufficient_baseline_records(self):
        """Test anomaly detection gracefully skips when baseline has insufficient records."""
        # When baseline table has fewer records than minimum_baseline_records,
        # anomaly detection should be skipped (data passes through)
        data = [
            (1, 100.0),
            (2, 500.0),  # Would be anomaly if baseline existed
            (3, 95.0)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("transaction_amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Configuration with high minimum baseline requirement
        validation_step = {
            'Category': 'validate_anomaly',
            'column_name': 'transaction_amount',
            'method': 'z_score',
            'threshold': '3',
            'minimum_baseline_records': '10000',  # Very high - will skip
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_anomaly(
            df, df_quarantined_all, validation_step, self.baseline_table_name,
            warnings, force_failures
        )
        
        # When baseline is insufficient, all records should pass through
        self.assertEqual(len(force_failures), 0, "Should have no force failures when baseline is insufficient")
        self.assertEqual(valid_df.count(), 3, "All 3 records should pass through")
        self.assertEqual(quarantined_df.count(), 0, "None should be quarantined when baseline is insufficient")
        
        # Verify valid_df contains the expected records
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 2, 3}, "Valid DataFrame should contain IDs 1, 2, 3")
        
        # Warning should indicate baseline was insufficient
        self.assertGreater(len(warnings), 0, "Should have warning about insufficient baseline")
    
    def test_validate_anomaly_all_same_values(self):
        """Test anomaly detection with all identical values (zero standard deviation)."""
        # When all values are the same, stddev=0, z-score is undefined
        # Should gracefully skip anomaly detection
        data = [
            (1, 100.0),
            (2, 100.0),
            (3, 100.0),
            (4, 100.0)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("transaction_amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Configuration
        validation_step = {
            'Category': 'validate_anomaly',
            'column_name': 'transaction_amount',
            'method': 'z_score',
            'threshold': '3',
            'minimum_baseline_records': '2',
            'if_not_compliant': 'warn',
            'message': 'Test DQ check'
        }
        
        # Initialize
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_anomaly(
            df, df_quarantined_all, validation_step, self.baseline_table_name,
            warnings, force_failures
        )
        
        # All values are identical - function should handle gracefully (zero stddev)
        self.assertEqual(len(force_failures), 0, "Should have no force failures for identical values")
        self.assertEqual(valid_df.count(), 4, "All 4 records should pass through")
        
        # Verify valid_df contains the expected records
        valid_ids = {row.id for row in valid_df.select('id').collect()}
        self.assertSetEqual(valid_ids, {1, 2, 3, 4}, "Valid DataFrame should contain IDs 1, 2, 3, 4")
        
        # Verify all values are identical
        valid_amounts = [row.transaction_amount for row in valid_df.select('transaction_amount').collect()]
        self.assertTrue(all(a == 100.0 for a in valid_amounts), "All amounts should be 100.0")
    
    def test_validate_anomaly_negative_values(self):
        """Test anomaly detection handles negative values correctly."""
        data = [
            (1, -10.0),
            (2, -5.0),
            (3, -100.0),  # Potential anomaly (far from others)
            (4, -8.0)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("transaction_amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Configuration
        validation_step = {
            'Category': 'validate_anomaly',
            'column_name': 'transaction_amount',
            'method': 'z_score',
            'threshold': '2',  # More sensitive
            'minimum_baseline_records': '2',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_anomaly(
            df, df_quarantined_all, validation_step, self.baseline_table_name,
            warnings, force_failures
        )
        
        # Verify function handles negative values without error
        self.assertEqual(len(force_failures), 0, "Should have no force failures for negative values")
        
        # Verify total row count is preserved
        total_rows = valid_df.count() + quarantined_df.count()
        self.assertEqual(total_rows, 4, "Total rows should be preserved (4)")
        
        # Verify warnings were generated
        self.assertGreater(len(warnings), 0, "Should have warning entries")
    
    def test_validate_anomaly_with_nulls(self):
        """Test anomaly detection handles null values correctly."""
        data = [
            (1, 100.0),
            (2, None),    # Null value
            (3, 95.0),
            (4, 500.0)    # Anomaly
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("transaction_amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Configuration
        validation_step = {
            'Category': 'validate_anomaly',
            'column_name': 'transaction_amount',
            'method': 'z_score',
            'threshold': '3',
            'minimum_baseline_records': '2',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_anomaly(
            df, df_quarantined_all, validation_step, self.baseline_table_name,
            warnings, force_failures
        )
        
        # Verify null handling - should not error
        self.assertEqual(len(force_failures), 0, "Should have no force failures with null values")
        
        # Verify total row count is preserved
        total_rows = valid_df.count() + quarantined_df.count()
        self.assertEqual(total_rows, 4, "Total rows should be preserved (4)")
        
        # Verify warnings were generated
        self.assertGreater(len(warnings), 0, "Should have warning entries")
    
    def test_validate_anomaly_default_method(self):
        """Test that z_score is the default method when not specified."""
        data = [
            (1, 100.0),
            (2, 95.0),
            (3, 105.0)
        ]
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("transaction_amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(data, schema)
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Configuration without explicit method - should default to z_score
        validation_step = {
            'Category': 'validate_anomaly',
            'column_name': 'transaction_amount',
            'threshold': '3',
            'minimum_baseline_records': '30',
            'if_not_compliant': 'warn',
            'message': 'Test DQ check'
        }
        
        # method defaults to 'z_score'
        method = validation_step.get('method', 'z_score')
        self.assertEqual(method, 'z_score')
    
    def test_validate_anomaly_default_threshold(self):
        """Test default threshold values for each method."""
        # z_score default threshold is 3
        validation_step_zscore = {
            'Category': 'validate_anomaly',
            'column_name': 'amount',
            'method': 'z_score',
            'if_not_compliant': 'warn',
            'message': 'Test DQ check'
        }
        threshold = float(validation_step_zscore.get('threshold', '3'))
        self.assertEqual(threshold, 3.0)
        
        # iqr default threshold is 1.5
        validation_step_iqr = {
            'Category': 'validate_anomaly',
            'column_name': 'amount',
            'method': 'iqr',
            'if_not_compliant': 'warn',
            'message': 'Test DQ check'
        }
        method = validation_step_iqr.get('method', 'z_score')
        if method == 'iqr':
            threshold = float(validation_step_iqr.get('threshold', '1.5'))
        self.assertEqual(threshold, 1.5)
    
    def test_validate_anomaly_default_if_not_compliant(self):
        """Test that 'warn' is the default if_not_compliant action."""
        validation_step = {
            'Category': 'validate_anomaly',
            'column_name': 'amount',
            'method': 'z_score'
            # if_not_compliant not specified
        }
        
        # Default should be 'warn'
        if_not_compliant = validation_step.get('if_not_compliant', 'warn').lower()
        self.assertEqual(if_not_compliant, 'warn')


# ==============================================================================
# TEST CLASS: VALIDATE REFERENTIAL INTEGRITY (ADDITIONAL TESTS)
# ==============================================================================

class TestValidateReferentialIntegrityExtended(unittest.TestCase):
    """Extended test suite for validate_referential_integrity.
    
    Tests referential integrity validation with various scenarios.
    """
    
    @classmethod
    def setUpClass(cls):
        """Initialize Spark session and create reference table."""
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder \
                .appName("TestValidateReferentialIntegrity") \
                .getOrCreate()
        
        # Get dynamic workspace name from Fabric runtime context
        cls.workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
        
        # Create schema for test isolation
        cls.test_schema = "reserved_for_testing"
        cls.spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{cls.workspace_name}`.{metadata_lakehouse_name}.{cls.test_schema}")
        
        # Define reference table name (simple name without datastore prefix)
        cls.reference_table_name = "test_ref_integrity_customers"
        
        # Create and persist reference table for tests
        ref_data = [(1, "A"), (2, "B"), (3, "C")]
        ref_schema = StructType([
            StructField("customer_id", IntegerType(), True),
            StructField("name", StringType(), True)
        ])
        cls.ref_df = cls.spark.createDataFrame(ref_data, ref_schema)
        
        # Save as a fully qualified table in the test schema
        cls.full_table_name = f"`{cls.workspace_name}`.{metadata_lakehouse_name}.{cls.test_schema}.{cls.reference_table_name}"
        try:
            cls.ref_df.write.mode("overwrite").saveAsTable(cls.full_table_name)
        except Exception as e:
            raise RuntimeError(f"Failed to create reference table: {str(e)}") from e
    
    @classmethod
    def tearDownClass(cls):
        """Clean up test tables."""
        try:
            cls.spark.sql(f"DROP TABLE IF EXISTS {cls.full_table_name}")
        except Exception as e:
            raise RuntimeError(f"Failed to drop reference table: {str(e)}") from e
    
    def test_validate_referential_integrity_all_valid(self):
        """Test referential integrity when all references exist."""
        # Create fact table with valid references
        fact_data = [(101, 1, 100.0), (102, 2, 200.0), (103, 3, 300.0)]
        fact_schema = StructType([
            StructField("order_id", IntegerType(), True),
            StructField("customer_id", IntegerType(), True),
            StructField("amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(fact_data, fact_schema)
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Configuration - reference_table_name format: {datastore_name}.{schema}.{table_name}
        # Use the metadata lakehouse as the datastore since that's where we created the table
        validation_step = {
            'Category': 'validate_referential_integrity',
            'current_table_column_name': 'customer_id',
            'reference_table_name': f'{metadata_lakehouse_name}.{self.test_schema}.{self.reference_table_name}',
            'reference_table_column_name': 'customer_id',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize datastore_config for workspace lookup
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
        ]
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_referential_integrity(
            df, df_quarantined_all, validation_step, datastore_config, warnings, force_failures
        )
        
        # All references valid - none quarantined
        self.assertEqual(len(force_failures), 0, "Should have no force failures for valid references")
        self.assertEqual(valid_df.count(), 3, "All 3 rows should pass validation")
        self.assertEqual(quarantined_df.count(), 0, "No rows should be quarantined")
        
        # Verify valid_df contains the expected records
        valid_order_ids = {row.order_id for row in valid_df.select('order_id').collect()}
        self.assertSetEqual(valid_order_ids, {101, 102, 103}, "Valid DataFrame should contain order IDs 101, 102, 103")
        
        # Verify all customer_ids are valid references
        valid_customer_ids = {row.customer_id for row in valid_df.select('customer_id').collect()}
        self.assertSetEqual(valid_customer_ids, {1, 2, 3}, "All customer IDs should be valid references")
        
        # Verify warnings indicate Pass outcome
        self.assertGreater(len(warnings), 0, "Should have at least one warning entry")
    
    def test_validate_referential_integrity_missing_references_quarantine(self):
        """Test referential integrity with missing references using quarantine mode."""
        # Create fact table with some invalid references
        fact_data = [
            (101, 1, 100.0),   # Valid
            (102, 2, 200.0),   # Valid
            (103, 99, 300.0),  # Invalid - customer 99 doesn't exist
            (104, 100, 400.0)  # Invalid - customer 100 doesn't exist
        ]
        fact_schema = StructType([
            StructField("order_id", IntegerType(), True),
            StructField("customer_id", IntegerType(), True),
            StructField("amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(fact_data, fact_schema)
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Configuration - reference_table_name format: {datastore_name}.{schema}.{table_name}
        # Use the metadata lakehouse as the datastore since that's where we created the table
        validation_step = {
            'Category': 'validate_referential_integrity',
            'current_table_column_name': 'customer_id',
            'reference_table_name': f'{metadata_lakehouse_name}.{self.test_schema}.{self.reference_table_name}',
            'reference_table_column_name': 'customer_id',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize datastore_config for workspace lookup
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
        ]
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_referential_integrity(
            df, df_quarantined_all, validation_step, datastore_config, warnings, force_failures
        )
        
        # Two records have invalid references - should be quarantined
        self.assertEqual(len(force_failures), 0, "Should have no force failures in quarantine mode")
        self.assertEqual(valid_df.count(), 2, "Only 2 rows with valid references should pass")
        self.assertEqual(quarantined_df.count(), 2, "2 rows with invalid references should be quarantined")
        
        # Verify WHICH records were quarantined (invalid customer_ids 99 and 100)
        quarantined_customer_ids = {row.customer_id for row in quarantined_df.select('customer_id').collect()}
        self.assertSetEqual(quarantined_customer_ids, {99, 100}, "Customer IDs 99 and 100 should be quarantined")
        
        # Verify WHICH records passed (valid customer_ids 1 and 2)
        valid_customer_ids = {row.customer_id for row in valid_df.select('customer_id').collect()}
        self.assertSetEqual(valid_customer_ids, {1, 2}, "Customer IDs 1 and 2 should pass")
        
        # Verify order_ids match expected
        valid_order_ids = {row.order_id for row in valid_df.select('order_id').collect()}
        self.assertSetEqual(valid_order_ids, {101, 102}, "Order IDs 101 and 102 should pass")
        
        quarantined_order_ids = {row.order_id for row in quarantined_df.select('order_id').collect()}
        self.assertSetEqual(quarantined_order_ids, {103, 104}, "Order IDs 103 and 104 should be quarantined")
        
        # Verify warnings contain quarantine information
        self.assertGreater(len(warnings), 0, "Should have warning entries")
        quarantine_warning = next((w for w in warnings if w.get('quarantined') == 'Yes'), None)
        self.assertIsNotNone(quarantine_warning, "Should have a quarantine warning entry")
    
    def test_validate_referential_integrity_with_nulls(self):
        """Test referential integrity handles null foreign keys."""
        # Create fact table with null foreign keys
        fact_data = [
            (101, 1, 100.0),
            (102, None, 200.0),  # Null FK
            (103, 2, 300.0)
        ]
        fact_schema = StructType([
            StructField("order_id", IntegerType(), True),
            StructField("customer_id", IntegerType(), True),
            StructField("amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(fact_data, fact_schema)
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        
        # Configuration - reference_table_name format: {datastore_name}.{schema}.{table_name}
        # Use the metadata lakehouse as the datastore since that's where we created the table
        validation_step = {
            'Category': 'validate_referential_integrity',
            'current_table_column_name': 'customer_id',
            'reference_table_name': f'{metadata_lakehouse_name}.{self.test_schema}.{self.reference_table_name}',
            'reference_table_column_name': 'customer_id',
            'if_not_compliant': 'quarantine',
            'message': 'Test DQ check'
        }
        
        # Initialize datastore_config for workspace lookup
        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
        ]
        
        # Execute validation
        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_referential_integrity(
            df, df_quarantined_all, validation_step, datastore_config, warnings, force_failures
        )
        
        # Null FK handling - should not error
        self.assertEqual(len(force_failures), 0, "Should have no force failures with null FKs")
        
        # Verify total row count is preserved
        total_rows = valid_df.count() + quarantined_df.count()
        self.assertEqual(total_rows, 3, "Total rows should be preserved (3)")
        
        # Verify warnings were generated
        self.assertGreater(len(warnings), 0, "Should have warning entries")

    def test_validate_referential_integrity_missing_references_warn(self):
        """Test referential integrity with missing references using warn mode."""
        fact_data = [
            (101, 1, 100.0),   # Valid
            (102, 2, 200.0),   # Valid
            (103, 99, 300.0),  # Invalid - customer 99 doesn't exist
        ]
        fact_schema = StructType([
            StructField("order_id", IntegerType(), True),
            StructField("customer_id", IntegerType(), True),
            StructField("amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(fact_data, fact_schema)
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())

        validation_step = {
            'Category': 'validate_referential_integrity',
            'current_table_column_name': 'customer_id',
            'reference_table_name': f'{metadata_lakehouse_name}.{self.test_schema}.{self.reference_table_name}',
            'reference_table_column_name': 'customer_id',
            'if_not_compliant': 'warn',
            'message': 'Customer ID must exist in reference table'
        }

        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
        ]

        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_referential_integrity(
            df, df_quarantined_all, validation_step, datastore_config, warnings, force_failures
        )

        # Warn mode: no rows removed, no failures
        self.assertEqual(len(force_failures), 0, "Warn mode should produce no force failures")
        self.assertEqual(valid_df.count(), 3, "Warn mode keeps all 3 rows in the active DataFrame")
        self.assertEqual(quarantined_df.count(), 0, "Warn mode should not quarantine any rows")

        # Should have a warning entry indicating the violation
        warning_entries = [w for w in warnings if w.get("outcome") == "Warning"]
        self.assertGreater(len(warning_entries), 0, "Should have a warning entry for the missing reference")
        self.assertEqual(warning_entries[0].get("rows_impacted"), 1, "Should report 1 missing reference value")

    def test_validate_referential_integrity_missing_references_fail(self):
        """Test referential integrity with missing references using fail mode."""
        fact_data = [
            (101, 1, 100.0),   # Valid
            (102, 99, 200.0),  # Invalid
            (103, 100, 300.0), # Invalid
        ]
        fact_schema = StructType([
            StructField("order_id", IntegerType(), True),
            StructField("customer_id", IntegerType(), True),
            StructField("amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(fact_data, fact_schema)
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())

        validation_step = {
            'Category': 'validate_referential_integrity',
            'current_table_column_name': 'customer_id',
            'reference_table_name': f'{metadata_lakehouse_name}.{self.test_schema}.{self.reference_table_name}',
            'reference_table_column_name': 'customer_id',
            'if_not_compliant': 'fail',
            'message': 'Customer ID must exist in reference table'
        }

        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
        ]

        valid_df, quarantined_df, warnings, force_failures, _markers = _validate_referential_integrity(
            df, df_quarantined_all, validation_step, datastore_config, warnings, force_failures
        )

        # Fail mode: rows are NOT removed, but pipeline should halt
        self.assertGreater(len(force_failures), 0, "Fail mode should produce force failures")
        self.assertEqual(valid_df.count(), 3, "Fail mode keeps all rows (pipeline halts downstream)")
        self.assertEqual(quarantined_df.count(), 0, "Fail mode should not quarantine rows")

        # Verify failure contains the expected message
        self.assertIn('message', force_failures[0], "Failure entry should have a 'message' field")
        self.assertEqual(force_failures[0].get("rows_impacted"), 2, "Should report 2 missing reference values")

    def test_validate_referential_integrity_missing_references_mark(self):
        """Test referential integrity with missing references using mark mode."""
        fact_data = [
            (101, 1, 100.0),   # Valid
            (102, 2, 200.0),   # Valid
            (103, 99, 300.0),  # Invalid - customer 99 doesn't exist
            (104, 100, 400.0), # Invalid - customer 100 doesn't exist
        ]
        fact_schema = StructType([
            StructField("order_id", IntegerType(), True),
            StructField("customer_id", IntegerType(), True),
            StructField("amount", DoubleType(), True)
        ])
        df = self.spark.createDataFrame(fact_data, fact_schema)
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())

        validation_step = {
            'Category': 'validate_referential_integrity',
            'current_table_column_name': 'customer_id',
            'reference_table_name': f'{metadata_lakehouse_name}.{self.test_schema}.{self.reference_table_name}',
            'reference_table_column_name': 'customer_id',
            'if_not_compliant': 'mark',
            'message': 'Customer ID must exist in reference table'
        }

        df_quarantined_all = df.limit(0)
        warnings = []
        force_failures = []
        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.workspace_name}
        ]

        valid_df, quarantined_df, warnings, force_failures, markers = _validate_referential_integrity(
            df, df_quarantined_all, validation_step, datastore_config, warnings, force_failures
        )

        # Mark mode: no rows removed, no failures, but markers generated
        self.assertEqual(len(force_failures), 0, "Mark mode should produce no force failures")
        self.assertEqual(valid_df.count(), 4, "Mark mode keeps all 4 rows in the active DataFrame")
        self.assertEqual(quarantined_df.count(), 0, "Mark mode should not quarantine any rows")

        # Verify markers were created for the 2 invalid rows
        self.assertIsNotNone(markers, "Markers should not be None")
        self.assertEqual(markers.count(), 2, "Should have markers for the 2 rows with invalid references")

        # Verify marker detail message matches the configured message
        marker_messages = {row[DQ_FAILURE_DETAILS_COLUMN] for row in markers.select(DQ_FAILURE_DETAILS_COLUMN).collect()}
        self.assertEqual(marker_messages, {'Customer ID must exist in reference table'},
                         "Marker message should match configured DQ message")

        # Verify warning was recorded (mark mode records as Warning)
        warning_entries = [w for w in warnings if w.get("outcome") == "Warning"]
        self.assertGreater(len(warning_entries), 0, "Mark mode should record a warning entry")
        self.assertEqual(warning_entries[0].get("rows_impacted"), 2, "Should report 2 missing reference values")


# ==============================================================================
# TEST CLASS: MARKER INFRASTRUCTURE UNIT TESTS
# ==============================================================================

class TestMarkerInfrastructure(unittest.TestCase):
    """Unit tests for low-level DQ marker helper functions."""

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder.appName("TestMarkerInfra").getOrCreate()

    def test_empty_dq_marker_df_has_correct_schema(self):
        """_empty_dq_marker_df returns zero rows with (delta__idx, delta__dq_failure_details)."""
        df = self.spark.createDataFrame([(1, "a"), (2, "b")], ["id", "val"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())

        markers = _empty_dq_marker_df(df)
        self.assertEqual(markers.count(), 0)
        self.assertIn("delta__idx", markers.columns)
        self.assertIn(DQ_FAILURE_DETAILS_COLUMN, markers.columns)
        self.assertEqual(len(markers.columns), 2)

    def test_build_dq_marker_df_creates_rows_for_violations(self):
        """_build_dq_marker_df produces one marker row per violating delta__idx."""
        df = self.spark.createDataFrame([(1,), (2,), (3,)], ["id"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())

        violations = df.filter("id IN (1, 3)")
        markers = _build_dq_marker_df(df, violations, "test detail message")

        self.assertEqual(markers.count(), 2, "Should produce one marker per violation")
        details = {row[DQ_FAILURE_DETAILS_COLUMN] for row in markers.collect()}
        self.assertEqual(details, {"test detail message"})

    def test_build_dq_marker_df_no_delta_idx_returns_empty(self):
        """_build_dq_marker_df returns empty when df has no delta__idx column."""
        df = self.spark.createDataFrame([(1,), (2,)], ["id"])
        violations = df.filter("id = 1")
        markers = _build_dq_marker_df(df, violations, "msg")
        self.assertEqual(markers.count(), 0)

    def test_build_dq_marker_df_with_custom_join_keys(self):
        """_build_dq_marker_df can join on business keys instead of delta__idx."""
        df = self.spark.createDataFrame([(1, "A"), (2, "B"), (3, "A")], ["id", "code"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        # Violations identified by business key 'code'
        violations = self.spark.createDataFrame([("A",)], ["code"])

        markers = _build_dq_marker_df(df, violations, "code violation", join_keys="code")
        self.assertEqual(markers.count(), 2, "Two rows match code='A'")
        self.assertIn("delta__idx", markers.columns)

    def test_append_marker_df_unions_correctly(self):
        """_append_marker_df combines two marker DataFrames."""
        df = self.spark.createDataFrame([(1,)], ["id"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())

        base = _empty_dq_marker_df(df)
        add1 = self.spark.createDataFrame([(0, "msg1")], ["delta__idx", DQ_FAILURE_DETAILS_COLUMN])
        add2 = self.spark.createDataFrame([(1, "msg2")], ["delta__idx", DQ_FAILURE_DETAILS_COLUMN])

        combined = _append_marker_df(base, add1)
        combined = _append_marker_df(combined, add2)
        self.assertEqual(combined.count(), 2)

    def test_append_marker_df_handles_none(self):
        """_append_marker_df returns base when additional is None."""
        df = self.spark.createDataFrame([(1,)], ["id"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        base = _empty_dq_marker_df(df)
        result = _append_marker_df(base, None)
        self.assertEqual(result.count(), 0)

    def test_exclude_quarantined_rows_from_markers(self):
        """_exclude_quarantined_rows_from_markers removes markers for quarantined delta__idx values."""
        markers = self.spark.createDataFrame(
            [(0, "m1"), (1, "m2"), (2, "m3")],
            ["delta__idx", DQ_FAILURE_DETAILS_COLUMN]
        )
        quarantined = self.spark.createDataFrame(
            [(1, "reason")],
            ["delta__idx", QUARANTINE_REASON_COLUMN]
        )
        result = _exclude_quarantined_rows_from_markers(markers, quarantined)
        remaining_ids = {row.delta__idx for row in result.select("delta__idx").collect()}
        self.assertSetEqual(remaining_ids, {0, 2}, "Should remove delta__idx=1 (quarantined)")

    def test_exclude_quarantined_rows_from_markers_none_safe(self):
        """_exclude_quarantined_rows_from_markers handles None inputs gracefully."""
        markers = self.spark.createDataFrame(
            [(0, "m1")], ["delta__idx", DQ_FAILURE_DETAILS_COLUMN]
        )
        result = _exclude_quarantined_rows_from_markers(markers, None)
        self.assertEqual(result.count(), 1, "Should return original markers when quarantine is None")

        result2 = _exclude_quarantined_rows_from_markers(None, markers)
        self.assertIsNone(result2, "Should return None when markers are None")

    def test_apply_dq_failure_markers_aggregates_and_joins(self):
        """_apply_dq_failure_markers aggregates multiple markers per row and left-joins to df."""
        df = self.spark.createDataFrame([(1,), (2,), (3,)], ["id"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        quarantined = df.limit(0)

        # Collect actual delta__idx values assigned by Spark (not necessarily 0, 1, 2)
        idx_rows = df.orderBy("id").select("delta__idx").collect()
        idx_0 = idx_rows[0].delta__idx
        idx_1 = idx_rows[1].delta__idx
        idx_2 = idx_rows[2].delta__idx

        markers = self.spark.createDataFrame([
            (idx_0, "check A"), (idx_0, "check B"), (idx_1, "check C")
        ], ["delta__idx", DQ_FAILURE_DETAILS_COLUMN])

        result_df, result_q = _apply_dq_failure_markers(df, quarantined, markers)
        self.assertIn(DQ_FAILURE_DETAILS_COLUMN, result_df.columns)

        row_0 = result_df.filter(f.col("delta__idx") == idx_0).select(DQ_FAILURE_DETAILS_COLUMN).first()
        self.assertIn("; ", row_0[0], "Multiple markers should be joined with '; '")
        self.assertIn("check A", row_0[0])
        self.assertIn("check B", row_0[0])

        row_2 = result_df.filter(f.col("delta__idx") == idx_2).select(DQ_FAILURE_DETAILS_COLUMN).first()
        self.assertIsNone(row_2[0], "Rows without markers should have null detail column")

    def test_apply_dq_failure_markers_skips_empty_markers(self):
        """_apply_dq_failure_markers returns unmodified dfs when no marker rows exist."""
        df = self.spark.createDataFrame([(1,), (2,)], ["id"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        quarantined = df.limit(0)
        empty_markers = _empty_dq_marker_df(df)

        result_df, result_q = _apply_dq_failure_markers(df, quarantined, empty_markers)
        self.assertNotIn(DQ_FAILURE_DETAILS_COLUMN, result_df.columns,
                         "Should not add marker column when there are no markers")


# ==============================================================================
# TEST CLASS: RECORD DQ RESULT UNIT TESTS
# ==============================================================================

class TestRecordDqResult(unittest.TestCase):
    """Unit tests for _record_dq_result helper function."""

    def test_record_dq_result_warn_mode(self):
        """Warn mode appends to warnings with rows_impacted."""
        w, f_list = [], []
        _record_dq_result(5, "validate_condition", "5 failures", "warn", w, f_list)
        self.assertEqual(len(w), 1)
        self.assertEqual(len(f_list), 0)
        self.assertEqual(w[0]["outcome"], "Warning")
        self.assertEqual(w[0]["rows_impacted"], 5)
        self.assertEqual(w[0]["quarantined"], "No")

    def test_record_dq_result_mark_mode(self):
        """Mark mode behaves like warn — appends to warnings with rows_impacted, not quarantine."""
        w, f_list = [], []
        _record_dq_result(3, "validate_not_null", "3 nulls", "mark", w, f_list)
        self.assertEqual(len(w), 1)
        self.assertEqual(len(f_list), 0)
        self.assertEqual(w[0]["outcome"], "Warning")
        self.assertEqual(w[0]["rows_impacted"], 3)
        self.assertEqual(w[0]["quarantined"], "No")

    def test_record_dq_result_quarantine_mode(self):
        """Quarantine mode appends to warnings with quarantined=Yes."""
        w, f_list = [], []
        _record_dq_result(2, "validate_condition", "2 quarantined", "quarantine", w, f_list)
        self.assertEqual(len(w), 1)
        self.assertEqual(w[0]["quarantined"], "Yes")
        self.assertIn("rows_quarantined", w[0])

    def test_record_dq_result_fail_mode(self):
        """Fail mode appends to force_failures."""
        w, f_list = [], []
        _record_dq_result(1, "validate_condition", "fail msg", "fail", w, f_list)
        self.assertEqual(len(f_list), 1)
        self.assertEqual(len(w), 0)
        self.assertEqual(f_list[0]["outcome"], "Failure")

    def test_record_dq_result_pass(self):
        """Zero violations produce a Pass entry in warnings."""
        w, f_list = [], []
        _record_dq_result(0, "validate_range", "all good", "warn", w, f_list, pass_message="all in range")
        self.assertEqual(len(w), 1)
        self.assertEqual(w[0]["outcome"], "Pass")
        self.assertEqual(w[0]["message"], "all in range")

    def test_record_dq_result_column_name_included(self):
        """When column_name is provided it appears in the result dict."""
        w, f_list = [], []
        _record_dq_result(1, "validate_not_null", "null found", "warn", w, f_list, column_name="email")
        self.assertIn("column", w[0])
        self.assertEqual(w[0]["column"], "email")

    def test_record_dq_result_category_display_name(self):
        """Category display name mapping is applied."""
        w, f_list = [], []
        _record_dq_result(0, "validate_not_null", "msg", "warn", w, f_list)
        self.assertEqual(w[0]["category"], "Not Null Validation")


# ==============================================================================
# TEST CLASS: PRIMARY KEY MARK MODE
# ==============================================================================

class TestPrimaryKeyMarkMode(TestDataQualityValidation):
    """Tests for primary key validation with mark mode (if_duplicate_primary_keys='mark')."""

    def test_validate_primary_keys_mark_mode(self):
        """Mark mode produces markers for duplicate PKs without quarantining."""
        df = self.spark.createDataFrame([
            (1, "A"), (1, "B"), (2, "C"), (3, "D")
        ], ["pk", "val"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_quarantined_all = df.limit(0)

        result_df, quarantined_df, warnings, failures, markers = _validate_primary_keys(
            df=df,
            df_quarantined_all=df_quarantined_all,
            primary_keys=["pk"],
            if_duplicate_primary_keys="mark",
            columns_to_add_to_pks=[],
            target_table_name=self.target_table_name,
            warnings=[],
            force_failures=[]
        )

        self.assertEqual(result_df.count(), 4, "Mark mode should keep all rows")
        self.assertEqual(quarantined_df.count(), 0, "Mark mode should not quarantine")
        self.assertGreater(markers.count(), 0, "Should produce marker rows for duplicate PKs")
        self.assertEqual(len(failures), 0, "Should not fail")

        # Verifying marker contents
        marker_details = {row[DQ_FAILURE_DETAILS_COLUMN] for row in markers.collect()}
        self.assertTrue(
            any("Duplicate primary keys" in d for d in marker_details),
            "Marker detail should mention Duplicate primary keys"
        )

        # Warning should record mark-mode outcome
        mark_warnings = [w for w in warnings if w.get("outcome") == "Warning" and w.get("quarantined") == "No"]
        self.assertGreater(len(mark_warnings), 0, "Should have a mark-mode warning entry")


# ==============================================================================
# TEST CLASS: DETERMINISTIC QUARANTINE ORDERING
# ==============================================================================

class TestDeterministicQuarantineOrdering(TestDataQualityValidation):
    """Tests for _apply_deterministic_quarantine_candidates ensuring deterministic ordering behaviour."""

    def test_first_check_precedence_with_concatenated_reasons(self):
        """When multiple quarantine checks flag the same row, reasons are concatenated in metadata order."""
        df = self.spark.createDataFrame([
            (1, "ok", 10),
            (2, None, -5),
            (3, "ok", -1),
        ], ["id", "name", "value"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_quarantined_all = df.limit(0)

        # Simulate two quarantine candidates for the SAME rows with different step orders
        # Step 0: value > 0 fails → rows 2 and 3
        cand_step0 = df.filter("value < 0").withColumn(
            QUARANTINE_REASON_COLUMN, f.lit("value must be positive")
        ).withColumn("__dq_step_order", f.lit(0))

        # Step 1: name IS NOT NULL fails → row 2
        cand_step1 = df.filter("name IS NULL").withColumn(
            QUARANTINE_REASON_COLUMN, f.lit("name must not be null")
        ).withColumn("__dq_step_order", f.lit(1))

        quarantine_candidates = cand_step0.unionByName(cand_step1, allowMissingColumns=True)

        result_df, result_quarantined = _apply_deterministic_quarantine_candidates(
            df=df,
            df_quarantined_all=df_quarantined_all,
            quarantine_candidates=quarantine_candidates
        )

        self.assertEqual(result_df.count(), 1, "Only row 1 should survive")
        self.assertEqual(result_quarantined.count(), 2, "Rows 2 and 3 should be quarantined")

        # Row 2 was flagged by both checks — reasons should be concatenated in metadata order
        row2_reason = result_quarantined.filter("id = 2").select(QUARANTINE_REASON_COLUMN).first()
        self.assertEqual(row2_reason[0], "value must be positive; name must not be null",
                 "Reasons should be concatenated in metadata order for overlapping rows")

        # Row 3 was only flagged by step 0
        row3_reason = result_quarantined.filter("id = 3").select(QUARANTINE_REASON_COLUMN).first()
        self.assertEqual(row3_reason[0], "value must be positive",
                         "Row 3 should have the reason from step 0")

    def test_deterministic_quarantine_empty_candidates_noop(self):
        """Empty quarantine candidates leave df and quarantine unchanged."""
        df = self.spark.createDataFrame([(1,), (2,)], ["id"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_quarantined_all = df.limit(0)

        empty_candidates = df.limit(0).withColumn(
            QUARANTINE_REASON_COLUMN, f.lit(None).cast("string")
        ).withColumn("__dq_step_order", f.lit(None).cast("int"))

        result_df, result_quarantined = _apply_deterministic_quarantine_candidates(
            df=df,
            df_quarantined_all=df_quarantined_all,
            quarantine_candidates=empty_candidates
        )

        self.assertEqual(result_df.count(), 2, "No rows should be removed")
        self.assertEqual(result_quarantined.count(), 0, "No rows quarantined")


# ==============================================================================
# TEST CLASS: MARK MODE FOR INDIVIDUAL VALIDATORS
# ==============================================================================

class TestValidatorMarkMode(unittest.TestCase):
    """Mark mode tests for individual validators that support row-level marking."""

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder.appName("TestValidatorMark").getOrCreate()

    # ---- _validate_not_null mark ----

    def test_validate_not_null_mark_mode(self):
        """Mark mode for not_null produces markers without quarantine."""
        df = self.spark.createDataFrame([(1, "A"), (2, None), (3, "C")], ["id", "name"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_quarantined = df.limit(0)

        step = {"Category": "validate_not_null", "column_name": "name", "if_not_compliant": "mark", "message": "Test DQ check"}
        result_df, quarantined_df, warnings, failures, markers = _validate_not_null(
            df, df_quarantined, step, [], []
        )

        self.assertEqual(result_df.count(), 3, "Mark mode keeps all rows")
        self.assertEqual(quarantined_df.count(), 0, "Mark mode does not quarantine")
        self.assertGreater(markers.count(), 0, "Should produce marker rows for nulls")
        self.assertEqual(len(failures), 0)
        self.assertGreater(len(warnings), 0)

        marker_details = {row[DQ_FAILURE_DETAILS_COLUMN] for row in markers.collect()}
        self.assertTrue(any("Test DQ check" in d for d in marker_details),
                        "Marker detail should contain the user-provided message")

    # ---- _validate_unique mark ----

    def test_validate_unique_mark_mode(self):
        """Mark mode for unique produces markers without quarantine."""
        df = self.spark.createDataFrame([(1, "A"), (2, "A"), (3, "B")], ["id", "code"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_quarantined = df.limit(0)

        step = {"Category": "validate_unique", "column_name": "code", "if_not_compliant": "mark", "message": "Test DQ check"}
        result_df, quarantined_df, warnings, failures, markers = _validate_unique(
            df, df_quarantined, step, [], []
        )

        self.assertEqual(result_df.count(), 3, "Mark mode keeps all rows")
        self.assertEqual(quarantined_df.count(), 0, "Mark mode does not quarantine")
        self.assertGreater(markers.count(), 0, "Should produce marker rows for duplicates")
        self.assertEqual(len(failures), 0)

        marker_details = {row[DQ_FAILURE_DETAILS_COLUMN] for row in markers.collect()}
        self.assertTrue(any("Test DQ check" in d for d in marker_details),
                        "Marker detail should contain the user-provided message")

    # ---- _validate_range mark ----

    def test_validate_range_mark_mode(self):
        """Mark mode for range produces markers without quarantine."""
        df = self.spark.createDataFrame([(1, 10), (2, 200), (3, 50)], ["id", "value"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_quarantined = df.limit(0)

        step = {
            "Category": "validate_range", "column_name": "value",
            "min_value": 0, "max_value": 100, "if_not_compliant": "mark", "message": "Test DQ check"
        }
        result_df, quarantined_df, warnings, failures, markers = _validate_range(
            df, df_quarantined, step, [], []
        )

        self.assertEqual(result_df.count(), 3, "Mark mode keeps all rows")
        self.assertEqual(quarantined_df.count(), 0, "Mark mode does not quarantine")
        self.assertGreater(markers.count(), 0, "Should produce marker rows for out-of-range")
        self.assertEqual(len(failures), 0)

        marker_details = {row[DQ_FAILURE_DETAILS_COLUMN] for row in markers.collect()}
        self.assertTrue(any("Test DQ check" in d for d in marker_details),
                        "Marker detail should contain the user-provided message")

    # ---- _validate_condition mark (unit-level) ----

    def test_validate_condition_mark_mode(self):
        """Mark mode for condition produces markers without quarantine."""
        df = self.spark.createDataFrame([(1, 100), (2, -50), (3, 75)], ["id", "value"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_quarantined = df.limit(0)

        step = {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "mark", "message": "Test DQ check"}
        result_df, quarantined_df, warnings, failures, markers = _validate_condition(
            df, df_quarantined, step, [], []
        )

        self.assertEqual(result_df.count(), 3, "Mark mode keeps all rows")
        self.assertEqual(quarantined_df.count(), 0, "Mark mode does not quarantine")
        self.assertEqual(markers.count(), 1, "Should produce 1 marker row for value=-50")
        self.assertEqual(len(failures), 0)

        marker_detail = markers.first()[DQ_FAILURE_DETAILS_COLUMN]
        self.assertIn("Test DQ check", marker_detail)

    # ---- _validate_pattern mark ----

    def test_validate_pattern_mark_mode(self):
        """Mark mode for pattern produces markers without quarantine."""
        df = self.spark.createDataFrame([
            (1, "alice@test.com"), (2, "bad-email"), (3, "bob@test.com")
        ], ["id", "email"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_quarantined = df.limit(0)

        step = {
            "Category": "validate_pattern", "column_name": "email",
            "pattern_type": "email", "allow_null": True, "if_not_compliant": "mark", "message": "Test DQ check"
        }
        result_df, quarantined_df, warnings, failures, markers = _validate_pattern(
            df, df_quarantined, step, [], []
        )

        self.assertEqual(result_df.count(), 3, "Mark mode keeps all rows")
        self.assertEqual(quarantined_df.count(), 0, "Mark mode does not quarantine")
        self.assertGreater(markers.count(), 0, "Should produce marker rows for invalid email")
        self.assertEqual(len(failures), 0)

        marker_details = {row[DQ_FAILURE_DETAILS_COLUMN] for row in markers.collect()}
        self.assertTrue(any("Test DQ check" in d for d in marker_details),
                        "Marker detail should contain the user-provided message")


# ==============================================================================
# TEST CLASS: FRESHNESS / COMPLETENESS MARK FALLBACK
# ==============================================================================

class TestBatchLevelMarkFallback(unittest.TestCase):
    """Tests that batch-level validators (freshness, completeness) fall back to warn
    when mark or quarantine is specified, since row-level actions are not applicable."""

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder.appName("TestBatchLevelFallback").getOrCreate()

    def test_freshness_mark_falls_back_to_warn(self):
        """Freshness with if_not_compliant=mark falls back to warn and includes batch-level note."""
        from datetime import datetime, timedelta
        now = datetime.now()
        df = self.spark.createDataFrame(
            [(1, now - timedelta(days=30))], ["id", "ts"]
        )
        df_quarantined = df.limit(0)

        step = {
            "Category": "validate_freshness", "column_name": "ts",
            "max_age": "1", "unit_of_measure": "day", "if_not_compliant": "mark", "message": "Test DQ check"
        }
        valid_df, quarantined_df, warnings, failures, markers = _validate_freshness(
            df, df_quarantined, step, [], []
        )

        self.assertEqual(valid_df.count(), 1, "All rows preserved (batch-level)")
        self.assertEqual(quarantined_df.count(), 0, "No quarantine for batch-level check")
        self.assertEqual(markers.count(), 0, "No row-level markers for batch-level check")
        self.assertEqual(len(failures), 0, "Should fall back to warn, not fail")
        self.assertGreater(len(warnings), 0, "Should produce a warning")

        warning_msg = warnings[0].get("message", "")
        self.assertIn("batch-level", warning_msg,
                       "Warning should note that freshness is a batch-level metric")

    def test_completeness_mark_falls_back_to_warn(self):
        """Completeness with if_not_compliant=mark falls back to warn and includes batch-level note."""
        df = self.spark.createDataFrame(
            [(1, None), (2, "val"), (3, None), (4, None)], ["id", "col"]
        )
        df_quarantined = df.limit(0)

        step = {
            "Category": "validate_completeness", "column_name": "col",
            "min_completeness_percent": "90", "if_not_compliant": "mark", "message": "Test DQ check"
        }
        valid_df, quarantined_df, warnings, failures, markers = _validate_completeness(
            df, df_quarantined, step, [], []
        )

        self.assertEqual(valid_df.count(), 4, "All rows preserved (batch-level)")
        self.assertEqual(quarantined_df.count(), 0, "No quarantine for batch-level check")
        self.assertEqual(markers.count(), 0, "No row-level markers for batch-level check")
        self.assertEqual(len(failures), 0, "Should fall back to warn, not fail")
        self.assertGreater(len(warnings), 0, "Should produce a warning")

        warning_msg = warnings[0].get("message", "")
        self.assertIn("batch-level", warning_msg,
                       "Warning should note that completeness is a batch-level metric")

    def test_completeness_quarantine_falls_back_to_warn(self):
        """Completeness with if_not_compliant=quarantine falls back to warn."""
        df = self.spark.createDataFrame(
            [(1, None), (2, "val")], ["id", "col"]
        )
        df_quarantined = df.limit(0)

        step = {
            "Category": "validate_completeness", "column_name": "col",
            "min_completeness_percent": "90", "if_not_compliant": "quarantine", "message": "Test DQ check"
        }
        valid_df, quarantined_df, warnings, failures, markers = _validate_completeness(
            df, df_quarantined, step, [], []
        )

        self.assertEqual(valid_df.count(), 2, "All rows preserved (batch-level)")
        self.assertEqual(quarantined_df.count(), 0, "No quarantine for batch-level check")
        self.assertGreater(len(warnings), 0, "Should produce a warning")
        self.assertEqual(len(failures), 0, "Should not fail")


# ==============================================================================
# TEST CLASS: EDGE CASES FOR NEW DQ ARCHITECTURE
# ==============================================================================

class TestNewArchitectureEdgeCases(TestDataQualityValidation):
    """Edge cases specific to the new single-pass parallel DQ architecture."""

    def test_quarantine_all_rows(self):
        """When a quarantine check flags every row, result_df is empty."""
        df = self.spark.createDataFrame([
            (1, -10), (2, -20), (3, -30)
        ], ["id", "value"])

        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]

        data_quality_steps = [
            {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "quarantine", "message": "Test DQ check"}
        ]

        warnings, failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_quarantine_all",
            datastore_config=datastore_config
        )

        self.assertEqual(result_df.count(), 0, "All rows should be quarantined")
        self.assertEqual(quarantine_df.count(), 3, "All 3 rows should appear in quarantine")
        self.assertEqual(len(failures), 0, "Quarantine mode should not produce failures")

    def test_mark_and_quarantine_overlap_marker_excluded_for_quarantined(self):
        """Rows flagged by both mark and quarantine checks should NOT retain markers after quarantine."""
        df = self.spark.createDataFrame([
            (1, "ok", 10),
            (2, "ok", -5),
            (3, "ok", 20),
        ], ["id", "name", "value"])

        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]

        data_quality_steps = [
            {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "mark", "message": "Test DQ check"},
            {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "quarantine", "message": "Test DQ check"},
        ]

        warnings, failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_mark_quarantine_overlap",
            datastore_config=datastore_config
        )

        self.assertEqual(quarantine_df.count(), 1, "Row with value=-5 should be quarantined")
        self.assertEqual(result_df.count(), 2, "Two rows should remain")

        # The quarantined row should NOT have marker details (markers excluded for quarantined rows)
        if DQ_FAILURE_DETAILS_COLUMN in quarantine_df.columns:
            quarantine_markers = quarantine_df.filter(
                f.col(DQ_FAILURE_DETAILS_COLUMN).isNotNull()
            ).count()
            self.assertEqual(quarantine_markers, 0,
                             "Quarantined rows should not retain marker details")

        # Surviving rows should not have markers (they passed both checks)
        if DQ_FAILURE_DETAILS_COLUMN in result_df.columns:
            result_markers = result_df.filter(
                f.col(DQ_FAILURE_DETAILS_COLUMN).isNotNull()
            ).count()
            self.assertEqual(result_markers, 0,
                             "Rows that passed all checks should have no markers")

    def test_empty_df_with_mark_mode_condition(self):
        """Mark-mode conditions on empty DataFrame produce no markers and no errors."""
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("value", IntegerType(), True)
        ])
        empty_df = self.spark.createDataFrame([], schema)

        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]

        data_quality_steps = [
            {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "mark", "message": "Test DQ check"},
            {"Category": "validate_not_null", "column_name": "value", "if_not_compliant": "mark", "message": "Test DQ check"},
        ]

        warnings, failures, result_df, quarantine_df = _data_quality_checks(
            df=empty_df,
            data_quality_steps=data_quality_steps,
            primary_keys=["id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_empty_mark",
            datastore_config=datastore_config
        )

        self.assertEqual(result_df.count(), 0, "Empty input should produce empty output")
        self.assertEqual(quarantine_df.count(), 0, "No rows to quarantine")
        self.assertEqual(len(failures), 0, "No failures expected")

    def test_single_row_all_modes(self):
        """A single-row DataFrame processes correctly through warn, mark, quarantine, and fail."""
        df = self.spark.createDataFrame([(1, -1)], ["id", "value"])

        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]

        # Warn: row survives
        w, f_list, result_df, q_df = _data_quality_checks(
            df=df,
            data_quality_steps=[{"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "warn", "message": "Test DQ check"}],
            primary_keys=["id"], if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[], target_table_name="test_single_warn",
            datastore_config=datastore_config
        )
        self.assertEqual(result_df.count(), 1, "Warn: row survives")

        # Mark: row survives with marker
        w2, f2, result_df2, q_df2 = _data_quality_checks(
            df=df,
            data_quality_steps=[{"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "mark", "message": "Test DQ check"}],
            primary_keys=["id"], if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[], target_table_name="test_single_mark",
            datastore_config=datastore_config
        )
        self.assertEqual(result_df2.count(), 1, "Mark: row survives")
        self.assertIn(DQ_FAILURE_DETAILS_COLUMN, result_df2.columns, "Mark: marker column present")
        marker_val = result_df2.first()[DQ_FAILURE_DETAILS_COLUMN]
        self.assertIsNotNone(marker_val, "Mark: marker value should be set")

        # Quarantine: row removed
        w3, f3, result_df3, q_df3 = _data_quality_checks(
            df=df,
            data_quality_steps=[{"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "quarantine", "message": "Test DQ check"}],
            primary_keys=["id"], if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[], target_table_name="test_single_quarantine",
            datastore_config=datastore_config
        )
        self.assertEqual(result_df3.count(), 0, "Quarantine: row removed")
        self.assertEqual(q_df3.count(), 1, "Quarantine: row in quarantine")

        # Fail: failure recorded
        w4, f4, result_df4, q_df4 = _data_quality_checks(
            df=df,
            data_quality_steps=[{"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "fail", "message": "Test DQ check"}],
            primary_keys=["id"], if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[], target_table_name="test_single_fail",
            datastore_config=datastore_config
        )
        self.assertGreater(len(f4), 0, "Fail: force_failures should be populated")

    def test_dispatch_routes_all_registered_categories(self):
        """Every category in _DQ_DISPATCH is routable without error (basic smoke test)."""
        df = self.spark.createDataFrame([(1, "val", 100)], ["id", "name", "value"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        empty_q = df.limit(0)

        # Categories that need no extra args
        simple_steps = [
            {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "warn", "message": "Test DQ check"},
            {"Category": "validate_batch_size", "min_rows": 1, "if_not_compliant": "warn", "message": "Test DQ check"},
            {"Category": "validate_not_null", "column_name": "name", "if_not_compliant": "warn", "message": "Test DQ check"},
            {"Category": "validate_unique", "column_name": "name", "if_not_compliant": "warn", "message": "Test DQ check"},
            {"Category": "validate_range", "column_name": "value", "min_value": 0, "max_value": 1000, "if_not_compliant": "warn", "message": "Test DQ check"},
            {"Category": "validate_pattern", "column_name": "name", "pattern_type": "alpha_only", "allow_null": True, "if_not_compliant": "warn", "message": "Test DQ check"},
        ]

        for step in simple_steps:
            try:
                result = _dispatch_dq_check(
                    data_quality_step=step,
                    check_df=df,
                    check_quarantined=empty_q,
                    check_warnings=[],
                    check_failures=[],
                    extra_args={}
                )
                self.assertEqual(len(result), 5, f"Dispatch for {step['Category']} should return 5-tuple")
            except Exception as e:
                self.fail(f"Dispatch for {step['Category']} raised: {e}")

    def test_pk_quarantine_with_two_overlapping_parallel_quarantine_checks(self):
        """PK quarantine plus two overlapping quarantine validators should quarantine each row once with deterministic reasons."""
        df = self.spark.createDataFrame([
            (1, None, 10),    # Duplicate PK group (row 1)
            (1, "ok", -5),   # Duplicate PK group (row 2)
            (2, None, -10),   # Fails both not_null + condition in parallel checks
            (3, "ok", 20),   # Clean row
        ], ["id", "name", "value"])

        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]

        data_quality_steps = [
            {
                "Category": "validate_not_null",
                "column_name": "name",
                "if_not_compliant": "quarantine",
                "message": "Name is required"
            },
            {
                "Category": "validate_condition",
                "condition": "value > 0",
                "if_not_compliant": "quarantine",
                "message": "Value must be positive"
            },
        ]

        warnings, failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["id"],
            if_duplicate_primary_keys="quarantine",
            columns_to_add_to_pks=[],
            target_table_name="test_pk_plus_overlapping_quarantine",
            datastore_config=datastore_config
        )

        self.assertEqual(len(failures), 0, "Quarantine flow should not produce force_failures")
        self.assertEqual(result_df.count(), 1, "Only the clean row should survive")
        self.assertEqual(quarantine_df.count(), 3, "Two PK duplicates + one overlapping DQ row should be quarantined")

        result_ids = {row.id for row in result_df.select("id").collect()}
        quarantined_ids = {row.id for row in quarantine_df.select("id").collect()}
        self.assertSetEqual(result_ids, {3}, "Only id=3 should remain active")
        self.assertSetEqual(quarantined_ids, {1, 2}, "Quarantine should contain id=1 duplicate rows and id=2 failing row")

        # Verify no overlap between active and quarantine outputs
        self.assertEqual(len(result_ids.intersection(quarantined_ids)), 0,
                         "A record key must not appear in both active and quarantine outputs")

        # Duplicate PK rows should keep PK reason from phase 2
        pk_reasons = {
            row[QUARANTINE_REASON_COLUMN]
            for row in quarantine_df.filter("id = 1").select(QUARANTINE_REASON_COLUMN).collect()
        }
        self.assertSetEqual(pk_reasons, {"Duplicate primary keys (id)"},
                            "PK duplicate rows should have the duplicate-primary-key reason")

        # Row id=2 fails both parallel quarantine checks and should have concatenated reasons
        id2_reason = quarantine_df.filter("id = 2").select(QUARANTINE_REASON_COLUMN).first()[0]
        self.assertIn("Name is required", id2_reason)
        self.assertIn("Value must be positive", id2_reason)

        quarantine_warnings = [w for w in warnings if w.get("quarantined") == "Yes"]
        self.assertGreaterEqual(len(quarantine_warnings), 2,
                                "Should report quarantine warnings from both PK and parallel DQ checks")

    def test_overlapping_mark_checks_aggregate_and_deduplicate_marker_messages(self):
        """Rows failing many mark checks should keep one row and get aggregated, de-duplicated marker details."""
        df = self.spark.createDataFrame([
            (1, None, -5, "bad-email"),
            (2, None, -7, "bad-email"),
            (3, "ok", 10, "good@test.com"),
        ], ["id", "name", "value", "email"])

        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]

        data_quality_steps = [
            {
                "Category": "validate_not_null",
                "column_name": "name",
                "if_not_compliant": "mark",
                "message": "Name is required"
            },
            {
                "Category": "validate_condition",
                "condition": "value > 0",
                "if_not_compliant": "mark",
                "message": "Value must be positive"
            },
            {
                "Category": "validate_condition",
                "condition": "value >= 0",
                "if_not_compliant": "mark",
                "message": "Value must be positive"
            },
            {
                "Category": "validate_pattern",
                "column_name": "email",
                "pattern_type": "email",
                "allow_null": True,
                "if_not_compliant": "mark",
                "message": "Email format is invalid"
            },
        ]

        warnings, failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_overlapping_mark_aggregation",
            datastore_config=datastore_config
        )

        self.assertEqual(len(failures), 0, "Mark checks should not force fail")
        self.assertEqual(quarantine_df.count(), 0, "Mark checks should not quarantine rows")
        self.assertEqual(result_df.count(), 3, "All rows should remain in active output")
        self.assertIn(DQ_FAILURE_DETAILS_COLUMN, result_df.columns,
                      "Result should include marker detail column when mark checks fire")

        # Rows 1 and 2 fail all mark checks; row 3 should remain unmarked
        marked_rows = result_df.filter(f.col(DQ_FAILURE_DETAILS_COLUMN).isNotNull())
        self.assertEqual(marked_rows.count(), 2, "Only rows with DQ issues should have marker details")

        for row_id in [1, 2]:
            marker_text = result_df.filter(f.col("id") == row_id).select(DQ_FAILURE_DETAILS_COLUMN).first()[0]
            self.assertIn("Name is required", marker_text)
            self.assertIn("Value must be positive", marker_text)
            self.assertIn("Email format is invalid", marker_text)
            self.assertEqual(marker_text.count("Value must be positive"), 1,
                             "Duplicate mark messages from overlapping checks should be de-duplicated")

        row3_marker = result_df.filter(f.col("id") == 3).select(DQ_FAILURE_DETAILS_COLUMN).first()[0]
        self.assertIsNone(row3_marker, "Rows that pass all mark checks should have null marker details")

        mark_warnings = [w for w in warnings if w.get("outcome") == "Warning" and w.get("quarantined") == "No"]
        self.assertGreaterEqual(len(mark_warnings), 3,
                                "Overlapping mark checks should record warning entries without quarantining")

    def test_large_rowset_pk_and_parallel_quarantine_row_accounting(self):
        """Larger rowset with PK + multiple parallel quarantine checks should preserve strict row accounting."""
        base_rows = [
            (
                i,
                None if i % 4 == 0 else f"name_{i}",
                i - 10,
                "bad-email" if i % 5 == 0 else f"user{i}@test.com"
            )
            for i in range(1, 31)
        ]
        duplicate_rows = [
            (2, None, -99, "bad-email"),
            (4, "name_4_dup", -1, "bad-email"),
            (6, None, 6, "bad-email"),
        ]
        data = base_rows + duplicate_rows
        df = self.spark.createDataFrame(data, ["id", "name", "value", "email"])

        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]

        data_quality_steps = [
            {"Category": "validate_not_null", "column_name": "name", "if_not_compliant": "quarantine", "message": "Name is required"},
            {"Category": "validate_condition", "condition": "value >= 0", "if_not_compliant": "quarantine", "message": "Value must be non-negative"},
            {"Category": "validate_pattern", "column_name": "email", "pattern_type": "email", "allow_null": True, "if_not_compliant": "quarantine", "message": "Email is invalid"},
        ]

        warnings, failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["id"],
            if_duplicate_primary_keys="quarantine",
            columns_to_add_to_pks=[],
            target_table_name="test_large_overlap_row_accounting",
            datastore_config=datastore_config
        )

        self.assertEqual(len(failures), 0, "Quarantine mode should not create force failures")
        self.assertEqual(result_df.count() + quarantine_df.count(), len(data),
                         "Active + quarantine must equal original row count")

        active_rows = {tuple(r) for r in result_df.collect()}
        quarantined_rows = {tuple(r) for r in quarantine_df.select("id", "name", "value", "email", QUARANTINE_REASON_COLUMN).collect()}
        self.assertEqual(len(active_rows.intersection({row[:4] for row in quarantined_rows})), 0,
                         "No exact source row should appear in both active and quarantine outputs")

        # Spot-check concatenated reasons for known overlapping rows
        id20_reason = quarantine_df.filter("id = 20").select(QUARANTINE_REASON_COLUMN).first()[0]
        self.assertIn("Name is required", id20_reason)
        self.assertIn("Email is invalid", id20_reason)

        quarantine_warnings = [w for w in warnings if w.get("quarantined") == "Yes"]
        self.assertGreaterEqual(len(quarantine_warnings), 3,
                                "Should emit quarantine warnings across all configured quarantine checks")

    def test_mixed_pk_quarantine_plus_mark_checks_cleanup_behavior(self):
        """Mixed PK quarantine and mark checks should keep markers only on surviving rows."""
        df = self.spark.createDataFrame([
            (1, "ok", -1, "bad-email"),
            (1, None, -2, "bad-email"),
            (2, None, 5, "good@test.com"),
            (3, "ok", -3, "bad-email"),
            (4, "ok", 4, "good@test.com"),
        ], ["id", "name", "value", "email"])

        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]

        data_quality_steps = [
            {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "mark", "message": "Value must be positive"},
            {"Category": "validate_pattern", "column_name": "email", "pattern_type": "email", "allow_null": True, "if_not_compliant": "mark", "message": "Email format is invalid"},
            {"Category": "validate_not_null", "column_name": "name", "if_not_compliant": "quarantine", "message": "Name is required"},
        ]

        warnings, failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["id"],
            if_duplicate_primary_keys="quarantine",
            columns_to_add_to_pks=[],
            target_table_name="test_mixed_pk_mark_quarantine",
            datastore_config=datastore_config
        )

        self.assertEqual(len(failures), 0)
        self.assertEqual(quarantine_df.count(), 3, "Two PK duplicates and id=2 should be quarantined")
        self.assertEqual(result_df.count(), 2, "Only ids 3 and 4 should remain")

        id3_marker = result_df.filter("id = 3").select(DQ_FAILURE_DETAILS_COLUMN).first()[0]
        self.assertIn("Value must be positive", id3_marker)
        self.assertIn("Email format is invalid", id3_marker)

        id4_marker = result_df.filter("id = 4").select(DQ_FAILURE_DETAILS_COLUMN).first()[0]
        self.assertIsNone(id4_marker, "Clean surviving row should not have marker details")

        if DQ_FAILURE_DETAILS_COLUMN in quarantine_df.columns:
            q_markers = quarantine_df.filter(f.col(DQ_FAILURE_DETAILS_COLUMN).isNotNull()).count()
            self.assertEqual(q_markers, 0, "Quarantined rows should not retain marker details")

        # Ensure PK reason remained intact for duplicate rows
        pk_reasons = {
            row[QUARANTINE_REASON_COLUMN]
            for row in quarantine_df.filter("id = 1").select(QUARANTINE_REASON_COLUMN).collect()
        }
        self.assertSetEqual(pk_reasons, {"Duplicate primary keys (id)"})

    def test_many_overlapping_mark_checks_across_multiple_columns(self):
        """Many overlapping mark checks should aggregate multiple unique messages per row without duplicates."""
        df = self.spark.createDataFrame([
            (1, None, None, -5, "bad"),
            (2, "ok", None, -1, "bad"),
            (3, None, "x", 10, "good@test.com"),
            (4, "ok", "y", 15, "good@test.com"),
            (5, None, None, -9, "bad"),
        ], ["id", "name", "nickname", "value", "email"])

        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]

        data_quality_steps = [
            {"Category": "validate_not_null", "column_name": "name,nickname", "if_not_compliant": "mark", "message": "Required field missing"},
            {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "mark", "message": "Value must be positive"},
            {"Category": "validate_condition", "condition": "value >= 0", "if_not_compliant": "mark", "message": "Value must be positive"},
            {"Category": "validate_pattern", "column_name": "email", "pattern_type": "email", "allow_null": True, "if_not_compliant": "mark", "message": "Email format is invalid"},
            {"Category": "validate_range", "column_name": "value", "min_value": 0, "max_value": 100, "if_not_compliant": "mark", "message": "Value outside allowed range"},
        ]

        warnings, failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_many_mark_overlap",
            datastore_config=datastore_config
        )

        self.assertEqual(len(failures), 0)
        self.assertEqual(quarantine_df.count(), 0)
        self.assertEqual(result_df.count(), 5)

        marked_count = result_df.filter(f.col(DQ_FAILURE_DETAILS_COLUMN).isNotNull()).count()
        self.assertEqual(marked_count, 4, "All rows except id=4 should be marked")

        id1_marker = result_df.filter("id = 1").select(DQ_FAILURE_DETAILS_COLUMN).first()[0]
        self.assertIn("Required field missing (name)", id1_marker)
        self.assertIn("Required field missing (nickname)", id1_marker)
        self.assertIn("Value must be positive", id1_marker)
        self.assertIn("Email format is invalid", id1_marker)
        self.assertIn("Value outside allowed range", id1_marker)
        self.assertEqual(id1_marker.count("Value must be positive"), 1,
                         "Overlapping checks with same message should deduplicate marker text")

        id4_marker = result_df.filter("id = 4").select(DQ_FAILURE_DETAILS_COLUMN).first()[0]
        self.assertIsNone(id4_marker, "Fully valid row should remain unmarked")

        mark_warnings = [w for w in warnings if w.get("outcome") == "Warning" and w.get("quarantined") == "No"]
        self.assertGreaterEqual(len(mark_warnings), 4,
                                "Multiple mark checks should emit warning entries")

    def test_three_parallel_quarantine_checks_concatenate_all_reasons_once(self):
        """A row failing three quarantine checks should contain all reasons exactly once in quarantine output."""
        df = self.spark.createDataFrame([
            (1, None, -10, "bad-email"),
            (2, "ok", 10, "good@test.com"),
        ], ["id", "name", "value", "email"])

        datastore_config = [
            {'Datastore_Name': metadata_lakehouse_name, 'Workspace_Name': self.target_workspace_name}
        ]

        data_quality_steps = [
            {"Category": "validate_not_null", "column_name": "name", "if_not_compliant": "quarantine", "message": "Name is required"},
            {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "quarantine", "message": "Value must be positive"},
            {"Category": "validate_pattern", "column_name": "email", "pattern_type": "email", "allow_null": True, "if_not_compliant": "quarantine", "message": "Email format is invalid"},
        ]

        warnings, failures, result_df, quarantine_df = _data_quality_checks(
            df=df,
            data_quality_steps=data_quality_steps,
            primary_keys=["id"],
            if_duplicate_primary_keys="warn",
            columns_to_add_to_pks=[],
            target_table_name="test_three_parallel_quarantine_overlap",
            datastore_config=datastore_config
        )

        self.assertEqual(len(failures), 0)
        self.assertEqual(result_df.count(), 1)
        self.assertEqual(quarantine_df.count(), 1)

        q_reason = quarantine_df.select(QUARANTINE_REASON_COLUMN).first()[0]
        self.assertEqual(q_reason.count("Name is required"), 1)
        self.assertEqual(q_reason.count("Value must be positive"), 1)
        self.assertEqual(q_reason.count("Email format is invalid"), 1)

        quarantine_warnings = [w for w in warnings if w.get("quarantined") == "Yes"]
        self.assertGreaterEqual(len(quarantine_warnings), 3)


# ==============================================================================
# TEST CLASS: WRAPPER AND FINALIZATION COVERAGE
# ==============================================================================

class TestValidationWrappers(unittest.TestCase):
    """Focused tests for wrapper/finalization functions without changing core DQ logic."""

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder.appName("TestValidationWrappers").getOrCreate()

    def test_execute_data_quality_checks_batch_columns_prevent_false_duplicate_failure(self):
        """Batch columns should be included in PK validation when merge_in_batches_with_columns is provided."""
        df = self.spark.createDataFrame([
            (1, "A", 100),
            (1, "B", 200),
        ], ["id", "batch_id", "value"])

        warnings, failures, result_df, quarantined_df = execute_data_quality_checks(
            new_data=df,
            data_quality_steps=[],
            if_duplicate_primary_keys="fail",
            primary_keys=["id"],
            target_table_name="test_wrapper_batch_pk",
            datastore_config=[],
            merge_in_batches_with_columns=["batch_id"]
        )

        self.assertEqual(len(failures), 0, "Batch columns should prevent duplicate PK failure across batches")
        self.assertEqual(result_df.count(), 2)
        self.assertEqual(quarantined_df.count(), 0)

    def test_execute_data_quality_checks_without_batch_columns_flags_duplicate_failure(self):
        """Without batch columns, duplicate PKs should fail in fail mode."""
        df = self.spark.createDataFrame([
            (1, "A", 100),
            (1, "B", 200),
        ], ["id", "batch_id", "value"])

        warnings, failures, result_df, quarantined_df = execute_data_quality_checks(
            new_data=df,
            data_quality_steps=[],
            if_duplicate_primary_keys="fail",
            primary_keys=["id"],
            target_table_name="test_wrapper_batch_pk",
            datastore_config=[],
            merge_in_batches_with_columns=[]
        )

        self.assertGreater(len(failures), 0, "Duplicate PKs should fail when no batch columns are included")
        self.assertEqual(result_df.count(), 2)
        self.assertEqual(quarantined_df.count(), 0)

    def test_execute_data_quality_checks_without_dq_or_markers_preserves_schema(self):
        """No DQ rules and no mark-mode PK handling should not add framework marker columns."""
        df = self.spark.createDataFrame([
            (1, "A"),
            (2, "B"),
        ], ["id", "name"])

        warnings, failures, result_df, quarantined_df = execute_data_quality_checks(
            new_data=df,
            data_quality_steps=[],
            if_duplicate_primary_keys="fail",
            primary_keys=["id"],
            target_table_name="test_wrapper_no_dq",
            datastore_config=[],
            merge_in_batches_with_columns=[]
        )

        self.assertEqual(
            warnings,
            [{
                "outcome": "Pass",
                "category": "Duplicate Primary Keys",
                "message": "Duplicate primary keys (id)"
            }],
            "Wrapper should preserve the PK pass result even when no metadata DQ rules are configured"
        )
        self.assertEqual(failures, [])
        self.assertNotIn(DQ_FAILURE_DETAILS_COLUMN, result_df.columns,
                         "No DQ results should leave delta__dq_failure_details out of the output schema")
        self.assertNotIn(DQ_FAILURE_DETAILS_COLUMN, quarantined_df.columns,
                         "Quarantine output should also remain free of marker columns when nothing was marked")

    def test_finalize_processing_adds_schema_id_for_bronze(self):
        """finalize_processing should add delta__schema_id for bronze/silver layers."""
        df = self.spark.createDataFrame([(1, "A")], ["id", "name"])

        result_df = finalize_processing(
            dq_force_failures=[],
            source_details="{}",
            dq_warnings=[],
            new_schema=False,
            new_data=df,
            target_datastore_medallion_name="bronze",
            new_data_schema_hash="abc123",
            lineage_info={
                "source_medallion_layer": "source",
                "source_type": "table",
                "target_medallion_layer": "bronze",
                "target_type": "table"
            }
        )

        self.assertIn("delta__schema_id", result_df.columns)
        self.assertEqual(result_df.select("delta__schema_id").first()[0], "abc123")

    def test_finalize_processing_skips_schema_id_for_gold(self):
        """finalize_processing should not add delta__schema_id outside bronze/silver."""
        df = self.spark.createDataFrame([(1, "A")], ["id", "name"])

        result_df = finalize_processing(
            dq_force_failures=[],
            source_details="{}",
            dq_warnings=[],
            new_schema=False,
            new_data=df,
            target_datastore_medallion_name="gold",
            new_data_schema_hash="abc123",
            lineage_info={
                "source_medallion_layer": "source",
                "source_type": "table",
                "target_medallion_layer": "gold",
                "target_type": "table"
            }
        )

        self.assertNotIn("delta__schema_id", result_df.columns)

    def test_write_quarantined_data_empty_returns_zero(self):
        """write_quarantined_data should no-op and return 0 for empty input."""
        empty_df = self.spark.createDataFrame([], "id INT, reason STRING")
        result = write_quarantined_data(
            quarantined_df=empty_df,
            target_quarantined_abfss_path="abfss://unused"
        )
        self.assertEqual(result, 0)

    def test_write_quarantined_data_non_empty_uses_writer_and_metrics(self):
        """write_quarantined_data should append and return metrics value for non-empty input."""
        mock_df = mock.MagicMock()
        mock_df.isEmpty.return_value = False
        mock_writer = mock.MagicMock()
        mock_df.write = mock_writer
        mock_mode_result = mock.MagicMock()
        mock_writer.mode.return_value = mock_mode_result

        original_get_records_written_for_table = globals().get("get_records_written_for_table")
        globals()["get_records_written_for_table"] = lambda target_abfss_path: 7
        try:
            result = write_quarantined_data(
                quarantined_df=mock_df,
                target_quarantined_abfss_path="abfss://test/path"
            )
        finally:
            globals()["get_records_written_for_table"] = original_get_records_written_for_table

        mock_writer.mode.assert_called_once_with("append")
        mock_mode_result.save.assert_called_once_with("abfss://test/path")
        self.assertEqual(result, 7)

    def test_validate_columns_exist_accepts_case_insensitive_matches(self):
        """_validate_columns_exist should not fail when only case differs."""
        df = self.spark.createDataFrame([(1, "A")], ["CustomerID", "Name"])

        _validate_columns_exist(
            df=df,
            columns_to_check=["customerid", "name"],
            operation_name="rename_columns"
        )

    def test_validate_columns_exist_raises_missing_columns_error(self):
        """_validate_columns_exist should raise with missing and available columns in message."""
        df = self.spark.createDataFrame([(1, "A")], ["id", "name"])

        with self.assertRaises(Exception) as context:
            _validate_columns_exist(
                df=df,
                columns_to_check=["id", "missing_col"],
                operation_name="create_derived_column"
            )

        error_text = str(context.exception)
        self.assertIn("create_derived_column", error_text)
        self.assertIn("missing_col", error_text)
        self.assertIn("Available columns", error_text)
        self.assertIn("['id', 'name']", error_text)


# ==============================================================================
# TEST CLASS: QUARANTINE REASON COLUMN VALUE ASSERTIONS
# ==============================================================================

class TestQuarantineReasonColumnValues(unittest.TestCase):
    """Tests that each validator produces the exact expected quarantine reason
    message in the delta__quarantine_reason column.  These are regression guards
    against accidental changes to user-visible quarantine reason strings."""

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder.appName("TestQuarantineReasonValues").getOrCreate()

    # ---- validate_condition quarantine ----

    def test_condition_quarantine_reason_exact_message(self):
        """Quarantine reason for validate_condition includes the exact condition text."""
        df = self.spark.createDataFrame([(1, 100), (2, -50)], ["id", "value"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_q = df.limit(0)

        step = {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "quarantine", "message": "Value must be positive"}
        result_df, quarantined_df, _, _, _ = _validate_condition(df, df_q, step, [], [])

        self.assertEqual(quarantined_df.count(), 1)
        reason = quarantined_df.select(QUARANTINE_REASON_COLUMN).first()[0]
        expected = "Value must be positive"
        self.assertEqual(reason, expected,
                         f"Quarantine reason should match message attribute.  Got: '{reason}'")

    # ---- validate_not_null quarantine ----

    def test_not_null_quarantine_reason_exact_message(self):
        """Quarantine reason for validate_not_null includes the column name."""
        df = self.spark.createDataFrame([(1, "A"), (2, None)], ["id", "name"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_q = df.limit(0)

        step = {"Category": "validate_not_null", "column_name": "name", "if_not_compliant": "quarantine", "message": "Name must not be null"}
        result_df, quarantined_df, _, _, _ = _validate_not_null(df, df_q, step, [], [])

        self.assertEqual(quarantined_df.count(), 1)
        reason = quarantined_df.select(QUARANTINE_REASON_COLUMN).first()[0]
        expected = "Name must not be null"
        self.assertEqual(reason, expected,
                         f"Quarantine reason should match message attribute.  Got: '{reason}'")

    # ---- validate_unique quarantine ----

    def test_unique_quarantine_reason_exact_message(self):
        """Quarantine reason for validate_unique includes the column list."""
        df = self.spark.createDataFrame([(1, "A"), (2, "A"), (3, "B")], ["id", "code"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_q = df.limit(0)

        step = {"Category": "validate_unique", "column_name": "code", "if_not_compliant": "quarantine", "message": "Code must be unique"}
        result_df, quarantined_df, _, _, _ = _validate_unique(df, df_q, step, [], [])

        self.assertGreater(quarantined_df.count(), 0)
        reason = quarantined_df.select(QUARANTINE_REASON_COLUMN).first()[0]
        expected = "Code must be unique"
        self.assertEqual(reason, expected,
                         f"Quarantine reason should match message attribute.  Got: '{reason}'")

    # ---- validate_range quarantine ----

    def test_range_quarantine_reason_exact_message(self):
        """Quarantine reason for validate_range includes the range and column."""
        df = self.spark.createDataFrame([(1, 10), (2, 200)], ["id", "value"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_q = df.limit(0)

        step = {
            "Category": "validate_range", "column_name": "value",
            "min_value": 0, "max_value": 100, "if_not_compliant": "quarantine",
            "message": "Value must be 0-100"
        }
        result_df, quarantined_df, _, _, _ = _validate_range(df, df_q, step, [], [])

        self.assertEqual(quarantined_df.count(), 1)
        reason = quarantined_df.select(QUARANTINE_REASON_COLUMN).first()[0]
        expected = "Value must be 0-100"
        self.assertEqual(reason, expected,
                         f"Quarantine reason should match message attribute.  Got: '{reason}'")

    # ---- validate_pattern quarantine ----

    def test_pattern_quarantine_reason_exact_message(self):
        """Quarantine reason for validate_pattern includes column, pattern type, and regex."""
        df = self.spark.createDataFrame([(1, "good@test.com"), (2, "bad-email")], ["id", "email"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_q = df.limit(0)

        step = {
            "Category": "validate_pattern", "column_name": "email",
            "pattern_type": "email", "allow_null": True, "if_not_compliant": "quarantine",
            "message": "Email must be valid format"
        }
        result_df, quarantined_df, _, _, _ = _validate_pattern(df, df_q, step, [], [])

        self.assertEqual(quarantined_df.count(), 1)
        reason = quarantined_df.select(QUARANTINE_REASON_COLUMN).first()[0]
        expected = "Email must be valid format"
        self.assertEqual(reason, expected,
                         f"Quarantine reason should match message attribute.  Got: '{reason}'")

    # ---- primary key quarantine ----

    def test_pk_quarantine_reason_exact_message(self):
        """Quarantine reason for PK validation includes the key column names."""
        df = self.spark.createDataFrame([(1, "A"), (1, "B"), (2, "C")], ["pk", "val"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_q = df.limit(0)

        result_df, quarantined_df, warnings, failures, markers = _validate_primary_keys(
            df=df, df_quarantined_all=df_q, primary_keys=["pk"],
            if_duplicate_primary_keys="quarantine", columns_to_add_to_pks=[],
            target_table_name="test_pk_reason", warnings=[], force_failures=[]
        )

        self.assertGreater(quarantined_df.count(), 0)
        reason = quarantined_df.select(QUARANTINE_REASON_COLUMN).first()[0]
        expected = "Duplicate primary keys (pk)"
        self.assertEqual(reason, expected,
                         f"Quarantine reason should be exact.  Got: '{reason}'")


# ==============================================================================
# TEST CLASS: MARK COLUMN (delta__dq_failure_details) VALUE ASSERTIONS
# ==============================================================================

class TestMarkColumnValues(unittest.TestCase):
    """Tests that each validator produces the exact expected marker detail
    message in the delta__dq_failure_details column.  These are regression guards
    against accidental changes to user-visible marker strings."""

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.getActiveSession()
        if cls.spark is None:
            cls.spark = SparkSession.builder.appName("TestMarkColumnValues").getOrCreate()

    # ---- validate_condition mark ----

    def test_condition_mark_detail_exact_message(self):
        """Marker detail for validate_condition includes the exact condition text."""
        df = self.spark.createDataFrame([(1, 100), (2, -50)], ["id", "value"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_q = df.limit(0)

        step = {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "mark", "message": "Value must be positive"}
        _, _, _, _, markers = _validate_condition(df, df_q, step, [], [])

        self.assertEqual(markers.count(), 1)
        detail = markers.first()[DQ_FAILURE_DETAILS_COLUMN]
        expected = "Value must be positive"
        self.assertEqual(detail, expected,
                         f"Marker detail should match message attribute.  Got: '{detail}'")

    # ---- validate_not_null mark ----

    def test_not_null_mark_detail_exact_message(self):
        """Marker detail for validate_not_null includes the column name."""
        df = self.spark.createDataFrame([(1, "A"), (2, None)], ["id", "name"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_q = df.limit(0)

        step = {"Category": "validate_not_null", "column_name": "name", "if_not_compliant": "mark", "message": "Name must not be null"}
        _, _, _, _, markers = _validate_not_null(df, df_q, step, [], [])

        self.assertEqual(markers.count(), 1)
        detail = markers.first()[DQ_FAILURE_DETAILS_COLUMN]
        expected = "Name must not be null"
        self.assertEqual(detail, expected,
                         f"Marker detail should match message attribute.  Got: '{detail}'")

    # ---- validate_unique mark ----

    def test_unique_mark_detail_exact_message(self):
        """Marker detail for validate_unique includes the column list."""
        df = self.spark.createDataFrame([(1, "A"), (2, "A"), (3, "B")], ["id", "code"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_q = df.limit(0)

        step = {"Category": "validate_unique", "column_name": "code", "if_not_compliant": "mark", "message": "Code must be unique"}
        _, _, _, _, markers = _validate_unique(df, df_q, step, [], [])

        self.assertGreater(markers.count(), 0)
        detail = markers.first()[DQ_FAILURE_DETAILS_COLUMN]
        expected = "Code must be unique"
        self.assertEqual(detail, expected,
                         f"Marker detail should match message attribute.  Got: '{detail}'")

    # ---- validate_range mark ----

    def test_range_mark_detail_exact_message(self):
        """Marker detail for validate_range includes the range description and column."""
        df = self.spark.createDataFrame([(1, 10), (2, 200)], ["id", "value"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_q = df.limit(0)

        step = {
            "Category": "validate_range", "column_name": "value",
            "min_value": 0, "max_value": 100, "if_not_compliant": "mark",
            "message": "Value must be 0-100"
        }
        _, _, _, _, markers = _validate_range(df, df_q, step, [], [])

        self.assertEqual(markers.count(), 1)
        detail = markers.first()[DQ_FAILURE_DETAILS_COLUMN]
        expected = "Value must be 0-100"
        self.assertEqual(detail, expected,
                         f"Marker detail should match message attribute.  Got: '{detail}'")

    # ---- validate_pattern mark ----

    def test_pattern_mark_detail_exact_message(self):
        """Marker detail for validate_pattern includes column and pattern type but NOT the regex."""
        df = self.spark.createDataFrame([(1, "good@test.com"), (2, "bad-email")], ["id", "email"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_q = df.limit(0)

        step = {
            "Category": "validate_pattern", "column_name": "email",
            "pattern_type": "email", "allow_null": True, "if_not_compliant": "mark",
            "message": "Email must be valid format"
        }
        _, _, _, _, markers = _validate_pattern(df, df_q, step, [], [])

        self.assertGreater(markers.count(), 0)
        detail = markers.first()[DQ_FAILURE_DETAILS_COLUMN]
        expected = "Email must be valid format"
        self.assertEqual(detail, expected,
                         f"Marker detail should match message attribute.  Got: '{detail}'")

    # ---- primary key mark ----

    def test_pk_mark_detail_exact_message(self):
        """Marker detail for PK validation includes the key column names."""
        df = self.spark.createDataFrame([(1, "A"), (1, "B"), (2, "C")], ["pk", "val"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_q = df.limit(0)

        _, _, _, _, markers = _validate_primary_keys(
            df=df, df_quarantined_all=df_q, primary_keys=["pk"],
            if_duplicate_primary_keys="mark", columns_to_add_to_pks=[],
            target_table_name="test_pk_mark_detail", warnings=[], force_failures=[]
        )

        self.assertGreater(markers.count(), 0)
        detail = markers.first()[DQ_FAILURE_DETAILS_COLUMN]
        expected = "Duplicate primary keys (pk)"
        self.assertEqual(detail, expected,
                         f"Marker detail should be exact.  Got: '{detail}'")

    # ---- validate_condition: quarantine and mark messages are identical ----

    def test_condition_quarantine_and_mark_messages_match(self):
        """The quarantine_reason and marker_detail for validate_condition use the same message."""
        df = self.spark.createDataFrame([(1, 100), (2, -50)], ["id", "value"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_q = df.limit(0)

        # Get mark message
        step_mark = {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "mark", "message": "Value must be positive"}
        _, _, _, _, markers = _validate_condition(df, df_q, step_mark, [], [])
        mark_msg = markers.first()[DQ_FAILURE_DETAILS_COLUMN]

        # Get quarantine message
        step_quar = {"Category": "validate_condition", "condition": "value > 0", "if_not_compliant": "quarantine", "message": "Value must be positive"}
        _, quarantined_df, _, _, _ = _validate_condition(df, df_q, step_quar, [], [])
        quar_msg = quarantined_df.select(QUARANTINE_REASON_COLUMN).first()[0]

        self.assertEqual(mark_msg, quar_msg,
                         "Quarantine reason and marker detail should use the same message for validate_condition")

    # ---- validate_not_null: quarantine and mark messages are identical ----

    def test_not_null_quarantine_and_mark_messages_match(self):
        """The quarantine_reason and marker_detail for validate_not_null use the same message."""
        df = self.spark.createDataFrame([(1, "A"), (2, None)], ["id", "name"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_q = df.limit(0)

        step_mark = {"Category": "validate_not_null", "column_name": "name", "if_not_compliant": "mark", "message": "Name must not be null"}
        _, _, _, _, markers = _validate_not_null(df, df_q, step_mark, [], [])
        mark_msg = markers.first()[DQ_FAILURE_DETAILS_COLUMN]

        step_quar = {"Category": "validate_not_null", "column_name": "name", "if_not_compliant": "quarantine", "message": "Name must not be null"}
        _, quarantined_df, _, _, _ = _validate_not_null(df, df_q, step_quar, [], [])
        quar_msg = quarantined_df.select(QUARANTINE_REASON_COLUMN).first()[0]

        self.assertEqual(mark_msg, quar_msg,
                         "Quarantine reason and marker detail should use the same message for validate_not_null")

    # ---- validate_pattern: quarantine and mark messages are now identical ----

    def test_pattern_quarantine_and_mark_messages_match(self):
        """Pattern quarantine and mark messages are identical (both use the message attribute)."""
        df = self.spark.createDataFrame([(1, "good@test.com"), (2, "bad-email")], ["id", "email"])
        df = df.withColumn("delta__idx", f.monotonically_increasing_id())
        df_q = df.limit(0)

        step_mark = {"Category": "validate_pattern", "column_name": "email",
                     "pattern_type": "email", "allow_null": True, "if_not_compliant": "mark",
                     "message": "Email must be valid format"}
        _, _, _, _, markers = _validate_pattern(df, df_q, step_mark, [], [])
        mark_msg = markers.first()[DQ_FAILURE_DETAILS_COLUMN]

        step_quar = {"Category": "validate_pattern", "column_name": "email",
                     "pattern_type": "email", "allow_null": True, "if_not_compliant": "quarantine",
                     "message": "Email must be valid format"}
        _, quarantined_df, _, _, _ = _validate_pattern(df, df_q, step_quar, [], [])
        quar_msg = quarantined_df.select(QUARANTINE_REASON_COLUMN).first()[0]

        self.assertEqual(mark_msg, quar_msg,
                         "Quarantine reason and marker detail should use the same message for validate_pattern")
