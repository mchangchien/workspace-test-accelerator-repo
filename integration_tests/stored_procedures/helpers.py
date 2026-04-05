"""
Helper Functions for Stored Procedure Tests
============================================

Utility functions for common test operations like executing stored procedures,
parsing results, and generating test data.

Author: Test Suite Generator
Date: 2026
"""

import pyodbc
from typing import Any, Dict, List, Optional, Tuple
from datetime import datetime, timedelta, timezone
import json


# ==============================================================================
# STORED PROCEDURE EXECUTION
# ==============================================================================

def exec_proc(cursor: pyodbc.Cursor, proc_name: str, 
              **params) -> List[Tuple]:
    """
    Execute a stored procedure and return all result rows.
    
    Args:
        cursor: Database cursor
        proc_name: Name of stored procedure (without schema)
        **params: Named parameters to pass to the procedure
        
    Returns:
        List of tuples containing result rows
        
    Example:
        >>> results = exec_proc(cursor, 'Get_Watermark_Value', 
        ...                     table_id=1, target_datastore='Bronze')
    """
    if params:
        param_str = ', '.join(f"@{k} = ?" for k in params.keys())
        sql = f"EXEC [dbo].[{proc_name}] {param_str}"
        # Force varchar(max) binding for known large string params to avoid
        # ODBC Driver 18 sending them as legacy text/ntext, which fail with
        # Latin1_General_100_BIN2_UTF8 collation.
        _VARCHAR_MAX = {"data_quality_warnings", "data_quality_failures",
                        "schema_details", "schema_updates"}
        sizes = [
            (pyodbc.SQL_VARCHAR, 0, 0) if name in _VARCHAR_MAX else None
            for name in params
        ]
        cursor.setinputsizes(sizes)
        cursor.execute(sql, *params.values())
    else:
        cursor.execute(f"EXEC [dbo].[{proc_name}]")
    
    try:
        return cursor.fetchall()
    except pyodbc.ProgrammingError:
        # Procedure doesn't return results
        return []


def exec_proc_expect_error(cursor: pyodbc.Cursor, proc_name: str,
                           **params) -> str:
    """
    Execute a stored procedure expecting it to raise an error.
    
    Args:
        cursor: Database cursor
        proc_name: Name of stored procedure
        **params: Named parameters to pass to the procedure
        
    Returns:
        Error message string
        
    Raises:
        AssertionError: If no error was raised
    """
    try:
        exec_proc(cursor, proc_name, **params)
        raise AssertionError(f"Expected {proc_name} to raise an error, but it succeeded")
    except pyodbc.Error as e:
        return str(e)


def exec_proc_multiple_resultsets(cursor: pyodbc.Cursor, proc_name: str,
                                   **params) -> List[List[Tuple]]:
    """
    Execute a stored procedure that returns multiple result sets.
    
    Args:
        cursor: Database cursor
        proc_name: Name of stored procedure
        **params: Named parameters to pass to the procedure
        
    Returns:
        List of result sets, each being a list of tuples
    """
    if params:
        param_str = ', '.join(f"@{k} = ?" for k in params.keys())
        sql = f"EXEC [dbo].[{proc_name}] {param_str}"
        # Force varchar(max) binding for known large string params to avoid
        # ODBC Driver 18 sending them as legacy text/ntext, which fail with
        # Latin1_General_100_BIN2_UTF8 collation.
        _VARCHAR_MAX = {"data_quality_warnings", "data_quality_failures",
                        "schema_details", "schema_updates"}
        sizes = [
            (pyodbc.SQL_VARCHAR, 0, 0) if name in _VARCHAR_MAX else None
            for name in params
        ]
        cursor.setinputsizes(sizes)
        cursor.execute(sql, *params.values())
    else:
        cursor.execute(f"EXEC [dbo].[{proc_name}]")
    
    resultsets = []
    
    while True:
        try:
            resultsets.append(cursor.fetchall())
        except pyodbc.ProgrammingError:
            pass
        
        if not cursor.nextset():
            break
    
    return resultsets


# ==============================================================================
# RESULT PARSING
# ==============================================================================

def result_to_dict(row: Tuple, columns: List[str]) -> Dict[str, Any]:
    """
    Convert a result row to a dictionary using column names.
    
    Args:
        row: Tuple of values from cursor.fetchone()
        columns: List of column names
        
    Returns:
        Dictionary mapping column names to values
    """
    return dict(zip(columns, row))


def get_column_names(cursor: pyodbc.Cursor) -> List[str]:
    """
    Get column names from the cursor after query execution.
    
    Args:
        cursor: Cursor after executing a query
        
    Returns:
        List of column names
    """
    return [desc[0] for desc in cursor.description] if cursor.description else []


# ==============================================================================
# TEST DATA GENERATION
# ==============================================================================

def generate_log_id(prefix: str = 'TEST') -> str:
    """
    Generate a unique log ID for test isolation.
    
    Args:
        prefix: Prefix for the log ID
        
    Returns:
        Unique log ID string
    """
    timestamp = datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S%f')
    return f"{prefix}_{timestamp}"


def utc_now_str() -> str:
    """Get current UTC time as ISO string."""
    return datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')


def utc_hours_ago(hours: int) -> str:
    """Get UTC time from N hours ago as ISO string."""
    dt = datetime.now(timezone.utc) - timedelta(hours=hours)
    return dt.strftime('%Y-%m-%d %H:%M:%S')


def utc_days_ago(days: int) -> str:
    """Get UTC time from N days ago as ISO string."""
    dt = datetime.now(timezone.utc) - timedelta(days=days)
    return dt.strftime('%Y-%m-%d %H:%M:%S')


# ==============================================================================
# ASSERTION HELPERS
# ==============================================================================

def assert_single_row(results: List[Tuple], message: str = None) -> Tuple:
    """
    Assert exactly one row was returned and return it.
    
    Args:
        results: List of result rows
        message: Optional assertion message
        
    Returns:
        The single result row
    """
    msg = message or f"Expected 1 row, got {len(results)}"
    assert len(results) == 1, msg
    return results[0]


def assert_column_value(row: Tuple, index: int, expected: Any, 
                        message: str = None) -> None:
    """
    Assert a specific column value in a result row.
    
    Args:
        row: Result row tuple
        index: Column index (0-based)
        expected: Expected value
        message: Optional assertion message
    """
    actual = row[index]
    msg = message or f"Column {index}: expected {expected!r}, got {actual!r}"
    assert actual == expected, msg


def assert_row_count(cursor: pyodbc.Cursor, table: str, 
                     where_clause: str = None, 
                     expected: int = None) -> int:
    """
    Count rows in a table and optionally assert the count.
    
    Args:
        cursor: Database cursor
        table: Table name
        where_clause: Optional WHERE clause (without 'WHERE' keyword)
        expected: Expected count (if None, just returns count)
        
    Returns:
        Actual row count
    """
    sql = f"SELECT COUNT(*) FROM [dbo].[{table}]"
    if where_clause:
        sql += f" WHERE {where_clause}"
    
    cursor.execute(sql)
    count = cursor.fetchone()[0]
    
    if expected is not None:
        assert count == expected, f"Expected {expected} rows in {table}, got {count}"
    
    return count


# ==============================================================================
# JSON HELPERS
# ==============================================================================

def build_dq_warnings_json(warnings: List[Dict]) -> str:
    """
    Build JSON string for data quality warnings parameter.
    
    Args:
        warnings: List of warning dictionaries with keys:
                  category, message, outcome, quarantined, rows_quarantined
                  
    Returns:
        JSON string for @data_quality_warnings parameter
    """
    return json.dumps(warnings)


def build_dq_failures_json(failures: List[Dict]) -> str:
    """
    Build JSON string for data quality failures parameter.
    
    Args:
        failures: List of failure dictionaries with keys:
                  category, message, rows_impacted
                  
    Returns:
        JSON string for @data_quality_failures parameter
    """
    return json.dumps(failures)


def build_schema_updates_json(updates: List[Dict]) -> str:
    """
    Build JSON string for schema updates parameter.
    
    Args:
        updates: List of schema change dictionaries with keys:
                 column, data_type, change_type
                 
    Returns:
        JSON string for @schema_updates parameter
    """
    return json.dumps(updates)
