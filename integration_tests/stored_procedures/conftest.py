"""
Pytest Configuration for Stored Procedure Tests
================================================

This module provides fixtures for connecting to the Fabric Warehouse and
managing test transactions with automatic rollback for isolation.

Requirements:
    - pyodbc (pip install pyodbc)
    - pytest (pip install pytest)
    - ODBC Driver 18 for SQL Server
    - struct (built-in, for access token encoding)

Environment Variables:
    - FABRIC_WAREHOUSE_ENDPOINT: SQL endpoint for the Fabric Warehouse
    - FABRIC_WAREHOUSE_NAME: Name of the warehouse database
    - FABRIC_TEST_AUTH_TYPE: 'interactive' (default), 'access_token', or 'service_principal'
    
For access token auth (CI/CD with OIDC/Workload Identity Federation - RECOMMENDED):
    - SQL_ACCESS_TOKEN: Pre-obtained Azure AD access token for database.windows.net
    
For service principal auth (CI/CD with client secret - NOT RECOMMENDED):
    - AZURE_TENANT_ID: Azure AD tenant ID
    - AZURE_CLIENT_ID: Service principal app ID
    - AZURE_CLIENT_SECRET: Service principal secret

Author: Test Suite Generator
Date: 2026
"""

import os
import struct
import pytest
import pyodbc
from typing import Generator, Optional, Tuple


# ==============================================================================
# CONFIGURATION
# ==============================================================================

# Global to store access token for connection attribute
_access_token_bytes: Optional[bytes] = None


def _encode_access_token(token: str) -> bytes:
    """
    Encode an Azure AD access token for use with pyodbc.
    
    ODBC drivers expect the token as a UTF-16-LE encoded byte string
    with a length prefix.
    
    Args:
        token: The raw access token string
        
    Returns:
        Encoded token bytes for SQL_COPT_SS_ACCESS_TOKEN
    """
    token_bytes = token.encode('UTF-16-LE')
    return struct.pack(f'<I{len(token_bytes)}s', len(token_bytes), token_bytes)


def get_connection_config() -> Tuple[str, Optional[bytes]]:
    """
    Build the ODBC connection string and optional access token based on environment.
    
    Supports three authentication modes:
    - Interactive: Uses Azure AD interactive login (for local development)
    - Access Token: Uses pre-obtained access token (for CI/CD with OIDC - RECOMMENDED)
    - Service Principal: Uses client credentials (for CI/CD with secrets - NOT RECOMMENDED)
    
    Returns:
        Tuple of (connection_string, access_token_bytes or None)
    """
    global _access_token_bytes
    
    endpoint = os.environ.get('FABRIC_WAREHOUSE_ENDPOINT', '')
    database = os.environ.get('FABRIC_WAREHOUSE_NAME', 'metadata_warehouse')
    auth_type = os.environ.get('FABRIC_TEST_AUTH_TYPE', 'interactive').lower()
    
    if not endpoint:
        raise ValueError(
            "FABRIC_WAREHOUSE_ENDPOINT environment variable is required. "
            "Set it to your Fabric Warehouse SQL endpoint."
        )
    
    base_conn = (
        "Driver={ODBC Driver 18 for SQL Server};"
        f"Server={endpoint};"
        f"Database={database};"
        "Encrypt=yes;"
        "TrustServerCertificate=no;"
    )
    
    if auth_type == 'access_token':
        # Access token authentication for CI/CD with OIDC (RECOMMENDED)
        # The token is passed via connection attributes, not the connection string
        access_token = os.environ.get('SQL_ACCESS_TOKEN', '')
        
        if not access_token:
            raise ValueError(
                "Access token auth requires SQL_ACCESS_TOKEN environment variable. "
                "Obtain it using: az account get-access-token --resource https://database.windows.net"
            )
        
        _access_token_bytes = _encode_access_token(access_token)
        return base_conn, _access_token_bytes
        
    elif auth_type == 'service_principal':
        # Service principal authentication for CI/CD (NOT RECOMMENDED - uses secrets)
        tenant_id = os.environ.get('AZURE_TENANT_ID', '')
        client_id = os.environ.get('AZURE_CLIENT_ID', '')
        client_secret = os.environ.get('AZURE_CLIENT_SECRET', '')
        
        if not all([tenant_id, client_id, client_secret]):
            raise ValueError(
                "Service principal auth requires AZURE_TENANT_ID, "
                "AZURE_CLIENT_ID, and AZURE_CLIENT_SECRET environment variables."
            )
        
        conn_str = (
            base_conn +
            "Authentication=ActiveDirectoryServicePrincipal;"
            f"UID={client_id};"
            f"PWD={client_secret};"
        )
        return conn_str, None
    else:
        # Interactive authentication for local development
        return base_conn + "Authentication=ActiveDirectoryInteractive;", None


# ==============================================================================
# FIXTURES
# ==============================================================================

# SQL Server ODBC connection attribute for access token
SQL_COPT_SS_ACCESS_TOKEN = 1256


@pytest.fixture(scope='session')
def db_connection() -> Generator[pyodbc.Connection, None, None]:
    """
    Session-scoped fixture providing a database connection.
    
    The connection is created once per test session and shared across all tests.
    This minimizes connection overhead while still providing isolation via
    the db_transaction fixture.
    
    Supports three auth modes:
    - Interactive: Azure AD popup (local dev)
    - Access Token: Pre-obtained token via OIDC (CI/CD - RECOMMENDED)
    - Service Principal: Client secret (CI/CD - NOT RECOMMENDED)
    
    Yields:
        pyodbc.Connection: Active connection to Fabric Warehouse
    """
    conn_str, access_token_bytes = get_connection_config()
    
    endpoint = os.environ.get('FABRIC_WAREHOUSE_ENDPOINT', '')
    database = os.environ.get('FABRIC_WAREHOUSE_NAME', 'metadata_warehouse')
    auth_type = os.environ.get('FABRIC_TEST_AUTH_TYPE', 'interactive').lower()
    
    print(f"\n📍 Connecting to Fabric Warehouse:")
    print(f"   Endpoint:  {endpoint}")
    print(f"   Database:  {database}")
    print(f"   Auth type: {auth_type}")
    
    if access_token_bytes:
        # Connect using access token (OIDC/Workload Identity Federation)
        conn = pyodbc.connect(conn_str, attrs_before={SQL_COPT_SS_ACCESS_TOKEN: access_token_bytes})
    else:
        # Connect using connection string auth (interactive or service principal)
        conn = pyodbc.connect(conn_str)
    
    conn.autocommit = False  # Ensure we control transactions
    
    print(f"   ✅ Connected successfully")
    
    yield conn
    
    conn.close()
    print(f"\n🧹 Database connection closed")


@pytest.fixture(scope='function')
def db_cursor(db_connection: pyodbc.Connection) -> Generator[pyodbc.Cursor, None, None]:
    """
    Function-scoped fixture providing a cursor with automatic transaction rollback.
    
    Each test gets a fresh transaction that is rolled back after the test completes,
    ensuring complete isolation between tests without leaving any test data behind.
    
    Yields:
        pyodbc.Cursor: Cursor within a transaction that will be rolled back
    """
    cursor = db_connection.cursor()
    
    # Start explicit transaction
    cursor.execute("BEGIN TRANSACTION")
    
    yield cursor
    
    # Always rollback - even if test passed, we don't want to persist test data
    try:
        cursor.execute("ROLLBACK")
    except pyodbc.Error:
        # Transaction may have already been rolled back due to error
        pass
    finally:
        cursor.close()


@pytest.fixture(scope='function')
def test_table_id() -> int:
    """
    Provides a unique Table_ID for test isolation.
    
    Uses NEGATIVE values to ensure test data can never be confused with real metadata.
    Real Table_IDs are always positive integers assigned by the system.
    
    Returns:
        int: A negative Table_ID safe for testing (-99999)
    """
    return -99999


@pytest.fixture(scope='function')
def test_table_id_generator():
    """
    Generator fixture for tests that need multiple unique Table_IDs.
    
    Returns:
        callable: Function that returns decrementing negative Table_IDs starting at -99999
    """
    counter = [-99999]
    
    def get_next_id():
        current = counter[0]
        counter[0] -= 1  # Decrement to stay negative
        return current
    
    return get_next_id


# ==============================================================================
# HELPER FIXTURES FOR COMMON SETUP
# ==============================================================================

@pytest.fixture
def setup_primary_config(db_cursor):
    """
    Factory fixture to insert test primary configuration records.
    
    Returns:
        callable: Function to insert configuration with signature:
                  (table_id, category, name, value)
    """
    def _insert_config(table_id: int, category: str, name: str, value: str):
        db_cursor.execute("""
            INSERT INTO [dbo].[Data_Pipeline_Metadata_Primary_Configuration]
            (Table_ID, Configuration_Category, Configuration_Name, Configuration_Value)
            VALUES (?, ?, ?, ?)
        """, table_id, category, name, value)
    
    return _insert_config


@pytest.fixture
def setup_advanced_config(db_cursor):
    """
    Factory fixture to insert test advanced configuration records.
    
    Returns:
        callable: Function to insert advanced config with signature:
                  (table_id, category, name, instance_num, attr_name, attr_value)
    """
    def _insert_config(table_id: int, category: str, name: str, 
                       instance_num: int, attr_name: str, attr_value: str):
        db_cursor.execute("""
            INSERT INTO [dbo].[Data_Pipeline_Metadata_Advanced_Configuration]
            (Table_ID, Configuration_Category, Configuration_Name, 
             Configuration_Name_Instance_Number, Configuration_Attribute_Name, 
             Configuration_Attribute_Value)
            VALUES (?, ?, ?, ?, ?, ?)
        """, table_id, category, name, instance_num, attr_name, attr_value)
    
    return _insert_config


@pytest.fixture
def setup_orchestration(db_cursor):
    """
    Factory fixture to insert test orchestration records.
    
    Returns:
        callable: Function to insert orchestration with signature:
                  (trigger_name, order, table_id, datastore, entity, keys, method, active)
    """
    def _insert_orch(trigger_name: str, order: int, table_id: int,
                     datastore: str, entity: str, keys: str = None,
                     method: str = 'Full_Merge', active: int = 1):
        db_cursor.execute("""
            INSERT INTO [dbo].[Data_Pipeline_Metadata_Orchestration]
            (Trigger_Name, Order_Of_Operations, Table_ID, Target_Datastore,
             Target_Entity, Primary_Keys, Processing_Method, Ingestion_Active)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, trigger_name, order, table_id, datastore, entity, keys, method, active)
    
    return _insert_orch


@pytest.fixture
def setup_log_entry(db_cursor):
    """
    Factory fixture to insert test log entries.
    
    Returns:
        callable: Function to insert log entry with common defaults
    """
    def _insert_log(log_id: str, table_id: int, status: str,
                    target_datastore: str = 'Bronze',
                    processing_phase: str = 'Batch',
                    watermark_value: str = None,
                    ingestion_start_time: str = None,
                    ingestion_end_time: str = None,
                    trigger_execution_start_time: str = None):
        db_cursor.execute("""
            INSERT INTO [dbo].[Data_Pipeline_Logs]
            (Log_ID, Table_ID, Ingestion_Status, Target_Datastore, Processing_Phase,
             Watermark_Value, Ingestion_Start_Time, Ingestion_End_Time, 
             Trigger_Execution_Start_Time)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, log_id, table_id, status, target_datastore, processing_phase,
            watermark_value, ingestion_start_time, ingestion_end_time,
            trigger_execution_start_time)
    
    return _insert_log


@pytest.fixture
def setup_schema_log(db_cursor):
    """
    Factory fixture to insert test schema log entries.
    
    Returns:
        callable: Function to insert schema log entry
    """
    def _insert_schema(table_id: int, datastore: str, table_name: str,
                       schema_id: str, schema_details: str,
                       arrival_time: str):
        db_cursor.execute("""
            INSERT INTO [dbo].[Schema_Logs]
            (Table_ID, Datastore_Name, Table_Name, Schema_ID, 
             Schema_Details, Schema_Arrival_Time, Date_Key)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, table_id, datastore, table_name, schema_id, 
            schema_details, arrival_time, 
            arrival_time.replace('-', '')[:8] if arrival_time else None)
    
    return _insert_schema


@pytest.fixture
def setup_eda_result(db_cursor):
    """
    Factory fixture to insert test EDA results.
    
    Returns:
        callable: Function to insert EDA result entry
    """
    def _insert_eda(table_id: int, datastore: str, table_name: str,
                    execution_time: str):
        db_cursor.execute("""
            INSERT INTO [dbo].[Exploratory_Data_Analysis_Results]
            (Table_ID, Datastore_Name, Table_Name, Data_Profile_Execution_Time, Date_Key)
            VALUES (?, ?, ?, ?, ?)
        """, table_id, datastore, table_name, execution_time,
            execution_time.replace('-', '')[:8] if execution_time else None)
    
    return _insert_eda


@pytest.fixture
def setup_datastore(db_cursor):
    """
    Factory fixture to insert test Datastore_Configuration records.
    
    IMPORTANT: Deletes any existing record with the same name BEFORE inserting,
    ensuring test isolation even when production data exists.
    Since this runs within a rolled-back transaction, production data is restored.
    
    Returns:
        callable: Function to insert a datastore with signature:
                  (name, type, datastore_id, workspace_id, workspace_name, layer, endpoint, connection_id)
    """
    def _insert_datastore(name: str, datastore_type: str = 'Lakehouse',
                          datastore_id: str = 'test-ds-id',
                          workspace_id: str = 'test-ws-id',
                          workspace_name: str = 'test-workspace',
                          medallion_layer: str = 'Bronze',
                          endpoint: str = 'test-endpoint',
                          connection_id: str = 'test-conn-id'):
        # Delete existing record to ensure test isolation (rolled back after test)
        # Use LOWER() for case-insensitive matching — Fabric Warehouse uses BIN2
        # (case-sensitive) collation, so 'SILVER' != 'silver' without normalization.
        db_cursor.execute("""
            DELETE FROM [dbo].[Datastore_Configuration]
            WHERE LOWER(Datastore_Name) = LOWER(?)
        """, name)
        
        db_cursor.execute("""
            INSERT INTO [dbo].[Datastore_Configuration]
            (Datastore_Name, Datastore_Type, Datastore_ID, Workspace_ID,
             Workspace_Name, Medallion_Layer, Endpoint, Connection_ID)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, name, datastore_type, datastore_id, workspace_id,
            workspace_name, medallion_layer, endpoint, connection_id)
    
    return _insert_datastore


@pytest.fixture
def empty_datastore_table(db_cursor):
    """
    Fixture that truncates Datastore_Configuration for tests requiring an empty table.
    
    Since this runs within a rolled-back transaction, production data is restored after test.
    """
    db_cursor.execute("DELETE FROM [dbo].[Datastore_Configuration]")
    return True
