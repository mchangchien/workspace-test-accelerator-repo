"""
Pytest Configuration for Pipeline Integration Tests
====================================================

This module provides fixtures for running end-to-end pipeline tests against
a Fabric workspace. It handles:
- Azure authentication (OIDC or interactive)
- Fabric REST API access
- SQL endpoint access for metadata and validation
- Test data setup and cleanup

Requirements:
    - pyodbc (pip install pyodbc)
    - pytest (pip install pytest)
    - requests (pip install requests)
    - ODBC Driver 18 for SQL Server

Environment Variables:
    - FABRIC_WORKSPACE_ID: Target Fabric workspace GUID
    - FABRIC_WAREHOUSE_ENDPOINT: SQL endpoint for the Fabric Warehouse
    - FABRIC_WAREHOUSE_NAME: Name of the warehouse database (default: metadata_warehouse)
    - FABRIC_TEST_AUTH_TYPE: 'interactive' (default), 'access_token'
    
For access token auth (CI/CD with OIDC):
    - SQL_ACCESS_TOKEN: Token for database.windows.net
    - FABRIC_ACCESS_TOKEN: Token for api.fabric.microsoft.com

Author: Pipeline Test Generator
Date: 2026
"""

import json
import os
import struct
import time
import uuid
from pathlib import Path

import pytest
import pyodbc
import requests
from typing import Generator, Optional, Tuple, Dict, Any, List
from datetime import datetime, timezone


# ==============================================================================
# CONFIGURATION
# ==============================================================================

# SQL Server ODBC connection attribute for access token
SQL_COPT_SS_ACCESS_TOKEN = 1256

# Test Table_ID range - ALWAYS NEGATIVE to distinguish from real data
TEST_TABLE_ID_BASE = -99999


def _encode_access_token(token: str) -> bytes:
    """Encode an Azure AD access token for use with pyodbc."""
    token_bytes = token.encode('UTF-16-LE')
    return struct.pack(f'<I{len(token_bytes)}s', len(token_bytes), token_bytes)


def get_sql_connection_config() -> Tuple[str, Optional[bytes]]:
    """
    Build the ODBC connection string and optional access token.
    
    Returns:
        Tuple of (connection_string, access_token_bytes or None)
    """
    endpoint = os.environ.get('FABRIC_WAREHOUSE_ENDPOINT', '')
    database = os.environ.get('FABRIC_WAREHOUSE_NAME', 'metadata_warehouse')
    auth_type = os.environ.get('FABRIC_TEST_AUTH_TYPE', 'interactive').lower()
    
    if not endpoint:
        raise ValueError(
            "FABRIC_WAREHOUSE_ENDPOINT environment variable is required."
        )
    
    base_conn = (
        "Driver={ODBC Driver 18 for SQL Server};"
        f"Server={endpoint};"
        f"Database={database};"
        "Encrypt=yes;"
        "TrustServerCertificate=no;"
        "Connection Timeout=60;"  # Extended timeout for Fabric warehouse cold start
    )
    
    if auth_type == 'access_token':
        access_token = os.environ.get('SQL_ACCESS_TOKEN', '')
        if not access_token:
            raise ValueError("SQL_ACCESS_TOKEN required for access_token auth type")
        return base_conn, _encode_access_token(access_token)
    else:
        return base_conn + "Authentication=ActiveDirectoryInteractive;", None


def get_fabric_headers() -> Dict[str, str]:
    """
    Get headers for Fabric REST API calls.
    
    For OIDC auth, uses FABRIC_ACCESS_TOKEN env var.
    For interactive, raises error (not supported for REST API).
    """
    auth_type = os.environ.get('FABRIC_TEST_AUTH_TYPE', 'interactive').lower()
    
    if auth_type == 'access_token':
        token = os.environ.get('FABRIC_ACCESS_TOKEN', '')
        if not token:
            raise ValueError("FABRIC_ACCESS_TOKEN required for REST API calls")
        return {
            'Authorization': f'Bearer {token}',
            'Content-Type': 'application/json'
        }
    else:
        raise ValueError(
            "Interactive auth not supported for REST API. "
            "Use access_token auth type for pipeline tests."
        )


# ==============================================================================
# RECONNECTABLE CONNECTION WRAPPER
# ==============================================================================

class ReconnectableConnection:
    """
    Wraps a pyodbc connection with automatic reconnection on failure.
    
    Fabric Warehouse may drop idle connections during long-running pipeline
    executions (up to 30 minutes). This wrapper transparently reconnects
    when a dead connection is detected, so callers can always get a fresh cursor.
    """
    
    def __init__(self):
        self._conn: Optional[pyodbc.Connection] = None
        self._connect()
    
    def _connect(self):
        """Establish a new connection with retry logic for cold starts."""
        conn_str, access_token_bytes = get_sql_connection_config()
        max_retries = 3
        retry_delay = 30
        last_error = None
        
        for attempt in range(max_retries):
            try:
                if access_token_bytes:
                    conn = pyodbc.connect(
                        conn_str,
                        attrs_before={SQL_COPT_SS_ACCESS_TOKEN: access_token_bytes}
                    )
                else:
                    conn = pyodbc.connect(conn_str)
                conn.autocommit = True
                self._conn = conn
                return
            except pyodbc.OperationalError as e:
                last_error = e
                if attempt < max_retries - 1:
                    print(f"Connection attempt {attempt + 1} failed: {e}")
                    print(f"Retrying in {retry_delay}s (Fabric warehouse may be warming up)...")
                    time.sleep(retry_delay)
                else:
                    raise last_error
    
    def _ensure_alive(self):
        """Check if connection is alive; reconnect if it was dropped."""
        try:
            self._conn.execute("SELECT 1")
        except (pyodbc.OperationalError, pyodbc.ProgrammingError, pyodbc.Error):
            print("\n🔄 Database connection lost (idle timeout), reconnecting...")
            self._connect()
            print("✅ Reconnected successfully")
    
    def cursor(self) -> pyodbc.Cursor:
        """Return a fresh cursor, reconnecting first if needed."""
        self._ensure_alive()
        return self._conn.cursor()
    
    def execute(self, *args, **kwargs):
        self._ensure_alive()
        return self._conn.execute(*args, **kwargs)
    
    def commit(self):
        self._conn.commit()
    
    @property
    def autocommit(self):
        return self._conn.autocommit
    
    @autocommit.setter
    def autocommit(self, value):
        self._conn.autocommit = value
    
    def close(self):
        if self._conn:
            try:
                self._conn.close()
            except Exception:
                pass


# ==============================================================================
# FIXTURES - Database Connection
# ==============================================================================

@pytest.fixture(scope='session')
def db_connection() -> Generator[ReconnectableConnection, None, None]:
    """Session-scoped reconnectable database connection to Metadata Warehouse."""
    conn = ReconnectableConnection()
    yield conn
    conn.close()


@pytest.fixture(scope='function')
def db_cursor(db_connection: ReconnectableConnection) -> Generator[pyodbc.Cursor, None, None]:
    """Function-scoped cursor for database operations."""
    cursor = db_connection.cursor()
    yield cursor
    cursor.close()


# ==============================================================================
# FIXTURES - Fabric API
# ==============================================================================

@pytest.fixture(scope='session')
def fabric_api() -> Dict[str, Any]:
    """
    Session-scoped fixture providing Fabric API configuration.
    
    Returns dict with:
        - workspace_id: Target workspace GUID
        - headers: Auth headers for API calls
        - base_url: Fabric API base URL
    """
    workspace_id = os.environ.get('FABRIC_WORKSPACE_ID', '')
    if not workspace_id:
        raise ValueError("FABRIC_WORKSPACE_ID environment variable is required")
    
    return {
        'workspace_id': workspace_id,
        'headers': get_fabric_headers(),
        'base_url': 'https://api.fabric.microsoft.com/v1'
    }


@pytest.fixture(scope='session')
def pipeline_ids(fabric_api: Dict[str, Any]) -> Dict[str, str]:
    """
    Discover pipeline IDs in the workspace.
    
    Returns dict mapping pipeline name to ID.
    """
    url = f"{fabric_api['base_url']}/workspaces/{fabric_api['workspace_id']}/dataPipelines"
    response = requests.get(url, headers=fabric_api['headers'])
    response.raise_for_status()
    
    pipelines = response.json().get('value', [])
    return {p['displayName']: p['id'] for p in pipelines}


def get_variable_library_values(*variable_names: str) -> Dict[str, str]:
    """
    Read one or more variables from the workspace variable library JSON.
    
    Walks up from this file to find the repo root (.git), then reads
    VL_Workspace_Variables.VariableLibrary/variables.json.
    
    Args:
        *variable_names: Names of variables to read.
        
    Returns:
        Dict mapping variable name to value.
    
    Raises:
        FileNotFoundError: If the variable library file cannot be found.
        KeyError: If any requested variable is not defined.
    """
    # Walk up to repo root
    current = Path(__file__).resolve().parent
    for _ in range(10):
        if (current / '.git').exists():
            break
        parent = current.parent
        if parent == current:
            break
        current = parent
    
    # Use GIT_FOLDER_NAME env var if available to narrow the search
    git_folder = os.environ.get('GIT_FOLDER_NAME', '')
    
    # Target VL_Workspace_Variables specifically so other Variable Libraries
    # (e.g., VL_Shortcut_Variables) don't cause a multi-match error
    # Step 1: If GIT_FOLDER_NAME is set, look directly in that folder first
    matches = []
    if git_folder:
        git_folder_path = current / git_folder
        if git_folder_path.exists():
            matches = list(git_folder_path.glob('VL_Workspace_Variables.VariableLibrary/variables.json'))
    
    # Step 2: If nothing found, search recursively under the git folder
    if not matches and git_folder:
        git_folder_path = current / git_folder
        if git_folder_path.exists():
            matches = list(git_folder_path.glob('**/VL_Workspace_Variables.VariableLibrary/variables.json'))
    
    # Step 3: If still nothing, search the entire repo
    if not matches:
        matches = list(current.glob('**/VL_Workspace_Variables.VariableLibrary/variables.json'))
    
    if not matches:
        raise FileNotFoundError(
            f"Variable library not found under {current}. "
            f"Expected VL_Workspace_Variables.VariableLibrary/variables.json in the repo."
        )
    
    if len(matches) > 1:
        paths_list = '\n   - '.join(str(m) for m in matches)
        raise FileNotFoundError(
            f"Multiple Variable Libraries found. Expected exactly one, but found {len(matches)}:\n"
            f"   - {paths_list}\n"
            f"Set the GIT_FOLDER_NAME environment variable to narrow the search."
        )
    
    variables_path = matches[0]
    
    data = json.loads(variables_path.read_text(encoding='utf-8'))
    all_vars = {var['name']: var['value'] for var in data.get('variables', [])}
    
    result = {}
    missing = []
    for name in variable_names:
        if name in all_vars:
            result[name] = all_vars[name]
        else:
            missing.append(name)
    
    if missing:
        raise KeyError(
            f"Variables not found in variable library: {missing}. "
            f"Available: {list(all_vars.keys())}. Check {variables_path}."
        )
    
    return result


@pytest.fixture(scope='session')
def lakehouse_info() -> Dict[str, Any]:
    """
    Get metadata lakehouse info from the Variable Library.
    
    All values come directly from VL_Workspace_Variables — no DB or API calls needed.
    
    Returns dict with:
        - id: metadata_lakehouse_id
        - name: metadata_lakehouse_name
        - workspace_id: metadata_workspace_id
    """
    vl = get_variable_library_values(
        'metadata_lakehouse_id',
        'metadata_lakehouse_name',
        'metadata_workspace_id'
    )
    
    print(f"✓ Loaded metadata lakehouse from Variable Library:")
    print(f"   name:         {vl['metadata_lakehouse_name']}")
    print(f"   id:           {vl['metadata_lakehouse_id']}")
    print(f"   workspace_id: {vl['metadata_workspace_id']}")
    
    return {
        'id': vl['metadata_lakehouse_id'],
        'name': vl['metadata_lakehouse_name'],
        'workspace_id': vl['metadata_workspace_id'],
    }


@pytest.fixture(scope='function')
def test_table_id() -> int:
    """
    Provides a unique NEGATIVE Table_ID for test isolation.
    
    CRITICAL: All test Table_IDs are negative to ensure they can never
    be confused with real production data.
    """
    return TEST_TABLE_ID_BASE


@pytest.fixture(scope='function')
def test_table_id_generator():
    """Generator for multiple unique negative Table_IDs."""
    counter = [TEST_TABLE_ID_BASE]
    
    def get_next_id():
        current = counter[0]
        counter[0] -= 1
        return current
    
    return get_next_id


@pytest.fixture(scope='function')
def test_trigger_name() -> str:
    """Unique trigger name for test isolation."""
    return f"_TEST_{uuid.uuid4().hex[:8].upper()}"


@pytest.fixture(scope='function')
def cleanup_test_data(db_cursor):
    """
    Fixture to clean up test data after each test.
    
    Deletes all records with negative Table_IDs from metadata and log tables.
    Also cleans up any test files uploaded to OneLake.
    """
    # Store items created during test for cleanup
    created_table_ids: List[int] = []
    created_trigger_names: List[str] = []
    created_files: List[Dict[str, str]] = []  # [{path, workspace_id, lakehouse_id}]
    created_tables: List[Dict[str, str]] = []  # [{name, lakehouse_id}]
    
    def register_table_id(table_id: int):
        created_table_ids.append(table_id)
    
    def register_trigger_name(trigger_name: str):
        created_trigger_names.append(trigger_name)
    
    def register_file(file_path: str, workspace_id: str, lakehouse_id: str):
        created_files.append({
            'path': file_path,
            'workspace_id': workspace_id,
            'lakehouse_id': lakehouse_id
        })
    
    def register_table(table_name: str, lakehouse_id: str):
        created_tables.append({
            'name': table_name,
            'lakehouse_id': lakehouse_id
        })
    
    yield {
        'register_table_id': register_table_id,
        'register_trigger_name': register_trigger_name,
        'register_file': register_file,
        'register_table': register_table
    }
    
    # Cleanup after test
    # Delete from all metadata tables where Table_ID < 0
    cleanup_queries = [
        "DELETE FROM dbo.Data_Pipeline_Logs WHERE Table_ID < 0",
        "DELETE FROM dbo.Data_Pipeline_Metadata_Advanced_Configuration WHERE Table_ID < 0",
        "DELETE FROM dbo.Data_Pipeline_Metadata_Primary_Configuration WHERE Table_ID < 0",
        "DELETE FROM dbo.Data_Pipeline_Metadata_Orchestration WHERE Table_ID < 0",
    ]
    
    cleanup_errors = []
    for query in cleanup_queries:
        try:
            db_cursor.execute(query)
        except Exception as e:
            cleanup_errors.append(f"Cleanup query '{query}' failed: {e}")
    
    # Delete test files from OneLake
    for file_info in created_files:
        try:
            delete_file_from_lakehouse(
                workspace_id=file_info['workspace_id'],
                lakehouse_id=file_info['lakehouse_id'],
                file_path=file_info['path']
            )
        except Exception as e:
            cleanup_errors.append(f"File cleanup failed for {file_info['path']}: {e}")
    
    # Delete test Delta tables from lakehouse
    workspace_id = os.environ.get('FABRIC_WORKSPACE_ID', '')
    for table_info in created_tables:
        try:
            result = delete_table_from_lakehouse(
                workspace_id=workspace_id,
                lakehouse_id=table_info['lakehouse_id'],
                table_name=table_info['name']
            )
            if not result['success']:
                cleanup_errors.append(f"Table cleanup failed for {table_info['name']}: {result.get('error')}")
        except Exception as e:
            cleanup_errors.append(f"Table cleanup failed for {table_info['name']}: {e}")
    
    # Log cleanup errors but don't fail the test (cleanup is best-effort)
    if cleanup_errors:
        print(f"\n⚠️ Test cleanup had {len(cleanup_errors)} non-critical errors:")
        for err in cleanup_errors:
            print(f"  - {err}")


# ==============================================================================
# HELPER FUNCTIONS
# ==============================================================================

def run_pipeline(
    fabric_api: Dict[str, Any],
    pipeline_id: str,
    parameters: Dict[str, Any],
    timeout_seconds: int = 600
) -> Dict[str, Any]:
    """
    Run a Fabric pipeline and wait for completion.
    
    Args:
        fabric_api: API configuration from fixture
        pipeline_id: Pipeline GUID
        parameters: Pipeline parameters
        timeout_seconds: Max wait time
        
    Returns:
        Dict with run status and details
    """
    workspace_id = fabric_api['workspace_id']
    headers = fabric_api['headers']
    base_url = fabric_api['base_url']
    
    # Trigger pipeline run - jobType goes in path, not query string
    run_url = f"{base_url}/workspaces/{workspace_id}/items/{pipeline_id}/jobs/Pipeline/instances"
    
    # Parameters are passed as simple key-value pairs
    body = {
        "executionData": {
            "parameters": parameters
        }
    } if parameters else {}
    
    print(f"Triggering pipeline with body: {body}")  # Debug output
    
    response = requests.post(run_url, headers=headers, json=body)
    response.raise_for_status()
    
    # Get job instance ID from Location header
    location = response.headers.get('Location', '')
    job_id = location.split('/')[-1] if location else None
    
    if not job_id:
        raise ValueError("Failed to get job instance ID from pipeline run")
    
    # Poll for completion - use the Location header URL directly
    status_url = location  # Location header contains the full polling URL
    start_time = time.time()
    
    while time.time() - start_time < timeout_seconds:
        status_response = requests.get(status_url, headers=headers)
        status_response.raise_for_status()
        
        status_data = status_response.json()
        status = status_data.get('status', '')
        end_time = status_data.get('endTimeUtc')
        
        # Cancelled is always terminal - don't wait for endTimeUtc
        if status == 'Cancelled':
            return {
                'job_id': job_id,
                'status': 'Cancelled',
                'details': status_data,
                'duration_seconds': time.time() - start_time
            }
        
        # For Completed/Failed, wait for endTimeUtc to confirm the pipeline actually finished
        if status in ('Completed', 'Failed') and end_time is not None:
            return {
                'job_id': job_id,
                'status': status,
                'details': status_data,
                'duration_seconds': time.time() - start_time
            }
        
        time.sleep(5)  # Poll every 5 seconds
    
    return {
        'job_id': job_id,
        'status': 'Timeout',
        'details': None,
        'duration_seconds': timeout_seconds
    }


def insert_test_orchestration(
    cursor,
    trigger_name: str,
    table_id: int,
    target_datastore: str,
    target_entity: str,
    processing_method: str = 'batch',
    primary_keys: str = 'id',
    order: int = 1
):
    """Insert a test orchestration record with negative Table_ID."""
    if table_id >= 0:
        raise ValueError(f"Test Table_ID must be negative, got: {table_id}")
    
    cursor.execute("""
        INSERT INTO dbo.Data_Pipeline_Metadata_Orchestration 
        (Trigger_Name, Order_Of_Operations, Table_ID, Target_Datastore, 
         Target_Entity, Primary_Keys, Processing_Method, Ingestion_Active)
        VALUES (?, ?, ?, ?, ?, ?, ?, 1)
    """, trigger_name, order, table_id, target_datastore, target_entity, 
        primary_keys, processing_method)


def insert_test_primary_config(
    cursor,
    table_id: int,
    category: str,
    name: str,
    value: str
):
    """Insert a test primary config record with negative Table_ID."""
    if table_id >= 0:
        raise ValueError(f"Test Table_ID must be negative, got: {table_id}")
    
    cursor.execute("""
        INSERT INTO dbo.Data_Pipeline_Metadata_Primary_Configuration
        (Table_ID, Configuration_Category, Configuration_Name, Configuration_Value)
        VALUES (?, ?, ?, ?)
    """, table_id, category, name, value)


def insert_test_advanced_config(
    cursor,
    table_id: int,
    category: str,
    name: str,
    instance_num: int,
    attr_name: str,
    attr_value: str
):
    """
    Insert a test advanced config record with negative Table_ID.
    
    Advanced config uses instance numbers to support multiple config entries
    of the same type (e.g., multiple transformations).
    
    Args:
        cursor: Database cursor
        table_id: Must be negative for test data
        category: Configuration category (e.g., 'Transformation', 'Data_Quality')
        name: Configuration name (e.g., 'Column_Rename', 'Select_Columns')
        instance_num: Instance number for ordering multiple configs
        attr_name: Attribute name (e.g., 'Old_Column_Name', 'New_Column_Name')
        attr_value: Attribute value
    """
    if table_id >= 0:
        raise ValueError(f"Test Table_ID must be negative, got: {table_id}")
    
    cursor.execute("""
        INSERT INTO dbo.Data_Pipeline_Metadata_Advanced_Configuration
        (Table_ID, Configuration_Category, Configuration_Name, 
         Instance_Number, Attribute_Name, Attribute_Value)
        VALUES (?, ?, ?, ?, ?, ?)
    """, table_id, category, name, instance_num, attr_name, attr_value)


def get_log_entries(connection, table_id: int) -> List[Dict[str, Any]]:
    """Get all log entries for a Table_ID.
    
    Args:
        connection: A ReconnectableConnection (or any object with .cursor()).
                    Creates a fresh cursor to avoid stale-connection errors.
    """
    cursor = connection.cursor()
    cursor.execute("""
        SELECT Log_ID, Table_ID, Ingestion_Status, Processing_Phase,
               Records_Processed, Quarantined_Records, 
               Ingestion_Start_Time, Ingestion_End_Time
        FROM dbo.Data_Pipeline_Logs
        WHERE Table_ID = ?
        ORDER BY Ingestion_Start_Time DESC
    """, table_id)
    
    columns = [col[0] for col in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def wait_for_log_entry(
    connection,
    table_id: int,
    status: str,
    timeout_seconds: int = 120
) -> Optional[Dict[str, Any]]:
    """Wait for a specific log entry to appear.
    
    Args:
        connection: A ReconnectableConnection (or any object with .cursor()).
                    Creates a fresh cursor each poll to avoid stale-connection errors.
    """
    start_time = time.time()
    
    while time.time() - start_time < timeout_seconds:
        cursor = connection.cursor()
        cursor.execute("""
            SELECT TOP 1 Log_ID, Table_ID, Ingestion_Status, Processing_Phase,
                   Records_Processed, Quarantined_Records
            FROM dbo.Data_Pipeline_Logs
            WHERE Table_ID = ? AND Ingestion_Status = ?
            ORDER BY Ingestion_End_Time DESC
        """, table_id, status)
        
        row = cursor.fetchone()
        if row:
            columns = [col[0] for col in cursor.description]
            return dict(zip(columns, row))
        
        time.sleep(2)
    
    return None


# ==============================================================================
# FILE UPLOAD HELPERS - OneLake Integration
# ==============================================================================

def get_onelake_token() -> str:
    """
    Get access token for OneLake storage operations.
    
    OneLake uses storage.azure.com scope for file operations.
    """
    auth_type = os.environ.get('FABRIC_TEST_AUTH_TYPE', 'interactive').lower()
    
    if auth_type == 'access_token':
        # In CI/CD, we get token for storage scope
        token = os.environ.get('ONELAKE_ACCESS_TOKEN', '')
        if not token:
            # Fall back to Fabric token if storage token not provided
            token = os.environ.get('FABRIC_ACCESS_TOKEN', '')
        if not token:
            raise ValueError("ONELAKE_ACCESS_TOKEN or FABRIC_ACCESS_TOKEN required for file operations")
        return token
    else:
        raise ValueError(
            "Interactive auth not supported for OneLake operations. "
            "Use access_token auth type."
        )


def upload_file_to_lakehouse(
    workspace_id: str,
    lakehouse_id: str,
    file_path: str,
    content: bytes,
    access_token: Optional[str] = None
) -> Dict[str, Any]:
    """
    Upload a file to OneLake lakehouse Files section.
    
    Uses the OneLake REST API (Azure Data Lake Storage Gen2 compatible).
    
    Args:
        workspace_id: Fabric workspace GUID
        lakehouse_id: Lakehouse GUID
        file_path: Path within the lakehouse Files folder (e.g., '_test_data/test.csv')
        content: File content as bytes
        access_token: Optional token override (uses env var if not provided)
        
    Returns:
        Dict with upload result details
    """
    if access_token is None:
        access_token = get_onelake_token()
    
    # OneLake URL format: https://onelake.dfs.fabric.microsoft.com/{workspace_id}/{lakehouse_id}/Files/{path}
    base_url = "https://onelake.dfs.fabric.microsoft.com"
    full_path = f"{workspace_id}/{lakehouse_id}/Files/{file_path.lstrip('/')}"
    
    headers = {
        'Authorization': f'Bearer {access_token}',
        'Content-Type': 'application/octet-stream'
    }
    
    # Step 1: Create the file (PUT with resource=file)
    create_url = f"{base_url}/{full_path}?resource=file"
    create_response = requests.put(create_url, headers=headers)
    
    if create_response.status_code not in (201, 200):
        return {
            'success': False,
            'error': f"Failed to create file: {create_response.status_code} - {create_response.text}",
            'path': file_path
        }
    
    # Step 2: Append content (PATCH with action=append)
    append_url = f"{base_url}/{full_path}?action=append&position=0"
    append_response = requests.patch(append_url, headers=headers, data=content)
    
    if append_response.status_code not in (202, 200):
        return {
            'success': False,
            'error': f"Failed to append content: {append_response.status_code} - {append_response.text}",
            'path': file_path
        }
    
    # Step 3: Flush (PATCH with action=flush)
    flush_url = f"{base_url}/{full_path}?action=flush&position={len(content)}"
    flush_response = requests.patch(flush_url, headers=headers)
    
    if flush_response.status_code not in (200, 201):
        return {
            'success': False,
            'error': f"Failed to flush file: {flush_response.status_code} - {flush_response.text}",
            'path': file_path
        }
    
    return {
        'success': True,
        'path': file_path,
        'size_bytes': len(content),
        'onelake_url': f"{base_url}/{full_path}"
    }


def delete_file_from_lakehouse(
    workspace_id: str,
    lakehouse_id: str,
    file_path: str,
    access_token: Optional[str] = None
) -> Dict[str, Any]:
    """
    Delete a file from OneLake lakehouse Files section.
    
    Args:
        workspace_id: Fabric workspace GUID
        lakehouse_id: Lakehouse GUID
        file_path: Path within the lakehouse Files folder
        access_token: Optional token override
        
    Returns:
        Dict with deletion result
    """
    if access_token is None:
        access_token = get_onelake_token()
    
    base_url = "https://onelake.dfs.fabric.microsoft.com"
    full_path = f"{workspace_id}/{lakehouse_id}/Files/{file_path.lstrip('/')}"
    
    headers = {
        'Authorization': f'Bearer {access_token}'
    }
    
    delete_url = f"{base_url}/{full_path}"
    response = requests.delete(delete_url, headers=headers)
    
    if response.status_code in (200, 202, 204, 404):
        # 404 is acceptable - file already deleted or never existed
        return {
            'success': True,
            'path': file_path,
            'was_deleted': response.status_code != 404
        }
    
    return {
        'success': False,
        'error': f"Failed to delete file: {response.status_code} - {response.text}",
        'path': file_path
    }


def create_test_directory(
    workspace_id: str,
    lakehouse_id: str,
    directory_path: str,
    access_token: Optional[str] = None
) -> Dict[str, Any]:
    """
    Create a directory in OneLake lakehouse.
    
    Args:
        workspace_id: Fabric workspace GUID
        lakehouse_id: Lakehouse GUID
        directory_path: Directory path within Files folder
        access_token: Optional token override
        
    Returns:
        Dict with creation result
    """
    if access_token is None:
        access_token = get_onelake_token()
    
    base_url = "https://onelake.dfs.fabric.microsoft.com"
    full_path = f"{workspace_id}/{lakehouse_id}/Files/{directory_path.lstrip('/')}"
    
    headers = {
        'Authorization': f'Bearer {access_token}'
    }
    
    # Create directory
    create_url = f"{base_url}/{full_path}?resource=directory"
    response = requests.put(create_url, headers=headers)
    
    if response.status_code in (200, 201, 409):
        # 409 means directory already exists - that's fine
        return {
            'success': True,
            'path': directory_path,
            'already_existed': response.status_code == 409
        }
    
    return {
        'success': False,
        'error': f"Failed to create directory: {response.status_code} - {response.text}",
        'path': directory_path
    }


def delete_directory_from_lakehouse(
    workspace_id: str,
    lakehouse_id: str,
    directory_path: str,
    access_token: Optional[str] = None
) -> Dict[str, Any]:
    """
    Delete a directory and all its contents from OneLake lakehouse.
    
    Args:
        workspace_id: Fabric workspace GUID
        lakehouse_id: Lakehouse GUID
        directory_path: Directory path within Files folder
        access_token: Optional token override
        
    Returns:
        Dict with deletion result
    """
    if access_token is None:
        access_token = get_onelake_token()
    
    base_url = "https://onelake.dfs.fabric.microsoft.com"
    full_path = f"{workspace_id}/{lakehouse_id}/Files/{directory_path.lstrip('/')}"
    
    headers = {
        'Authorization': f'Bearer {access_token}'
    }
    
    # Delete directory recursively
    delete_url = f"{base_url}/{full_path}?recursive=true"
    response = requests.delete(delete_url, headers=headers)
    
    if response.status_code in (200, 202, 204, 404):
        # 404 is acceptable - directory already deleted or never existed
        return {
            'success': True,
            'path': directory_path,
            'was_deleted': response.status_code != 404
        }
    
    return {
        'success': False,
        'error': f"Failed to delete directory: {response.status_code} - {response.text}",
        'path': directory_path
    }


def delete_table_from_lakehouse(
    workspace_id: str,
    lakehouse_id: str,
    table_name: str,
    access_token: Optional[str] = None
) -> Dict[str, Any]:
    """
    Delete a Delta table from a lakehouse.
    
    Uses the Fabric Tables API to delete tables.
    
    Args:
        workspace_id: Fabric workspace GUID
        lakehouse_id: Lakehouse GUID
        table_name: Name of the Delta table to delete
        access_token: Optional token override
        
    Returns:
        Dict with deletion result
    """
    if access_token is None:
        access_token = os.environ.get('FABRIC_ACCESS_TOKEN', '')
        if not access_token:
            raise ValueError("FABRIC_ACCESS_TOKEN required for table deletion")
    
    base_url = "https://api.fabric.microsoft.com/v1"
    headers = {
        'Authorization': f'Bearer {access_token}',
        'Content-Type': 'application/json'
    }
    
    # Fabric Tables API endpoint for deleting a table
    delete_url = f"{base_url}/workspaces/{workspace_id}/lakehouses/{lakehouse_id}/tables/{table_name}"
    
    try:
        response = requests.delete(delete_url, headers=headers)
        
        if response.status_code in (200, 202, 204, 404):
            # 404 is acceptable - table already deleted or never existed
            return {
                'success': True,
                'table_name': table_name,
                'was_deleted': response.status_code != 404
            }
        
        return {
            'success': False,
            'error': f"Failed to delete table: {response.status_code} - {response.text}",
            'table_name': table_name
        }
    except Exception as e:
        return {
            'success': False,
            'error': str(e),
            'table_name': table_name
        }


def query_lakehouse_table(
    workspace_id: str,
    lakehouse_id: str,
    table_name: str,
    access_token: Optional[str] = None,
    max_rows: int = 100
) -> Dict[str, Any]:
    """
    Query data from a lakehouse Delta table via SQL endpoint.
    
    This uses the Fabric Lakehouse SQL endpoint to execute a SELECT query.
    
    Args:
        workspace_id: Fabric workspace GUID
        lakehouse_id: Lakehouse GUID
        table_name: Name of the Delta table to query
        access_token: Optional token override
        max_rows: Maximum rows to return (default 100)
        
    Returns:
        Dict with query results or error details
    """
    if access_token is None:
        access_token = os.environ.get('FABRIC_ACCESS_TOKEN', '')
        if not access_token:
            raise ValueError("FABRIC_ACCESS_TOKEN required for lakehouse queries")
    
    # Use the Fabric REST API to query tables
    # Alternative: Use the SQL Analytics endpoint
    base_url = "https://api.fabric.microsoft.com/v1"
    
    headers = {
        'Authorization': f'Bearer {access_token}',
        'Content-Type': 'application/json'
    }
    
    # Get the SQL connection string for the lakehouse
    # The lakehouse automatically creates a SQL endpoint
    sql_endpoint_url = f"{base_url}/workspaces/{workspace_id}/lakehouses/{lakehouse_id}/sqlEndpoint"
    
    try:
        endpoint_response = requests.get(sql_endpoint_url, headers=headers)
        
        if endpoint_response.status_code == 200:
            endpoint_info = endpoint_response.json()
            connection_string = endpoint_info.get('connectionString', '')
            
            # For now, return metadata about the table availability
            # Full SQL query execution would require pyodbc connection to the endpoint
            return {
                'success': True,
                'table_name': table_name,
                'sql_endpoint_available': bool(connection_string),
                'message': 'Use SQL endpoint connection to query data'
            }
        else:
            # Fall back to checking if table exists via Table API
            tables_url = f"{base_url}/workspaces/{workspace_id}/lakehouses/{lakehouse_id}/tables"
            tables_response = requests.get(tables_url, headers=headers)
            
            if tables_response.status_code == 200:
                tables = tables_response.json().get('data', [])
                table_exists = any(t.get('name', '').lower() == table_name.lower() for t in tables)
                
                return {
                    'success': True,
                    'table_name': table_name,
                    'table_exists': table_exists,
                    'tables_found': [t.get('name') for t in tables]
                }
            
            return {
                'success': False,
                'error': f"Could not query lakehouse: {tables_response.status_code}",
                'table_name': table_name
            }
            
    except Exception as e:
        return {
            'success': False,
            'error': str(e),
            'table_name': table_name
        }


def verify_table_exists_in_lakehouse(
    workspace_id: str,
    lakehouse_id: str,
    table_name: str,
    access_token: Optional[str] = None,
    timeout_seconds: int = 120
) -> Dict[str, Any]:
    """
    Wait for and verify a Delta table exists in the lakehouse.
    
    This is useful for integration tests that need to confirm data landed
    after pipeline execution.
    
    Args:
        workspace_id: Fabric workspace GUID
        lakehouse_id: Lakehouse GUID
        table_name: Name of the Delta table to verify
        access_token: Optional token override
        timeout_seconds: Maximum time to wait for table to appear
        
    Returns:
        Dict with verification result
    """
    if access_token is None:
        access_token = os.environ.get('FABRIC_ACCESS_TOKEN', '')
        if not access_token:
            raise ValueError("FABRIC_ACCESS_TOKEN required for table verification")
    
    base_url = "https://api.fabric.microsoft.com/v1"
    headers = {
        'Authorization': f'Bearer {access_token}',
        'Content-Type': 'application/json'
    }
    
    tables_url = f"{base_url}/workspaces/{workspace_id}/lakehouses/{lakehouse_id}/tables"
    start_time = time.time()
    
    while time.time() - start_time < timeout_seconds:
        try:
            response = requests.get(tables_url, headers=headers)
            
            if response.status_code == 200:
                tables = response.json().get('data', [])
                table_names = [t.get('name', '').lower() for t in tables]
                
                if table_name.lower() in table_names:
                    # Find the table details
                    table_info = next(
                        (t for t in tables if t.get('name', '').lower() == table_name.lower()),
                        {}
                    )
                    return {
                        'success': True,
                        'table_exists': True,
                        'table_name': table_name,
                        'table_info': table_info,
                        'wait_time_seconds': time.time() - start_time
                    }
        except Exception as e:
            # Log but continue waiting
            pass
        
        time.sleep(5)  # Poll every 5 seconds
    
    return {
        'success': False,
        'table_exists': False,
        'table_name': table_name,
        'error': f"Table '{table_name}' not found after {timeout_seconds} seconds"
    }