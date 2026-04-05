from __future__ import annotations

import json
import re
import struct
import subprocess
import time
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from threading import Lock
from typing import Any

import pyodbc
from azure.identity import DefaultAzureCredential

SQL_ACCESS_TOKEN_ATTRIBUTE = 1256
SQL_RESOURCE = "https://database.windows.net/.default"
SQL_ACCESS_TOKEN_SAFETY_WINDOW_SECONDS = 300
READ_ONLY_SQL_PATTERN = re.compile(r"^\s*SELECT\b", re.IGNORECASE | re.DOTALL)
FORBIDDEN_SQL_KEYWORDS = [
    re.compile(pattern, re.IGNORECASE)
    for pattern in [
        r"\bINSERT\b",
        r"\bUPDATE\b",
        r"\bDELETE\b",
        r"\bDROP\b",
        r"\bTRUNCATE\b",
        r"\bALTER\b",
        r"\bCREATE\b",
        r"\bEXEC\b",
        r"\bEXECUTE\b",
        r"\bMERGE\b",
        r"\bGRANT\b",
        r"\bREVOKE\b",
    ]
]

_SQL_CREDENTIAL: DefaultAzureCredential | None = None
_SQL_ACCESS_TOKEN_CACHE: dict[str, str | float | None] = {"token": None, "expires_on": 0.0}
_SQL_ACCESS_TOKEN_LOCK = Lock()
_DATASTORE_LOOKUP_CACHE: dict[str, dict[str, dict[str, Any]]] = {}
_METADATA_TARGET_CACHE: dict[str, dict[int, tuple[str, str]]] = {}
_METADATA_TABLE_NAME_CACHE: dict[str, list[tuple[int, str, str]]] = {}


class FabricAgentError(Exception):
    pass


@dataclass
class MetadataWarehouseResolution:
    source_directory: Path
    git_folder_name: str
    git_folder_path: Path
    environment: str
    datastore_sql_path: Path
    metadata_datastore_name: str
    metadata_warehouse_id: str | None
    metadata_workspace_id: str | None
    metadata_workspace_name: str | None
    medallion_layer: str | None
    metadata_warehouse_endpoint: str
    metadata_database_name: str
    connection_id: str | None


@dataclass
class DatastoreResolution:
    endpoint: str
    datastore_name: str
    datastore_type: str
    datastore_id: str | None
    medallion_layer: str | None
    workspace_name: str | None
    target_entity: str | None
    environment: str


@dataclass
class SqlResult:
    columns: list[str]
    rows: list[dict[str, Any]]


@dataclass
class OdbcConnectionInfo:
    endpoint: str
    database: str


def _get_sql_credential() -> DefaultAzureCredential:
    global _SQL_CREDENTIAL
    if _SQL_CREDENTIAL is None:
        _SQL_CREDENTIAL = DefaultAzureCredential(exclude_interactive_browser_credential=False)
    return _SQL_CREDENTIAL


def ensure_single_match(matches: list[Path], scope_message: str) -> Path:
    if len(matches) == 1:
        return matches[0]
    joined_paths = "\n   - ".join(str(path) for path in matches)
    raise FabricAgentError(
        f"{scope_message}. Multiple Variable Libraries found. Expected exactly one, but found {len(matches)}:\n"
        f"   - {joined_paths}\n"
        "Remove duplicates so only one Variable Library exists."
    )


def _read_text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _normalize_source_directory(source_directory: Path | str) -> Path:
    return Path(source_directory).resolve()


@lru_cache(maxsize=64)
def _find_variable_library_file_cached(source_directory_text: str, git_folder_name: str) -> str:
    source_directory = Path(source_directory_text)
    git_folder_path = source_directory / git_folder_name
    narrow_match = git_folder_path / "VL_Workspace_Variables.VariableLibrary" / "variables.json"
    if narrow_match.exists():
        return str(narrow_match.resolve())

    recursive_matches = [
        path.resolve()
        for path in git_folder_path.rglob("variables.json")
        if path.parent.name == "VL_Workspace_Variables.VariableLibrary"
    ]
    if recursive_matches:
        return str(
            ensure_single_match(
                recursive_matches,
                scope_message=f"Variable Library not found at top level of '{git_folder_name}', searching recursively",
            )
        )

    global_matches = [
        path.resolve()
        for path in source_directory.rglob("variables.json")
        if path.parent.name == "VL_Workspace_Variables.VariableLibrary"
    ]
    if global_matches:
        return str(
            ensure_single_match(
                global_matches,
                scope_message=f"Variable Library not found in '{git_folder_name}', searching entire source directory",
            )
        )

    raise FabricAgentError(
        f"Variable Library not found anywhere under '{source_directory}'. Ensure the Variable Library "
        f"(VL_Workspace_Variables.VariableLibrary) exists in the Git folder '{git_folder_name}'."
    )


@lru_cache(maxsize=64)
def _resolve_git_folder_from_variable_library_cached(source_directory_text: str) -> str:
    source_directory = Path(source_directory_text)
    matches = [
        path.resolve()
        for path in source_directory.rglob("variables.json")
        if path.parent.name == "VL_Workspace_Variables.VariableLibrary"
    ]
    if not matches:
        raise FabricAgentError(f"No Variable Library (VL_Workspace_Variables.VariableLibrary) found under '{source_directory}'.")

    git_folders = sorted({path.parent.parent.name for path in matches})
    if len(git_folders) > 1:
        raise FabricAgentError(
            f"Multiple Variable Libraries found (git folders: {', '.join(git_folders)}). Specify --git-folder-name to select one."
        )
    return git_folders[0]


def find_variable_library_file(source_directory: Path, git_folder_name: str) -> Path:
    return Path(_find_variable_library_file_cached(str(source_directory.resolve()), git_folder_name))


def resolve_git_folder_from_variable_library(source_directory: Path, explicit_git_folder_name: str | None) -> str:
    if explicit_git_folder_name:
        return explicit_git_folder_name
    return _resolve_git_folder_from_variable_library_cached(str(source_directory.resolve()))


def load_variable_library_payload(variables_json_path: Path) -> dict[str, str]:
    try:
        payload = json.loads(_read_text(variables_json_path))
    except json.JSONDecodeError as exc:
        raise FabricAgentError(
            f"Failed to parse Variable Library JSON at '{variables_json_path}': {exc.msg}"
        ) from exc

    variables = payload.get("variables")
    if not isinstance(variables, list):
        raise FabricAgentError(
            f"Variable Library JSON at '{variables_json_path}' does not contain a valid 'variables' array."
        )

    result: dict[str, str] = {}
    for item in variables:
        if not isinstance(item, dict):
            continue
        name = item.get("name")
        value = item.get("value")
        if isinstance(name, str):
            result[name] = "" if value is None else str(value)
    return result


def get_required_variables(source_directory: Path | str, git_folder_name: str, required_variables: list[str]) -> dict[str, Any]:
    resolved_source_directory = _normalize_source_directory(source_directory)
    variables_json_path = find_variable_library_file(resolved_source_directory, git_folder_name)
    all_variables = load_variable_library_payload(variables_json_path)

    resolved_variables: dict[str, str] = {}
    for variable_name in required_variables:
        value = all_variables.get(variable_name)
        if value is None or value == "":
            raise FabricAgentError(
                f"'{variable_name}' variable not found or empty in Variable Library at '{variables_json_path}'. "
                "Add this variable to the Variable Library."
            )
        resolved_variables[variable_name] = value

    return {
        "variables": resolved_variables,
        "variableLibraryPath": str(variables_json_path),
    }


def resolve_variable_library_folder(source_directory: Path | str, git_folder_name: str) -> Path:
    variable_library_file = find_variable_library_file(_normalize_source_directory(source_directory), git_folder_name)
    return variable_library_file.parent


def apply_variable_overrides(
    source_directory: Path | str,
    git_folder_name: str,
    required_variables: list[str],
) -> dict[str, Any]:
    base_result = get_required_variables(source_directory, git_folder_name, required_variables)
    base_variables = dict(base_result["variables"])
    variable_library_path = Path(base_result["variableLibraryPath"]).parent
    settings_path = variable_library_path / "settings.json"
    has_overrides = False

    if settings_path.exists():
        try:
            settings = json.loads(settings_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise FabricAgentError(
                f"Could not parse settings.json at '{settings_path}': {exc.msg}."
            ) from exc

        value_sets_order = settings.get("valueSetsOrder") or []
        if not isinstance(value_sets_order, list):
            raise FabricAgentError(f"settings.json at '{settings_path}' does not contain a valid valueSetsOrder array.")

        for value_set_name in value_sets_order:
            value_set_path = variable_library_path / "valueSets" / f"{value_set_name}.json"
            if not value_set_path.exists():
                continue
            try:
                value_set = json.loads(value_set_path.read_text(encoding="utf-8"))
            except json.JSONDecodeError as exc:
                raise FabricAgentError(f"Could not parse value set '{value_set_name}': {exc.msg}.") from exc

            overrides = value_set.get("variableOverrides") or []
            if not overrides:
                continue

            has_overrides = True
            for override in overrides:
                if not isinstance(override, dict):
                    continue
                name = override.get("name")
                value = override.get("value")
                if isinstance(name, str) and name in base_variables:
                    base_variables[name] = "" if value is None else str(value)

    for variable_name in required_variables:
        value = base_variables.get(variable_name)
        if value is None or value == "":
            raise FabricAgentError(
                f"'{variable_name}' is missing or empty after applying value-set overrides."
            )

    return {
        "variables": base_variables,
        "hasOverrides": has_overrides,
        "variableLibraryPath": str(variable_library_path),
    }


def get_current_branch_name(source_directory: Path | str) -> str:
    resolved_source_directory = _normalize_source_directory(source_directory)
    try:
        completed = subprocess.run(
            ["git", "-C", str(resolved_source_directory), "branch", "--show-current"],
            check=False,
            capture_output=True,
            text=True,
        )
    except OSError:
        return "(unknown)"

    branch_name = completed.stdout.strip()
    return branch_name or "(unknown)"


def resolve_execution_context(
    source_directory: Path | str,
    git_folder_name: str | None,
    required_variables: list[str],
) -> dict[str, Any]:
    resolved_source_directory = _normalize_source_directory(source_directory)
    resolved_git_folder_name = resolve_git_folder_from_variable_library(resolved_source_directory, git_folder_name)
    git_folder_path = resolved_source_directory / resolved_git_folder_name
    variable_library_path = resolve_variable_library_folder(resolved_source_directory, resolved_git_folder_name)
    resolved = apply_variable_overrides(
        resolved_source_directory,
        resolved_git_folder_name,
        required_variables,
    )
    has_overrides = bool(resolved["hasOverrides"])
    return {
        "SourceDirectory": str(resolved_source_directory),
        "GitFolderName": resolved_git_folder_name,
        "GitFolderPath": str(git_folder_path),
        "VariableLibraryPath": str(variable_library_path),
        "BranchName": get_current_branch_name(resolved_source_directory),
        "HasOverrides": has_overrides,
        "OverrideStatusMessage": (
            "Using feature workspace overrides from FeatureWorkspaceConfig"
            if has_overrides
            else "Using base workspace values (no feature overrides active)"
        ),
        "Variables": resolved["variables"],
    }


def resolve_git_folder_from_datastores(source_directory: Path | str, explicit_git_folder_name: str | None) -> str:
    if explicit_git_folder_name:
        return explicit_git_folder_name

    resolved_source_directory = _normalize_source_directory(source_directory)

    matches = [
        path.resolve()
        for path in resolved_source_directory.rglob("notebook-content.sql")
        if re.search(r"datastores[\\/]datastore_[^\\/]+\.Notebook[\\/]notebook-content\.sql$", str(path), re.IGNORECASE)
    ]
    if not matches:
        raise FabricAgentError(f"No datastore notebook SQL files found under '{resolved_source_directory}'.")

    git_folders = sorted({path.parent.parent.parent.name for path in matches})
    if len(git_folders) > 1:
        raise FabricAgentError(
            f"Multiple git folders with datastore notebooks found ({', '.join(git_folders)}). Specify --git-folder-name."
        )
    return git_folders[0]


def _get_datastore_lookup(datastore_sql_path: Path) -> dict[str, dict[str, Any]]:
    cache_key = str(datastore_sql_path.resolve())
    cached_lookup = _DATASTORE_LOOKUP_CACHE.get(cache_key)
    if cached_lookup is not None:
        return cached_lookup

    datastore_lookup: dict[str, dict[str, Any]] = {}
    for row in _parse_values_rows(_read_text(datastore_sql_path)):
        ds_name, ds_type, ds_id, ws_id, ws_name, layer, endpoint, conn_id = row
        if ds_name:
            datastore_lookup[ds_name.lower()] = {
                "DatastoreName": ds_name,
                "DatastoreType": ds_type,
                "DatastoreID": ds_id,
                "WorkspaceID": ws_id,
                "WorkspaceName": ws_name,
                "MedallionLayer": layer,
                "Endpoint": endpoint,
                "ConnectionID": conn_id,
            }

    _DATASTORE_LOOKUP_CACHE[cache_key] = datastore_lookup
    return datastore_lookup


def _get_metadata_target_lookup(metadata_dir: Path) -> dict[int, tuple[str, str]]:
    cache_key = str(metadata_dir.resolve())
    cached_lookup = _METADATA_TARGET_CACHE.get(cache_key)
    if cached_lookup is not None:
        return cached_lookup

    orch_pattern = re.compile(
        r"\(\s*'[^']+'\s*,\s*\d+\s*,\s*(\d+)\s*,\s*'([^']+)'\s*,\s*'([^']+)'",
        re.IGNORECASE,
    )
    lookup: dict[int, tuple[str, str]] = {}
    for file_path in metadata_dir.rglob("notebook-content.sql"):
        for table_id_text, target_datastore_name, target_entity in orch_pattern.findall(_read_text(file_path)):
            table_id = int(table_id_text)
            if table_id not in lookup:
                lookup[table_id] = (target_datastore_name, target_entity)

    _METADATA_TARGET_CACHE[cache_key] = lookup
    return lookup


def _get_metadata_table_name_lookup(metadata_dir: Path) -> list[tuple[int, str, str]]:
    cache_key = str(metadata_dir.resolve())
    cached_lookup = _METADATA_TABLE_NAME_CACHE.get(cache_key)
    if cached_lookup is not None:
        return cached_lookup

    orch_pattern = re.compile(
        r"\(\s*'[^']+'\s*,\s*\d+\s*,\s*(\d+)\s*,\s*'([^']+)'\s*,\s*'([^']+)'",
        re.IGNORECASE,
    )
    lookup: list[tuple[int, str, str]] = []
    for file_path in metadata_dir.rglob("notebook-content.sql"):
        for table_id_text, target_datastore_name, target_entity in orch_pattern.findall(_read_text(file_path)):
            lookup.append((int(table_id_text), target_datastore_name, target_entity))

    _METADATA_TABLE_NAME_CACHE[cache_key] = lookup
    return lookup


def resolve_table_id_from_metadata(
    source_directory: Path | str,
    git_folder_name: str | None,
    table_name: str,
    medallion_layer: str,
) -> int:
    resolved_source_directory = _normalize_source_directory(source_directory)
    resolved_git_folder_name = resolve_git_folder_from_datastores(resolved_source_directory, git_folder_name)
    metadata_dir = resolved_source_directory / resolved_git_folder_name / "metadata"
    if not metadata_dir.exists():
        raise FabricAgentError(f"Metadata directory not found at '{metadata_dir}'.")

    normalized_table_name = table_name.strip().lower()
    normalized_layer = medallion_layer.strip().lower()
    matches: list[tuple[int, str]] = []
    for table_id, target_datastore_name, target_entity in _get_metadata_table_name_lookup(metadata_dir):
        if target_datastore_name.strip().lower() != normalized_layer:
            continue
        normalized_entity = target_entity.strip().lower()
        entity_table_name = normalized_entity.split(".", 1)[1] if "." in normalized_entity else normalized_entity
        if normalized_table_name not in {normalized_entity, entity_table_name}:
            continue
        matches.append((table_id, target_entity))

    if not matches:
        raise FabricAgentError(
            f"Table '{table_name}' was not found in medallion layer '{medallion_layer}' under '{metadata_dir}'."
        )

    unique_matches = sorted(set(matches))
    if len(unique_matches) > 1:
        formatted_matches = ", ".join(f"Table_ID {table_id} ({target_entity})" for table_id, target_entity in unique_matches)
        raise FabricAgentError(
            f"Table '{table_name}' matched multiple entries in layer '{medallion_layer}': {formatted_matches}."
        )

    return unique_matches[0][0]


def get_datastore_notebook_files(git_folder_path: Path, target_environment: str | None) -> list[dict[str, Any]]:
    datastores_path = git_folder_path / "datastores"
    if not datastores_path.exists():
        raise FabricAgentError(f"Datastores folder not found at '{datastores_path}'.")

    notebooks = sorted(datastores_path.glob("datastore_*.Notebook"))
    if target_environment:
        expected = datastores_path / f"datastore_{target_environment}.Notebook"
        notebooks = [expected] if expected.exists() else []

    if not notebooks:
        available = sorted(
            [path.name.removeprefix("datastore_").removesuffix(".Notebook") for path in datastores_path.glob("datastore_*.Notebook")]
        )
        if target_environment:
            raise FabricAgentError(
                f"No datastore notebook found for environment '{target_environment}'. Available: {', '.join(available)}"
            )
        raise FabricAgentError(f"No datastore notebooks found under '{datastores_path}'.")

    result = []
    for notebook in notebooks:
        sql_path = notebook / "notebook-content.sql"
        if sql_path.exists():
            result.append(
                {
                    "Environment": notebook.name.removeprefix("datastore_").removesuffix(".Notebook"),
                    "SqlPath": sql_path,
                }
            )
    return result


def _parse_values_rows(sql_content: str) -> list[list[str | None]]:
    pattern = re.compile(
        r"\(\s*'([^']+)'\s*,\s*'([^']+)'\s*,\s*(?:'([^']*)'|NULL)\s*,\s*(?:'([^']*)'|NULL)\s*,\s*"
        r"(?:'([^']*)'|NULL)\s*,\s*(?:'([^']*)'|NULL)\s*,\s*(?:'([^']*)'|NULL)\s*,\s*(?:'([^']*)'|NULL)\s*\)"
    )
    rows: list[list[str | None]] = []
    for match in pattern.finditer(sql_content):
        row: list[str | None] = []
        for index in range(1, 9):
            row.append(match.group(index) if match.group(index) is not None else None)
        rows.append(row)
    return rows


def resolve_metadata_warehouse_from_datastore(
    source_directory: Path | str,
    git_folder_name: str | None,
    environment: str | None,
) -> MetadataWarehouseResolution:
    resolved_source_directory = _normalize_source_directory(source_directory)
    resolved_git_folder_name = resolve_git_folder_from_datastores(resolved_source_directory, git_folder_name)
    git_folder_path = resolved_source_directory / resolved_git_folder_name
    datastore_files = get_datastore_notebook_files(git_folder_path, environment)

    matches: list[MetadataWarehouseResolution] = []
    for datastore_file in datastore_files:
        sql_path = Path(datastore_file["SqlPath"])
        sql_content = _read_text(sql_path)
        for row in _parse_values_rows(sql_content):
            datastore_name, datastore_type, datastore_id, workspace_id, workspace_name, medallion_layer, endpoint, connection_id = row
            if datastore_type != "Warehouse":
                continue
            if not datastore_name or "metadata" not in datastore_name.lower():
                continue
            if not endpoint:
                raise FabricAgentError(f"Metadata warehouse endpoint is empty in '{sql_path}'.")
            matches.append(
                MetadataWarehouseResolution(
                    source_directory=resolved_source_directory,
                    git_folder_name=resolved_git_folder_name,
                    git_folder_path=git_folder_path,
                    environment=str(datastore_file["Environment"]),
                    datastore_sql_path=sql_path,
                    metadata_datastore_name=str(datastore_name),
                    metadata_warehouse_id=datastore_id,
                    metadata_workspace_id=workspace_id,
                    metadata_workspace_name=workspace_name,
                    medallion_layer=medallion_layer,
                    metadata_warehouse_endpoint=str(endpoint),
                    metadata_database_name=str(datastore_name),
                    connection_id=connection_id,
                )
            )

    if not matches:
        environments = ", ".join(str(entry["Environment"]) for entry in datastore_files)
        raise FabricAgentError(
            f"No metadata warehouse row found in datastore notebooks for git folder '{resolved_git_folder_name}'. "
            f"Scanned environments: {environments}"
        )

    environments = sorted({match.environment for match in matches})
    if len(matches) > 1:
        if len(environments) > 1:
            raise FabricAgentError(
                f"Multiple metadata warehouse rows found across environments ({', '.join(environments)}). Specify --environment."
            )
        raise FabricAgentError(
            f"Multiple metadata warehouse rows found in environment '{environments[0]}'. Narrow the datastore notebook contents."
        )

    return matches[0]


def resolve_datastore_endpoint(
    source_directory: Path | str,
    git_folder_name: str | None,
    environment: str,
    table_id: int | None,
    datastore_name: str | None,
) -> DatastoreResolution:
    if table_id is None and not datastore_name:
        raise FabricAgentError("Provide either table_id or datastore_name.")

    resolved_source_directory = _normalize_source_directory(source_directory)
    resolved_git_folder_name = resolve_git_folder_from_datastores(resolved_source_directory, git_folder_name)
    git_folder_path = resolved_source_directory / resolved_git_folder_name
    datastores_path = git_folder_path / "datastores"
    datastore_sql_path = datastores_path / f"datastore_{environment}.Notebook" / "notebook-content.sql"
    if not datastore_sql_path.exists():
        available = sorted(
            path.name.removeprefix("datastore_").removesuffix(".Notebook")
            for path in datastores_path.glob("datastore_*.Notebook")
        )
        raise FabricAgentError(
            f"No datastore notebook found for environment '{environment}'. Available: {', '.join(available)}"
        )

    datastore_lookup = _get_datastore_lookup(datastore_sql_path)
    if not datastore_lookup:
        raise FabricAgentError(f"No datastore entries parsed from '{datastore_sql_path}'. Check the INSERT format.")

    target_datastore_name = datastore_name
    target_entity = None
    if table_id is not None:
        metadata_dir = git_folder_path / "metadata"
        if not metadata_dir.exists():
            raise FabricAgentError(f"Metadata directory not found at '{metadata_dir}'.")
        metadata_targets = _get_metadata_target_lookup(metadata_dir)
        target = metadata_targets.get(table_id)
        if target is not None:
            target_datastore_name, target_entity = target
        if target_datastore_name is None:
            raise FabricAgentError(f"Table_ID {table_id} not found in any metadata file under '{metadata_dir}'.")

    assert target_datastore_name is not None
    ds = datastore_lookup.get(target_datastore_name.lower())
    if ds is None:
        available = ", ".join(sorted(datastore_lookup))
        raise FabricAgentError(
            f"Datastore '{target_datastore_name}' not found in {environment} environment. Available: {available}"
        )
    if not ds["Endpoint"]:
        if ds["DatastoreType"] == "Connection":
            raise FabricAgentError(f"'{target_datastore_name}' is an external Connection - live queries are not supported.")
        raise FabricAgentError(f"Endpoint is not configured for '{target_datastore_name}' in the {environment} datastore notebook.")

    return DatastoreResolution(
        endpoint=str(ds["Endpoint"]),
        datastore_name=str(ds["DatastoreName"]),
        datastore_type=str(ds["DatastoreType"]),
        datastore_id=ds["DatastoreID"],
        medallion_layer=ds["MedallionLayer"],
        workspace_name=ds["WorkspaceName"],
        target_entity=target_entity,
        environment=environment,
    )


def get_sql_access_token(force_refresh: bool = False) -> str:
    now = time.time()
    with _SQL_ACCESS_TOKEN_LOCK:
        cached_token = _SQL_ACCESS_TOKEN_CACHE["token"]
        expires_on = float(_SQL_ACCESS_TOKEN_CACHE["expires_on"] or 0.0)
        if (
            not force_refresh
            and isinstance(cached_token, str)
            and cached_token
            and now < expires_on - SQL_ACCESS_TOKEN_SAFETY_WINDOW_SECONDS
        ):
            return cached_token

        access_token = _get_sql_credential().get_token(SQL_RESOURCE)
        _SQL_ACCESS_TOKEN_CACHE["token"] = access_token.token
        _SQL_ACCESS_TOKEN_CACHE["expires_on"] = float(getattr(access_token, "expires_on", now + 3600))
        return access_token.token


def _build_odbc_token(access_token: str) -> bytes:
    token_bytes = access_token.encode("utf-16-le")
    return struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)


def _build_connection_string(endpoint: str, database: str) -> str:
    return (
        "Driver={ODBC Driver 18 for SQL Server};"
        f"Server=tcp:{endpoint},1433;"
        f"Database={database};"
        "Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;"
    )


def _is_access_token_error(exc: pyodbc.Error) -> bool:
    message = " ".join(str(arg) for arg in exc.args).lower()
    return any(fragment in message for fragment in ["token", "login failed", "authentication", "expired"])


def _execute_sql_query_with_token(endpoint: str, database: str, query: str, access_token: str) -> SqlResult:
    connection = pyodbc.connect(
        _build_connection_string(endpoint, database),
        attrs_before={SQL_ACCESS_TOKEN_ATTRIBUTE: _build_odbc_token(access_token)},
    )
    try:
        cursor = connection.cursor()
        cursor.execute(query)
        return _fetch_cursor_rows(cursor)
    finally:
        connection.close()


def _drain_remaining_result_sets(cursor: pyodbc.Cursor) -> None:
    while cursor.nextset():
        pass


def _fetch_cursor_rows(cursor: pyodbc.Cursor) -> SqlResult:
    try:
        columns = [column[0] for column in cursor.description] if cursor.description else []
        rows = [dict(zip(columns, row)) for row in cursor.fetchall()] if columns else []
        return SqlResult(columns=columns, rows=rows)
    finally:
        _drain_remaining_result_sets(cursor)


def _execute_sql_queries_with_token(endpoint: str, database: str, queries: list[tuple[str, str]], access_token: str) -> dict[str, SqlResult]:
    connection = pyodbc.connect(
        _build_connection_string(endpoint, database),
        attrs_before={SQL_ACCESS_TOKEN_ATTRIBUTE: _build_odbc_token(access_token)},
    )
    try:
        cursor = connection.cursor()
        results: dict[str, SqlResult] = {}
        for label, query in queries:
            cursor.execute(query)
            results[label] = _fetch_cursor_rows(cursor)
        return results
    finally:
        connection.close()


def execute_sql_query(endpoint: str, database: str, query: str) -> SqlResult:
    access_token = get_sql_access_token()
    try:
        return _execute_sql_query_with_token(endpoint, database, query, access_token)
    except pyodbc.Error as exc:
        if not _is_access_token_error(exc):
            raise
    refreshed_token = get_sql_access_token(force_refresh=True)
    return _execute_sql_query_with_token(endpoint, database, query, refreshed_token)


def execute_sql_queries(endpoint: str, database: str, queries: list[tuple[str, str]]) -> dict[str, SqlResult]:
    access_token = get_sql_access_token()
    try:
        return _execute_sql_queries_with_token(endpoint, database, queries, access_token)
    except pyodbc.Error as exc:
        if not _is_access_token_error(exc):
            raise
    refreshed_token = get_sql_access_token(force_refresh=True)
    return _execute_sql_queries_with_token(endpoint, database, queries, refreshed_token)


def enforce_read_only_query(query: str) -> None:
    trimmed_query = query.strip()
    if not READ_ONLY_SQL_PATTERN.match(trimmed_query):
        preview = trimmed_query[:50]
        raise FabricAgentError(f"Only SELECT statements are permitted. Received: {preview}...")
    for pattern in FORBIDDEN_SQL_KEYWORDS:
        if pattern.search(trimmed_query):
            raise FabricAgentError(
                f"Query contains forbidden keyword matching pattern '{pattern.pattern}'. Only SELECT statements are permitted."
            )


def format_rows(rows: list[dict[str, Any]], mode: str) -> str:
    if mode == "json":
        return json.dumps(rows, indent=2)
    return json.dumps(rows, separators=(",", ":"))
