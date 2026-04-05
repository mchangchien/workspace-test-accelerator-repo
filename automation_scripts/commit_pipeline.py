#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyodbc
from azure.identity import DefaultAzureCredential

from fabric_agent_utils import FabricAgentError, get_sql_access_token, resolve_execution_context

BASE_URL = "https://api.fabric.microsoft.com/v1"
FABRIC_SCOPE = "https://api.fabric.microsoft.com/.default"
RETRIABLE_STATUS_CODES = {429, 500, 502, 503, 504}
SQL_ACCESS_TOKEN_ATTRIBUTE = 1256
LOCAL_NOTEBOOK_PATTERN = re.compile(r"([^/\\]+)\.Notebook(?:[/\\]|$)")
METADATA_NOTEBOOK_PREFIX = "metadata_"


@dataclass
class SqlFile:
    name: str
    full_path: Path
    kind: str


def normalize_notebook_name(notebook_name: str) -> str:
    return notebook_name.removesuffix(".Notebook")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Commit workspace changes to Git, sync the Fabric workspace, and deploy metadata SQL."
    )
    parser.add_argument("--workspace-id", required=True)
    parser.add_argument("--git-folder-name")
    parser.add_argument("--source-directory", type=Path, default=Path("."))
    parser.add_argument("--commit-comment", default="")
    parser.add_argument("--skip-commit", action="store_true")
    parser.add_argument("--skip-update", action="store_true")
    parser.add_argument("--skip-metadata-deploy", action="store_true")
    parser.add_argument("--pretty", action="store_true")
    return parser.parse_args()


def log(message: str = "", *, error: bool = False) -> None:
    stream = sys.stderr if error else sys.stdout
    print(message, file=stream, flush=True)


def parse_json_response(raw_text: str) -> Any:
    if not raw_text:
        return None
    try:
        return json.loads(raw_text)
    except json.JSONDecodeError:
        return raw_text


def load_fabric_token() -> str:
    credential = DefaultAzureCredential(exclude_interactive_browser_credential=False)
    return credential.get_token(FABRIC_SCOPE).token


def request_json(
    method: str,
    url: str,
    token: str,
    body: dict[str, Any] | None = None,
    accepted_statuses: tuple[int, ...] = (200,),
) -> tuple[int, Any, dict[str, str]]:
    payload = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }

    for attempt in range(1, 6):
        request = urllib.request.Request(url=url, data=payload, headers=headers, method=method)
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                response_text = response.read().decode("utf-8")
                if response.status not in accepted_statuses:
                    raise FabricAgentError(f"Unexpected HTTP status {response.status} for {method} {url}")
                return response.status, parse_json_response(response_text), dict(response.headers.items())
        except urllib.error.HTTPError as exc:
            response_text = exc.read().decode("utf-8", errors="replace")
            if exc.code in RETRIABLE_STATUS_CODES and attempt < 5:
                retry_after = exc.headers.get("Retry-After")
                sleep_seconds = int(retry_after) if retry_after and retry_after.isdigit() else attempt * 2
                time.sleep(sleep_seconds)
                continue
            detail = parse_json_response(response_text)
            raise FabricAgentError(f"Fabric API request failed ({exc.code}) for {method} {url}: {detail}") from exc
        except urllib.error.URLError as exc:
            if attempt < 5:
                time.sleep(attempt * 2)
                continue
            raise FabricAgentError(f"Fabric API request failed for {method} {url}: {exc.reason}") from exc

    raise FabricAgentError(f"Fabric API request failed after retries for {method} {url}")


def wait_for_long_running_operation(
    operation_url: str,
    token: str,
    operation_name: str,
    timeout_minutes: int = 10,
    poll_seconds: int = 5,
) -> Any:
    deadline = time.time() + (timeout_minutes * 60)
    attempt = 0
    while time.time() < deadline:
        attempt += 1
        time.sleep(poll_seconds)
        _, payload, _ = request_json("GET", operation_url, token)
        status = payload.get("status") if isinstance(payload, dict) else None

        if status == "Succeeded":
            log(f"   [OK] {operation_name} completed successfully")
            return payload
        if status == "Failed":
            error = payload.get("error") if isinstance(payload, dict) else None
            if isinstance(error, dict):
                raise FabricAgentError(f"{operation_name} failed: {error.get('errorCode')}: {error.get('message')}")
            raise FabricAgentError(f"{operation_name} failed.")
        if status == "Undefined":
            log(f"   [OK] {operation_name} completed (status: Undefined)")
            return payload
        if attempt % 6 == 0:
            elapsed_minutes = int((attempt * poll_seconds) / 60)
            log(f"   [WAIT] {operation_name} still in progress... ({elapsed_minutes}m elapsed)")

    raise FabricAgentError(f"{operation_name} timed out after {timeout_minutes} minutes")


def get_workspace_git_status(workspace_id: str, token: str) -> tuple[str | None, str | None, list[dict[str, Any]]]:
    status_url = f"{BASE_URL}/workspaces/{workspace_id}/git/status"
    status_code, payload, headers = request_json("GET", status_url, token, accepted_statuses=(200, 202))

    if status_code == 202:
        location = headers.get("Location") or headers.get("location")
        if not location:
            raise FabricAgentError("Git status returned 202 without a Location header.")
        log("   Git status is a long-running operation, polling...")
        lro_payload = wait_for_long_running_operation(location, token, "Git Status", timeout_minutes=5)
        _, refreshed_payload, _ = request_json("GET", status_url, token)
        if isinstance(refreshed_payload, dict) and refreshed_payload.get("workspaceHead"):
            payload = refreshed_payload
        else:
            payload = lro_payload

    if not isinstance(payload, dict):
        raise FabricAgentError("Git status response was not valid JSON.")

    changes = payload.get("changes")
    if not isinstance(changes, list):
        changes = []
    return payload.get("workspaceHead"), payload.get("remoteCommitHash"), changes


def run_command(
    command: list[str],
    cwd: Path,
    error_prefix: str,
    env_overrides: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    if env_overrides:
        env.update(env_overrides)
    try:
        completed = subprocess.run(command, cwd=cwd, capture_output=True, text=True, check=False, env=env)
    except OSError as exc:
        raise FabricAgentError(f"{error_prefix}: {exc}") from exc
    if completed.returncode != 0:
        message = (completed.stderr or completed.stdout).strip()
        raise FabricAgentError(f"{error_prefix}: {message}")
    return completed


def parse_notebook_names(changed_paths: list[str]) -> list[str]:
    names: set[str] = set()
    for change in changed_paths:
        match = LOCAL_NOTEBOOK_PATTERN.search(change)
        if match:
            names.add(normalize_notebook_name(match.group(1)))
    return sorted(names)


def metadata_trigger_from_notebook_name(notebook_name: str) -> str | None:
    normalized_name = normalize_notebook_name(notebook_name)
    if not normalized_name.startswith(METADATA_NOTEBOOK_PREFIX):
        return None
    trigger_name = normalized_name[len(METADATA_NOTEBOOK_PREFIX):]
    return trigger_name or None


def extract_git_status_paths(change_line: str) -> list[str]:
    payload = change_line[3:].strip()
    if not payload:
        return []
    if " -> " in payload:
        old_path, new_path = payload.split(" -> ", 1)
        return [old_path.strip(), new_path.strip()]
    return [payload]


def parse_deleted_metadata_triggers_from_git_status(change_lines: list[str]) -> list[str]:
    trigger_names: set[str] = set()
    for change_line in change_lines:
        status_code = change_line[:2]
        paths = extract_git_status_paths(change_line)
        if "D" in status_code:
            candidate_paths = paths
        elif "R" in status_code and len(paths) == 2:
            candidate_paths = [paths[0]]
        else:
            candidate_paths = []

        for path in candidate_paths:
            match = LOCAL_NOTEBOOK_PATTERN.search(path)
            if not match:
                continue
            trigger_name = metadata_trigger_from_notebook_name(match.group(1))
            if trigger_name:
                trigger_names.add(trigger_name)
    return sorted(trigger_names)


def get_committed_change_lines(source_directory: Path, git_folder_name: str) -> list[str]:
    committed = run_command(
        ["git", "diff-tree", "--no-commit-id", "--name-status", "-r", "HEAD", "--", f"{git_folder_name}/"],
        cwd=source_directory,
        error_prefix="git diff-tree failed",
    )
    return [line.strip() for line in committed.stdout.splitlines() if line.strip()]


def parse_deleted_metadata_triggers_from_workspace_changes(changes: list[dict[str, Any]]) -> list[str]:
    trigger_names: set[str] = set()
    for change in changes:
        item = change.get("itemMetadata") or {}
        display_name = item.get("displayName")
        if item.get("itemType") != "Notebook" or not display_name:
            continue

        workspace_change = str(change.get("workspaceChange") or "").lower()
        remote_change = str(change.get("remoteChange") or "").lower()
        if not (workspace_change.startswith("delete") or remote_change.startswith("delete")):
            continue

        trigger_name = metadata_trigger_from_notebook_name(str(display_name))
        if trigger_name:
            trigger_names.add(trigger_name)
    return sorted(trigger_names)


def get_committed_paths(source_directory: Path, git_folder_name: str) -> list[str]:
    committed_change_lines = get_committed_change_lines(source_directory, git_folder_name)
    committed_paths: list[str] = []
    for change_line in committed_change_lines:
        parts = change_line.split("\t")
        if len(parts) < 2:
            continue
        committed_paths.extend(path.strip() for path in parts[1:] if path.strip())
    return committed_paths


def discover_sql_files(source_directory: Path, git_folder_name: str) -> list[SqlFile]:
    sql_files: list[SqlFile] = []
    datastore_sql = source_directory / git_folder_name / "datastores" / "datastore_DEV.Notebook" / "notebook-content.sql"
    if datastore_sql.exists():
        sql_files.append(SqlFile(name="datastore_DEV.Notebook", full_path=datastore_sql, kind="Datastore"))

    metadata_path = source_directory / git_folder_name / "metadata"
    if metadata_path.exists():
        for sql_path in sorted(metadata_path.rglob("notebook-content.sql")):
            sql_files.append(SqlFile(name=sql_path.parent.name, full_path=sql_path, kind="Metadata"))

    return sql_files


def build_sql_connection_string(endpoint: str, database: str) -> str:
    return (
        "Driver={ODBC Driver 18 for SQL Server};"
        f"Server=tcp:{endpoint},1433;"
        f"Database={database};"
        "Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;"
    )


def build_odbc_token(access_token: str) -> bytes:
    token_bytes = access_token.encode("utf-16-le")
    return len(token_bytes).to_bytes(4, byteorder="little") + token_bytes


def execute_sql_batch(endpoint: str, database: str, sql_text: str) -> None:
    access_token = get_sql_access_token()
    connection = pyodbc.connect(
        build_sql_connection_string(endpoint, database),
        attrs_before={SQL_ACCESS_TOKEN_ATTRIBUTE: build_odbc_token(access_token)},
    )
    try:
        cursor = connection.cursor()
        cursor.execute(sql_text)
        while True:
            if not cursor.nextset():
                break
        connection.commit()
    finally:
        connection.close()


def build_metadata_delete_sql(trigger_name: str) -> str:
    escaped_trigger_name = trigger_name.replace("'", "''")
    return f"""DELETE FROM dbo.Data_Pipeline_Metadata_Advanced_Configuration
WHERE Table_ID IN (SELECT Table_ID FROM dbo.Data_Pipeline_Metadata_Orchestration WHERE Trigger_Name = '{escaped_trigger_name}');

DELETE FROM dbo.Data_Pipeline_Metadata_Primary_Configuration
WHERE Table_ID IN (SELECT Table_ID FROM dbo.Data_Pipeline_Metadata_Orchestration WHERE Trigger_Name = '{escaped_trigger_name}');

DELETE FROM dbo.Data_Pipeline_Metadata_Orchestration
WHERE Trigger_Name = '{escaped_trigger_name}';
"""


def main() -> int:
    args = parse_args()
    started_at = time.time()
    result: dict[str, Any] = {
        "localGitStatus": "Skipped",
        "updateStatus": "Skipped",
        "metadataDeployStatus": "Skipped",
        "metadataFilesExecuted": 0,
        "metadataTriggersDeleted": 0,
        "branchName": None,
        "hasFeatureOverrides": None,
        "errorMessage": None,
        "durationSeconds": 0,
    }

    changed_notebook_names: set[str] = set()
    deleted_metadata_trigger_names: set[str] = set()
    has_local_git_folder_changes = False
    workspace_head: str | None = None
    remote_commit_hash: str | None = None

    try:
        log("")
        log("=========================================")
        log("[START] Commit Pipeline")
        log("=========================================")
        log(f"   Workspace ID   : {args.workspace_id}")
        log(f"   Git Folder     : {args.git_folder_name or '(auto-detect)'}")
        log(f"   Skip Commit    : {args.skip_commit}")
        log(f"   Skip Update    : {args.skip_update}")
        log(f"   Skip MetaDeploy: {args.skip_metadata_deploy}")
        log("")

        log("Step 1: Authenticating...")
        access_token = load_fabric_token()
        log("   [OK] Authentication successful (Fabric API + SQL)")
        log("")

        log("Step 2: Reading Variable Library (with value-set overrides)...")
        execution_context = resolve_execution_context(
            source_directory=args.source_directory,
            git_folder_name=args.git_folder_name,
            required_variables=[
                "metadata_warehouse_endpoint",
                "metadata_warehouse_id",
                "metadata_workspace_id",
            ],
        )
        git_folder_name = execution_context["GitFolderName"]
        variables = execution_context["Variables"]
        metadata_warehouse_endpoint = variables["metadata_warehouse_endpoint"]
        metadata_warehouse_id = variables["metadata_warehouse_id"]
        metadata_workspace_id = variables["metadata_workspace_id"]
        if args.workspace_id != metadata_workspace_id:
            raise FabricAgentError(
                f"WorkspaceId '{args.workspace_id}' does not match metadata_workspace_id '{metadata_workspace_id}' resolved from the Variable Library."
            )
        result["branchName"] = execution_context["BranchName"]
        result["hasFeatureOverrides"] = execution_context["HasOverrides"]
        if execution_context["HasOverrides"]:
            log(f"   [OK] {execution_context['OverrideStatusMessage']}")
        else:
            log(f"   [WARN] {execution_context['OverrideStatusMessage']}")
        log(f"   [OK] Resolved git folder: {git_folder_name}")
        log(f"   [OK] Branch: {execution_context['BranchName']}")
        log("")

        log("Step 3: Resolving metadata warehouse name...")
        _, warehouse_payload, _ = request_json(
            "GET",
            f"{BASE_URL}/workspaces/{metadata_workspace_id}/warehouses/{metadata_warehouse_id}",
            access_token,
        )
        if not isinstance(warehouse_payload, dict) or not warehouse_payload.get("displayName"):
            raise FabricAgentError("Failed to resolve metadata warehouse display name.")
        metadata_warehouse_name = str(warehouse_payload["displayName"])
        log(f"   [OK] Warehouse name: {metadata_warehouse_name}")
        log("")

        log("Step 4: Getting Git status...")
        try:
            workspace_head, remote_commit_hash, changes = get_workspace_git_status(args.workspace_id, access_token)
            workspace_changes = [change for change in changes if change.get("workspaceChange") not in (None, "None")]
            remote_changes = [change for change in changes if change.get("remoteChange") not in (None, "None")]
            conflicts = [change for change in changes if change.get("conflictType") == "Conflict"]

            log(f"   Workspace Head   : {workspace_head}")
            log(f"   Remote Commit    : {remote_commit_hash}")
            log(f"   Workspace Changes: {len(workspace_changes)}")
            log(f"   Remote Changes   : {len(remote_changes)}")
            log(f"   Conflicts        : {len(conflicts)}")

            for change in workspace_changes:
                item = change.get("itemMetadata") or {}
                log(
                    f"     [CHG] [{change.get('workspaceChange')}] {item.get('displayName')} ({item.get('itemType')})"
                )
            if conflicts:
                log("   [WARN] Conflicts detected -- commit will use workspace head, update will prefer remote")

            for change in workspace_changes + remote_changes:
                item = change.get("itemMetadata") or {}
                if item.get("itemType") == "Notebook" and item.get("displayName"):
                    changed_notebook_names.add(normalize_notebook_name(str(item["displayName"])))

            deleted_metadata_trigger_names.update(parse_deleted_metadata_triggers_from_workspace_changes(changes))

            if changed_notebook_names:
                log(f"   Changed notebooks (workspace+remote): {', '.join(sorted(changed_notebook_names))}")
            if deleted_metadata_trigger_names:
                log(f"   Deleted metadata triggers: {', '.join(sorted(deleted_metadata_trigger_names))}")
            log("   [OK] Git status retrieved")
        except FabricAgentError as exc:
            result["errorMessage"] = f"Git status failed: {exc}"
            log(f"   [FAIL] {result['errorMessage']}", error=True)
            if not args.skip_commit or not args.skip_update:
                raise
            log("   [WARN] Continuing since Git operations are skipped")
        log("")

        source_directory = args.source_directory.resolve()
        if not args.skip_commit:
            log("Step 4b: Checking for local Git changes...")
            local_status = run_command(
                ["git", "status", "--porcelain", "--untracked-files=all", "--", f"{git_folder_name}/"],
                cwd=source_directory,
                error_prefix="git status failed",
            )
            local_changes = [line for line in local_status.stdout.splitlines() if line.strip()]

            if not local_changes:
                log(f"   [INFO] No local file changes in '{git_folder_name}/' -- skipping local commit")
                result["localGitStatus"] = "NoChanges"
            else:
                has_local_git_folder_changes = True
                log(f"   Found {len(local_changes)} local change(s):")
                for change in local_changes:
                    log(f"     [CHG] {change}")

                local_notebook_names = parse_notebook_names(local_changes)
                if local_notebook_names:
                    changed_notebook_names.update(local_notebook_names)
                    log(f"   Local notebook changes added to deploy filter: {', '.join(local_notebook_names)}")

                local_deleted_trigger_names = parse_deleted_metadata_triggers_from_git_status(local_changes)
                if local_deleted_trigger_names:
                    deleted_metadata_trigger_names.update(local_deleted_trigger_names)
                    log(f"   Local deleted metadata triggers: {', '.join(local_deleted_trigger_names)}")

                commit_comment = args.commit_comment or "chore: deploy workspace changes"
                log(f"   Staging all changes under '{git_folder_name}/'...")
                run_command(["git", "add", "--", f"{git_folder_name}/"], cwd=source_directory, error_prefix="git add failed")

                log(f"   Committing: {commit_comment}")
                commit_output = run_command(
                    ["git", "commit", "-m", commit_comment],
                    cwd=source_directory,
                    error_prefix="git commit failed",
                )
                first_commit_line = next((line for line in commit_output.stdout.splitlines() if line.strip()), "")
                if first_commit_line:
                    log(f"   {first_commit_line}")

                committed_paths = get_committed_paths(source_directory, git_folder_name)
                committed_notebook_names = parse_notebook_names(committed_paths)
                if committed_notebook_names:
                    changed_notebook_names.update(committed_notebook_names)
                    log(f"   Committed notebook changes added to deploy filter: {', '.join(committed_notebook_names)}")

                committed_deleted_trigger_names = parse_deleted_metadata_triggers_from_git_status(
                    get_committed_change_lines(source_directory, git_folder_name)
                )
                if committed_deleted_trigger_names:
                    deleted_metadata_trigger_names.update(committed_deleted_trigger_names)
                    log(f"   Committed deleted metadata triggers: {', '.join(committed_deleted_trigger_names)}")

                log("   Pushing to remote...")
                try:
                    run_command(
                        ["git", "push"],
                        cwd=source_directory,
                        error_prefix="git push failed",
                        env_overrides={"GIT_TERMINAL_PROMPT": "0"},
                    )
                except FabricAgentError as exc:
                    err = str(exc)
                    if any(fragment in err for fragment in [
                        "terminal prompts disabled",
                        "could not read Username",
                        "Authentication failed",
                    ]):
                        raise FabricAgentError(
                            "git push failed: Git credentials are not cached. Run 'git config --global credential.helper manager' "
                            "and push manually once to cache credentials, then re-run."
                        ) from exc
                    raise

                log("   [OK] Local changes committed and pushed to remote")
                result["localGitStatus"] = "Pushed"
        else:
            log("Step 4b: Skipping local Git commit (--skip-commit)")
        log("")

        if not args.skip_update:
            log("Step 5: Updating workspace from Git...")
            workspace_head, remote_commit_hash, _ = get_workspace_git_status(args.workspace_id, access_token)
            log(f"   Updated workspace head: {workspace_head}")
            log(f"   Updated remote commit : {remote_commit_hash}")

            if workspace_head == remote_commit_hash:
                log("   [INFO] Workspace already in sync with remote -- skipping update")
                result["updateStatus"] = "AlreadyInSync"
            else:
                update_body = {
                    "remoteCommitHash": remote_commit_hash,
                    "workspaceHead": workspace_head,
                    "conflictResolution": {
                        "conflictResolutionType": "Workspace",
                        "conflictResolutionPolicy": "PreferRemote",
                    },
                    "options": {"allowOverrideItems": True},
                }
                status_code, _, headers = request_json(
                    "POST",
                    f"{BASE_URL}/workspaces/{args.workspace_id}/git/updateFromGit",
                    access_token,
                    body=update_body,
                    accepted_statuses=(200, 202),
                )
                if status_code == 200:
                    log("   [OK] Update completed immediately")
                else:
                    location = headers.get("Location") or headers.get("location")
                    if not location:
                        raise FabricAgentError("Update from Git returned 202 without a Location header.")
                    log("   [WAIT] Update in progress (LRO)...")
                    wait_for_long_running_operation(location, access_token, "Update from Git")
                result["updateStatus"] = "Updated"
        else:
            log("Step 5: Skipping workspace update (--skip-update)")
        log("")

        if not args.skip_metadata_deploy:
            log("Step 6: Deploying metadata SQL directly to warehouse...")
            log(f"   Endpoint : {metadata_warehouse_endpoint}")
            log(f"   Database : {metadata_warehouse_name}")
            log("")

            sql_files = discover_sql_files(source_directory, git_folder_name)
            available_sql_notebook_names = {normalize_notebook_name(sql_file.name) for sql_file in sql_files}
            changed_sql_notebook_names = sorted(name for name in changed_notebook_names if name in available_sql_notebook_names)
            deleted_metadata_trigger_names_sorted = sorted(deleted_metadata_trigger_names)

            if changed_sql_notebook_names:
                original_count = len(sql_files)
                sql_files = [
                    sql_file
                    for sql_file in sql_files
                    if normalize_notebook_name(sql_file.name) in changed_sql_notebook_names
                ]
                if len(sql_files) < original_count:
                    log(f"   Filtered to {len(sql_files)} changed file(s) out of {original_count} total")
            elif has_local_git_folder_changes and not deleted_metadata_trigger_names_sorted:
                log(
                    f"   [INFO] Local changes were detected in '{git_folder_name}/' but none map to metadata/datastore SQL files -- skipping metadata SQL deployment"
                )
                result["metadataDeployStatus"] = "NoChanges"
            else:
                log("   [INFO] No workspace changes detected - executing all SQL files")

            if result["metadataDeployStatus"] == "NoChanges":
                log("   [INFO] No changed metadata or datastore SQL files to execute - skipping")
            else:
                deleted_trigger_count = 0
                if deleted_metadata_trigger_names_sorted:
                    log(f"   Removing metadata for {len(deleted_metadata_trigger_names_sorted)} deleted trigger(s):")
                    for trigger_name in deleted_metadata_trigger_names_sorted:
                        log(f"      - {trigger_name}")
                    log("")

                    for trigger_name in deleted_metadata_trigger_names_sorted:
                        log(f"   Deleting metadata rows for trigger: {trigger_name}")
                        try:
                            execute_sql_batch(
                                metadata_warehouse_endpoint,
                                metadata_warehouse_name,
                                build_metadata_delete_sql(trigger_name),
                            )
                        except Exception as exc:
                            raise FabricAgentError(
                                f"Metadata cleanup failed for deleted trigger '{trigger_name}': {exc}"
                            ) from exc
                        log("      Success")
                        deleted_trigger_count += 1

                if not sql_files:
                    if deleted_trigger_count:
                        result["metadataDeployStatus"] = "Deployed"
                        result["metadataTriggersDeleted"] = deleted_trigger_count
                        log("   [INFO] No changed metadata or datastore SQL files to execute after cleanup")
                    else:
                        log("   [INFO] No changed metadata or datastore SQL files to execute - skipping")
                        result["metadataDeployStatus"] = "NoChanges"
                else:
                    log(f"   Executing {len(sql_files)} SQL file(s):")
                    for sql_file in sql_files:
                        log(f"      - [{sql_file.kind}] {sql_file.name}")
                    log("")

                    executed_count = 0
                    for sql_file in sql_files:
                        log(f"   Executing: [{sql_file.kind}] {sql_file.name}")
                        sql_text = sql_file.full_path.read_text(encoding="utf-8")
                        try:
                            execute_sql_batch(metadata_warehouse_endpoint, metadata_warehouse_name, sql_text)
                        except Exception as exc:
                            raise FabricAgentError(f"Metadata SQL execution failed for '{sql_file.name}': {exc}") from exc
                        log("      Success")
                        executed_count += 1

                    result["metadataDeployStatus"] = "Deployed"
                    result["metadataFilesExecuted"] = executed_count
                    result["metadataTriggersDeleted"] = deleted_trigger_count
                    log("")
                    if deleted_trigger_count:
                        log(
                            f"   Success: executed {executed_count} SQL file(s) and cleaned up {deleted_trigger_count} deleted trigger(s)"
                        )
                    else:
                        log(f"   Success: all {executed_count} SQL file(s) executed successfully")
        else:
            log("Step 6: Skipping metadata SQL deployment (--skip-metadata-deploy)")
        log("")

    except FabricAgentError as exc:
        if result["localGitStatus"] == "Skipped" and not args.skip_commit:
            result["localGitStatus"] = "Failed"
        if result["updateStatus"] == "Skipped" and not args.skip_update and result["localGitStatus"] != "Failed":
            result["updateStatus"] = "Failed"
        if result["metadataDeployStatus"] == "Skipped" and not args.skip_metadata_deploy:
            result["metadataDeployStatus"] = "Failed"
        result["errorMessage"] = str(exc)
        log(f"   [FAIL] {result['errorMessage']}", error=True)
    finally:
        result["durationSeconds"] = int(time.time() - started_at)

    log("")
    log("=========================================")
    log("[SUMMARY] Commit Pipeline Summary")
    log("=========================================")
    log(f"   Local Git      : {result['localGitStatus']}")
    log(f"   Git Update     : {result['updateStatus']}")
    log(f"   Metadata Deploy: {result['metadataDeployStatus']}")
    log(f"   Files Executed : {result['metadataFilesExecuted']}")
    log(f"   Triggers Deleted: {result['metadataTriggersDeleted']}")
    log(f"   Duration       : {result['durationSeconds']}s")
    if result["errorMessage"]:
        log(f"   Error          : {result['errorMessage']}")
    log("=========================================")
    log("")

    output = json.dumps(result, indent=2) if args.pretty else json.dumps(result, separators=(",", ":"))
    print(output, flush=True)
    return 0 if not result["errorMessage"] else 1


if __name__ == "__main__":
    raise SystemExit(main())