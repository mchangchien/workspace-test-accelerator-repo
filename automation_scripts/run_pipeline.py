#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import re
import sys
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from azure.identity import DefaultAzureCredential

from fabric_agent_utils import FabricAgentError, resolve_execution_context

BASE_URL = "https://api.fabric.microsoft.com/v1"
FABRIC_SCOPE = "https://api.fabric.microsoft.com/.default"
PIPELINE_NAME = "PL_01a_For_Each_Trigger_Step"
RETRIABLE_STATUS_CODES = {429, 500, 502, 503, 504}


@dataclass
class TableMetadata:
    table_id: int
    trigger_name: str
    order_of_operations: int
    target_datastore: str
    target_entity: str
    processing_method: str
    ingestion_active: bool
    metadata_file: str


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Execute a Fabric pipeline or notebook run using merged Variable Library values.")
    parser.add_argument("--source-directory", type=Path, default=Path("."))
    parser.add_argument("--git-folder-name")
    parser.add_argument("--table-id", type=int, default=0)
    parser.add_argument("--trigger-name")
    parser.add_argument("--table-ids")
    parser.add_argument("--start-with-step", type=int, default=0)
    parser.add_argument("--trigger-step", type=int, default=0)
    parser.add_argument("--event-payload", default="")
    parser.add_argument("--folder-path-from-trigger", default="")
    parser.add_argument("--max-wait-minutes", type=int, default=60)
    parser.add_argument("--poll-interval-seconds", type=int, default=30)
    parser.add_argument("--pretty", action="store_true")
    eda_group = parser.add_mutually_exclusive_group()
    eda_group.add_argument("--run-exploratory-analysis", dest="run_exploratory_analysis", action="store_true")
    eda_group.add_argument("--no-run-exploratory-analysis", dest="run_exploratory_analysis", action="store_false")
    parser.set_defaults(run_exploratory_analysis=False)
    return parser.parse_args()


def utc_timestamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def load_fabric_token() -> str:
    credential = DefaultAzureCredential(exclude_interactive_browser_credential=False)
    return credential.get_token(FABRIC_SCOPE).token


def parse_json_response(raw_text: str) -> Any:
    if not raw_text:
        return None
    try:
        return json.loads(raw_text)
    except json.JSONDecodeError:
        return raw_text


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


def discover_pipeline_id(workspace_id: str, token: str) -> str:
    _, payload, _ = request_json("GET", f"{BASE_URL}/workspaces/{workspace_id}/dataPipelines", token)
    pipelines = payload.get("value", []) if isinstance(payload, dict) else []
    for pipeline in pipelines:
        if pipeline.get("displayName") == PIPELINE_NAME:
            pipeline_id = pipeline.get("id")
            if pipeline_id:
                return pipeline_id
    available = ", ".join(sorted(pipeline.get("displayName", "") for pipeline in pipelines if pipeline.get("displayName")))
    raise FabricAgentError(f"Pipeline '{PIPELINE_NAME}' was not found in workspace '{workspace_id}'. Available pipelines: {available}")


def extract_job_instance_id(headers: dict[str, str], payload: Any) -> str:
    location = headers.get("Location") or headers.get("location")
    if location:
        return location.rstrip("/").split("/")[-1]
    if isinstance(payload, dict) and payload.get("id"):
        return str(payload["id"])
    raise FabricAgentError("Fabric run response did not include a job instance ID.")


def build_job_status_url(workspace_id: str, item_id: str, job_instance_id: str, execution_mode: str) -> str:
    return f"{BASE_URL}/workspaces/{workspace_id}/items/{item_id}/jobs/instances/{job_instance_id}"


def resolve_job_status_url(
    headers: dict[str, str],
    payload: Any,
    workspace_id: str,
    item_id: str,
    job_instance_id: str,
    execution_mode: str,
) -> str:
    location = headers.get("Location") or headers.get("location")
    if location:
        return urllib.parse.urljoin(f"{BASE_URL}/", location)
    if isinstance(payload, dict):
        payload_status_url = payload.get("statusUrl") or payload.get("jobStatusUrl")
        if isinstance(payload_status_url, str) and payload_status_url.strip():
            return urllib.parse.urljoin(f"{BASE_URL}/", payload_status_url)
    return build_job_status_url(workspace_id, item_id, job_instance_id, execution_mode)


def build_pipeline_monitor_url(workspace_id: str, pipeline_id: str, job_instance_id: str) -> str:
    return (
        "https://app.fabric.microsoft.com/workloads/data-pipeline/monitoring/"
        f"workspaces/{workspace_id}/pipelines/{pipeline_id}/{job_instance_id}?experience=data-factory"
    )


def build_monitoring_hub_url(workspace_id: str) -> str:
    return f"https://app.fabric.microsoft.com/workspaces/{workspace_id}/monitoringHub"


def build_poll_status_entry(payload: Any) -> dict[str, Any]:
    status = payload.get("status") if isinstance(payload, dict) else None
    return {
        "observedAtUtc": utc_timestamp(),
        "status": status or "Unknown",
        "startTimeUtc": payload.get("startTimeUtc") if isinstance(payload, dict) else None,
        "endTimeUtc": payload.get("endTimeUtc") if isinstance(payload, dict) else None,
    }


def format_poll_status_message(execution_mode: str, entry: dict[str, Any]) -> str:
    return f"{execution_mode} status is {entry['status']}."


def get_poll_status_stream(pretty: bool):
    if pretty:
        return sys.stdout

    if sys.stdout.isatty():
        return sys.stdout

    return sys.stderr


def emit_poll_status(execution_mode: str, entry: dict[str, Any], pretty: bool) -> None:
    stream = get_poll_status_stream(pretty)
    print(format_poll_status_message(execution_mode, entry), file=stream, flush=True)


def poll_job(
    status_url: str,
    token: str,
    max_wait_minutes: int,
    poll_interval_seconds: int,
    status_callback: Callable[[dict[str, Any]], None] | None = None,
) -> tuple[str, Any]:
    deadline = time.time() + (max_wait_minutes * 60)
    last_payload: Any = None
    while time.time() < deadline:
        _, payload, _ = request_json("GET", status_url, token)
        last_payload = payload
        if isinstance(payload, dict):
            if status_callback is not None:
                status_callback(build_poll_status_entry(payload))
            status = payload.get("status")
            if not status:
                raise FabricAgentError(f"Fabric job status response did not include a status for {status_url}.")
            if status in {"Completed", "Failed", "Cancelled"}:
                return status, payload
        time.sleep(poll_interval_seconds)
    return "TimedOut", last_payload


def find_table_metadata(metadata_dir: Path, table_id: int) -> TableMetadata:
    pattern = re.compile(
        r"\(\s*'(?P<trigger>[^']+)'\s*,\s*(?P<order>\d+)\s*,\s*(?P<table_id>\d+)\s*,\s*"
        r"'(?P<target_datastore>[^']*)'\s*,\s*'(?P<target_entity>[^']*)'\s*,\s*"
        r"(?:'[^']*'|NULL)\s*,\s*'(?P<processing_method>[^']*)'\s*,\s*(?P<active>[01])\s*\)"
    )
    matches: list[TableMetadata] = []
    for sql_path in metadata_dir.rglob("notebook-content.sql"):
        sql_text = sql_path.read_text(encoding="utf-8")
        for match in pattern.finditer(sql_text):
            if int(match.group("table_id")) != table_id:
                continue
            matches.append(
                TableMetadata(
                    table_id=table_id,
                    trigger_name=match.group("trigger"),
                    order_of_operations=int(match.group("order")),
                    target_datastore=match.group("target_datastore"),
                    target_entity=match.group("target_entity"),
                    processing_method=match.group("processing_method"),
                    ingestion_active=match.group("active") == "1",
                    metadata_file=str(sql_path),
                )
            )
    if not matches:
        raise FabricAgentError(f"Table_ID {table_id} was not found in metadata SQL under '{metadata_dir}'.")
    if len(matches) > 1:
        files = ", ".join(sorted(match.metadata_file for match in matches))
        raise FabricAgentError(f"Table_ID {table_id} matched multiple metadata files: {files}")
    return matches[0]


def resolve_run_context(args: argparse.Namespace) -> tuple[dict[str, Any], TableMetadata | None, str]:
    required_variables = [
        "metadata_workspace_id",
        "spark_compute_workspace_id",
        "notebook_id_batch_processing",
        "metadata_warehouse_endpoint",
        "logging_warehouse_endpoint",
        "metadata_warehouse_name",
        "default_spark_environment_id",
        "metadata_lakehouse_id",
        "metadata_lakehouse_name",
    ]
    execution_context = resolve_execution_context(
        source_directory=args.source_directory,
        git_folder_name=args.git_folder_name,
        required_variables=required_variables,
    )
    table_metadata: TableMetadata | None = None
    if args.table_id > 0:
        metadata_dir = Path(execution_context["GitFolderPath"]) / "metadata"
        table_metadata = find_table_metadata(metadata_dir, args.table_id)

    if not args.trigger_name and table_metadata is None:
        raise FabricAgentError("Provide either --table-id or --trigger-name.")

    trigger_name = args.trigger_name or (table_metadata.trigger_name if table_metadata else None)
    if not trigger_name:
        raise FabricAgentError("Unable to resolve Trigger_Name from metadata or arguments.")
    return execution_context, table_metadata, trigger_name


def main() -> int:
    args = parse_args()
    started_at = time.time()
    result: dict[str, Any] = {
        "executionMode": None,
        "executionStatus": "Skipped",
        "jobInstanceId": None,
        "submissionStatusCode": None,
        "errorMessage": None,
        "errorType": None,
        "stackTrace": None,
        "fabricMonitorUrl": None,
        "pollHistory": [],
        "pipelineLogError": None,
        "pipelineLogErrors": None,
        "durationSeconds": 0,
    }

    try:
        execution_context, table_metadata, trigger_name = resolve_run_context(args)
        variables = execution_context["Variables"]
        processing_method = (table_metadata.processing_method if table_metadata else "pipeline").strip().lower()
        is_notebook_mode = bool(
            table_metadata
            and args.table_id > 0
            and processing_method == "batch"
            and not args.table_ids
        )
        execution_mode = "Notebook" if is_notebook_mode else "Pipeline"

        result["executionMode"] = execution_mode
        result["branchName"] = execution_context["BranchName"]
        result["hasFeatureOverrides"] = execution_context["HasOverrides"]
        result["overrideStatusMessage"] = execution_context["OverrideStatusMessage"]
        result["triggerExecutionTime"] = utc_timestamp()
        result["resolvedContext"] = {
            "gitFolderName": execution_context["GitFolderName"],
            "gitFolderPath": execution_context["GitFolderPath"],
            "pipelineWorkspaceId": variables["metadata_workspace_id"],
            "notebookWorkspaceId": variables["spark_compute_workspace_id"],
            "notebookIdBatchProcessing": variables["notebook_id_batch_processing"],
        }
        if table_metadata is not None:
            result["tableMetadata"] = asdict(table_metadata)

        token = load_fabric_token()
        trigger_execution_id = str(uuid.uuid4())
        data_factory_run_id = str(uuid.uuid4())

        if execution_mode == "Notebook":
            assert table_metadata is not None
            item_workspace_id = variables["spark_compute_workspace_id"]
            item_id = variables["notebook_id_batch_processing"]
            trigger_step = args.trigger_step or table_metadata.order_of_operations
            parameters = {
                "metadata_warehouse_endpoint": {"value": variables["metadata_warehouse_endpoint"], "type": "string"},
                "metadata_warehouse_name": {"value": variables["metadata_warehouse_name"], "type": "string"},
                "logging_warehouse_endpoint": {"value": variables["logging_warehouse_endpoint"], "type": "string"},
                "table_id": {"value": str(table_metadata.table_id), "type": "string"},
                "trigger_name": {"value": table_metadata.trigger_name, "type": "string"},
                "trigger_step": {"value": str(trigger_step), "type": "string"},
                "trigger_execution_id": {"value": trigger_execution_id, "type": "string"},
                "trigger_execution_time": {"value": result["triggerExecutionTime"], "type": "string"},
                "start_time": {"value": result["triggerExecutionTime"], "type": "string"},
                "target_datastore": {"value": table_metadata.target_datastore, "type": "string"},
                "target_entity": {"value": table_metadata.target_entity, "type": "string"},
                "table_ddl": {"value": "[]", "type": "string"},
                "event_payload": {"value": args.event_payload, "type": "string"},
                "folder_path_from_trigger": {"value": args.folder_path_from_trigger, "type": "string"},
                "data_factory_run_id": {"value": data_factory_run_id, "type": "string"},
                "default_lakehouse_name": {"value": variables["metadata_lakehouse_name"], "type": "string"},
                "default_lakehouse_id": {"value": variables["metadata_lakehouse_id"], "type": "string"},
                "default_lakehouse_workspace_id": {"value": variables["spark_compute_workspace_id"], "type": "string"},
                "spark_environment_id": {"value": variables["default_spark_environment_id"], "type": "string"},
            }
            run_url = f"{BASE_URL}/workspaces/{item_workspace_id}/items/{item_id}/jobs/instances?jobType=RunNotebook"
            body = {"executionData": {"parameters": parameters}}
            submission_status_code, payload, headers = request_json("POST", run_url, token, body=body, accepted_statuses=(200, 201, 202))
            job_instance_id = extract_job_instance_id(headers, payload)
            result["fabricMonitorUrl"] = build_monitoring_hub_url(item_workspace_id)
            result["parameters"] = {
                "table_id": table_metadata.table_id,
                "trigger_name": table_metadata.trigger_name,
                "trigger_step": trigger_step,
                "target_datastore": table_metadata.target_datastore,
                "target_entity": table_metadata.target_entity,
            }
        else:
            item_workspace_id = variables["metadata_workspace_id"]
            item_id = discover_pipeline_id(item_workspace_id, token)
            start_with_step = args.start_with_step or args.trigger_step or 0
            table_ids = args.table_ids or (str(args.table_id) if args.table_id > 0 else "0")
            parameters = {
                "trigger_name": trigger_name,
                "start_with_step": str(start_with_step),
                "table_ids": table_ids,
                "event_payload": args.event_payload,
                "folder_path_from_trigger": args.folder_path_from_trigger,
                "run_exploratory_analysis": str(args.run_exploratory_analysis).lower(),
            }
            run_url = f"{BASE_URL}/workspaces/{item_workspace_id}/items/{item_id}/jobs/instances?jobType=Pipeline"
            body = {"executionData": {"parameters": parameters}}
            submission_status_code, payload, headers = request_json("POST", run_url, token, body=body, accepted_statuses=(200, 201, 202))
            job_instance_id = extract_job_instance_id(headers, payload)
            result["fabricMonitorUrl"] = build_pipeline_monitor_url(item_workspace_id, item_id, job_instance_id)
            result["parameters"] = parameters

        job_status_url = resolve_job_status_url(
            headers=headers,
            payload=payload,
            workspace_id=item_workspace_id,
            item_id=item_id,
            job_instance_id=job_instance_id,
            execution_mode=execution_mode,
        )
        result["jobInstanceId"] = job_instance_id
        result["jobStatusUrl"] = job_status_url
        result["itemId"] = item_id
        result["itemWorkspaceId"] = item_workspace_id
        result["triggerExecutionId"] = trigger_execution_id
        result["submissionStatusCode"] = submission_status_code
        result["executionStatus"] = "Submitted"
        result["latestObservedStatus"] = "Submitted"

        def handle_poll_status(entry: dict[str, Any]) -> None:
            result["pollHistory"].append(entry)
            result["latestObservedStatus"] = entry["status"]
            emit_poll_status(execution_mode, entry, args.pretty)

        status, payload = poll_job(
            status_url=job_status_url,
            token=token,
            max_wait_minutes=args.max_wait_minutes,
            poll_interval_seconds=args.poll_interval_seconds,
            status_callback=handle_poll_status,
        )
        result["jobStatusPayload"] = payload

        if status == "Completed":
            result["executionStatus"] = "Completed"
        elif status == "Failed":
            result["executionStatus"] = "Failed"
            if isinstance(payload, dict):
                failure_reason = payload.get("failureReason")
                error_obj = payload.get("error")
                if not failure_reason and isinstance(error_obj, dict):
                    failure_reason = f"{error_obj.get('errorCode')}: {error_obj.get('message')}"
                result["errorMessage"] = failure_reason or "Fabric execution failed."
        elif status == "Cancelled":
            result["executionStatus"] = "Cancelled"
            result["errorMessage"] = "Fabric execution was cancelled."
        else:
            result["executionStatus"] = "TimedOut"
            latest_status = result.get("latestObservedStatus")
            if latest_status and latest_status != "Submitted":
                result["errorMessage"] = f"Fabric execution did not complete before the timeout. Last observed status: {latest_status}."
            else:
                result["errorMessage"] = "Fabric execution did not complete before the timeout."
    except FabricAgentError as exc:
        if result["jobInstanceId"]:
            result["executionStatus"] = "Failed"
        elif result["executionStatus"] == "Skipped":
            result["executionStatus"] = "FailedToStart"
        result["errorMessage"] = str(exc)
        result["errorType"] = type(exc).__name__
    except Exception as exc:
        if result["jobInstanceId"]:
            result["executionStatus"] = "Failed"
        elif result["executionStatus"] == "Skipped":
            result["executionStatus"] = "FailedToStart"
        result["errorType"] = type(exc).__name__
        result["errorMessage"] = f"Unexpected error: {exc}"
        result["stackTrace"] = traceback.format_exc()
    finally:
        result["durationSeconds"] = int(time.time() - started_at)

    if args.pretty:
        print(json.dumps(result, indent=2))
    else:
        print(json.dumps(result, separators=(",", ":")))
    return 0 if result["executionStatus"] in {"Completed", "TimedOut"} else 1


if __name__ == "__main__":
    raise SystemExit(main())