from __future__ import annotations

import io
import json
import sys
import unittest
from pathlib import Path
from contextlib import redirect_stdout
from unittest.mock import patch


SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import run_pipeline as runner


class RunPipelineTests(unittest.TestCase):
    def test_format_poll_status_message_is_concise(self) -> None:
        message = runner.format_poll_status_message(
            "Pipeline",
            {
                "observedAtUtc": "2026-03-25T21:37:08",
                "status": "InProgress",
                "startTimeUtc": "2026-03-25T21:37:08.9591252",
                "endTimeUtc": None,
            },
        )

        self.assertEqual(message, "Pipeline status is InProgress.")

    def test_get_poll_status_stream_uses_stdout_for_pretty_output(self) -> None:
        stream = runner.get_poll_status_stream(pretty=True)

        self.assertIs(stream, sys.stdout)

    def test_get_poll_status_stream_uses_stdout_for_interactive_terminal(self) -> None:
        with patch.object(sys.stdout, "isatty", return_value=True):
            stream = runner.get_poll_status_stream(pretty=False)

        self.assertIs(stream, sys.stdout)

    def test_get_poll_status_stream_uses_stderr_for_redirected_output(self) -> None:
        with patch.object(sys.stdout, "isatty", return_value=False):
            stream = runner.get_poll_status_stream(pretty=False)

        self.assertIs(stream, sys.stderr)

    def test_resolve_job_status_url_prefers_location_header_for_pipeline(self) -> None:
        headers = {
            "Location": "/v1/workspaces/workspace-123/items/item-456/jobs/instances/job-789"
        }

        status_url = runner.resolve_job_status_url(
            headers=headers,
            payload={},
            workspace_id="workspace-123",
            item_id="item-456",
            job_instance_id="job-789",
            execution_mode="Pipeline",
        )

        self.assertEqual(
            status_url,
            "https://api.fabric.microsoft.com/v1/workspaces/workspace-123/items/item-456/jobs/instances/job-789",
        )

    def test_resolve_job_status_url_falls_back_to_pipeline_status_path(self) -> None:
        status_url = runner.resolve_job_status_url(
            headers={},
            payload={"id": "job-789"},
            workspace_id="workspace-123",
            item_id="item-456",
            job_instance_id="job-789",
            execution_mode="Pipeline",
        )

        self.assertEqual(
            status_url,
            "https://api.fabric.microsoft.com/v1/workspaces/workspace-123/items/item-456/jobs/instances/job-789",
        )

    def test_resolve_job_status_url_falls_back_to_notebook_status_path(self) -> None:
        status_url = runner.resolve_job_status_url(
            headers={},
            payload={"id": "job-789"},
            workspace_id="workspace-123",
            item_id="item-456",
            job_instance_id="job-789",
            execution_mode="Notebook",
        )

        self.assertEqual(
            status_url,
            "https://api.fabric.microsoft.com/v1/workspaces/workspace-123/items/item-456/jobs/instances/job-789",
        )

    def test_poll_job_reports_status_updates_before_timeout(self) -> None:
        observed_entries: list[dict[str, object]] = []

        with patch.object(
            runner,
            "request_json",
            return_value=(
                200,
                {
                    "id": "job-789",
                    "status": "InProgress",
                    "startTimeUtc": "2026-03-25T21:37:08.9591252",
                    "endTimeUtc": None,
                },
                {},
            ),
        ), patch.object(runner.time, "time", side_effect=[0, 0, 61]), patch.object(runner.time, "sleep"):
            status, payload = runner.poll_job(
                status_url="https://api.fabric.microsoft.com/v1/workspaces/workspace-123/items/item-456/jobs/instances/job-789",
                token="token",
                max_wait_minutes=1,
                poll_interval_seconds=30,
                status_callback=observed_entries.append,
            )

        self.assertEqual(status, "TimedOut")
        self.assertEqual(payload["status"], "InProgress")
        self.assertEqual(len(observed_entries), 1)
        self.assertEqual(observed_entries[0]["status"], "InProgress")
        self.assertEqual(observed_entries[0]["startTimeUtc"], "2026-03-25T21:37:08.9591252")

    def test_poll_job_treats_cancelled_as_terminal(self) -> None:
        observed_entries: list[dict[str, object]] = []

        with patch.object(
            runner,
            "request_json",
            return_value=(
                200,
                {
                    "id": "job-789",
                    "status": "Cancelled",
                    "startTimeUtc": "2026-03-25T21:37:08.9591252",
                    "endTimeUtc": "2026-03-25T21:38:00.0000000",
                },
                {},
            ),
        ):
            status, payload = runner.poll_job(
                status_url="https://api.fabric.microsoft.com/v1/workspaces/workspace-123/items/item-456/jobs/instances/job-789",
                token="token",
                max_wait_minutes=1,
                poll_interval_seconds=30,
                status_callback=observed_entries.append,
            )

        self.assertEqual(status, "Cancelled")
        self.assertEqual(payload["status"], "Cancelled")
        self.assertEqual(len(observed_entries), 1)
        self.assertEqual(observed_entries[0]["status"], "Cancelled")

    def test_main_emits_json_for_unexpected_exception(self) -> None:
        execution_context = {
            "BranchName": "main",
            "GitFolderName": "dev",
            "GitFolderPath": "C:\\repo\\dev",
            "HasOverrides": False,
            "OverrideStatusMessage": "Using base workspace values (no feature overrides active)",
            "Variables": {
                "metadata_workspace_id": "workspace-123",
                "spark_compute_workspace_id": "workspace-123",
                "notebook_id_batch_processing": "notebook-123",
                "metadata_warehouse_endpoint": "warehouse.fabric.microsoft.com",
                "logging_warehouse_endpoint": "warehouse.fabric.microsoft.com",
                "metadata_warehouse_name": "Metadata",
                "default_spark_environment_id": "env-123",
                "metadata_lakehouse_id": "lakehouse-123",
                "metadata_lakehouse_name": "metadata_files",
            },
        }
        stdout = io.StringIO()

        with patch.object(sys, "argv", ["run_pipeline.py", "--trigger-name", "Testing"]), \
             patch.object(runner, "resolve_run_context", return_value=(execution_context, None, "Testing")), \
             patch.object(runner, "load_fabric_token", side_effect=RuntimeError("boom")), \
             redirect_stdout(stdout):
            exit_code = runner.main()

        payload = json.loads(stdout.getvalue())
        self.assertEqual(exit_code, 1)
        self.assertEqual(payload["executionStatus"], "FailedToStart")
        self.assertEqual(payload["errorType"], "RuntimeError")
        self.assertIn("Unexpected error: boom", payload["errorMessage"])
        self.assertIn("RuntimeError: boom", payload["stackTrace"])

    def test_main_fails_when_status_url_cannot_be_reached_after_submit(self) -> None:
        execution_context = {
            "BranchName": "main",
            "GitFolderName": "dev",
            "GitFolderPath": "C:\\repo\\dev",
            "HasOverrides": False,
            "OverrideStatusMessage": "Using base workspace values (no feature overrides active)",
            "Variables": {
                "metadata_workspace_id": "workspace-123",
                "spark_compute_workspace_id": "workspace-123",
                "notebook_id_batch_processing": "notebook-123",
                "metadata_warehouse_endpoint": "warehouse.fabric.microsoft.com",
                "logging_warehouse_endpoint": "warehouse.fabric.microsoft.com",
                "metadata_warehouse_name": "Metadata",
                "default_spark_environment_id": "env-123",
                "metadata_lakehouse_id": "lakehouse-123",
                "metadata_lakehouse_name": "metadata_files",
            },
        }
        stdout = io.StringIO()
        request_side_effects = [
            (202, {}, {"Location": "https://api.fabric.microsoft.com/v1/workspaces/workspace-123/items/item-456/jobs/instances/job-789"}),
            runner.FabricAgentError("Fabric API request failed for GET https://api.fabric.microsoft.com/v1/workspaces/workspace-123/items/item-456/jobs/instances/job-789: unreachable"),
        ]

        with patch.object(sys, "argv", ["run_pipeline.py", "--trigger-name", "Testing"]), \
             patch.object(runner, "resolve_run_context", return_value=(execution_context, None, "Testing")), \
             patch.object(runner, "load_fabric_token", return_value="token"), \
             patch.object(runner, "discover_pipeline_id", return_value="item-456"), \
             patch.object(runner, "request_json", side_effect=request_side_effects), \
             redirect_stdout(stdout):
            exit_code = runner.main()

        payload = json.loads(stdout.getvalue())
        self.assertEqual(exit_code, 1)
        self.assertEqual(payload["executionStatus"], "Failed")
        self.assertEqual(payload["jobInstanceId"], "job-789")
        self.assertEqual(payload["latestObservedStatus"], "Submitted")
        self.assertIn("unreachable", payload["errorMessage"])


if __name__ == "__main__":
    unittest.main()