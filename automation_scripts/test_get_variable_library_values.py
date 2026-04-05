from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SCRIPT_PATH = Path(__file__).with_name("get_variable_library_values.py")


class GetVariableLibraryValuesTests(unittest.TestCase):
    def run_cli(self, repo_root: Path, git_folder_name: str, *required_variables: str) -> subprocess.CompletedProcess[str]:
        command = [
            sys.executable,
            str(SCRIPT_PATH),
            "--source-directory",
            str(repo_root),
            "--git-folder-name",
            git_folder_name,
        ]
        for variable_name in required_variables:
            command.extend(["--required-variable", variable_name])
        return subprocess.run(command, capture_output=True, text=True, check=False)

    def write_variables_file(self, path: Path, variables: list[dict[str, str]]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({"variables": variables}), encoding="utf-8")

    def test_reads_top_level_variable_library(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            repo_root = Path(temp_dir)
            self.write_variables_file(
                repo_root / "dev" / "VL_Workspace_Variables.VariableLibrary" / "variables.json",
                [
                    {"name": "metadata_workspace_id", "value": "workspace-123"},
                    {"name": "metadata_warehouse_id", "value": "warehouse-456"},
                ],
            )

            result = self.run_cli(repo_root, "dev", "metadata_workspace_id", "metadata_warehouse_id")

            self.assertEqual(result.returncode, 0, result.stderr)
            payload = json.loads(result.stdout)
            self.assertEqual(payload["variables"]["metadata_workspace_id"], "workspace-123")
            self.assertEqual(payload["variables"]["metadata_warehouse_id"], "warehouse-456")
            self.assertTrue(payload["variableLibraryPath"].endswith("variables.json"))

    def test_falls_back_to_recursive_search_within_git_folder(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            repo_root = Path(temp_dir)
            self.write_variables_file(
                repo_root / "dev" / "nested" / "VL_Workspace_Variables.VariableLibrary" / "variables.json",
                [{"name": "metadata_workspace_id", "value": "workspace-123"}],
            )

            result = self.run_cli(repo_root, "dev", "metadata_workspace_id")

            self.assertEqual(result.returncode, 0, result.stderr)
            payload = json.loads(result.stdout)
            self.assertEqual(payload["variables"]["metadata_workspace_id"], "workspace-123")

    def test_errors_when_required_variable_is_missing(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            repo_root = Path(temp_dir)
            self.write_variables_file(
                repo_root / "dev" / "VL_Workspace_Variables.VariableLibrary" / "variables.json",
                [{"name": "metadata_workspace_id", "value": "workspace-123"}],
            )

            result = self.run_cli(repo_root, "dev", "metadata_warehouse_id")

            self.assertEqual(result.returncode, 1)
            self.assertIn("metadata_warehouse_id", result.stderr)

    def test_errors_when_multiple_variable_libraries_exist_in_global_search(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            repo_root = Path(temp_dir)
            self.write_variables_file(
                repo_root / "devA" / "VL_Workspace_Variables.VariableLibrary" / "variables.json",
                [{"name": "metadata_workspace_id", "value": "workspace-123"}],
            )
            self.write_variables_file(
                repo_root / "devB" / "VL_Workspace_Variables.VariableLibrary" / "variables.json",
                [{"name": "metadata_workspace_id", "value": "workspace-456"}],
            )

            result = self.run_cli(repo_root, "missing", "metadata_workspace_id")

            self.assertEqual(result.returncode, 1)
            self.assertIn("Multiple Variable Libraries found", result.stderr)


if __name__ == "__main__":
    unittest.main()
