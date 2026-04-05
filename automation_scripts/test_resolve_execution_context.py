from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SCRIPT_PATH = Path(__file__).with_name("resolve_execution_context.py")


class ResolveExecutionContextTests(unittest.TestCase):
    def write_variable_library(self, repo_root: Path) -> None:
        vl_path = repo_root / "dev" / "VL_Workspace_Variables.VariableLibrary"
        vl_path.mkdir(parents=True, exist_ok=True)
        (vl_path / "variables.json").write_text(
            json.dumps(
                {
                    "variables": [
                        {"name": "metadata_workspace_id", "value": "workspace-123"},
                        {"name": "metadata_warehouse_endpoint", "value": "endpoint.fabric.microsoft.com"},
                    ]
                }
            ),
            encoding="utf-8",
        )
        (vl_path / "settings.json").write_text(json.dumps({"valueSetsOrder": ["FeatureWorkspaceConfig"]}), encoding="utf-8")
        value_sets = vl_path / "valueSets"
        value_sets.mkdir(exist_ok=True)
        (value_sets / "FeatureWorkspaceConfig.json").write_text(json.dumps({"variableOverrides": []}), encoding="utf-8")

    def test_resolves_context_for_git_folder(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            repo_root = Path(temp_dir)
            self.write_variable_library(repo_root)

            result = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT_PATH),
                    "--source-directory",
                    str(repo_root),
                    "--git-folder-name",
                    "dev",
                    "--required-variable",
                    "metadata_workspace_id",
                    "--required-variable",
                    "metadata_warehouse_endpoint",
                ],
                capture_output=True,
                text=True,
                check=False,
            )

            self.assertEqual(result.returncode, 0, result.stderr)
            payload = json.loads(result.stdout)
            self.assertEqual(payload["GitFolderName"], "dev")
            self.assertEqual(payload["Variables"]["metadata_workspace_id"], "workspace-123")
            self.assertEqual(payload["Variables"]["metadata_warehouse_endpoint"], "endpoint.fabric.microsoft.com")
            self.assertFalse(payload["HasOverrides"])
            self.assertIn("base workspace values", payload["OverrideStatusMessage"])


if __name__ == "__main__":
    unittest.main()
