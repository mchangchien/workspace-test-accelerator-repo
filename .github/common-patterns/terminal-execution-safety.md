# Terminal Execution Safety

Use this shared reference for prompts that execute PowerShell, SQL, or Fabric operations in the terminal.

## Core Rules

1. Always use `isBackground: false` for investigation and deployment commands unless the workflow explicitly requires a long-running background process.
2. Use an explicit timeout. Do not use `timeout: 0`.
3. For long-running foreground workflows, the tool timeout must exceed the script's own wait budget. Do not set a terminal timeout that is shorter than the command's expected completion window.
4. Never use a 5-minute timeout for Fabric pipeline or notebook run workflows that poll for completion. A short tool timeout truncates the local watcher and makes an in-progress Fabric run look like the local command stopped.
5. Do not treat `120000` as a general default for deployment, workspace sync, or metadata deployment workflows. Two minutes is only appropriate for short commands.
6. If output appears stuck, wait rather than re-running the command.
7. Append `2>&1` when invoking `.ps1` scripts so PowerShell errors are visible.
8. For one-shot Python CLIs, run the real command directly instead of adding a warmup or verification call.

## Long-Running Foreground Rule

When a workflow intentionally waits for a remote Fabric job to finish in the foreground, size the terminal timeout from the workflow's own wait settings instead of guessing.

1. If the script has a `--max-wait-minutes` or equivalent argument, the terminal timeout must be longer than that budget.
2. Include headroom for startup, polling, and final result emission.
3. For `automation_scripts/run_pipeline.py` with the default `--max-wait-minutes 60`, use at least `timeout: 3900000`.
4. If the workflow explicitly lowers `--max-wait-minutes`, recompute the terminal timeout so it still exceeds the script wait budget.

## Deployment Timeout Rule

For commit, workspace sync, and metadata deployment flows, choose a generous timeout based on expected change volume.

1. Do not default to `120000` for `automation_scripts/commit_pipeline.py`.
2. Use at least `timeout: 300000` for normal `/fdp-04-commit` runs.
3. Increase the timeout further when many workspace items, notebook changes, or metadata files may be deployed.

## Connection and Session Rules

1. Acquire tokens or bootstrap connection state once per conversation when the workflow is session-based.
2. Keep bootstrap and the first real query in the same terminal call when session variables must persist.
3. Reuse the same terminal session for follow-up commands.
4. Do not add verification commands just to confirm variables exist; run the real command.

## Output Rules

1. Keep execution and output formatting in the same terminal call.
2. If bootstrap noise makes formatted output unreliable, prefer explicit `Write-Host` output.
3. For large text fields, output individual fields instead of relying on `Format-Table` or `Format-List`.

## Budget Rule

If a workflow is spending multiple terminal calls on setup, verification, or re-display, consolidate. Repeated round-trips are usually a workflow design problem, not a user requirement.