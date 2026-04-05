# Fast-Path Execution Policy

Use this shared reference when a prompt workflow prefers direct execution over exploratory research.

## Rules

- Use only the direct helper, resolver, or drill-in path for the chosen mode.
- If one key input is missing, ask for that smallest missing input with `vscode_askQuestions` and then continue on the direct path.
- Do not search the workspace, grep metadata files, or explore docs to infer values the user could answer directly.
- If the direct path fails after the required inputs are known, report the failure briefly and ask for the next smallest decision instead of falling back to broad repo exploration.
