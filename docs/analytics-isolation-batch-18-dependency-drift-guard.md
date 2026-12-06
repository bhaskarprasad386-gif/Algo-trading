# Analytics isolation Batch 18 — dependency-resolution regression guard

Date: 2026-12-05

## Finding

The PR's Batch 17 fix constrains `opentelemetry-api` to `>=1.44,<1.46` because the combined merge-result CI resolved 1.46.0 alongside FastAPI 0.165.1 and failed an existing application integration test: FastAPI telemetry invoked `get_logger()` with an incompatible signature. A prior passing merge-result resolved 1.45.3.

A requirements constraint is necessary, but a later edit or resolver change could silently remove or bypass it. The backend test suite now includes a runtime-resolution guard.

## Implementation

- Added `backend/tests/test_telemetry_dependency_compatibility.py`.
- The test reads the installed distribution version from package metadata after CI dependency installation.
- It requires the resolved release to remain in the observed compatible range: `>=1.44,<1.46`.
- It fails with the resolved version in the assertion message, making an incompatible dependency resolution diagnosable from CI output.
- The test uses only the Python standard library and does not change runtime application behavior, FastAPI initialization, telemetry setup, or dependency installation.

## Verification boundary

- Commit: `90a77efa846711c0750d5c1a50ee4fe170922364`.
- The test has been committed but has not been executed in this GitHub-only editing session.
- The exact-head Backend Tests workflow must execute it. The currently observed backend job was still running on the previous head `31d5d860614413b9188a921df49d41673f7fd0f4`; it does not validate this commit.
- This guard verifies dependency resolution only. It does not replace the full application integration test or establish compatibility for future FastAPI upgrades.

## Safety boundary

No analytics producer wiring, Shared Runner integration, broker socket ownership, scanner formulas/thresholds/cadence, live trading, or Box Spread behavior is changed. No rebase, merge, VPS deployment, service restart, or service activation is performed.
