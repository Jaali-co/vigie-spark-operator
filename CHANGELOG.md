# Changelog — vigie-spark-operator

Format inspired by [Keep a Changelog](https://keepachangelog.com/).
Semantic versioning.

## [0.1.2] — 2026-09-05

### Added
- AF2 / AF3 compatibility layer (`compat.BaseOperator` / `Variable`):
  Airflow 3 → `airflow.sdk`, Airflow 2 → `airflow.models`.
- Open-source defaults: `managed_by` optional (use `managed_by="vigie"` for Vigie).
- `inject_airflow_labels` to toggle `dag_id` / `task_id` / `run_id`.

### Changed
- Lazy top-level import of `SparkK8sOperator` (package import without Airflow installed).
- Docs: positioned as general Spark K8s operator, Vigie labels optional.
- README: requirements table, main parameters, cluster prerequisites, dev install.
- Added `requirements-dev.txt`.

## [0.1.1] — 2026-09-05

### Added
- Configurable security context: `run_as_user`, `fs_group`, `allow_privilege_escalation`
  (defaults `0` / `0` / `False`) plus optional `driver_*` / `executor_*` overrides.

### Changed
- Package author: HEMA Tiemoko Thierry.

## [0.1.0] — 2026-09-05

### Added
- Package `vigie_spark_operator` with versioned `SparkK8sOperator`.
- Auto-injects labels `dag_id` / `task_id` / `run_id` on metadata, driver **and**
  executor (`managed-by` optional from 0.1.2; use `managed_by="vigie"` for Vigie).
- `dry_run=True`: validates manifest, logs requested resources, exits 0 without submit.
- K8s retry with exponential backoff on `429` / `503`.
- Graceful shutdown near job timeout (delete SparkApplication, then force-kill pods).
- Models `PvcConfig` / `EmptyDirConfig`.
- Published on PyPI (`pip install vigie-spark-operator`).

### Notes
- Hard dependency: `kubernetes`. Airflow is provided by the runtime (optional extra `[airflow]`).
- Canonical import: `from vigie_spark_operator import SparkK8sOperator`.
