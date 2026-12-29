# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Overview

Data Quality framework for the PagoPa CDP platform. Reads **Data Contract** YAML files (locally or from GitHub) whose quality rules are written directly as **SodaCL** in the `quality.specification` block and read as-is — `datacontract-cli` was removed (commit `863ab54`) and there is no conversion step. It then runs the Soda scan against a Spark DataFrame and writes structured results to two Iceberg tables (a granular results log and a failed-records detail table), optionally sending aggregate metrics only to Soda Cloud.

The deliverable is a wheel deployed to **CDE** (Cloudera Data Engineering) and invoked via `spark-submit`, typically orchestrated by Airflow.

## Common commands

Development happens inside the Dev Container (`.devcontainer/`), which installs the package editable. Inside the container:

```bash
make lint              # flake8 .
make run-dev           # generate mock data + run pipeline with ENV=dev (local contract)
make run-dev-github    # same, with ENV=dev-github (downloads contract from GitHub)
pytest                 # tests (testpaths = tests/)
pytest tests/unit/test_x.py::test_name   # single test
```

The `.env` file at repo root is loaded by the Makefile (`include .env; export`) and must define `GITHUB_TOKEN` (for `dev-github`/`prod`) and optionally `SODA_HOST`/`SODA_API_KEY`/`SODA_API_SECRET`. Without Soda Cloud credentials the scan still runs and logs locally.

Manual entrypoint invocation (used on CDE via `spark-submit launcher.py ...`):

```bash
ENV=dev python -m dq_framework.entrypoints.run_quality \
  --domain gpd --dl-layer silver \
  --contract-path src/data/.../dc-foo.yaml --repository owner/repo --ref main
```

`--domain` and `--dl-layer` are both **required**: together they name the output
tables (`{dl_layer}_dqf_{domain}_results` / `_failed_records`). Both are validated
as plain SQL identifiers (`^[a-z][a-z0-9_]*$`, lowercased) because they are
interpolated straight into the FQN and the `LOCATION` clause.

Note: the CI lint gate is `ruff check .` (`.github/workflows/dq_framework_ci.yml`); CI does **not** run pytest. The Makefile `make lint` target still calls `flake8`, which is *not* what CI enforces — lint with `ruff check .` to match CI.

`ruff` is **pinned** (`ruff==0.16.5`) in the workflow and its rule set is declared explicitly in `[tool.ruff.lint]`: `select = ["E", "W", "F", "I", "UP"]`, `ignore = ["UP045"]`, with `line-length = 120` under `[tool.ruff]`. Both the pin and the explicit `select` are deliberate: ruff's *default* rule set widens across releases, and an unpinned `pip install ruff` turned the gate red with no code change at all. Do not drop either. `UP045` is off as a style decision — `Optional[X]` is preferred over `X | None` in annotations — so expect both forms in the tree; `DTZ`, `BLE`, `G`, `PERF` and `SIM` are outside the perimeter on purpose (see the comment in `pyproject.toml` for the reason on each).

### CI/CD runners

Both workflows run on a **self-hosted CodeBuild runner**, not on `ubuntu-latest`: `runs-on` is the label `codebuild-pagopa-platform-data-quality-framework-runner-${{ github.run_id }}-${{ github.run_attempt }}` (project in AWS account `407424444552`, region `eu-south-1`; `run_id`/`run_attempt` are required so CodeBuild binds the ephemeral runner to the one job). Consequences when editing a workflow:

- **Never use `actions/setup-python`.** Its prebuilt interpreters are built for Ubuntu and fail on the runner's `amazonlinux-x86_64-standard` image. Use the image's `python3` and build an explicit `.venv` (`requires-python` is `>=3.10`, so there is nothing to pin). Ruff's default excludes cover `.venv`, so `ruff check .` ignores it.
- **No `sudo`** — the container already runs as root and `sudo` is not guaranteed in the image.
- **No Docker**: the project has `privilegedMode: false`, so container-based actions do not run. This is why `check_pr.yml` deliberately stays on `ubuntu-latest` — it uses container actions and its jobs only call the GitHub API, so a CodeBuild container would add cost for no gain.
- The runner project must stay **detached from any VPC**. It was once attached to the default VPC, which routes `0.0.0.0/0` to an Internet Gateway with no NAT; since CodeBuild VPC builds never get a public IP, every build died downloading the runner with `curl` exit 28.
- `dq_framework_cd.yml` is **`workflow_dispatch`-only**, gated by a `confirm` choice input (`yes`/`no`, quoted in YAML so they stay strings). A push no longer deploys to CDE.

## Architecture

**Source layout is `src/`-based** (`src/dq_framework/...`), despite the README's example tree showing `dq_framework/src/...` — trust the filesystem. Two `spark-submit` entrypoints are exposed via `[project.scripts]`:

- `run_quality` → `dq_framework.entrypoints.run_quality:main`
- `run_observability` → `dq_framework.entrypoints.run_observability:main` (in development)

### Environment-driven config

`dq_framework.common.config.load_config()` reads `ENV` (default `dev`) and returns a frozen `AppConfig` dataclass picked from a registry: `dev` (local contract + local data), `dev-github` (contract fetched from GitHub API), `prod`. Each is defined in its own file under `common/config/`. `AppConfig` controls: default `contract_path`/`repository`/`ref`, Soda host & `data_source`, `table_limit`, and the Iceberg results sink (`results_database`, `results_table_location`, `results_write_enabled`). The *names* of the two sink tables are not in `AppConfig`: they are composed at runtime as `{results_database}.{dl_layer}_dqf_{domain}_{results|failed_records}` from the required `--dl-layer`/`--domain` CLI flags. CLI flags override the env defaults; if `results_write_enabled=False` results are only logged.

### Quality pipeline flow (`quality/engine.py::run_pipeline`)

`run_pipeline` is a thin orchestrator: it only calls functions, the logic lives in the leaf modules below.

1. `contract_parser.parse_contract_file` — delegates I/O to `contract_reader.read_contract_doc` (local path or GitHub Contents API, base64-decoded, `GITHUB_TOKEN` from `common.secrets`), then extracts metadata, `dataset`, `table_name` and the normalized SodaCL. Returns a dict (no checks pre-extracted). **Never returns `None`**: an unreadable contract raises `ContractNotReadableError` and a contract with no usable `quality` block (missing/empty, `type != SodaCL`, missing `dataset`/`specification`) raises `ContractValidationError` (`quality/errors.py`). Both derive from `DQFrameworkError`, which `run_quality.main` catches to log a one-line error and `sys.exit(1)` — so `spark-submit` returns non-zero and CDE marks the run FAILED instead of a silent green run with zero checks.
2. `utils.incremental.apply_incremental_conditions` — if the SodaCL contains `${INCREMENTAL_CONDITIONS}`, resolves the watermark **per check** and substitutes it; otherwise a no-op. Priority: (a) `--watermark-from`, which wins over everything and applies the same value to every incremental check with no DB query at all; (b) a per-check lookup of `MAX(watermark_to)` on Iceberg, minus `incremental_lookback_minutes`; (c) `--watermark-bootstrap-from`, used **only** for the checks the lookup found nothing for. There is **no implicit epoch bootstrap**: if step (c) is reached and the flag is absent, it raises `ValueError` naming the specific check. The lookup reads the same `{dl_layer}_dqf_{domain}_results` table the writer targets, so two layers have independent watermarks.

   Before substituting, every incremental check without an explicit `identity` gets one from `_incremental_check_identity`: a uuid5 over data source, `checks for` header and the check body **with the placeholder still unresolved** (minus the keys Soda ignores for identity, plus `failed-query-fields`). Soda's own check identity hashes the resolved `filter`/`query`, so without this every run would look like a new check on Soda Cloud and the history would be lost. The identity changes only when the check definition changes (same semantics as massive checks); renaming a check does not change it. Massive checks are left untouched: their Soda hash is already stable across runs.

   Two details that are easy to get wrong. First, the lookup does *not* filter on `outcome = 'pass'`: it filters on the outcomes of `AppConfig.incremental_watermark_advance_policy`, whose default is `executed` → `('pass', 'warn', 'fail')`, so a check that ends in warn or fail **still advances** its watermark and that window is never re-examined. This is a customer requirement, not an oversight — `pass_only` → `('pass',)` is the other supported policy, and an unrecognized value raises `ValueError` rather than degrading to a default. Second, a **missing results table is not an error**: `TABLE_OR_VIEW_NOT_FOUND` is logged as a warning and returns `None`, so the run falls through to `--watermark-bootstrap-from` (this is what happens on a first run for a new domain/layer, or right after a rename). `RuntimeError` is reserved for lookups that fail for *any other* reason — permissions, incompatible schema, unreachable catalog — where there is deliberately no fallback, so a real failure cannot turn into a silent full reprocess.
3. `contract_parser.extract_and_clean_failed_queries` — pulls the deferred `failed query fields` out of the SodaCL **after** watermark substitution (so the saved query has resolved timestamps). The detail query is built by replacing the leading `SELECT COUNT(*)` with those fields (`COUNT_QUERY_RE`, shared with `result_writer`), so a complex query (CTE, comparison of totals) must be wrapped as `SELECT COUNT(*) FROM ( ... ) AS sub`. A query that does not start that way is deliberately **not** fatal: an error naming the check is logged and the check still runs, only without record detail and with `row_count_failed` NULL.
4. `init_spark(app_name=...)` — `SparkSession` with `enableHiveSupport()`, app name derived from the contract (`gpd_quality_<table_name>`).
5. `soda_executor.run_dataframe_soda_scan` — loads the table (and xref) via `_load_view`, injects a `MemorySampler` (failed rows captured on-prem; Soda Cloud `samples_limit` forced to 0 so no record samples are uploaded), runs the scan. The Soda Cloud channel is gated by `soda_cloud_enabled` (from `--soda-cloud-enabled`, default `False`): when false the `soda-creds` secrets are **not read at all** and no `soda_cloud` config block is added, so the scan stays entirely on-prem. The two Iceberg tables are written either way — the flag only governs the cloud channel. The default is `False` on purpose: publishing outside the on-prem perimeter is opt-in, never inherited from a default. The same `False` default is repeated on `run_pipeline` and on `run_dataframe_soda_scan`, so no entry point can turn the channel on implicitly. Consequence: a DAG rendered before the flag existed does **not** pass it and therefore stops publishing to Soda Cloud once the wheel is updated — re-render and re-deploy it (with `soda_cloud_enabled: true` in its config JSON) to keep the uploads. On Soda Cloud the dataset is published under the contract's full name (`pagopa.silver_touchpoints`), not the temp view's (`silver_touchpoints`): `_publish_full_dataset_name` wraps `SodaCloud.build_scan_results` on the instance and rewrites only the `table` field of the cloud payload. The full name cannot go in the `checks for` header because Soda's `spark_df` source does not quote table names, so `FROM pagopa.silver_touchpoints` would read the catalog table and bypass the temp view (and `table_limit`). SQL, `scan.get_scan_results()` and the Iceberg `dataset` column all keep the view name.
6. `result_writer.process_scan_results` — flattens Soda outcomes into rows matching `RESULTS_SCHEMA` (`run_id`, Airflow context, dataset, check metadata, measured values, row counts, watermark columns). `dag_id` is `NOT NULL`; falls back to `manual:{env}`.
7. `result_writer.write_results_to_iceberg` — `CREATE TABLE IF NOT EXISTS` on `{dl_layer}_dqf_{domain}_results` (Iceberg, partitioned by `execution_date`, merge-on-read) then `df.writeTo(fqn).append()`. Skipped when `results_write_enabled=False`. When `results_table_location` is set, the `dl_layer` prefix must appear in the directory name too, otherwise two layers would share one warehouse directory.
8. `result_writer.run_manual_failed_queries` + `process_and_write_failed_records` — re-run the deferred failed-row queries and persist the offending records to the `{dl_layer}_dqf_{domain}_failed_records` Iceberg table. The primary keys come from the `--primary-keys` CLI flag (surrogate `dl_id` if absent).
9. `observability.blob_export.export_to_blob` — only when `--ext-storage-export-results-enabled=true` (default `False`). Superset runs on Azure and cannot query Cloudera, so the run re-reads from Iceberg the **full history** of the datasets it just checked (`dataset` values of this run's rows), serializes it to Parquet on the driver (`collect` + pyarrow, explicit Spark→Arrow type map) and PUTs one blob per dataset: `{container}/results/dl_layer={dl_layer}/domain={domain}/{dataset}.parquet`. Overwriting the full history (not appending the last run) keeps the blob idempotent under retries and in sync with retention deletes. Upload is stdlib `urllib` + SAS token (secret `<AppConfig.ext_storage_credential>`/`sas_token`, env `DQF_BLOB_SAS_TOKEN`, read only when the flag is on), with retries only on 5xx/429/network errors. Target account and credential name are per env (`AppConfig.ext_storage_account`, `AppConfig.ext_storage_credential`; either one `None` → export skipped with an error log) and must be changed together; `scripts/deploy.sh` reads the credential name from there to mount it in the job. `failed_records` (real record values, PII) is exported only with the separate `--ext-storage-export-failed-records-enabled=true`. **It never raises**: errors are logged and the run stays green, on purpose — failing would make the Airflow retry re-run the whole pipeline and append the results to Iceberg twice; the next run re-exports everything anyway.

Auxiliary modules live under `quality/utils/`: logging summaries in `utils/result_logging`, incremental watermark logic in `utils/incremental`. There is no Impala execution path.

### Tests

`tests/mock_data_setup.py` is the bootstrap script invoked by `make run-dev*`: it spins up a local Spark session, reads the configured Data Contract to derive the expected schema, and writes synthetic data conforming to it. `tests/fixtures/contracts/` and `tests/fixtures/data/` hold the sample contracts and CSVs. `tests/unit/` and `tests/integration/` are the test homes.

## Conventions

- Code, log messages, and docstrings are in **Italian** — match the existing style when extending.
- `pre-commit` runs `ggshield` (secret scanning, requires `GITGUARDIAN_API_KEY`) and the PagoPa Google-style Java hook.
- Dependencies in `pyproject.toml` are intentionally unpinned (`# TODO: pin all versions to match the exact CDE cluster environment`) — be careful when bumping `pyspark`/`soda-core-spark`.
