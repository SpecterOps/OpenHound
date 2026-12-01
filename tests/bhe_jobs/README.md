# BHE job tests

These suites exercise the client boundary and scheduler/worker handoffs, using
one behavior per test (not one assertion per test).

| Module | Responsibility | Cases |
| --- | --- | ---: |
| `test_bhe_client_contracts.py` | Non-ingest requests, parsing, authentication, artifact policy | 52 |
| `test_service_modes.py` | Mode routing/isolation, shared worker, ID guards, version logging | 14 |
| `test_standard_jobs.py` | Standard discovery, execution, direct ingest, management, shutdown | 32 |
| `test_cloud_claims.py` | Authoritative claims, handoff, validation, preparation-failure recovery | 46 |
| `test_cloud_credentials.py` | Credential/configuration handoff, raw AWS values, safe diagnostics | 134 |
| `test_cloud_heartbeats.py` | Renewal, cadence, retries, authentication, claim-loss cancellation | 9 |
| `test_cloud_delivery.py` | Staging, upload progress/replay, completion and worker-failure reporting | 51 |
| `test_cloud_shutdown.py` | Drain reconciliation, deadlines, retries, signals | 17 |

The original mixed suite had 139 functions / 353 cases. Separating start from
heartbeat in the two lifecycle contract tests adds two cases: **355 total**.
The blocked-upload and launch-failure splits redistribute cases without adding
executions. The 60-case AWS diagnostic matrix and eight `test_worker_failure_*`
cases are intentionally retained.

## Fixtures and helpers

`conftest.py` owns the function-scoped fake API and service fixtures. The HTTP
adapter translates raw bodies to `content=` and removes only the in-process
transport's unsupported timeout argument; client-boundary tests still assert
the original timeout values. It preserves headers, signed bytes, and sequencing.

`helpers.py` owns the clock, example documents and fresh JSON loaders, rooted at
`tests/test_data`. AWS-specific fixtures/constants stay in the credential suite.
Do not import from another test module.

Keep transitions, deadline crossings, request handlers, event gates, assertions
and cleanup observations in their tests. Real-upload tests require
`make_service(managed=True, mock_delivery=False)` and importable production or
stdlib process targets. Do not pass the FastAPI TestClient into spawned children.

Adjacent suites stay at `tests/`: `test_collector_job_ingest.py` owns stream
signing/rewinding; `test_managed_credentials.py`, `test_managed_configuration.py`
and `test_bhe_credentials.py` own their unit-level contracts. Scheduler startup,
status, dataflow and support-bundle units likewise remain separate.

## Running

From the repository root:

```sh
.venv/bin/pytest tests/ -v -ra --durations=10
.venv/bin/pytest tests/bhe_jobs/test_cloud_delivery.py -v -ra
.venv/bin/pytest 'tests/bhe_jobs/test_cloud_delivery.py::test_upload_401_deadline_is_checked_before_refresh[response-first-renewed]' -v
```

Quote parameterized node IDs in shells that expand brackets. The existing
focused scheduler/Cloud/Standard regression selection is:

```sh
.venv/bin/pytest tests/bhe_jobs/ tests/test_scheduler_status.py tests/test_scheduler_start.py tests/test_scheduler_dataflow.py tests/test_collector_job_ingest.py -v -ra
```

Bare `pytest` discovers `tests/`, matching CI. Install Helm to execute chart
tests; CI installs Helm before its single full-suite pytest invocation and
checks Helm lint separately.
