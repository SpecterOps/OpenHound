# Test organization

- Use `tests/unit/clients/` for request construction, model parsing, and
  timeout or retry policy with controlled dependencies. Use
  `tests/unit/scheduler/` for isolated scheduler and worker decisions.
- Use `tests/integration/clients/` for clients talking to the test HTTP app.
  Use `tests/integration/scheduler/` for Standard and cross-mode flows, and
  its `cloud/` directory for Cloud-specific flows. A stub external BHE service
  still allows an integration test of scheduler, worker, and delivery together.
- Keep one behavior per test. Keep a sequence together when the order or
  recovery is the guarantee. Give parameterized cases and intermediate
  checkpoints names that identify the failure.
- Keep fixtures at the narrowest scope shared by their consumers. Put shared
  code in fixture or helper modules, not in imports from other test modules.
  Keep reusable sample data in `tests/test_data/`.
- Test OpenHound's extension contract with synthetic models or the existing
  Faker collector. For tests of real upload cancellation or signals, use
  `mock_delivery=False`, keep process/socket cleanup checks, and use
  importable worker targets. Keep the in-process HTTP app in the parent process.

## Running tests

CI installs Helm and runs `.venv/bin/pytest tests/ -v -ra --durations=10` once.
Run `tests/unit/` or `tests/integration/` independently when narrowing a failure.
For a local smoke check of Standard direct ingest and Cloud handoff and delivery:

```sh
.venv/bin/pytest -v \
  tests/integration/scheduler/test_standard_jobs.py::test_standard_collection_ingests_directly_before_reporting_completion \
  'tests/integration/scheduler/cloud/test_claims.py::test_cloud_poll_starts_claim_before_submitting_its_worker[uuid-associations]' \
  'tests/integration/scheduler/cloud/test_delivery.py::test_cloud_collection_stages_then_uploads_before_job_end[ephemeral]'
```

The smoke selection uses the existing integration cases. Live BHE rollout
gates are separate.
