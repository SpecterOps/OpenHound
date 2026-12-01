# Test organization

## Where a test belongs

- Classify by what the test proves. Use `tests/unit/<component>/` for behavior
  of one component with controlled collaborators. Use
  `tests/integration/<component>/` for behavior that depends on components or
  boundaries working together. A test HTTP app or stub external service can
  still exercise a real integration.
- Add the test to the closest suite that covers the same behavior at the same
  level. Some existing suites still live directly under `tests/`; follow their
  layout when adding related cases. When a new suite is needed, group it under
  the component whose behavior is under test. Create a subdirectory only when
  it helps readers find related tests.

## Writing tests

- Test one behavior per case, with as many assertions as it needs. Keep a
  sequence together when order or recovery is the guarantee. Name tests,
  parameters, and checkpoints so a failure identifies what broke.
- Scope fixtures to their consumers and share code through fixtures or helper
  modules rather than importing from another test module. Keep reusable sample
  data in `tests/test_data/`; isolate mutable files and external resources per
  test, and verify cleanup when it is part of the behavior.
- Test OpenHound's extension contract with synthetic models or the existing
  Faker collector. Use real processes or sockets when their behavior is what
  the test needs to verify.

## Running tests

Run the relevant test file, directory, or exact pytest node first. CI installs
Helm and runs `.venv/bin/pytest tests/ -v -ra --durations=10` once.
