# Repository guidance

## Collection modes

Use **Standard Collection** and **Cloud Collection** when referring to
OpenHound's collection modes. Standard Collection is the default and uses BHE
client jobs (`Job` in OpenHound). Cloud Collection uses the BHE collector job
queue (`CollectorJob` in OpenHound). Use explicit names for Cloud Collection
client methods, such as `claim_cloud_collector_job`.

Public Cloud Collection queue URLs must use `/api/v2/collie-job-queue`. The
`collie` spelling avoids ad blockers that may block URLs containing `collector`.

## BloodHound API contracts

When adding or changing a BloodHound or BloodHound Enterprise (BHE) API endpoint,
verify its path, HTTP method, parameters, request body, and response against the
applicable API contract. Refer to the [BloodHound repository](https://github.com/SpecterOps/BloodHound)
and [BloodHound Enterprise repository](https://github.com/SpecterOps/bloodhound-enterprise)
for their contracts and implementation details. If an endpoint is being
developed concurrently and is not yet in the published contract, check the
relevant repository's implementation or mock for the agreed behavior and
coordinate any contract changes with that work. Update existing OpenHound API
specifications or endpoint documentation when present; do not invent a new
specification if the repository has none.

## Extension version updates

When updating pinned `openhound-*` collector versions:

- Compare `extension/schema.json` (version and contents) between the old and new
  collector releases.
- If the schema changed, verify that the matching Enterprise schema in
  `SpecterOps/bhe-extensions` includes those changes and has been published.
  Its source is `extensions/<name>/enterprise-schema/bhe-<name>-schema.json`.
- Flag any required `*_EXTENSION_VERSION` updates in both BHE files:
  - `dockerfiles/bhe-deployment.Dockerfile`
  - `tools/docker-compose/api.Dockerfile`

BHE pins must match the published Enterprise artifact's `schema.version`, not
the Python collector version. Community and Enterprise schema versions may
differ; enrichment does not automatically increment the version.

These embedded schema pins are BHE-specific; no corresponding pin update is
needed in the `bhce` submodule. Standalone Community Edition users install the
matching Community schemas separately.
