## Cloud Collection beta examples

This is a SpecterOps operator reference. Cloud Collection is a private beta
available only to enrolled BloodHound Enterprise (BHE) customers. SpecterOps
hosts and operates these deployments and enables Cloud Collection with
`OPENHOUND__MANAGED=true`. For self-hosted deployments, use
[Standard Collection](../).

Use [job-params.jsonc](job-params.jsonc) as a BHE `params` example specifically for
the OpenHound AWS extension. Set
`member_role_source` based on which identity the member roles trust:

- **Strategy A — `source`:** use the management role for organization survey and
  management-account collection, and assume member roles directly from the
  starting key identity.
- **Strategy B — `management`:** assume the management role for organization
  survey and management-account collection, then assume member roles through
  that management identity.

**Remove the comments before using the contents as the job's `params`
object in BHE.** The example uses JSONC; BHE requires strict JSON.
It contains only params, not a complete enqueue request. Replace
the placeholder account ID and role names; the named IAM roles, permissions and
trust relationships must already exist. Both strategies use a management-role hop.

Keep raw credentials out of this document. OpenHound obtains the access key ID
from the claimed BHE job, retrieves the secret access key from Secrets Manager,
and supplies the pair through the worker environment.

OpenHound delivers these settings through DLT; OH-AWS defines and validates them
and handles authentication, organization survey, and collection. This JSON-only
beta does not support customer-provided AWS files on the collector host.

**The example may become outdated as OH-AWS changes.** Check the
[AWS authentication documentation](https://github.com/SpecterOps/openhound-aws/blob/main/docs/authentication.md)
for the deployed extension version.

### Scheduler lifecycle Events

For Cloud Collection Pods, inject these environment variables using Downward API
`fieldRef` entries.

| Environment variable | Field |
| --- | --- |
| `OPENHOUND_POD_NAME` | `metadata.name` |
| `OPENHOUND_POD_NAMESPACE` | `metadata.namespace` |
| `OPENHOUND_POD_UID` | `metadata.uid` |

Mount the Kubernetes API service-account token and CA at the standard
`/var/run/secrets/kubernetes.io/serviceaccount` location. Bind a Role in the
Pod's namespace to its service account with API group `events.k8s.io`, resource
`events`, and verb `create`. Publication starts when Pod identity and the
in-cluster API address are available.

Events use `events.k8s.io/v1` and refer to the scheduler Pod by UID. The
`reportingController` is `openhound.specterops.io/scheduler` and the
`reportingInstance` matches the `instance_id` from `GET /status`. Collection
Events have `openhound.specterops.io/job-id` and `openhound.specterops.io/extension`
annotations. `SchedulerDraining` includes the job ID when one is active.

With the Operator offline, run a test collection and inspect the Events through
`kubectl get events.events.k8s.io -n <namespace> -o yaml`. Verify
`SchedulerReady`, `CollectionStarted`, and `CollectionSucceeded` and confirm the
job outcome in BHE. Repeat with Event creation denied and check that the job
still completes. Use Pod status and `GET /status` to recover current state after
missed or reordered Events.

### Automated kind smoke test

From the repository root, with Python 3, kind, kubectl, and a working Docker
or Podman installation, run:

```sh
python3 tests/kind/run_lifecycle_events.py
```

The script uses Docker when available, then falls back to Podman. If both are
available, set `KIND_EXPERIMENTAL_PROVIDER=podman` or
`KIND_EXPERIMENTAL_PROVIDER=docker` to select one explicitly.

The script builds the checkout's scheduler image and creates a uniquely named
cluster with a temporary kubeconfig. It uses local BHE and Secrets Manager
fixtures and a deterministic collector in the real worker subprocess. It
checks all six Events against the Kubernetes API, then checks that a job can
finish after Event creation permission is revoked. It prints cluster Events
and scheduler logs on assertion failures and deletes the cluster on exit.
