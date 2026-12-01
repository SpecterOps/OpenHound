# Cloud Collection heartbeats

Cloud Collection renews a started job every 300 seconds, measured from the
previous heartbeat attempt's start. Temporary heartbeat failures retry after
30 seconds. The handler keeps renewing during collection, staged uploads, and
graceful scheduler shutdown.

The BHE client owns request signing. The Cloud Collection handler authorizes
credential refresh and replay after checking a due heartbeat. A heartbeat 404
stops delivery without another upload, credential refresh, or `/end`. An
inconclusive due check defers delivery rather than authorizing a replay.
Acknowledged files are not sent again.

Uploads run one file attempt at a time in a spawned subprocess so signing and
slow socket I/O do not block heartbeats. Claim loss cancels and joins the upload
before closing its staged file. The scheduler retains SIGINT handling throughout
upload startup and shutdown. Credential retrieval keeps its existing synchronous
behavior; this change does not add a total credential-refresh deadline.

`/end` stays synchronous, with a 10-second connect and 120-second read timeout.
Every attempt, including an authenticated replay, checks for a due heartbeat.
Heartbeats never overlap an in-flight `/end`.

## Scope

Heartbeat and delivery policy belong to the Cloud Collection handler. On claim
loss it calls the existing collection worker's `abort()` API. Worker startup,
exit detection, process-pool behavior, descendant cleanup, and collection storage
are unchanged. A collection failure retains its heartbeat deadline and claim
confirmation state until `/end` succeeds or claim loss is handled, including
while failure reporting retries during graceful shutdown.

This change does not add worker process-tree supervision, require saved runs,
or provide recovery across OpenHound instances. Standard Collection is unchanged.

## Expiry release gate

Keep BHE claim expiry disabled until all of these pass on the rollout build:

1. Against BHE 9.11.0, record `claim_expires_at` immediately before and after a
   successful heartbeat on a running AWS job, **both before its first ingest**.
   Confirm that the timestamp advances. Ingest renews the lease too, so a
   post-ingest observation cannot establish that heartbeats work.
2. Lose the claim during collection and a blocked upload. Confirm no refresh,
   replay, or `/end` follows a heartbeat 404, including either ordering of a
   simultaneous upload 401. Confirm the existing worker cancellation API is
   invoked. Exercise scheduler SIGINT during upload startup.
3. In an isolated local BHE with expiry enabled, verify both a non-heartbeating
   claim's expiry/requeue and a heartbeating job's survival past its original
   deadline and an actual sweeper tick. Finish with successful ingest and `/end`.

Local emulated AWS collection is distinct from validation of a live
stage/customer deployment. Validate the deployment's worker and instance
termination behavior separately before enabling expiry there.

### Faster local expiry checks

In a disposable test environment, a test-harness override of the heartbeat to
5 seconds and a job-type lease of 30 seconds exercise renewal and expiry without
waiting five minutes. Negative controls can use a 10-second lease. BHE's sweeper
still runs on its own cadence, so allow another sweep interval before expecting
expiry or requeue.

Keep these overrides out of production configuration and retain an unscaled
300-second, pre-first-ingest renewal observation with expiry disabled. Report
accelerated expiry tests separately from verification of the production cadence.
