# Cloud Collection heartbeats

Cloud Collection renews a started job every 300 seconds, measured from the
previous heartbeat attempt's start. Temporary heartbeat failures retry after
30 seconds. The handler keeps renewing during collection, normal worker exit,
staged uploads, and graceful scheduler shutdown.

The BHE client owns request signing. The Cloud Collection handler authorizes
credential refresh and replay after checking a due heartbeat. A heartbeat 404
stops delivery without another upload, credential refresh, or `/end`. An
inconclusive due check defers delivery rather than authorizing a replay.
Acknowledged files are not sent again.

Uploads run one file attempt at a time in a spawned subprocess. This keeps
signing and slow socket I/O cancellable. Credential refresh also runs in a
supervised subprocess, with a 120-second total limit. The scheduler retains
SIGINT handling throughout subprocess startup and shutdown.

`/end` stays synchronous, with a 10-second connect and 120-second read timeout.
Every attempt, including an authenticated replay, checks for a due heartbeat.
Heartbeats never overlap an in-flight `/end`.

## Worker supervision

The shared worker still uses its existing spawned, one-job process pool and
collection/storage pipeline. Cloud jobs additionally register their process
group before collection and their staging path before creating graph files.
The scheduler checks actual worker exit, not only the executor's future: a
forked DLT child can inherit the pipe that the executor uses to detect death.

On claim loss or abrupt death, stop the job's process group and wait for its
children before deleting staged graph files or releasing the slot. Teardown
failure retains local ownership and blocks further requests for a lost claim.
A crashed worker's failure can be reported to BHE, but it is not heartbeated
while reporting retries. Saved-run raw data, lookup data, and metadata remain
available; Standard Collection is unchanged.

The supported Linux container runs the scheduler as PID 1, so it can reap
adopted DLT children. CI includes real process tests in that configuration,
including `spawn`, an explicit `fork` regression fixture, partial result writes,
and claim loss. Do not infer live deployment settings from a fixture alone.

## Expiry release gate

Keep BHE claim expiry disabled until all of these pass on the rollout build:

1. Against BHE 9.11.0, record `claim_expires_at` immediately before and after a
   successful heartbeat on a running AWS job, **both before its first ingest**.
   Confirm that the timestamp advances. Ingest renews the lease too, so a
   post-ingest observation cannot establish that heartbeats work.
2. On Linux with the deployment's effective Python/DLT settings, kill the
   collection worker. Confirm that renewal stops and all surviving children
   and staged-file handles close before cleanup or another job.
3. Lose the claim during collection and a blocked upload. Confirm no refresh,
   replay, or `/end` follows a heartbeat 404, including either ordering of a
   simultaneous upload 401. Exercise scheduler SIGINT during upload startup.
4. In an isolated local BHE with expiry enabled, verify both a non-heartbeating
   claim's expiry/requeue and a heartbeating job's survival past its original
   deadline and an actual sweeper tick. Finish with successful ingest and `/end`.

Local emulated AWS collection and synthetic fault injection are distinct from
validation of a live stage/customer deployment. Do not enable expiry in a
deployment solely because local tests passed.

### Faster local expiry checks

In a disposable test environment, a test-harness override of the heartbeat to
5 seconds and a job-type lease of 30 seconds exercise renewal and expiry without
waiting five minutes. Negative controls can use a 10-second lease. BHE's sweeper
still runs on its own cadence, so allow another sweep interval before expecting
expiry or requeue.

Keep these overrides out of production configuration and retain an unscaled
300-second, pre-first-ingest renewal observation with expiry disabled. Report
accelerated expiry tests separately from verification of the production cadence.
