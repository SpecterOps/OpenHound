"""Run the Cloud Collection lifecycle Event smoke test in a disposable kind cluster."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from uuid import uuid4

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
IMAGE = "docker.io/library/openhound:kind-lifecycle"
PROVIDER = "KIND_EXPERIMENTAL_PROVIDER"
CONTROLLER = "openhound.specterops.io/scheduler"
ANNOTATION = "openhound.specterops.io/job-id"
FIXTURE_REQUEST = """
import sys
from urllib.request import Request, urlopen
path, method, body = sys.argv[1:]
request = Request("http://127.0.0.1:8080" + path, data=body.encode() if body else None,
                  method=method, headers={"Content-Type": "application/json"})
with urlopen(request, timeout=5) as response:
    print(response.read().decode())
"""


def run(*args, capture=False, check=True, env=None):
    result = subprocess.run(
        args,
        cwd=REPO,
        env=env,
        text=True,
        stdout=subprocess.PIPE if capture else None,
        check=check,
        timeout=600,
    )
    return result.stdout


def run_kind(*args, env, check=True):
    # kind's native progress messages contain decorative Unicode symbols.
    command = ("kind", *args)
    result = subprocess.run(
        command,
        cwd=REPO,
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        check=False,
        timeout=600,
    )
    if result.returncode:
        diagnostics = result.stdout.encode("ascii", errors="ignore").decode().strip()
        if diagnostics:
            print(diagnostics, file=sys.stderr, flush=True)
        if check:
            result.check_returncode()


def wait_for(description, poll, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if result := poll():
            return result
        time.sleep(0.5)
    raise TimeoutError(f"Timed out waiting for {description}")


def smoke_test(kubeconfig):
    def kube(*args, **kwargs):
        return run(
            "kubectl", "--kubeconfig", kubeconfig, "-n", "default", *args, **kwargs
        )

    def fixture(path, method="GET", body=None):
        return json.loads(
            kube(
                "exec",
                "deployment/fixture",
                "--",
                "python",
                "-c",
                FIXTURE_REQUEST,
                path,
                method,
                json.dumps(body) if body is not None else "",
                capture=True,
            )
        )

    def submit(scenario):
        return fixture("/fixture", "POST", {"scenario": scenario})["id"]

    def expect_state(job_id, state):
        wait_for(
            f"job {job_id} to reach {state}",
            lambda: fixture(f"/fixture/{job_id}")["state"] == state,
        )

    def events():
        return json.loads(
            kube("get", "events.events.k8s.io", "-o", "json", capture=True)
        )["items"]

    def expect_event(reason, pod_uid, job_id=None, event_type="Normal"):
        target = f"Pod UID {pod_uid}"
        if job_id is not None:
            target += f", job {job_id}"
        print(f"  [WAIT] {reason} ({event_type}) for {target}", flush=True)

        def find():
            for event in events():
                annotations = event["metadata"].get("annotations", {})
                if (
                    event.get("reportingController") == CONTROLLER
                    and event["reason"] == reason
                    and event["regarding"]["uid"] == pod_uid
                    and annotations.get(ANNOTATION) == job_id
                ):
                    assert event["type"] == event_type, event
                    if reason.startswith("Collection"):
                        assert (
                            annotations["openhound.specterops.io/extension"]
                            == "kind-fixture"
                        )
                    return event
            return None

        event = wait_for(f"{reason} ({event_type}) for {target}", find)
        print(
            f"  [PASS] {reason} ({event_type}) on {event['regarding']['name']}",
            flush=True,
        )
        return event

    def scheduler_pod():
        kube("rollout", "status", "deployment/scheduler", "--timeout=90s")
        pods = json.loads(
            kube("get", "pod", "-l", "app=scheduler", "-o", "json", capture=True)
        )["items"]
        active = [pod for pod in pods if "deletionTimestamp" not in pod["metadata"]]
        assert len(active) == 1, active
        return active[0]["metadata"]["uid"]

    try:
        kube(
            "create",
            "configmap",
            "lifecycle-fixtures",
            f"--from-file={HERE / 'lifecycle_fixture.py'}",
            f"--from-file={HERE / 'lifecycle_scheduler.py'}",
        )
        kube("apply", "-f", str(HERE / "lifecycle_events.yaml"))
        kube("rollout", "status", "deployment/fixture", "--timeout=90s")
        pod_uid = scheduler_pod()
        print("\nScheduler startup", flush=True)
        ready = expect_event("SchedulerReady", pod_uid)

        print("\nSuccessful collection with no Operator", flush=True)
        successful = submit("success")
        started = expect_event("CollectionStarted", pod_uid, successful)
        assert ready["reportingInstance"] == started["reportingInstance"]
        expect_event("CollectionSucceeded", pod_uid, successful)
        expect_state(successful, "succeeded")

        print("\nTerminal collection failure", flush=True)
        failed = submit("failure")
        expect_event("CollectionFailed", pod_uid, failed, "Warning")
        expect_state(failed, "failed")

        print("\nCollection claim loss", flush=True)
        aborted = submit("abort")
        expect_event("CollectionStarted", pod_uid, aborted)
        fixture(f"/fixture/{aborted}/lose", "POST")
        expect_event("CollectionAborted", pod_uid, aborted, "Warning")
        expect_state(aborted, "claim-lost")

        print("\nScheduler scale-down with an active job", flush=True)
        draining = submit("drain")
        expect_event("CollectionStarted", pod_uid, draining)
        kube("scale", "deployment/scheduler", "--replicas=0")
        expect_event("SchedulerDraining", pod_uid, draining)
        fixture(f"/fixture/{draining}/release", "POST")
        expect_state(draining, "succeeded")
        kube("wait", "--for=delete", "pod", "-l", "app=scheduler", "--timeout=60s")

        print("\nCollection with Event creation denied", flush=True)
        kube("delete", "rolebinding", "scheduler-events")
        kube("scale", "deployment/scheduler", "--replicas=1")
        denied_uid = scheduler_pod()
        print(
            f"  [WAIT] Kubernetes to deny Event creation for Pod UID {denied_uid}",
            flush=True,
        )
        wait_for(
            "Kubernetes to reject Event creation",
            lambda: (
                "HTTP 403"
                in kube(
                    "logs",
                    "deployment/scheduler",
                    capture=True,
                )
            ),
        )
        print("  [PASS] Kubernetes rejected Event creation with HTTP 403", flush=True)
        denied = submit("success")
        print(
            f"  [WAIT] Job {denied} to succeed with Event creation denied", flush=True
        )
        expect_state(denied, "succeeded")
        assert not any(
            event.get("reportingController") == CONTROLLER
            and event["regarding"]["uid"] == denied_uid
            for event in events()
        ), "The scheduler created an Event after its permission was revoked"
        print(f"  [PASS] Job {denied} succeeded without publishing Events", flush=True)
    except Exception:
        kube("get", "pods", "-o", "wide", check=False)
        kube("get", "events.events.k8s.io", "-o", "yaml", check=False)
        for deployment in ("fixture", "scheduler"):
            kube("logs", f"deployment/{deployment}", "--tail=120", check=False)
        raise


def select_runtime():
    requested = os.environ.get(PROVIDER)
    supported = ("docker", "podman")
    if requested and requested not in supported:
        raise SystemExit(f"Set {PROVIDER} to docker or podman.")

    candidates = (requested,) if requested else supported
    unavailable = []
    for runtime in candidates:
        if shutil.which(runtime) is None:
            unavailable.append(f"{runtime} is not installed")
            continue
        try:
            info = subprocess.run(
                [runtime, "info"],
                check=False,
                capture_output=True,
                text=True,
                timeout=10,
            )
        except subprocess.TimeoutExpired:
            unavailable.append(f"{runtime} info timed out")
            continue
        if info.returncode == 0:
            return runtime
        detail = info.stderr.strip()
        unavailable.append(
            f"{runtime} is unavailable" + (f": {detail}" if detail else "")
        )

    raise SystemExit("No usable container runtime. " + "; ".join(unavailable))


def main():
    missing = [tool for tool in ("kind", "kubectl") if shutil.which(tool) is None]
    if missing:
        raise SystemExit(f"Missing required tools: {', '.join(missing)}")
    runtime = select_runtime()
    kind_env = os.environ | {PROVIDER: runtime}
    print(f"Using {runtime} for the kind smoke test", flush=True)
    cluster = f"openhound-events-{uuid4().hex[:8]}"
    with tempfile.TemporaryDirectory(prefix=cluster) as directory:
        kubeconfig = str(Path(directory) / "kubeconfig")
        run(
            runtime,
            "build",
            "--target",
            "enterprise",
            "--build-arg",
            "OPENHOUND_VERSION=0.0.0.dev0",
            "-t",
            IMAGE,
            ".",
        )
        archive = str(Path(directory) / "scheduler.tar")
        save_options = ("--format", "docker-archive") if runtime == "podman" else ()
        run(runtime, "save", *save_options, "-o", archive, IMAGE)
        try:
            print(f"Creating kind cluster {cluster}", flush=True)
            run_kind(
                "create",
                "cluster",
                "--name",
                cluster,
                "--kubeconfig",
                kubeconfig,
                "--wait",
                "120s",
                env=kind_env,
            )
            print("Loading scheduler image into kind", flush=True)
            run_kind(
                "load",
                "image-archive",
                archive,
                "--name",
                cluster,
                env=kind_env,
            )
            smoke_test(kubeconfig)
        finally:
            print(f"Deleting kind cluster {cluster}", flush=True)
            run_kind(
                "delete",
                "cluster",
                "--name",
                cluster,
                "--kubeconfig",
                kubeconfig,
                check=False,
                env=kind_env,
            )
    print("Cloud Collection kind lifecycle Event smoke test passed", flush=True)


if __name__ == "__main__":
    main()
