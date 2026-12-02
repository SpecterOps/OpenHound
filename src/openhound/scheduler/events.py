"""Best-effort publication of Cloud Collection lifecycle Events."""

import json
import logging
import os
import ssl
import time
from datetime import UTC, datetime
from http.client import HTTPException, HTTPSConnection
from pathlib import Path
from queue import Empty, Full, Queue
from threading import Event, Thread
from typing import Any, Self

logger = logging.getLogger(__name__)
CONTROLLER = "openhound.specterops.io/scheduler"
ANNOTATION_PREFIX = "openhound.specterops.io/"
SERVICE_ACCOUNT = Path("/var/run/secrets/kubernetes.io/serviceaccount")
WARNING_REASONS = {"CollectionFailed", "CollectionAborted"}


class SchedulerEvents:
    def __init__(self, instance_id: str) -> None:
        self.instance_id = instance_id
        self.name = os.getenv("OPENHOUND_POD_NAME")
        self.namespace = os.getenv("OPENHOUND_POD_NAMESPACE")
        self.uid = os.getenv("OPENHOUND_POD_UID")
        host = os.getenv("KUBERNETES_SERVICE_HOST")
        port = os.getenv("KUBERNETES_SERVICE_PORT") or os.getenv(
            "KUBERNETES_SERVICE_PORT_HTTPS"
        )
        self.queue: Queue[dict[str, Any]] = Queue(maxsize=64)
        self.stopping = Event()
        self.abandon = Event()
        self.thread: Thread | None = None
        self.last_warning = float("-inf")
        self.dropped = Event()
        self.address: tuple[str, int] | None = None
        if self.name and self.namespace and self.uid and host and port:
            try:
                port_number = int(port)
            except ValueError:
                port_number = 0
            if 0 < port_number <= 65535:
                self.address = (host, port_number)

    def __enter__(self) -> Self:
        if self.address is not None:
            self.thread = Thread(
                target=self._publish, daemon=True, name="scheduler-events"
            )
            try:
                self.thread.start()
            except RuntimeError:
                self.thread = None
                self._warn("publisher unavailable")
        elif any((self.name, self.namespace, self.uid)):
            logger.warning(
                "Scheduler Events disabled because Pod configuration is incomplete"
            )
        return self

    def __exit__(self, *exc: object) -> None:
        self.stopping.set()
        if self.thread is not None:
            self.thread.join(timeout=2)
            self.abandon.set()

    def emit(
        self,
        reason: str,
        *,
        job_id: str | None = None,
        extension: str | None = None,
        note: str | None = None,
        at: datetime | None = None,
    ) -> None:
        if self.thread is None or self.stopping.is_set():
            return
        annotations = {}
        if job_id is not None:
            annotations[f"{ANNOTATION_PREFIX}job-id"] = job_id
        if extension is not None:
            annotations[f"{ANNOTATION_PREFIX}extension"] = extension
        event = {
            "apiVersion": "events.k8s.io/v1",
            "kind": "Event",
            "metadata": {
                "namespace": self.namespace,
                "generateName": "openhound-scheduler-",
                "annotations": annotations,
            },
            "regarding": {
                "apiVersion": "v1",
                "kind": "Pod",
                "name": self.name,
                "namespace": self.namespace,
                "uid": self.uid,
            },
            "eventTime": (at or datetime.now(UTC))
            .isoformat(timespec="microseconds")
            .replace("+00:00", "Z"),
            "action": reason,
            "reason": reason,
            "type": "Warning" if reason in WARNING_REASONS else "Normal",
            "reportingController": CONTROLLER,
            "reportingInstance": self.instance_id,
            "note": note or reason,
        }
        try:
            self.queue.put_nowait(event)
        except Full:
            self.dropped.set()

    def _warn(self, cause: str) -> None:
        now = time.monotonic()
        if now - self.last_warning >= 60:
            self.last_warning = now
            logger.warning("Scheduler Event dropped (%s)", cause)

    def _publish(self) -> None:
        assert self.address is not None
        host, port = self.address
        path = f"/apis/events.k8s.io/v1/namespaces/{self.namespace}/events"
        while not self.abandon.is_set() and (
            not self.stopping.is_set() or not self.queue.empty()
        ):
            if self.dropped.is_set():
                self.dropped.clear()
                self._warn("queue full")
            try:
                event = self.queue.get(timeout=0.1)
            except Empty:
                continue
            try:
                ca = ssl.create_default_context(cafile=str(SERVICE_ACCOUNT / "ca.crt"))
                token = (SERVICE_ACCOUNT / "token").read_text().strip()
                client = HTTPSConnection(host, port=port, context=ca, timeout=1.0)
                try:
                    client.request(
                        "POST",
                        path,
                        body=json.dumps(event),
                        headers={
                            "Authorization": f"Bearer {token}",
                            "Content-Type": "application/json",
                        },
                    )
                    with client.getresponse() as response:
                        if not 200 <= response.status < 300:
                            self._warn(f"HTTP {response.status}")
                finally:
                    client.close()
            except (HTTPException, OSError, ValueError) as error:
                self._warn(type(error).__name__)
