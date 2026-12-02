"""Local BHE and Secrets Manager endpoints for the kind lifecycle smoke test."""

import json
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
from uuid import uuid4

QUEUE = "/api/v2/collie-job-queue/"
TOKEN_ID = "11111111-1111-4111-8111-111111111111"
JOBS = {}


def job_document(job_id, scenario):
    now = datetime.now(UTC)
    return {
        "id": job_id,
        "job_schedule_id": None,
        "job_profile_id": None,
        "job_type_id": 1,
        "job_key": "kind-fixture",
        "version": "v2",
        "params": {"hold": scenario in {"abort", "drain"}},
        "scope_client_id": None,
        "external_secret_key_id": None,
        "secret_key_id": "invalid" if scenario == "failure" else "collector",
        "priority": 1,
        "status": "ready",
        "run_at": now.isoformat(),
        "unclaimed_deadline_at": (now + timedelta(minutes=10)).isoformat(),
        "attempts": 0,
        "max_attempts": 1,
        "last_failure": None,
        "claimed_by": None,
        "claimed_at": None,
        "claim_expires_at": None,
        "created_at": now.isoformat(),
        "updated_at": now.isoformat(),
    }


class Handler(BaseHTTPRequestHandler):
    def reply(self, data, status=200):
        payload = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        if self.path.split("?", 1)[0] == QUEUE + "available":
            jobs = [
                job["document"] for job in JOBS.values() if job["state"] == "ready"
            ][:1]
            self.reply(
                {"count": len(jobs), "skip": 0, "limit": 1, "data": {"jobs": jobs}}
            )
        elif self.path == "/health":
            self.reply({"ready": True})
        elif self.path.startswith("/fixture/"):
            self.reply(JOBS.get(self.path.split("/")[-1], {}))
        else:
            self.reply({}, 404)

    def do_POST(self):
        data = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        if self.path == "/":
            name = json.loads(data)["SecretId"]
            secrets = {
                "bootstrap": {"token_id": TOKEN_ID, "token_key": "fixture-only"},
                "collector": {},
                "invalid": "invalid credential document",
            }
            self.reply({"Name": name, "SecretString": json.dumps(secrets[name])})
            return
        if self.path == "/fixture":
            job_id = str(uuid4())
            JOBS[job_id] = {
                "document": job_document(job_id, json.loads(data)["scenario"]),
                "state": "ready",
                "released": False,
            }
            self.reply({"id": job_id})
            return
        prefix = QUEUE if self.path.startswith(QUEUE) else "/fixture/"
        parts = self.path.removeprefix(prefix).split("/")
        if len(parts) != 2 or parts[0] not in JOBS:
            self.reply({}, 404)
            return
        job = JOBS[parts[0]]
        action = parts[1]
        if action == "claim":
            if job["state"] not in {"ready", "claimed"}:
                self.reply({}, 409)
                return
            now = datetime.now(UTC)
            job["state"] = "claimed"
            job["document"].update(
                status="claimed",
                claimed_by=TOKEN_ID,
                claimed_at=now.isoformat(),
                claim_expires_at=(now + timedelta(minutes=15)).isoformat(),
            )
            self.reply({"data": {"job": job["document"]}})
            return
        if action == "start":
            job["state"] = "running"
        elif action == "end":
            job["state"] = json.loads(data)["outcome"]
        elif action == "release":
            job["released"] = True
        elif action == "lose":
            job["state"] = "claim-lost"
        elif action == "heartbeat":
            if job["state"] == "claim-lost":
                self.reply({}, 404)
                return
        else:
            self.reply({}, 404)
            return
        self.reply({})


if __name__ == "__main__":
    HTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
