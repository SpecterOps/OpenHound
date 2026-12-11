"""Start the production scheduler with a deterministic spawned collector."""

import json
import os
import time
from urllib.request import urlopen

import scheduler
from openhound.scheduler import cloud_jobs, worker


def collect(collector_name, job_id, params, *args, on_phase):
    on_phase("collecting")
    if params["hold"]:
        while True:
            with urlopen(
                f"{os.environ['DESTINATION__BLOODHOUNDENTERPRISE__URL']}/fixture/{job_id}",
                timeout=5,
            ) as response:
                if json.load(response)["released"]:
                    break
            time.sleep(0.1)
    return worker.Result(results={}, job_id=job_id)


if __name__ == "__main__":
    cloud_jobs.HEARTBEAT_INTERVAL = 2
    worker._subprocess_collect = collect
    scheduler.start()
