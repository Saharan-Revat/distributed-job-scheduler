# /// script
# requires-python = ">=3.12"
# ///
"""Phase 3 demo: kill every worker of one language. The other language's jobs must
finish meanwhile, and the killed side must catch up once it is back.
"""

import sys
import time
import uuid

from demo_worker_crash import call, docker, sql

JOBS = 50


def states(ids):
    listed = ",".join(f"'{i}'" for i in ids)
    rows = sql(f"SELECT status, count(*) FROM jobs WHERE id IN ({listed}) GROUP BY 1")
    return {status: int(n) for status, n in rows}


def wait_until_done(ids, seconds):
    """Return how long it took, or None."""
    start = time.time()
    while time.time() - start < seconds:
        if states(ids) == {"SUCCEEDED": JOBS}:
            return time.time() - start
        time.sleep(0.2)
    return None


def submit(runtime):
    body = {"job_type": f"bench.{runtime}", "payload": {"work_ms": 100}}
    return [call("/v1/jobs", body, uuid.uuid4().hex)["id"] for _ in range(JOBS)]


def main():
    ok = True
    for dead, alive in (("java", "python"), ("python", "java")):
        print(f"Killing every {dead} worker")
        docker("compose", "kill", "-s", "SIGKILL", f"worker-{dead}")
        try:
            ids = {runtime: submit(runtime) for runtime in (dead, alive)}
            took = wait_until_done(ids[alive], 60)
            waiting = states(ids[dead])
        finally:
            docker("compose", "start", f"worker-{dead}")
        print(f"  {alive}: {states(ids[alive])}", f"after {took:.1f}s" if took else "(too slow)")
        print(f"  {dead} meanwhile: {waiting}")
        back = wait_until_done(ids[dead], 60)
        print(f"  {dead} after restart: {states(ids[dead])}")
        everything = ",".join(f"'{i}'" for i in ids[dead] + ids[alive])
        effects = int(sql(f"SELECT count(*) FROM job_effects WHERE job_id IN ({everything})")[0][0])
        print(f"  effects: {effects} for {2 * JOBS} jobs")
        ok &= bool(took and back) and waiting == {"QUEUED": JOBS} and effects == 2 * JOBS
    print("PASS" if ok else "FAIL")
    sys.exit(not ok)


if __name__ == "__main__":
    main()
