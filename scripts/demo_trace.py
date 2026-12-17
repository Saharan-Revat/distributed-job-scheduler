# /// script
# requires-python = ">=3.12"
# ///
"""Kill the worker that runs a job, then read the whole story back from the job's trace.

Runs once with a Python job and once with a Java job. Everything printed comes from
Grafana's data sources, not from the database.
"""

import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

from demo_worker_crash import API, call, docker

GRAFANA = "http://127.0.0.1:3000"


def ask(source, path, **params):
    url = f"{GRAFANA}/api/datasources/proxy/uid/{source}/{path}?{urllib.parse.urlencode(params)}"
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.load(r)


def plain(attributes):
    return {a["key"]: next(iter(a["value"].values())) for a in attributes}


def read_spans(trace_id):
    try:
        trace = ask("tempo", f"api/traces/{trace_id}")
    except urllib.error.HTTPError as e:
        if e.code == 404:  # not stored yet
            return []
        raise
    return sorted(
        (
            {
                "service": plain(b["resource"]["attributes"])["service.name"],
                "name": s["name"],
                "start": int(s["startTimeUnixNano"]) / 1e9,
                "end": int(s["endTimeUnixNano"]) / 1e9,
                "failed": s.get("status", {}).get("code") == "STATUS_CODE_ERROR",
                "attributes": plain(s.get("attributes", [])),
            }
            for b in trace["batches"]
            for scope in b["scopeSpans"]
            for s in scope["spans"]
        ),
        key=lambda s: s["start"],
    )


def read_logs(job_id, started):
    result = ask(
        "loki",
        "loki/api/v1/query_range",
        query=f'{{service_name=~".+"}} | job_id=`{job_id}`',
        start=int(started * 1e9),
        limit=100,
    )["data"]["result"]
    lines = [json.loads(line) for stream in result for _, line in stream["values"]]
    return sorted(lines, key=lambda line: line["ts"])


def wait_for(what, check, seconds):
    deadline = time.time() + seconds
    while time.time() < deadline:
        if value := check():
            return value
        time.sleep(0.5)
    sys.exit(f"FAIL: no {what} within {seconds} s")


def run(runtime):
    started = time.time()
    body = {"job_type": f"bench.{runtime}", "payload": {"work_ms": 4000}}
    path = f"/v1/jobs/{call('/v1/jobs', body, uuid.uuid4().hex)['id']}"
    first = wait_for("claim", lambda: call(path)["attempts"], 30)[0]["worker_id"]
    time.sleep(1.5)
    # Worker IDs look like python-<container id>-<pid>-<random>.
    _, container, pid, _ = first.split("-")
    docker("exec", container, "kill", "-9", pid, check=False)
    print(f"\n{runtime}: killed {first} while it ran the job")
    job = wait_for("finished job", lambda: (j := call(path))["status"] == "SUCCEEDED" and j, 90)

    def complete():
        spans = read_spans(job["trace_id"])
        return any(s["attributes"].get("djs.outcome") == "succeeded" for s in spans) and spans

    spans = wait_for("complete trace", complete, 30)
    origin = spans[0]["start"]
    print(f"trace {job['trace_id']}:")
    for s in spans:
        a = s["attributes"]
        details = [
            f"attempt {a['djs.attempt']}" if "djs.attempt" in a else "",
            a.get("djs.worker.id", ""),
            a.get("djs.outcome") or a.get("djs.reason") or "",
            "ERROR" if s["failed"] else "",
        ]
        print(
            f"  {s['start'] - origin:7.2f}s {(s['end'] - s['start']) * 1000:8.0f} ms"
            f"  {s['service']:<14} {s['name']:<14} {' '.join(d for d in details if d)}"
        )

    logs = wait_for(
        "logs",
        lambda: (
            (found := read_logs(job["id"], started))
            and found[-1]["msg"] == "job succeeded"
            and found
        ),
        30,
    )
    print(f"logs for the job: {', '.join(f'{x["service"]}: {x["msg"]}' for x in logs)}")
    ids = urllib.parse.urlencode({"var-job_id": job["id"], "var-trace_id": job["trace_id"]})
    print(f"see it: {GRAFANA}/d/djs-job?{ids}")

    second = job["attempts"][-1]["worker_id"]
    seen = {
        (s["name"], int(a["djs.attempt"]), a["djs.worker.id"])
        for s in spans
        if "djs.attempt" in (a := s["attributes"])
    }
    return (
        len(job["attempts"]) == 2
        and first != second
        # The dead worker's claim was sent in time, and the reaper told the rest.
        and {
            ("job.claim", 1, first),
            ("job.abandoned", 1, first),
            ("job.claim", 2, second),
            ("job.run", 2, second),
        }
        == seen
        and {x["trace_id"] for x in logs} == {job["trace_id"]}
        and {x["service"] for x in logs} == {"api", "dispatcher", f"worker-{runtime}"}
    )


def main():
    print(f"API {API}, Grafana {GRAFANA}")
    ok = all([run("python"), run("java")])
    print("PASS" if ok else "FAIL")
    sys.exit(not ok)


if __name__ == "__main__":
    main()
