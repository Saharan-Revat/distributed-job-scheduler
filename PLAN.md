# Distributed Job Scheduler: Implementation Plan

Status: phases 0 to 5 done; phase 6 next. Started: 2026-12-15.

## 0. Starting point and decisions

| Input | Answer | Effect on the plan |
|---|---|---|
| Existing code | None. Open to a GitHub baseline | Start fresh; see 0.1 |
| AWS budget | $0 for now | Everything is built and measured locally. AWS is the last phase, behind a cost approval |
| Experience | Comfortable with Java, Kubernetes, Terraform | No learning phases |
| Time | 2 to 3 weeks | 15 working days, assuming about 6 focused hours each. A 10-day cut is defined in section 7 |

**Your laptop:** Apple M4, 10 cores, 16 GB RAM, 272 GB free. Docker's VM currently has 4 CPUs and about 6 GB, which is too small. It also runs another project, so this project uses a separate Colima VM named `djs` with 8 CPUs and 10 GB.

### 0.1 Why start fresh

I searched GitHub and looked at the file trees and READMEs of the five closest projects. I did not run them or review their code in depth.

| Repository | Fit | Verdict |
|---|---|---|
| [ShauryaGogia17/Distributed-task-orchestrator](https://github.com/ShauryaGogia17/Distributed-task-orchestrator) | Closest: FastAPI, Kafka, Redis, Postgres, Python and Java workers, chaos script | **Do not copy.** It has no license, so there is no permission to reuse it. It also has no Kubernetes or Terraform files |
| [rgmarelli/event-driven-observability-platform](https://github.com/rgmarelli/event-driven-observability-platform) | Java to Kafka to Python tracing on kind, MIT | **Reference** for Kubernetes and telemetry setup |
| [edgar2701/job-board-microservices-lab](https://github.com/edgar2701/job-board-microservices-lab) | Outbox, idempotent consumers, dead letters, MIT | **Reference** for outbox and consumer patterns |
| [mrajkishor/Distributed-Task-Scheduler](https://github.com/mrajkishor/Distributed-Task-Scheduler) | Java only, focused on task graphs, MIT | Not a fit |
| [harshithrao07/distributed-scheduler](https://github.com/harshithrao07/distributed-scheduler) | Java only, no license | Not a fit |

None covers the hard part you need to defend in interviews: measured crash recovery across two languages. If you adapt any MIT code, keep its copyright notice and credit it in the README.

### 0.2 Delivery guarantee

> Every job acknowledged by the API is delivered to workers **at least once**. A job may *run* more than once. Its effects in our database are applied once, because the effect and the completion commit in one transaction. Effects in outside systems are only as safe as those systems' support for idempotency keys.

Assumption: the Postgres disk survives. Losing that disk loses jobs, and replication is out of scope.

### 0.3 What the resume bullets can claim

- **AWS:** "deployed on AWS with Terraform" is not true until phase 7b runs. With $0 and no AWS run, remove that phrase.
- **One sentence, two tests:** the second bullet reads as if throughput, p95 and crashes were one run. Latency will rise during crashes, so report the crash run's own rate and p95.
- **"From 15 minutes":** this is a target baseline, not a measurement. With good structured logs, it may be much lower. Use what you measure.

---

## 1. Architecture and data flow

```mermaid
flowchart LR
    C[Client / k6] -->|REST| API[FastAPI API]
    API -->|"1 txn: job + outbox"| PG[(PostgreSQL<br/>source of truth)]
    API -.->|idempotency cache| R[(Redis)]

    subgraph D[Dispatcher, 2 replicas]
      RL[Outbox relay]
      PR[Retry promoter]
      RP[Reaper]
    end
    RL -->|read, then delete| PG
    RL -->|publish| K[[Kafka]]
    PR --> PG
    RP --> PG
    RP -.->|heartbeats, leader lock| R

    K --> PW[Python workers]
    K --> JW[Java workers]
    PW -->|"claim; effect + complete"| PG
    JW -->|"claim; effect + complete"| PG
    PW -.->|heartbeat| R
    JW -.->|heartbeat| R

    API & D & PW & JW -.->|OTLP| OT[OTel Collector]
    OT --> G[Grafana + Tempo + Loki + Prometheus]
```

**Normal path**

1. The client sends `POST /v1/jobs` with an `Idempotency-Key` header.
2. The API inserts the `jobs` row and an `outbox` row in **one transaction**, then returns `202` with the job ID. No Kafka call happens in the request.
3. The relay locks a batch of outbox rows (`FOR UPDATE SKIP LOCKED`), publishes with `acks=all`, waits for broker acknowledgement, deletes the rows and commits.
4. A worker polls only as many messages as it has free slots, then **claims** them in Postgres: `QUEUED` to `RUNNING`, with a new attempt number and a lease.
5. After the claim commits, the worker commits its Kafka offsets. The database lease now protects the job.
6. The handler runs. One transaction writes its effect and marks the job `SUCCEEDED`, only if the worker still holds that attempt.

**The main idea:** Kafka is the fast transport and Postgres is the truth. A Kafka message means "this job may be ready", and the claim decides whether it runs. Duplicate messages are therefore harmless.

### API

| Method and path | Behavior |
|---|---|
| `POST /v1/jobs` | Submit. Same key and same body returns the same job; same key and different body returns `409` |
| `GET /v1/jobs/{id}` | Status, attempts, error, trace ID |
| `POST /v1/jobs/{id}/cancel` | Waiting jobs cancel at once. Running jobs get a cancel request, and completion may win the race |
| `GET /v1/jobs?status=DEAD` | List failed jobs, cursor-paginated |
| `POST /v1/jobs/{id}/requeue` | Run a dead job again |
| `GET /v1/deployments` | Deployment history for the second project |
| `/healthz`, `/readyz` | Operations. Metrics are sent to the collector, so there is no `/metrics` to scrape |

### Job types

| Type | Runtime | Purpose |
|---|---|---|
| `ledger.credit` | Python | Writes a ledger row; makes duplicate effects easy to detect |
| `invoice.settle` | Java | The same kind of check from Java |
| `bench.python`, `bench.java` | Each | Configurable work time, for benchmarks |
| `http.call` | Python | Calls a local stub with an idempotency key; used for downstream failures |

---

## 2. Data model, topics and message format

### 2.1 PostgreSQL

**`jobs`**

| Column | Type | Notes |
|---|---|---|
| `id` | uuid, PK | UUIDv7, so inserts stay mostly in index order |
| `client_id`, `idempotency_key` | text | **Unique together**; the real duplicate check |
| `request_hash` | bytea | Detects a reused key with a different body |
| `job_type`, `runtime`, `priority` | text | `runtime` is `python` or `java`; `priority` is `high`, `normal` or `low` |
| `payload` | jsonb | 64 KB limit, enforced by the API |
| `status` | text with check constraint | See section 3 |
| `attempt`, `max_attempts` | int | `attempt` is also the **fencing token**; default maximum is 5 |
| `lease_owner`, `lease_expires_at` | text, timestamptz | Set while running |
| `next_run_at` | timestamptz | Set while waiting to retry |
| `cancel_requested` | boolean | Cooperative cancellation |
| `last_error_class`, `last_error` | text | Truncated to 2 KB |
| `trace_context` | jsonb | W3C `traceparent` and `tracestate` |
| `received_at`, `created_at`, `updated_at`, `finished_at` | timestamptz | `received_at` is stamped when the API receives the request |

Indexes:
- Unique on `(client_id, idempotency_key)`.
- Partial on `lease_expires_at` where `RUNNING`.
- Partial on `next_run_at` where `RETRY_WAIT`.
- Partial on `updated_at` where `QUEUED`.
- Partial on `(finished_at, id)` where `DEAD`.

**Lookup rule, from phase 0:** claim and finish queries must find jobs by primary key. Postgres otherwise chose the partial status indexes, which fill with dead entries, and read about 18,000 of them to find one job. Write the status check so those indexes cannot match it (`status || '' = 'QUEUED'`), and add an integration test that checks the query plan.

**`job_attempts`**: primary key `(job_id, attempt)`, then `worker_id`, `service_version`, `claimed_at`, `started_at`, `finished_at`, `outcome` (`SUCCEEDED`, `FAILED`, `ABANDONED`, `CANCELLED`), `error_class`, `error`. This is the permanent record of every run.

**`outbox`**: `id` bigint identity, `job_id`, `topic`, `message_key`, `body` jsonb, `headers` jsonb, `created_at`. Rows are deleted after publishing, so autovacuum needs aggressive settings on this table.

**`job_effects`**: primary key `(job_id, effect_name)`, then `attempt`, `amount`, `applied_at`. The primary key is the last guard against duplicate effects.

**`deployments`**: `id`, `service`, `version` (git SHA), `image_digest`, `environment`, `status`, `started_at`, `finished_at`, `actor`.

### 2.2 Kafka topics

| Topic | Partitions | Written by | Read by |
|---|---|---|---|
| `jobs.python.high`, `.normal`, `.low` | 6 each | Relay | Python workers |
| `jobs.java.high`, `.normal`, `.low` | 6 each | Relay | Java workers |
| `jobs.python.retry`, `jobs.java.retry` | 6 each | Relay | Matching workers |
| `jobs.dlq` | 3 | Relay; workers for unreadable messages | Operators, second project |

- **Topics are split by runtime** so each language owns its consumer group and can be scaled, stopped or broken on its own.
- **Priority uses reserved slots.** Each worker has a separate consumer and fixed slots per lane, for example 16 high, 10 normal, 4 low and 4 retry. High priority cannot be blocked and low priority cannot starve. The cost is that idle slots are not shared.
- **Retry delay lives in Postgres**, not in sleeping consumers. The promoter moves due jobs to the retry topic.
- **The dead-letter topic is a notification.** The `DEAD` row in Postgres is the record.
- Local Kafka is one KRaft broker with replication factor 1. Say this in the README; it does not prove broker failover.

### 2.3 Message format

JSON, validated against one shared JSON Schema in `contracts/`. The job ID is the message key.

```json
{
  "schema_version": 1,
  "message_id": "0198c1f2-...",
  "job_id": "0198c1f2-...",
  "job_type": "invoice.settle",
  "runtime": "java",
  "priority": "high",
  "reason": "SUBMIT",
  "enqueued_at": "2026-12-15T14:30:00.123Z"
}
```

- Headers: `traceparent`, `tracestate`, `schema-version`.
- `reason` is `SUBMIT`, `RETRY`, `RECOVERY` or `REQUEUE`.
- The payload is not in the message. The claim returns it from Postgres, so there is only one copy.
- Rule for changes: only add optional fields within a version. Both workers must ignore unknown fields. Both run the same valid and invalid sample messages in CI.

---

## 3. Job states and crash handling

```mermaid
stateDiagram-v2
    [*] --> QUEUED: submitted
    QUEUED --> RUNNING: claimed, attempt + 1
    QUEUED --> CANCELLED: cancelled
    RUNNING --> SUCCEEDED: effect + completion committed
    RUNNING --> RETRY_WAIT: failed or abandoned, attempts left
    RUNNING --> DEAD: permanent error or no attempts left
    RUNNING --> CANCELLED: worker saw cancel request
    RETRY_WAIT --> QUEUED: delay passed, outbox row added
    RETRY_WAIT --> CANCELLED: cancelled
    DEAD --> QUEUED: operator requeue
```

### 3.1 The four rules

1. **Enqueue:** any change to `QUEUED` adds an outbox row in the same transaction.
2. **Claim:** update only where `status = 'QUEUED'`. No row returned means duplicate or cancelled, so skip it.
3. **Finish:** update only where `status = 'RUNNING'`, `attempt` is mine and `lease_owner` is me. If no row changes, roll back everything, **including the effect**.
4. **Offsets:** commit only after the claim commits.

### 3.2 Leases and heartbeats

- The worker ID is new for **every process start**, so a restarted container cannot renew its dead predecessor's lease.
- Postgres lease: 30 seconds, renewed every 10 seconds with one update per worker. Only jobs the process is really running are renewed, so a job whose claim reply was lost is still recovered.
- Redis heartbeat: every second, expiring after 5 seconds. This allows recovery in seconds instead of waiting for the lease.
- The reaper acts early only if a heartbeat is missing on two checks in a row **and** Redis has been healthy for at least 30 seconds. Otherwise a Redis restart would make every worker look dead.
- A live worker that cannot reach Redis is taken over early only once. After that only its lease counts, so its jobs do not burn through their attempts.
- A killed worker keeps its Kafka partitions until its session ends, so that limit is 6 seconds instead of the default 45.
- A wrong guess causes extra work, not a duplicate database effect, because of rule 3.
- **Redis never decides correctness.** Its leader lock avoids repeated scans, and row locks keep two reapers safe.

Retry delay: random between 0 and `min(5 min, 1 s × 2^(attempt-1))`. Validation errors are permanent and go straight to `DEAD`. Timeouts and connection errors retry.

### 3.3 Every crash point

| # | Crash or fault | State left behind | What happens |
|---|---|---|---|
| 1 | API before commit | Nothing saved | Client got no acknowledgement and retries with the same key |
| 2 | API after commit, before response | Job and outbox saved | Job runs. The client's retry returns the same job |
| 3 | Relay before publishing | Outbox row unlocked | The other relay sends it |
| 4 | Relay after acknowledgement, before delete commits | Message sent, row remains | Sent twice; second claim is rejected |
| 5 | Worker after poll, before claim commits | Still `QUEUED`, offset not committed | Kafka redelivers |
| 6 | Worker after claim, before offset commit | `RUNNING` with lease | Redelivered message is rejected; reaper recovers the job |
| 7 | Worker during the handler | `RUNNING` with lease | Reaper records `ABANDONED` and schedules a retry |
| 8 | Worker during the finish statement | Fully done or not at all | Postgres may still complete it after the worker dies. If not, same as 7 |
| 9 | Worker after finish commits | `SUCCEEDED` | Nothing to do |
| 10 | Worker after an **outside** call, before finish | Outside effect may exist | Retry sends the same idempotency key. Without support on the other side, duplication is possible |
| 11 | Worker freezes, then wakes after its job was retried | Newer attempt exists | Its finish changes no rows and rolls back |
| 12 | Connection lost during finish commit | Unknown | Worker sends the finish again; if the first one worked, the second changes nothing |
| 13 | Worker while recording a failure | `RUNNING` with lease | Same as 7 |
| 14 | Reaper or promoter mid-transaction | Rolled back | Next pass repeats it |
| 15 | Job that kills every worker | Attempts keep rising | `DEAD` after the maximum |
| 16 | Unreadable message | No job can be claimed | Sent to `jobs.dlq`, then offset committed; the sweep in 17 covers the real job if there is one |
| 17 | Kafka loses a message | `QUEUED`, no outbox row | A sweep re-sends jobs queued for over 5 minutes, rate-limited |
| 18 | Kafka down | Outbox grows | API still accepts jobs; relay catches up later |
| 19 | Redis down or wiped | No heartbeats or cache | Postgres checks take over; recovery is slower |
| 20 | Postgres process crash | Committed work is safe | Services reconnect. `synchronous_commit` stays **on** |
| 21 | Normal shutdown or rollout | Active jobs | Stop polling, finish for up to 25 seconds, then leave the rest to lease recovery |

---

## 4. Repository structure

```
DistributedJobScheduler/
├── README.md  PLAN.md  Makefile  compose.yaml
├── contracts/            # JSON Schema, OpenAPI, valid and invalid samples
├── db/migrations/        # plain SQL migrations
├── services/
│   ├── api/              # Python 3.12, FastAPI, asyncpg
│   ├── dispatcher/       # Python: relay, promoter, reaper
│   ├── worker-python/    # asyncpg, confluent-kafka
│   ├── worker-java/      # Java 21, kafka-clients, HikariCP, virtual threads
│   └── stub-downstream/  # controllable HTTP target
├── libs/python-common/   # config, logging, telemetry, database access
├── deploy/
│   ├── k8s/base/  k8s/overlays/{kind,aws}/
│   ├── observability/    # collector config, dashboards, alerts
│   └── terraform/        # one small stack
├── faults/               # inject.py and fault definitions
├── bench/
│   ├── k6/  diagnosis/  analyze/
│   └── run.sh            # one entry point for every benchmark
├── results/<date>-<test>-<git-sha>/
├── tests/{integration,crash,e2e}/
├── scripts/              # deploy.sh, export-incident.sh
├── docs/                 # decisions, runbook, interview notes
└── .github/workflows/    # ci.yml, crash-nightly.yml
```

Use plain Java rather than Spring Boot: it uses less memory and keeps the consumer logic visible. Java needs no web framework beyond health and metrics endpoints.

---

## 5. Phases

Each phase ends in a demo. CI starts in phase 1.

### Phase 0: Setup and risk check (day 1)
- Install JDK 21, kind, kubectl, k6 and Terraform. Use the Maven wrapper. Give the project its own Docker VM.
- Create the repo. Write a throwaway test of the main database pattern: insert, claim and complete at increasing rates, with durable commits on.
- **Demo:** a committed result showing the highest database rate on this laptop. If it is near 1,000 jobs/sec, batching moves into phase 2.

**Result (2026-12-15, two matching runs, 30 measured seconds per rate):**

| Mode | Highest rate passed | First miss |
|---|---|---|
| One commit per job for each step | 6,000 jobs/sec (p95 31 ms) | 8,000 |
| Claims and finishes batched, up to 32 | 8,000 jobs/sec (p95 15 to 16 ms) | Not reached |

- Postgres only: no HTTP, Kafka, Redis, tracing or handler work. This is **not** scheduler throughput.
- Postgres had 4 CPUs and 2.5 GB. Raw data and an earlier flawed run are in `results/`.
- Decision: batching finishes is not needed for 1,000 jobs/sec. Batched claims stay because workers already poll in batches.
- Commits were durable inside the VM, but the measured sync time (about 55 µs) suggests macOS may not force data to the physical disk. Worker and Postgres crashes are covered; sudden power loss is not proven.
- The Mac used 6.1 to 6.7 GB of swap. Memory is now the main risk for the full stack.

### Phase 1: One job end to end (days 2 to 3)
- Schema, submit and status endpoints, outbox relay, Kafka topics, basic Python worker.
- Compose, unit tests, integration tests with Testcontainers, GitHub Actions.
- **Demo:** stop Kafka, submit 100 jobs, start Kafka, and watch all 100 finish.

**Result (2026-12-15):** the demo passes: 100 jobs accepted with Kafka stopped, and all 100 finished with one effect each after it returned. The stack also came through a 25-second Kafka outage, repeated Postgres restarts and a graceful worker stop without losing a job. These are functional checks, not benchmarks.

Known gaps at the end of phase 1 (all closed in phase 2):
- A job whose worker is killed stays `RUNNING`; nothing recovers it yet.
- Any handler failure is final (`DEAD`), with no retry.
- Unreadable messages are logged and skipped, not sent to `jobs.dlq`.
- Priorities have separate topics but share one pool of worker slots.

### Phase 2: Survive crashes (days 4 to 6)
- Leases, heartbeats, reaper, fencing, retries, dead letters, cancel, list failed, requeue.
- Priority lanes and a test for crash points 1 to 16.
- **Demo:** `kill -9` a worker mid-job. Another finishes it, with two attempts and one effect.

**Result (2026-12-16):** the demo passes. Tests kill real processes at crash points 1 to 11 and 13 to 16; 12 and the lost-message case (17) are simulated, and 19 runs with no Redis. In one larger functional check, eight workers were killed while running 20 to 34 jobs each, and all 1,500 jobs finished with one effect each. This is not the phase 6 benchmark: the load was a fixed batch and kills were not checked for exit code 137.

To tune in phase 6: recovered jobs share the 4 retry slots per worker. In that check, with 2-second jobs and kills every few seconds, they waited a median of 27 seconds and at most 67 after the crash was detected.

### Phase 3: Java worker (days 7 to 8)
- Same rules in Java, the shared contract tests, and the same crash tests run against both workers.
- **Demo:** Python and Java jobs finish side by side; killing either runtime does not affect the other.

**Result (2026-12-16):** the demo passes. With every worker of one language killed, 50 jobs of the other finished while the killed side's 50 waited, then finished after a restart.
- Both workers run the same SQL. The Java files are exported from the Python worker, and a test fails if they differ.
- The crash tests run against both workers, with two exceptions. Test 10 is Python only, because only Python has a job type that makes outside calls. Test 12 simulates the lost reply in each worker's own tests, and the Java one uses a stand-in for the database.
- In a larger functional check, four Python and four Java workers were killed and all 1,500 jobs finished with one effect each. Like phase 2's, this is not the phase 6 benchmark: some kills came late, when a worker had only one to four jobs left.
- A new test found a phase 2 bug in the Python worker: with every slot busy it stopped polling Kafka, so a newly started worker got no partitions in a 20-second check. Both workers now keep polling with their partitions paused.
- Stopping workers now give up their partitions before they wait for running jobs.
- After start-up, with no load, each Java worker used about 145 MB and each Python worker about 45 MB.

### Phase 4: See what happened (days 9 to 10)
- Tracing from API to worker, JSON logs with `trace_id` and `job_id`, metrics, two dashboards.
- Use the all-in-one `grafana/otel-lgtm` image locally to save memory.
- **Demo:** open a crashed job's trace and see both attempts, both worker IDs and the recovery.

**Result (2026-12-16):** the demo passes for a Python and a Java job. `make trace-demo` kills the worker mid-job, then reads both attempts, both worker IDs and the recovery back from Grafana's data sources, plus the job's logs from every service.
- One job is one trace: API, relay, Kafka, worker, and the next attempt after a crash. Requeue and cancel are added to the same trace.
- A crash test kills each worker right after its claim, before it can send anything. The dispatcher's `job.abandoned` span still names the dead worker and starts at the recorded claim time.
- Another test points every service at a collector that never answers. Jobs finish and shutdown is not held up.
- The collector reads logs from Docker's files, so a killed process loses none. It skips containers of other projects.
- After a crash, Kafka may deliver the first message again, and that copy can start attempt 2. The pickup-time metric therefore separates first attempts by attempt number, not by message reason.
- Tempo stores a trace with long quiet gaps in pieces, and its **search** may return only one piece. Reading a trace by ID always returned all of it. The job dashboard, and later the second project, must read by ID; the API returns the trace ID with each job.
- In a few readings under light use, the Grafana container used about 570 to 690 MB, and each Java worker 180 to 235 MB, up from 175 MB before this phase.
- Not measured yet: what tracing and the new per-job log lines cost at 1,000 jobs/sec. Phase 6 must record the trace ratio (`TRACE_RATIO`) and log level (`LOG_LEVEL`) with each result.

### Phase 5: Kubernetes and faults (days 11 to 12)
- kind deployment, probes, resource limits, `deploy.sh` with deployment history, `inject.py`, nightly crash test.
- **Demo:** one command creates the cluster; another kills a worker under load and prints the job reconciliation.

**Result (2026-12-18):** the demo passes. `make kind-up` creates the cluster and deploys everything. `make k8s-crash-demo` killed two Python and two Java workers while 30 jobs/sec arrived for 90 seconds, and all 2,700 acknowledged jobs succeeded with one effect each. Like earlier phases, this is a functional check, not the phase 6 benchmark.
- A kill counts only if the worker exited with 137 and still owned a job just after the kill. The first run counted none: setting `command` in Kubernetes replaces the image's entrypoint, so the Python workers ran as PID 1 and ignored SIGKILL. They now start through `tini` again.
- Every fault in `faults/inject.py` was run once. Under light load (10 jobs/sec for 330 seconds) with ten of them in turn, all 3,300 load jobs succeeded with one effect each. The broken release was run separately, because it is meant to fail jobs.
- What the faults did: an out-of-memory job killed a worker on each of its 3 attempts, then went `DEAD`. Slow outside calls succeeded on a later attempt; failing ones went `DEAD` after 5. A frozen worker's job ran again elsewhere, and the liveness probe restarted the frozen container. The broken release added a version to the deployment history, failed every Python job until the rollback, and restored the old version.
- Worker and freeze faults first submit a 20-second job and target the worker that claims it. Picking any busy worker often hit one whose jobs, at most half a second long, had just finished. They also skip workers without a live heartbeat: a dead worker still owns its jobs, and its replacement can have the same process ID.
- A Java worker that stops cleanly now exits 0, so a normal rollout no longer shows failed containers.
- `deploy.sh` adds the image IDs to the version when the code is uncommitted. Otherwise a rebuilt image keeps its tag and Kubernetes does not restart the pods.
- The nightly workflow (`crash-nightly.yml`) runs the same demo with 5 kills at 10 jobs/sec. It has not run on GitHub yet.
- Logs on kind are read from the node's pod log files, so the Grafana pod must run on the same node. That holds for kind, not for a cluster with several nodes.
- Not built yet: `scripts/export-incident.sh`.

### Phase 6: Measure (days 13 to 14)
- Run all four tests in section 6, commit the raw data, tune once, and rerun.
- **Demo:** a results table generated from committed files.

### Phase 7: Finish (day 15)
- **7a, $0:** write Terraform, then run `fmt`, `validate` and a linter. Finish the README and a 3-minute video. This shows Terraform code, **not** an AWS deployment.
- **7b, only after you approve the cost:** deploy, test, save results, destroy. See section 6.6.

### Tracing details that are easy to get wrong
- **A killed worker loses its unfinished spans.** Export a short `job.claim` span immediately, and have the reaper add a `job.abandoned` span to the same trace with the dead worker's ID and attempt.
- The outbox stores the trace context, so the trace survives the time between the API call and publishing.
- Collect logs from container output. Logs buffered inside a killed process would be lost.
- Full tracing at 1,000 jobs/sec may overload the laptop. Use a fixed sample rate for throughput runs (start at 5%) and 100% at low rates for diagnosis. Record the rate with each result.

### Interface for the second project
- Trace, log and metric queries through Grafana's data sources; job and attempt data through the API.
- Deployment history through the API; every signal carries `service.version`.
- `faults/inject.py <fault> --target --duration --seed`.
- `scripts/export-incident.sh <from> <to>` bundles logs, traces, metrics and deployments for offline use.
- The **true cause** of each injected fault goes to a separate answer file, never into telemetry, so the agent cannot read the answer.

---

## 6. Test plan and measurements

### 6.1 Test layers

| Layer | What it covers | When |
|---|---|---|
| Unit | Backoff, state rules, validation, error types | Every push |
| Contract | Same samples through Python and Java | Every push |
| Integration | Real Postgres, Kafka and Redis; claim races, fencing, outbox | Every push |
| Crash points | Process dies at each named point, in both languages | Every push, short set |
| Crash under load | 5 kills at low load on a GitHub runner | Nightly |
| Benchmarks | Sections 6.2 to 6.5 | By hand on the laptop; never on shared CI machines |

**Faults in `inject.py`:** kill, freeze or run a worker out of memory; stop the relay, Kafka or Redis; make the downstream slow or failing; send a bad payload; deploy a broken version; hold a database lock.

**Two Kubernetes traps when forcing crashes**
- `kill -9 1` inside a container does nothing. Run the worker under `tini` and kill the child process.
- Repeated crashes trigger a growing restart delay. After confirming exit code 137, delete the pod so a fresh one starts. Deleting alone is not enough, because it can allow a clean shutdown.

### Rules for every benchmark

- One command: `bench/run.sh <test> --seed N`. It refuses to run with uncommitted changes and starts from an empty database.
- Each result folder holds the raw output, config, git SHA, hardware, Docker limits, tool versions, CPU and memory use, and the generated summary.
- Store per-job data as compressed Parquet to keep the repo small. Keep failed runs too.
- The README table is generated from these files. It shows "not measured" until a file exists.
- Laptop conditions: plugged in, other apps closed, sleep disabled. k6 shares the laptop, so record its CPU use and disclose it.

### 6.2 Throughput: 1,000 jobs/sec sustained

| Item | Definition |
|---|---|
| Tool | k6 `constant-arrival-rate`, which keeps sending when the system slows down |
| Load | 1,000 single-job requests/sec; 50% Python, 50% Java; 20% high, 60% normal, 20% low; 256-byte payload; 10 ms simulated work |
| Hardware | The M4 laptop, Docker at 8 CPUs and 10 GB, kind |
| Duration | 2 min warm-up, 10 min measured, then drain. Three runs |
| Measured | Jobs reaching `SUCCEEDED` per second, counted in Postgres |
| Pass | Average at least 1,000/sec, no 10-second window below 950, no dropped k6 iterations, under 0.1% request errors, queue no larger at the end than at the start (within 1,000 jobs) |
| Reported | Median and worst run, plus a step test (250, 500, 750, 1,000, 1,250) to find the real limit |

To absorb normal variation around the arrival rate, send 1,020/sec. The 10 ms work time must appear beside the result: this measures the **scheduler**, not heavy jobs. If single requests miss the target, a batch endpoint may be added, but its number is reported separately.

### 6.3 Queue latency: p95 under 100 ms

- **Start:** the API receives the request (`received_at`). **End:** the worker starts the handler after its claim commits (`started_at`).
- Both environments use one machine, so these timestamps share a clock. With several machines, clock differences would need measuring first.
- Same three runs as 6.2, using **every** first attempt in the measured window, not samples.
- Report p50, p95, p99 and maximum, overall and by priority and runtime. Pass means overall p95 is under 100 ms in all three runs.
- Main settings: relay wake-up (a 10 ms poll when idle, which phase 0 showed is enough; `NOTIFY` would add a shared lock to every submit), Kafka `linger.ms` and consumer fetch wait.

### 6.4 Reliability: 50 forced crashes

| Item | Definition |
|---|---|
| Load | Target 1,000 jobs/sec, 50 to 500 ms of work. If the laptop cannot hold it, use the highest stable rate and report that rate |
| Crashes | 50 `SIGKILL`s, 25 Python and 25 Java, every 15 to 25 seconds, seeded random target |
| Valid crash | The worker had at least one running job and exited with 137; otherwise repeat it |
| Duration | About 17 min, then drain for up to 10 min |
| Client record | k6 writes every acknowledged key and job ID to a file **outside** the system |
| **Lost** | An acknowledged job that has not reached `SUCCEEDED` after the drain. `DEAD` is listed separately and also fails the test, because these handlers never fail by themselves |
| Pass | 0 lost, 0 duplicate effects, 50 valid crashes |
| Also reported | Jobs run more than once, recovery time (p50, p95, maximum), and queue latency during crashes |

**Prove the test can fail.** Run it once with the reaper and stuck-job sweep turned off. It must report lost jobs. Commit that run as a control.

**Honest limit:** zero losses in 50 crashes is evidence, not proof. Statistically, it only rules out a loss chance above about 6% per crash at 95% confidence. The design and crash-point tests carry the rest.

### 6.5 Diagnosis time: logs against traces

**Task:** given one job ID and "this job failed or was late", name the **root cause**, the **service** and the **attempt** where it began.

- **Faults (8):** worker killed, out of memory, worker frozen, downstream timeout, bad payload, broken deployment, database lock, Kafka pause.
- **Trials:** 16; each fault once per method, with different jobs, times and distractor errors.
- **Order:** a seeded script hides the fault, alternates methods and balances which comes first. Do two unscored practice trials per method.
- **Logs method:** `kubectl logs`, `grep` and `jq` across all services. Job IDs stay in the logs; removing them would rig the test. Trace IDs are removed.
- **Traces method:** Grafana with traces, plus linked logs.
- **Timing:** a script starts the clock when the job ID appears and stops it when you submit. It checks the answer automatically. Wrong answers and the 20-minute limit count as 20 minutes and as failures.
- **Saved:** every trial's fault, method, order, time, answer and correctness.
- **Reported:** median, range and success rate per method.

You built the system and know the faults, so results will favor you. Recruit two other engineers if possible, and state the number of people beside the result either way.

### 6.6 AWS: cost and approval

**Nothing is created until you approve a fresh estimate.** Before that: check account eligibility, set a billing alert, and review `terraform plan`.

Design: one EC2 machine running k3s, reached through Session Manager with no public inbound ports. Managed Kafka, RDS and EKS are skipped for cost.

| Option (N. Virginia, on-demand) | Calculation | Estimate |
|---|---|---|
| **A. Smoke test**, 4 hours: 1 `m7i-flex.large` (2 vCPU, 8 GB), 30 GB disk | 4 × $0.0958, plus about $0.03 for disk and IP | **About $0.42** |
| **B. Full benchmark**, 8 hours: 1 `m7g.2xlarge` (8 vCPU, 32 GB), 1 `c7g.xlarge` for k6, 70 GB disk | 8 × ($0.3264 + $0.1450), plus about $0.14 | **About $3.91** |

EC2 prices were read from AWS's public price file on 2026-12-15. Disk uses $0.08 per GB-month. The public IP rate of $0.005/hour is assumed and must be rechecked. Tax and data transfer are excluded. EKS would add $0.10/hour.

**Possible $0 route:** AWS offers new customers up to $200 in credits, and lists `m7i-flex.large` as eligible. You do not qualify if you have or had an AWS account. Option A would support "deployed on AWS with Terraform", but not a throughput claim from AWS. It is an x86 machine, so images must be built for both x86 and ARM.

Afterward: run `terraform destroy`, confirm that no tagged resources remain, and save the output and actual bill.

---

## 7. Smallest version worth showing, and cuts

**Smallest version (day 10, phases 0 to 4):** Compose, API, outbox, both workers, retries, dead letters, crash recovery, and one trace across Python and Java. For a 2-week finish, spend days 9 and 10 on basic tracing plus a 20-crash test instead of dashboards. Report it as 20 crashes.

**Cut in this order**
1. AWS run (keep the Terraform code, remove the resume claim)
2. Requeue endpoint and incident export
3. Extra dashboards and alerts
4. Redis idempotency cache (Postgres already guarantees it)
5. Low-priority lane
6. Kubernetes, only if you also remove it from the resume

**Never cut:** outbox, fencing, crash tests, the control run, the Java worker and raw results.

**Leave out from the start:** cron schedules, job dependencies, web UI, login system, multiple tenants, multiple Kafka brokers, autoscaling and service mesh.

### Main risks

| Risk | Response |
|---|---|
| Laptop cannot hold 1,000/sec with everything running | Postgres alone passed 6,000/sec. Measure again as the API, Kafka and tracing are added; report the real limit |
| 16 GB of RAM is tight; swap was already 6 to 7 GB in phase 0 | Stop other VMs and heavy apps for benchmarks; all-in-one telemetry image; use Compose or kind, never both at once |
| Two workers drift apart | Shared samples and one crash test suite for both |
| Phases 2 and 3 run over | Use the cut list; do not shorten crash tests |

---

## 8. Design tradeoffs and interview questions

| Choice | Alternative | Why, and what it costs |
|---|---|---|
| Outbox table | Write to Postgres and Kafka separately | Separate writes can lose jobs. Cost: extra writes and a small delay |
| Polling relay | Change data capture (Debezium) | Fewer parts on a laptop. Cost: load on Postgres |
| Commit offset after claim | Commit after the job finishes | Long jobs do not block partitions. Cost: we must build lease recovery |
| Postgres decides ownership | Redis lock decides | One source of truth, and fencing is checked with the write. Cost: Postgres is the bottleneck |
| Topics by runtime | One shared group | Independent scaling and failure. Cost: more topics |
| Fixed priority slots | Shared weighted slots | Simple, with no starvation. Cost: idle capacity |
| Thin JSON messages | Protobuf with full payload | Easy to read, with one payload copy. Cost: workers must reach Postgres |
| One k3s machine | EKS, MSK and RDS | Very low cost. Cost: no high-availability claim |

**Be ready to answer**

1. Why isn't this exactly-once? Where can a duplicate still happen?
2. Postgres already has `SKIP LOCKED`. Why use Kafka at all? *(Honest answer: at 1,000/sec you could skip it. Kafka adds buffering, replay and separate consumers, and the project explores that design.)*
3. Why use Redis if the system is correct without it?
4. What happens if a worker freezes for a minute and then wakes up?
5. What if the relay crashes right after Kafka accepts the message?
6. Why commit the offset before the job finishes? Isn't that losing the message?
7. How did you choose the lease and heartbeat times? What if they are too short?
8. How does the reaper avoid declaring everyone dead when Redis restarts?
9. How does one trace cross Kafka, and what does a killed worker's trace show?
10. What broke first when you raised the load? How would you reach 10,000/sec? *(Batching, partitioned job tables, then splitting Postgres.)*
11. How do you know your crash test would catch a lost job?
12. How fair was the diagnosis test when you were the person tested?
13. How do you change the message format without stopping the workers?
14. What happens to ordering? *(None is promised.)*

---

## 9. README outline

1. One-sentence summary and a short crash-recovery GIF
2. Results table (below), above the fold
3. Architecture diagram
4. Delivery guarantee and its limits
5. Quick start: `make up`, `make demo`, `make crash-demo`
6. How a job survives a crash, with a trace screenshot
7. Failure table, shortened from section 3.3
8. How to rerun each benchmark, with hardware and caveats
9. Design decisions and known limits
10. AWS deployment and actual cost, only if it was run
11. Credits for reference projects

| Metric | Target | Measured | Conditions | Raw data |
|---|---|---|---|---|
| Sustained throughput | 1,000 jobs/sec | Not measured | | |
| Queue latency p95 | Under 100 ms | Not measured | | |
| Jobs lost in 50 crashes | 0 | Not measured | | |
| Duplicate effects in 50 crashes | 0 | Not measured | | |
| Crash recovery p95 | No target | Not measured | | |
| Median diagnosis time, logs | 15 min | Not measured | | |
| Median diagnosis time, traces | 2 min | Not measured | | |

### Resume wording, filled only from measured results

- Designed Python and Java workers on Kubernetes that consume Kafka events with idempotent processing, retries and dead-letter queues, and traced each job with OpenTelemetry. *[Add "deployed on AWS with Terraform" only after phase 7b.]*
- Sustained [X] jobs/sec at [Y] ms p95 queue latency; in a separate test, lost zero jobs across [N] forced worker crashes at [Z] jobs/sec; cut median time to find why a job failed from [A] to [B] minutes using end-to-end traces.

*If trace sampling was below 100%, say "traced jobs" instead of "traced each job".*

---

## Sources

- [AWS Free Tier announcement](https://aws.amazon.com/about-aws/whats-new/2025/07/aws-free-tier-credits-month-free-plan/), [FAQ](https://aws.amazon.com/free/free-tier-faqs/) and [eligible EC2 types](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-free-tier-usage.html)
- [EBS pricing](https://aws.amazon.com/ebs/general-purpose/) and [EKS pricing](https://aws.amazon.com/eks/pricing/)
