# Distributed Job Scheduler

Jobs submitted through a REST API run on Python and Java workers that can crash
at any time. Delivery is at least once, with idempotent effects.

**Status:** phase 5. Python and Java jobs survive killed workers, with retries, dead letters,
cancellation and priority lanes. Each job is one trace across every service and attempt.
It also runs on a local Kubernetes cluster (kind), with deployment history and
fault injection.
See [PLAN.md](PLAN.md).

## Setup (macOS, Apple silicon)

    brew install colima docker docker-compose docker-buildx openjdk@21 kind kubectl k6 uv
    brew install hashicorp/tap/terraform
    make vm-up

The project uses its own Colima VM (`djs`) and does not touch your default one.

## Run it

    make up      # build and start everything; the API is on http://127.0.0.1:8080/docs
    make demo    # stop Kafka, submit 100 jobs, start Kafka, check that all 100 finish
    make crash-demo      # kill -9 a Python and a Java worker mid-job and check every job
    make runtimes-demo   # kill every worker of one language; the other is unaffected
    make trace-demo      # kill a job's worker, then read both attempts from one trace
    make test         # unit and integration tests
    make test-crash   # kill real processes at each crash point (about 6 minutes)
    make down    # stop and keep the data

Submit a job:

    curl -X POST http://127.0.0.1:8080/v1/jobs \
      -H 'Idempotency-Key: my-first-job' -H 'Content-Type: application/json' \
      -d '{"job_type": "ledger.credit", "payload": {"account": "a1", "amount": 5}}'

Job types are listed in `contracts/job-types.json`. `invoice.settle` is the Java
counterpart of `ledger.credit` and takes `invoice` and `amount`.

## Run it on Kubernetes (kind)

Use Compose or kind, not both: they need the same memory and ports.

    make down            # stop Compose first
    make kind-up         # create the cluster, build, load and deploy everything
    make k8s-crash-demo  # kill workers under load, then check every acknowledged job
    make deploy          # roll out the current code; recorded in GET /v1/deployments
    make kind-down       # delete the cluster and its data

The API and Grafana use the same addresses as with Compose.

Inject one fault at a time; each writes its true cause to `faults/answers/`, which no log,
trace or metric contains:

    uv run --no-project faults/inject.py --help
    uv run --no-project faults/inject.py worker-freeze --target java --duration 40

## See what happened

Grafana is on http://127.0.0.1:3000 and needs no sign-in. It listens on this machine only.

- **Job system overview**: rates, pickup time, backlog, lost attempts and errors.
- **One job**: paste a job ID to get its trace and its logs from every service.

`GET /v1/jobs/{id}` returns the job's `trace_id`. Logs are JSON and carry `trace_id` and
`job_id`. `TRACE_RATIO=0.05 make up` traces 5% of jobs; the rest still have a `trace_id`,
which then only finds logs. Jobs run the same when Grafana is stopped.

## Results

Targets are in PLAN.md. None of the four headline results has been measured.
Files from the phase 0 database test are in `results/`; that test covers
Postgres only and is not a scheduler throughput result.
