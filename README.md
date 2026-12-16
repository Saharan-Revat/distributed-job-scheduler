# Distributed Job Scheduler

Jobs submitted through a REST API run on Python and Java workers that can crash
at any time. Delivery is at least once, with idempotent effects.

**Status:** phase 3. Python and Java jobs survive killed workers, with retries, dead letters,
cancellation and priority lanes. Tracing and Kubernetes are not built yet.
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
    make test         # unit and integration tests
    make test-crash   # kill real processes at each crash point (about 6 minutes)
    make down    # stop and keep the data

Submit a job:

    curl -X POST http://127.0.0.1:8080/v1/jobs \
      -H 'Idempotency-Key: my-first-job' -H 'Content-Type: application/json' \
      -d '{"job_type": "ledger.credit", "payload": {"account": "a1", "amount": 5}}'

Job types are listed in `contracts/job-types.json`. `invoice.settle` is the Java
counterpart of `ledger.credit` and takes `invoice` and `amount`.

## Results

Targets are in PLAN.md. None of the four headline results has been measured.
Files from the phase 0 database test are in `results/`; that test covers
Postgres only and is not a scheduler throughput result.
