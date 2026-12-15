# Distributed Job Scheduler

Jobs submitted through a REST API run on Python and Java workers that can crash
at any time. Delivery is at least once, with idempotent effects.

**Status:** phase 0 (setup and risk check) is done. The scheduler is not built yet. See [PLAN.md](PLAN.md).

## Setup (macOS, Apple silicon)

    brew install colima docker docker-compose openjdk@21 kind kubectl k6 uv
    brew install hashicorp/tap/terraform
    make vm-up

The project uses its own Colima VM (`djs`) and does not touch your default one.

## Results

Targets are in PLAN.md. None of the four headline results has been measured.
Files from the phase 0 database test are in `results/`; that test covers
Postgres only and is not a scheduler throughput result.
