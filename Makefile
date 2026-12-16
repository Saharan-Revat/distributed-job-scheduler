# On a Mac, use this project's own Colima VM, never the default one.
ifeq ($(shell uname),Darwin)
export DOCKER_CONTEXT ?= colima-djs
endif
export VERSION ?= $(shell git describe --always --dirty)
export JAVA_HOME := /opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home

.PHONY: vm-up vm-down up down reset logs test test-unit lint demo spike-db

vm-up: ## Start the project VM (8 CPUs, 10 GB)
	colima start djs --cpus 8 --memory 10 --disk 60 --activate=false

vm-down: ## Stop the project VM and free its memory
	colima stop djs

up: ## Build and start everything
	docker compose up -d --build --wait

down: ## Stop everything and keep the data
	docker compose down

reset: ## Stop everything and DELETE this project's data
	docker compose down -v

logs:
	docker compose logs -f api dispatcher worker-python

lint:
	uv run ruff check . && uv run ruff format --check .

test-unit:
	uv run pytest tests/unit

test: ## Unit and integration tests (needs Docker)
	uv run pytest

demo: ## Phase 1: stop Kafka, submit 100 jobs, start Kafka, check all 100
	uv run --no-project scripts/demo_kafka_outage.py

spike-db: ## Phase 0: find the highest sustainable database rate
	./spikes/db-rate/run.sh
