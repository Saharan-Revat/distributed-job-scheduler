# On a Mac, use this project's own Colima VM, never the default one.
ifeq ($(shell uname),Darwin)
export DOCKER_CONTEXT ?= colima-djs
export JAVA_HOME := /opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home
endif
export VERSION ?= $(shell git describe --always --dirty)
MVN := cd services/worker-java && ./mvnw -q

.PHONY: kind-up kind-down deploy k8s-crash-demo trace-demo crash-demo runtimes-demo worker-sql test-crash vm-up vm-down up down reset logs test test-unit lint demo spike-db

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
	docker compose logs -f api dispatcher worker-python worker-java

lint:
	uv run ruff check . && uv run ruff format --check .
	$(MVN) spotless:check

test-unit:
	uv run python -m pytest tests/unit
	$(MVN) test

test: ## Unit and integration tests (needs Docker)
	$(MVN) test
	uv run python -m pytest tests/unit tests/integration

test-crash: ## Kill real processes at every crash point (about 6 minutes)
	uv run python -m pytest tests/crash

demo: ## Phase 1: stop Kafka, submit 100 jobs, start Kafka, check all 100
	uv run --no-project scripts/demo_kafka_outage.py

crash-demo: ## Phase 2: kill -9 one Python and one Java worker mid-job and check every job
	uv run --no-project scripts/demo_worker_crash.py $(ARGS)

runtimes-demo: ## Phase 3: kill every worker of one language and check the other is unaffected
	uv run --no-project scripts/demo_runtimes.py

trace-demo: ## Phase 4: kill a job's worker, then read both attempts from one trace
	uv run --no-project scripts/demo_trace.py

kind-up: ## Phase 5: create the kind cluster and deploy everything (stop Compose first)
	scripts/kind-up.sh

deploy: ## Build and roll out to kind, and record it in the deployment history
	scripts/deploy.sh

kind-down: ## Delete the kind cluster and its data
	kind delete cluster --name djs

k8s-crash-demo: ## Phase 5: kill workers under load on kind, then reconcile every job
	uv run --no-project scripts/demo_k8s_crash.py $(ARGS)

worker-sql: ## Copy the Python worker's SQL to the Java worker
	uv run python scripts/export_worker_sql.py

spike-db: ## Phase 0: find the highest sustainable database rate
	./spikes/db-rate/run.sh
