# All Docker commands use this project's own Colima VM, never the default one.
export DOCKER_CONTEXT := colima-djs
export JAVA_HOME := /opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home

.PHONY: vm-up vm-down spike-db

vm-up: ## Start the project VM (8 CPUs, 10 GB)
	colima start djs --cpus 8 --memory 10 --disk 60 --activate=false

vm-down: ## Stop the project VM and free its memory
	colima stop djs

spike-db: ## Phase 0: find the highest sustainable database rate
	./spikes/db-rate/run.sh
