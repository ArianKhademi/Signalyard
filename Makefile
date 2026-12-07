SHELL := /bin/bash
COMPOSE := docker compose -f deploy/compose/docker-compose.yml
# testcontainers on Docker Desktop for macOS advertises 0.0.0.0 without this.
export TESTCONTAINERS_HOST_OVERRIDE ?= 127.0.0.1

.PHONY: build test test-integration lint rules-test up down smoke kind-up kind-deploy kind-down harness campaign results-table

build:
	go build -o bin/ ./cmd/...

test:
	go test -race ./...

test-integration:
	go test -tags integration -count=1 -timeout 15m -v ./test/integration/

lint:
	gofmt -l . | (! grep .)
	go vet ./...
	go vet -tags integration ./test/integration/

# Rules are copied into an image rather than bind-mounted (bind mounts from
# ~/Documents prompt for permission on macOS Docker Desktop).
rules-test:
	printf 'FROM prom/prometheus:v3.16.0\nCOPY . /alerts\n' | docker build -q -t signalyard-rules-test -f- deploy/alerts >/dev/null
	docker run --rm --entrypoint /bin/promtool signalyard-rules-test check rules /alerts/signalyard-alerts.yaml
	docker run --rm --entrypoint /bin/promtool -w /alerts signalyard-rules-test test rules tests.yaml

# --- docker compose path -----------------------------------------------------
up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down -v

smoke: build
	./bin/loadgen -endpoint localhost:14317 -opensearch http://localhost:19200 -prometheus http://localhost:19090 \
	  -rate 2000 -duration 30s -metric-series 200 -scenario smoke

# --- kind path ---------------------------------------------------------------
kind-up:
	./deploy/kind/up.sh

kind-deploy:
	./deploy/kind/deploy.sh

kind-down:
	kind delete cluster --name signalyard

# Load and chaos harness against kind (see README "Load and chaos harness").
SCENARIO ?= baseline
RATE ?= 5000
DURATION ?= 120
harness:
	scripts/harness/run.sh $(SCENARIO) $(RATE) $(DURATION)

campaign:
	scripts/harness/campaign.sh

results-table:
	go run ./tools/resultstable $$(ls -d results/runs/*)
