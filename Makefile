SHELL := /bin/bash

# Optional .env at the repo root (see .env.example). Variables can also be
# passed on the command line, e.g. `make up REPLAY_SPEED=10`.
ENV_FILE     := $(if $(wildcard .env),--env-file .env)
COMPOSE      := docker compose -f deploy/docker-compose.yml -p placar $(ENV_FILE)
GO_IMAGE     := golang:1.26-alpine
KAFKA_BIN    := /opt/kafka/bin
TOPIC        := match-events
# The repo root is not a module (only go.work), so `./...` does not work here:
# we match every workspace module by its import path prefix instead.
GO_PACKAGES  := github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/...
GO_MODULES   := pkg/events pkg/config pkg/livestate services/ingestion-api services/consumers services/web-server

# Use the local Go toolchain when available; otherwise run Go inside a container
# (as the current user, so generated files are not owned by root).
ifeq ($(shell command -v go 2>/dev/null),)
GO_CACHE := $(HOME)/.cache/placar-go
GO := mkdir -p $(GO_CACHE) && docker run --rm -u $(shell id -u):$(shell id -g) \
	-v $(CURDIR):/src -w /src -v $(GO_CACHE):/cache \
	-e GOCACHE=/cache/build -e GOMODCACHE=/cache/mod -e CGO_ENABLED=0 \
	$(GO_IMAGE) go
else
GO := go
endif

.DEFAULT_GOAL := help

.PHONY: help
help: ## List available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

## ---------- Infrastructure ----------

.PHONY: up
up: ## Start the whole stack (detached)
	$(COMPOSE) up -d --build --wait

.PHONY: down
down: ## Stop the stack (keeps volumes)
	$(COMPOSE) down

.PHONY: reset
reset: ## Stop the stack and DELETE all volumes (Kafka, Postgres, Redis data)
	$(COMPOSE) down -v

.PHONY: ps
ps: ## Show container status (including finished one-shot jobs)
	$(COMPOSE) ps -a --format "table {{.Service}}\t{{.Status}}\t{{.Ports}}"

.PHONY: logs
logs: ## Follow logs (use s=<service> to filter)
	$(COMPOSE) logs -f $(s)

## ---------- Inspection ----------

.PHONY: status
status: ## Show IngestionAPI status (providers, last sequence per match)
	@curl -fsS localhost:8081/status | python3 -m json.tool

.PHONY: admin
admin: ## Admin page to create matches and events by hand (PROVIDER=manual|both)
	@echo "http://localhost:8081/admin"

.PHONY: matches
matches: ## List matches from the WebServer (GET /matches)
	@curl -fsS localhost:8080/matches | python3 -m json.tool --no-ensure-ascii

.PHONY: watch
watch: ## Follow the SSE stream of a match (id=<match_id>, see make matches)
	@test -n "$(id)" || { echo "usage: make watch id=<match_id>"; exit 1; }
	curl -sN localhost:8080/matches/$(id)/events

.PHONY: topics
topics: ## Describe the match-events topic
	$(COMPOSE) exec kafka $(KAFKA_BIN)/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic $(TOPIC)

.PHONY: tail
tail: ## Print messages from match-events with key and partition
	$(COMPOSE) exec kafka $(KAFKA_BIN)/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
		--topic $(TOPIC) --from-beginning \
		--property print.key=true --property print.partition=true

.PHONY: groups
groups: ## Describe all consumer groups (lag per partition)
	$(COMPOSE) exec kafka $(KAFKA_BIN)/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups

.PHONY: subscribe
subscribe: ## Follow Redis Pub/Sub (default channel: matches; or ch=match:<match_id>)
	$(COMPOSE) exec redis redis-cli SUBSCRIBE $(or $(ch),matches)

.PHONY: psql
psql: ## Open psql in the Postgres container
	$(COMPOSE) exec postgres psql -U placar -d placar

.PHONY: redis-cli
redis-cli: ## Open redis-cli in the Redis container
	$(COMPOSE) exec redis redis-cli

## ---------- Go ----------

.PHONY: test
test: ## Run Go tests for all modules
	$(GO) test $(GO_PACKAGES)

.PHONY: vet
vet: ## Run go vet for all modules
	$(GO) vet $(GO_PACKAGES)

.PHONY: fmt
fmt: ## Format Go code
	@for m in $(GO_MODULES); do $(GO) -C $$m fmt ./... || exit 1; done

.PHONY: tidy
tidy: ## Run go mod tidy in every module
	@for m in $(GO_MODULES); do \
		echo "tidy $$m"; \
		$(GO) -C $$m mod tidy || exit 1; \
	done

## ---------- Frontend (web/, needs Node 22+) ----------

.PHONY: web-install
web-install: ## Install frontend dependencies
	npm --prefix web ci

.PHONY: web-dev
web-dev: ## Run the Vite dev server on :5173 (needs the stack up for /api)
	npm --prefix web run dev

.PHONY: web-test
web-test: ## Run frontend unit tests and the type check
	npm --prefix web test
	npm --prefix web run typecheck

.PHONY: web-build
web-build: ## Build the frontend into web/dist
	npm --prefix web run build
