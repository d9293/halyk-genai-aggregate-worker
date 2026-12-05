CONFIG ?= dev.env

.PHONY: run test test-integration mocks fmt vet check docker \
	db-source-init db-source-drop db-reset rebuild-year check-transfer sonar

IMAGE ?= halyk-genai-aggregate-worker:local
PSQL := docker exec -i infra-postgres psql -q -v ON_ERROR_STOP=1 -U admin -d postgres

run: ## Run the worker with $(CONFIG): catch-up now, then every WORKER_INTERVAL; polls aggregation_command
	go run . --config_file $(CONFIG)

rebuild-year: ## LOCAL: request a rebuild of YEAR=YYYY the way the API app does (the running worker picks it up)
	@test -n "$(YEAR)" || { echo "usage: make rebuild-year YEAR=2025"; exit 2; }
	$(PSQL) -c "INSERT INTO aggregation_command (command_id, action, year, requested_by) VALUES (gen_random_uuid(), 'rebuild_year', $(YEAR), 'make')"
	$(PSQL) -c "SELECT command_id, year, status, created_at FROM aggregation_command ORDER BY created_at DESC LIMIT 1"

check-transfer: ## LOCAL: check aggregation_transfer against the source; top payers/recipients of CLIENT (default: the busiest)
	$(PSQL) $(if $(CLIENT),-v client=$(CLIENT)) < scripts/check_transfer.sql

docker: ## Build the Docker image $(IMAGE)
	docker build -t $(IMAGE) .

test: ## Run all tests with the race detector (integration tests are skipped)
	go test -race ./...

TEST_PG := aggregate-worker-test-pg

test-integration: ## Run all tests, including integration tests against a throwaway Postgres 17 in Docker
	@docker rm -f $(TEST_PG) >/dev/null 2>&1 || true
	@docker run -d --rm --name $(TEST_PG) -p 55433:5432 -e POSTGRES_USER=admin -e POSTGRES_PASSWORD=admin postgres:17-alpine >/dev/null
	@# TCP only answers once initialization is finished.
	@until docker exec $(TEST_PG) pg_isready -q -h 127.0.0.1 -U admin; do sleep 0.5; done
	@INTEGRATION_POSTGRES_URL=postgres://admin:admin@localhost:55433/postgres?sslmode=disable \
		go test -race -count=1 -p 1 $(TEST_FLAGS) ./... $(TEST_OUT); status=$$?; docker stop $(TEST_PG) >/dev/null; exit $$status

# Mock size: SIZE=big gives about 10 million rows; PAYMENTS_PER_DAY, CLIENTS and
# COUNTERPARTIES override single values.
MOCK_SIZE = $(if $(filter big,$(SIZE)),-v payments_per_day=6500 -v clients=20000 -v counterparties=100000) \
	$(if $(PAYMENTS_PER_DAY),-v payments_per_day=$(PAYMENTS_PER_DAY)) \
	$(if $(CLIENTS),-v clients=$(CLIENTS)) \
	$(if $(COUNTERPARTIES),-v counterparties=$(COUNTERPARTIES))

db-source-init: ## LOCAL ONLY: (re)create the mock source dm.v_bs_transaction_info on the infra Postgres (SIZE=big: ~10M rows)
	$(PSQL) $(MOCK_SIZE) < scripts/local/dm_source.sql

db-source-drop: ## LOCAL ONLY: drop the mock source schema dm
	$(PSQL) -c 'DROP SCHEMA IF EXISTS dm CASCADE'

db-reset: ## Drop the aggregation_* tables on the infra Postgres (all prepared data); the next run recreates them
	$(PSQL) -c 'DROP TABLE IF EXISTS aggregation_command, aggregation_transfer, aggregation_client, aggregation_processed_day, aggregation_state, aggregation_schema_migration'

SONAR_URL ?= http://sonarqube:9000
# Scanner token; by default from the local infra's .env. Exported, never echoed.
SONAR_TOKEN ?= $(shell sed -n 's/^SONAR_TOKEN=//p' $(HOME)/Documents/work/projects/infra/.env 2>/dev/null)
export SONAR_TOKEN
SCANNER := sonarsource/sonar-scanner-cli:12.2.0.4256_8.1.0

sonar: ## Tests with the throwaway Postgres and coverage, then analysis on the local SonarQube (infra)
	@mkdir -p .sonar
	$(MAKE) test-integration TEST_FLAGS="-coverpkg=./... -coverprofile=.sonar/coverage.out -json" TEST_OUT="> .sonar/tests.json"
	docker run --rm --network infra -e SONAR_HOST_URL=$(SONAR_URL) -e SONAR_TOKEN \
		-v "$(CURDIR):/usr/src" $(SCANNER)

mocks: ## Regenerate moq mocks (moq is pinned in the go:generate lines)
	go generate ./...

fmt:
	gofmt -w .

vet:
	go vet ./...

check: vet test ## Vet and test
