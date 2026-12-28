SHELL := /bin/bash
export GOBIN := $(CURDIR)/bin
export PATH := $(GOBIN):$(PATH)

STATICCHECK_VERSION := v0.8.2

.PHONY: setup tools hooks fmt lint test verify sim mutant-commit mutants

setup: tools hooks ## Tools, modules, hooks
	go mod download

tools:
	@test -f bin/.staticcheck-$(STATICCHECK_VERSION) || { go install honnef.co/go/tools/cmd/staticcheck@$(STATICCHECK_VERSION) && touch bin/.staticcheck-$(STATICCHECK_VERSION); }

hooks:
	@if [ -d .git ]; then install -m 755 scripts/pre-commit .git/hooks/pre-commit; fi

fmt:
	gofmt -w .

lint: tools
	@bad=$$(gofmt -l .); if [ -n "$$bad" ]; then echo "needs gofmt: $$bad"; exit 1; fi
	go vet ./...
	bin/staticcheck ./...

test:
	SIM_SEEDS=2000 go test -race ./...

verify: lint test ## Format, vet, lint, race-enabled tests, 2,000 seeds

sim: ## SEEDS=n plays many seeds and can be resumed; SEED=n replays one with a trace
ifdef SEED
	@go run ./cmd/simrun -seed $(SEED)
else
	scripts/sim.sh $(or $(SEEDS),2000)
endif

mutant-commit: ## Build with the broken commit rule and find it
	scripts/mutant-commit.sh

mutants: ## Plant eleven bugs, one at a time, and check that each is found
	scripts/mutants.sh

.PHONY: generate image chaos bench down

generate: ## Go code from the .proto files (the result is in git)
	go install github.com/bufbuild/buf/cmd/buf@v1.76.0
	go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
	bin/buf generate

image: ## Container image with the server and Toxiproxy
	scripts/image.sh

chaos: ## MIN=n minutes of faults on real containers, then Porcupine
	scripts/chaos.sh $(or $(MIN),5)

bench: ## Failover time and throughput at 3 and 5 nodes
	scripts/bench.sh

down: ## Remove this project's containers and their disks
	docker compose -f deploy/compose.yaml --profile metrics down -v

.PHONY: mutant-chaos
mutant-chaos: ## Plant a stale-read bug in real servers and check that chaos finds it
	scripts/mutant-chaos.sh

.PHONY: demo report release-check clean-data
demo: ## Start 5 nodes, write, kill the leader, keep writing
	scripts/demo.sh

report: ## Copy measured numbers from results/ into README.md and docs/RESULTS.md
	go run ./cmd/report

release-check: ## Fresh clone, full verify, demo, numbers against files, note, secrets scan
	scripts/release-check.sh

clean-data: ## List rebuilt data with sizes, then delete it; results stay
	@if [ -d data ]; then du -sh data/* && rm -rf data; else echo "nothing to delete"; fi
