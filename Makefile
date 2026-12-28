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
	staticcheck ./...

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
