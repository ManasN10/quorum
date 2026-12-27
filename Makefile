SHELL := /bin/bash
export GOBIN := $(CURDIR)/bin
export PATH := $(GOBIN):$(PATH)

STATICCHECK_VERSION := v0.8.2

.PHONY: setup tools hooks fmt lint test verify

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
	go test -race ./...

verify: lint test ## Format, vet, lint, race-enabled tests
