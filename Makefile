GO      ?= go
BIN     := bin
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)

# The bucket for development: .env in this folder, if SPACEFS_ENV_FILE does not name another
# file. The programs themselves read only a file that is named.
ENV_FILE := $(or $(SPACEFS_ENV_FILE),$(if $(wildcard .env),$(CURDIR)/.env))

.PHONY: help build release test test-integration lint check-storage clean tidy

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  %-18s %s\n", $$1, $$2}'

build: ## Build ospacefs into bin/, and ospacefsd for scripts
	$(GO) build -ldflags "-X main.version=$(VERSION)" -o $(BIN)/ospacefsd ./cmd/ospacefsd
	$(GO) build -ldflags "-X main.version=$(VERSION)" -o $(BIN)/ospacefs ./cmd/ospacefs

release: ## Build the files of a release for Linux into dist/VERSION
	$(GO) run ./deploy/release -version "$(VERSION)" -time "$$(git log -1 --format=%ct)" -out "dist/$(VERSION)"

test: ## Run unit tests (no credentials needed)
	$(GO) test ./...

test-integration: ## Run storage integration tests against real R2 (.env required)
	SPACEFS_ENV_FILE="$(ENV_FILE)" $(GO) test -tags=integration ./internal/store/... -v

lint: ## gofmt + go vet + staticcheck
	@unformatted=$$($(GO) run mvdan.cc/gofumpt@latest -l . 2>/dev/null || gofmt -l .); \
	if [ -n "$$unformatted" ]; then echo "need formatting:"; echo "$$unformatted"; exit 1; fi
	$(GO) vet ./...
	$(GO) run honnef.co/go/tools/cmd/staticcheck@latest ./...

check-storage: build ## Probe object-storage connectivity using .env / config
	SPACEFS_ENV_FILE="$(ENV_FILE)" $(BIN)/ospacefs config verify

clean: ## Remove build artifacts
	rm -rf $(BIN)

tidy:
	$(GO) mod tidy
