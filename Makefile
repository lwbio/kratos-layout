GOHOSTOS:=$(shell go env GOHOSTOS)
GOPATH:=$(shell go env GOPATH)
API_LINTER_VERSION := v2.4.1
VERSION ?= $(shell git describe --tags --always 2>/dev/null || echo dev)

.PHONY: init
# init env
init:
	go install github.com/google/wire/cmd/wire@latest
	go install github.com/bufbuild/buf/cmd/buf@latest

.PHONY: config
# generate internal proto
config:
	buf generate --template buf.gen.config.yaml

.PHONY: api
# generate api proto
api:
	buf generate pkg --template '{"version":"v2","plugins":[{"local":["go","run","google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.11"],"out":".","opt":["module=github.com/go-kratos/kratos-layout"]}]}'
	buf generate pkg --path pkg/storage --template '{"version":"v2","plugins":[{"local":["go","run","google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2"],"out":".","opt":["module=github.com/go-kratos/kratos-layout"]}]}'
	buf generate --template buf.gen.yaml

.PHONY: lint
# format protobuf and Go source (excluding generated and third-party code)
lint:
	buf format -w api
	buf format -w internal
	buf format -w pkg
	find api cmd internal pkg -type f -name '*.go' ! -name '*.pb.go' ! -name 'wire_gen.go' -exec gofmt -w {} +

# validate public API contracts against Google AIP rules
.PHONY: lint-api
lint-api:
	@set -eu; descriptor=$$(mktemp); trap 'rm -f "$$descriptor"' EXIT; \
	buf build --as-file-descriptor-set -o "$$descriptor"; \
	go run github.com/googleapis/api-linter/v2/cmd/api-linter@$(API_LINTER_VERSION) \
		--descriptor-set-in "$$descriptor" --set-exit-status -I api $$(find api -name '*.proto' -printf '%P\n' | sort)

.PHONY: build
# build
build:
	mkdir -p bin/ && go build -ldflags "-X github.com/go-kratos/kratos-layout/pkg/project.Version=$(VERSION)" -o ./bin/ ./...

.PHONY: generate
# generate
generate:
	go generate ./...
	go mod tidy

.PHONY: all
# generate all
all:
	make api
	make config
	make generate

# show help
help:
	@echo ''
	@echo 'Usage:'
	@echo ' make [target]'
	@echo ''
	@echo 'Targets:'
	@awk '/^[a-zA-Z\-\_0-9]+:/ { \
	helpMessage = match(lastLine, /^# (.*)/); \
		if (helpMessage) { \
			helpCommand = substr($$1, 0, index($$1, ":")); \
			helpMessage = substr(lastLine, RSTART + 2, RLENGTH); \
			printf "\033[36m%-22s\033[0m %s\n", helpCommand,helpMessage; \
		} \
	} \
	{ lastLine = $$0 }' $(MAKEFILE_LIST)

.DEFAULT_GOAL := help
