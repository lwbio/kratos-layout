GOHOSTOS:=$(shell go env GOHOSTOS)
GOPATH:=$(shell go env GOPATH)
KIT_MODULE := github.com/lwbio/kit
KIT_PROTOS := aip/list.proto pubsub/pubsub.proto validate/validate.proto
PROTOMCP_MODULE := github.com/gdsoumya/protomcp
PROTOMCP_PROTO := protomcp/v1/annotations.proto
API_LINTER_VERSION := v2.4.1
VERSION ?= $(shell git describe --tags --always 2>/dev/null || echo dev)

.PHONY: init
# init env
init:
	go install github.com/google/wire/cmd/wire@latest
	go install github.com/bufbuild/buf/cmd/buf@latest

.PHONY: proto-deps
# prepare shared Proto definitions from the selected Go modules
proto-deps:
	@set -eu; go mod download $(KIT_MODULE) $(PROTOMCP_MODULE); \
	kit_dir=$$(go list -m -f '{{.Dir}}' $(KIT_MODULE)); \
	protomcp_dir=$$(go list -m -f '{{.Dir}}' $(PROTOMCP_MODULE)); \
	install_proto() { \
		mkdir -p "proto-deps/$$(dirname "$$2")"; \
		install -m 644 "$$1/$$2" "proto-deps/$$2"; \
	}; \
	for proto in $(KIT_PROTOS); do \
		install_proto "$$kit_dir" "$$proto"; \
	done; \
	install_proto "$$protomcp_dir/proto" "$(PROTOMCP_PROTO)"

.PHONY: config
# generate internal proto
config: proto-deps
	buf generate --template buf.gen.config.yaml

.PHONY: api
# generate api proto
api: proto-deps
	buf generate --template buf.gen.yaml

.PHONY: lint
# format protobuf and Go source (excluding generated and third-party code)
lint:
	buf format -w api
	buf format -w internal
	find api cmd internal -type f -name '*.go' ! -name '*.pb.go' ! -name 'wire_gen.go' -exec gofmt -w {} +

# validate public API contracts against Google AIP rules
.PHONY: lint-api
lint-api: proto-deps
	@set -eu; descriptor=$$(mktemp); trap 'rm -f "$$descriptor"' EXIT; \
	buf build --as-file-descriptor-set -o "$$descriptor"; \
	go run github.com/googleapis/api-linter/v2/cmd/api-linter@$(API_LINTER_VERSION) \
		--descriptor-set-in "$$descriptor" --set-exit-status -I api $$(find api -name '*.proto' -printf '%P\n' | sort)

.PHONY: build
# build
build:
	mkdir -p bin/ && go build -ldflags "-X github.com/lwbio/kit/project.Version=$(VERSION)" -o ./bin/ ./...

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
