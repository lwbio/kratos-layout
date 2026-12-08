# Keep the default aligned with go.mod; CI derives GO_VERSION from setup-go.
ARG GO_VERSION=1.27.4
FROM golang:${GO_VERSION}-bookworm AS builder

WORKDIR /src
ENV GOTOOLCHAIN=local GOFLAGS=-mod=readonly

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .
ARG VERSION=dev
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -buildvcs=false \
      -ldflags="-s -w -X github.com/go-kratos/kratos-layout/pkg/project.Version=${VERSION}" -o /out/server ./cmd/server

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates tzdata \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /out/server /app/server
WORKDIR /app
USER 65532:65532

EXPOSE 8000 9000
ENTRYPOINT ["/app/server"]
CMD ["-conf", "/data/conf"]
