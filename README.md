# Kratos Project Template

A project template for creating new Kratos services with HTTP and gRPC
transports, protobuf-first APIs, Wire dependency injection, OpenAPI generation,
and a small CRUD example.

Use this repository as a starting point for a new service. The included sample
resource is only reference code for API shape, layering, code generation, and
testing. Replace it with your own domain model when creating a real project.

## Create a New Project

Install Go 1.27.4 or newer, Python 3, Buf, Make, and the Kratos CLI, then run:

```bash
kratos new order -r https://github.com/lwbio/kratos-layout.git
cd order
./init.sh --module example.com/acme/order
```

The initializer updates module references, build injection paths, the application
name, and the default messaging namespace. Use `--name` to set the application
name independently of the module path, for example:

```bash
./init.sh --module example.com/acme/order --name order-api
```

The name is used for the service, default messaging namespace, and CI image and
container names. When `--name` is omitted, it comes from the last module segment
(excluding a major version suffix such as `/v2`). The initializer restores
`cmd/server` and copies CI workflows from `.template/github`, because `kratos new`
skips `.github`. Maintain that workflow template alongside the repository workflow.

Generated projects use the same pinned GitHub version of protomcp as the
scaffold. Initialization regenerates protobuf descriptors
and Wire, tidies dependencies, and builds all packages. Repeating the command with
the same module is supported; rerun it after correcting a failed generation step.
It requires network access for uncached dependencies.

Todo and protobuf resource names remain unchanged. Shared Go packages, Proto
sources, and the resource name generator come from the pinned
`github.com/lwbio/kit` module. The Makefile prepares shared Proto sources in
`proto-deps/` from the pinned Go modules before API generation or linting.
If an editor resolves Proto imports through include paths, run `make proto-deps`
and add `proto-deps/` to its include paths.

## What Is Included

- Kratos HTTP and gRPC server setup.
- Protobuf API definitions and generated Go code.
- OpenAPI generation.
- Wire-based dependency injection.
- Layered `service`, `biz`, and `data` packages.
- GORM persistence with MySQL and SQLite repository tests.
- A shared Redis client owned by data, with a local Compose service.
- Todo events through `github.com/lwbio/kit/pubsub` pubsub and RabbitMQ 4.2+.
- Tests for storage, domain publication, and streaming behavior.
- Server-streaming and bidirectional-streaming examples.
- Five generated Todo MCP tools, mounted at `/mcp` over Streamable HTTP.

## Project Layout

```text
api/                  Protobuf APIs and generated bindings
cmd/                  Application entrypoints
configs/              Local configuration
internal/server/      HTTP (including MCP), gRPC, and subscriber construction
internal/service/     Transport-facing service methods
internal/biz/         Usecases, entities, errors, repository interfaces
internal/data/        Shared clients, repositories, and event delivery
proto-deps/           Shared Protobuf sources prepared by Make (ignored by Git)
openapi.yaml          Generated OpenAPI document
```

Keep related example code together: `data/data.go` owns all shared clients,
`data/todo.go` contains persistence and SQL filtering, and `data/todo_events.go`
contains local Watch delivery and `PubRepo`, which converts and publishes broker
events using the shared Runtime. Todo usecases and transport
handlers live in each layer's `todo.go`. Generic filter compilation lives in
`kit/aip/filtering`; its `gorm` adapter produces bound WHERE expressions.
Data owns Todo field types, column mappings, and Watch value extraction. Biz
passes `filtering.Filter` through without compiling expressions. MCP handler construction and tool middleware live in
`server/mcp.go`; its HTTP mount remains in `server/http.go`.
Data unit tests share `data/data_test.go`; integration tests
remain separate because they require external services and a build tag.

## API Template Practices

The sample CRUD API demonstrates common conventions for Kratos projects:

- Resource-oriented methods: create, get, list, update, delete.
- HTTP annotations with `google.api.http`.
- Required fields with `google.api.field_behavior`.
- List requests with `page_size`, `page_token`, `filter`, and `order_by`.
- Protobuf-declared list parsing with `kit/aip`, using `go.einride.tech/aip` internally.
- Partial updates with `google.protobuf.FieldMask` and `fieldmask.Update`.
- Streaming RPC definitions for one-way and bidirectional streams.

The data layer translates AIP filters into bound GORM queries. It preserves
UUIDv7 IDs, integer-status soft deletion, timestamp fields, and deterministic
pagination. GORM models remain private to `internal/data`.

MySQL 8.0+ uses `utf8mb4_0900_bin` for case-sensitive, no-padding string
comparisons, matching live-event filters. `auto_migrate` creates the development
schema; production schema changes should be applied separately. This change
assumes a fresh template database and does not migrate existing deployments.

## Development Commands

Go 1.27.4+ is required by the local pubsub implementation (typed subscriptions use
`subscriber.Subscribe(handler, event)` generic methods). Docker uses Go 1.27.4;
CI reads the required version from `go.mod`. With gvm, select it using
`gvm use go1.27.4` before building or regenerating code.

Install generators:

```bash
make init
```

Regenerate API bindings and OpenAPI:

```bash
make api
```

Regenerate config protobufs:

```bash
make config
```

Run all generation steps, Wire, and module cleanup:

```bash
make all
```

Build:

```bash
make build
```

Test:

```bash
go test ./...
```

## Run Locally

Publishing and subscription are implemented in `kit/pubsub`; no sibling async
checkout or external async module is required. Both the scaffold and initialized
projects use the pinned GitHub protomcp fork; no sibling checkout is required.

```bash
docker compose up -d --wait
go run ./cmd/server -conf ./configs
```

Compose supplies MySQL 8.0 and RabbitMQ 4.2, bound to localhost. Its credentials
are local development defaults. Override `KRATOS_DATABASE_SOURCE`, `KRATOS_RABBITMQ_URL`,
`KRATOS_MESSAGING_NAMESPACE`, and `KRATOS_INSTANCE_ID` through the environment for deployments.
Each simultaneously running instance needs a **different** `INSTANCE_ID`, stable
across restarts. The default `local-1` is for one local process only. Instances
sharing an ID compete for one queue instead of each receiving all events.
All instances in the same application share the namespace.

`data.NewData` initializes and owns the shared `*pubsub.Runtime`.
`internal/server/NewSubServer` registers service handlers on that existing client
and returns `*pubsub.Subscriber`. The data-layer Publisher uses the same client. The entrypoint registers it
alongside HTTP/gRPC using `kratos.Server(gs, hs, ss)`; Kratos calls Start/Stop.
Transport startup is concurrent, so callers should wait for application readiness
before sending writes. Startup fails if the database or broker is unavailable.
Wire cleanup closes the event dispatcher after the application and scheduled tasks
exit. Individual Watch handlers release their own subscriptions. Active Watch
connections may consume the 10-second shutdown timeout before servers force-close
them; there is no early global Watch shutdown callback.
Kratos stops the Subscriber, which stops the shared Runtime. Data cleanup also releases clients on construction/startup
failure. Only cmd binds Data to the server's PubSubClient interface; data has no
server dependency. Publisher and subscriber share the client initialized by Data. Remove local containers with `docker compose down -v`.

Default local ports are configured in `configs/config.yaml`:

- HTTP: `0.0.0.0:8000`
- gRPC: `0.0.0.0:9000`

## Redis

`data.Data` owns a shared `*redis.Client` (`d.rdb`) for repositories. The local
Compose configuration starts Redis on `127.0.0.1:6379`; `REDIS_PORT` overrides
the host port. Set `KRATOS_REDIS_ADDR` for the application's address, for example
`127.0.0.1:16379` or `redis://user:password@host:6379/1`; `rediss://` enables TLS.
Provide credentials through the environment rather than committing them.

The client connects lazily on first use and is closed during data cleanup.
Explicit `read_timeout` / `write_timeout` values must be positive; when omitted,
URL options or go-redis defaults apply. Omit the Redis configuration or use an
empty address to disable the client. Repositories reuse `d.rdb`. Redis is also the default request-idempotency backend;
when disabled, keyed Redis-mode requests fail closed, while unkeyed and SQL-mode
requests remain available.

## MCP Tools

The HTTP server exposes MCP Streamable HTTP at `http://127.0.0.1:8000/mcp`.
`server.NewMCPServer` registers generated tools using a gRPC client; each call
passes through the existing Todo service/usecase/repository. `data.Data` creates,
shares, and closes the outbound gRPC connection. Only cmd binds the data and
server interfaces with Wire. There is no additional MCP listener or data-to-server
import.

The local example enables MCP by default:

```yaml
server:
  mcp:
    enabled: true
    grpc_target: 127.0.0.1:9000
    timeout: 5s
```

Use `KRATOS_MCP_ENABLED=false` to disable both the endpoint and outbound client.
Override the address with `KRATOS_MCP_GRPC_TARGET`; it must be dialable, rather
than a wildcard such as `0.0.0.0:9000`. The client is created lazily, so startup
does not wait for the process's own gRPC listener. This template uses plaintext
for the trusted local gRPC hop. If changing it to a remote backend, configure
transport credentials for that deployment.

| Tool | Behavior |
| --- | --- |
| `TodoService_CreateTodo` | Creates a Todo; the server assigns its ID and timestamps. |
| `TodoService_GetTodo` | Reads one Todo by ID; marked read-only and idempotent. |
| `TodoService_ListTodos` | Lists a page with the existing AIP filter/order syntax; marked read-only and idempotent. |
| `TodoService_UpdateTodo` | Applies an update mask; marked destructive. |
| `TodoService_DeleteTodo` | Soft-deletes a Todo; marked destructive. |

WatchTodos and SyncTodos are not MCP tools. No resources, prompts, or stdio
transport are added. The endpoint is stateless and returns JSON responses, which
is sufficient for these unary tools. Point a Streamable HTTP MCP client at the
URL above to initialize, discover tools, and call them. For a quick stateless
inspection after starting the service:

```bash
curl http://127.0.0.1:8000/mcp \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}'
```

Tool arguments use protobuf JSON field names. For example, call
`TodoService_CreateTodo` with `{"parent":"projects/default","todo":{"title":"Try MCP"}}`. For a partial
update, call `TodoService_UpdateTodo` with
`{"todo":{"name":"projects/default/todos/<returned-uuid>","completed":true},"updateMask":"completed"}`.
A protobuf FieldMask is a comma-separated JSON string, not an array of paths.

No authentication or permissions system is added. The endpoint includes write
operations; connect it to the deployment's authentication layer before exposing
it outside the local example. MCP tool annotations are client hints, not access
controls. The current gRPC service and its validation remain the authority for
request behavior.

Tool calls have the MCP-configured deadline, and the upstream gRPC server's own
timeout still applies. Business errors are reported as MCP tool failures. The
adapter also returns deadline/cancellation as tool failures: the pinned protomcp
protocol error codes for those cases collide with the pinned SDK's connection
closure codes. A timeout therefore does not masquerade as a closed MCP session.

### Generation and dependency pin

`make api` generates `todo.mcp.pb.go` from the five opt-in annotations in
`api/todo/v1/todo.proto`. Unannotated RPCs remain unexposed. `make all` also refreshes
configuration protobufs and Wire; never hand-edit generated MCP code.

After initialization, runtime and `protoc-gen-mcp` use the pinned GitHub fork
`github.com/lwbio/protomcp@v0.0.0-20261208073734-15f2d8438422`. The fork declares
`github.com/gdsoumya/protomcp`, so imports retain that identity through a Go module
replacement. The Go tool directive and `go tool protoc-gen-mcp` use the same
replacement. No globally installed generator or sibling checkout is needed for
initialized projects. Make takes `protomcp/v1/annotations.proto` from the same
Go module replacement, so the annotations and generator use the same version.

## Idempotent Writes (AIP-155)

CreateTodo, UpdateTodo, and DeleteTodo accept an optional `request_id` (protobuf)
or `requestId` (JSON). Use a hyphenated UUIDv4. Generate it once for a
logical write and reuse it unchanged on retries, with the same arguments. A new
logical write needs a new ID. Omitting it preserves the original behavior.

Request validation is registered as `kit/validate.Validator()` before idempotency
in HTTP and gRPC. It combines AIP REQUIRED annotations with Protovalidate rules,
returns the first `400 / VALIDATOR` error with a field path, and never modifies
requests. The engine is shared; RPC input rules are compiled and checked at server
construction. Invalid rules prevent startup. The gRPC stream adapter validates
received messages after decoding, including Watch's initial request; Sync commands
also pass through the local unary RPC validation.

Titles must contain a non-whitespace character and have at most 20 Unicode code
points; content may be empty and has a maximum of 200. Create checks both fields.
Update checks only fields selected by its mask, with a single `*` selecting all
mutable fields. Resource IDs must be nonzero UUIDs. Optional request_id must be a
hyphenated UUIDv4 when present (either letter case); deduplication compares UUIDs
case-insensitively. List and Watch default page_size to 20 when zero and clamp
values above 100 to 100. Negative values are rejected.
Filter/order/token parsing remains in service. Biz retains business-state checks, but does not duplicate ordinary field rules.
Internal callers must validate inputs before invoking a usecase; validation itself
performs no storage lookup or business-state checks.

The default is Redis middleware in `kit/idem`, shared by unary HTTP, gRPC and MCP requests. Server only registers the middleware;
Declarative request validation lives in proto; DTO conversion remains in service. Redis storage is implemented
inside the same package and borrows the client created and closed by Data.

```go
mw := idem.Server(d.Cache(),
    idem.WithPrefix("order:idem:"),
    idem.WithOperations(
        v1.OperationTodoServiceCreateTodo,
        v1.OperationTodoServiceUpdateTodo,
        v1.OperationTodoServiceDeleteTodo,
    ),
)
```

The default operation allowlist is empty. Only exact listed RPCs are protected;
unlisted operations and requests without request_id pass through. The template
opts its three write RPCs in through `internal/server/http.go` and `internal/server/grpc.go`, not runtime
configuration. Operation comes from the transport; its protobuf method descriptor
determines the response type. With a nonempty allowlist, a keyed request missing
transport identity fails closed. There is no Client middleware: callers generate
and retain the same request_id across retries of one logical operation.

Fingerprint is SHA-256 of the complete deterministic protobuf encoding, including
request_id. The digest canonicalizes only request_id UUID casing; all other
fields retain their original representation, and the request is never modified.
FieldMask ordering, duplicate paths and wildcard spelling can affect the digest.
Retries must preserve the original request. The key is request_id alone within
a prefix; operation and fingerprint must both match.

`Server` constructs its Redis store internally and defaults to prefix `idem:requests:`; `WithPrefix` replaces it
verbatim, including any delimiter. Applications sharing a Redis DB and prefix share
the ID space. An atomic Lua claim creates PROCESSING with a 24-hour TTL. There is
no lease, heartbeat, or automatic takeover. A process crash leaves PROCESSING
until expiration. Server options are `WithOperations`, `WithPrefix`, and `WithFinalizeTimeout`; invalid timeout
settings panic during construction. Errors use Kratos codes and generic reasons
defined inside idem, without business-layer mappings.
The package has no exported Handler and never constructs or closes the Redis client.

This fingerprint format and default prefix differ from the earlier implementation.
Existing records are not migrated: preserve the namespace and plan a cutover before
switching a deployed service; changing prefixes can allow an old request to execute again.

Sync converts each command into a CRUD request and directly calls the matching
TodoService method. It preserves stream cancellation and stops at the first error.
These internal calls do not run unary validation or idempotency middleware:
request_id does not deduplicate Sync commands, and delegated Todo fields do not
receive unary field validation. Existing stream-entry and service/biz checks remain.
The MCP constructor owns its local gRPC connection and returns Wire cleanup.
Disabled MCP creates no connection; Data only owns storage and messaging clients.

The middleware does not wrap `next` in a database transaction: biz retains its
own transactions, external calls, and post-commit publication.

| State / condition | Response to the caller |
| --- | --- |
| SUCCEEDED | Replay the original protobuf response, even if the resource changed |
| PROCESSING | `REQUEST_PROCESSING` (HTTP 409); same-ID retries never execute again while retained |
| UNKNOWN | `REQUEST_UNKNOWN` (HTTP 409); verify the business result, do not automatically use a new ID |
| Claim/storage unavailable | `IDEMPOTENCY_UNAVAILABLE` (HTTP 503); do not run the business handler |
| Different operation or arguments | `REQUEST_ID_CONFLICT` (HTTP 400) |

Declarative validation runs before the middleware and does not consume the ID.
Remaining service/domain checks still run after idempotency starts. Once next starts, any
handler error (including NotFound), panic, or unpersistable response is treated
conservatively as UNKNOWN. If finalization fails, the caller receives UNKNOWN but
the stored state may remain PROCESSING (or already be SUCCEEDED after an ambiguous
network failure). Finalization has a separate two-second timeout after caller
cancellation. Panics are rethrown to transport recovery after attempting UNKNOWN.
A random execution token and atomic compare/update prevent a late execution from
overwriting a replacement record. Missing/expired records are never recreated by
finalization. Success starts a fresh 24-hour retention window; UNKNOWN retains the
claim's original expiry. There is no automatic recovery, query API or force-retry API.

After expiration or Redis data loss/eviction, the ID can execute again. Configure
Redis persistence and a no-eviction policy to reduce that risk; use business/downstream
idempotency for critical side effects. Redis idempotency alone cannot guarantee
external calls execute exactly once. Do not switch an operation's backend while
old request records remain valid without a deliberate migration/cutover.

For selected operations, the existing **biz same-transaction example** remains
an explicit code choice. In both HTTP and gRPC server constructors, remove the
selected RPC from `idem.WithOperations` and add it to
`idem.WithTransactionalOperations`. An operation must belong to only one list.
The template directly enables Redis for Create/Update/Delete; SQL is opt-in.
There is no separate policy object or YAML idempotency configuration.

The `kit/idem` middleware assembles `Request{ID, Operation, Fingerprint}` from
the transport operation and complete protobuf request. Service simply forwards
context. Biz reads the prepared identity using the generic `idem.Request` value
type, which contains no protobuf objects. MySQL's todo_mutations
stores the operation, fingerprint and domain result in the same transaction as CRUD.
Concurrent duplicates wait; failed transactions roll back the reservation and can
be retried. Successful results are retained 24 hours; replay does not publish events.
SQL expiry cleanup can be explicitly registered in `cmd/server/main.go` with `kit/scheduler`,
using hourly Redis-time batches and a 10-second execution timeout. Startup attempts
the current batch; historical batches are not replayed. Redis atomically coordinates
replicas using a task-wide 30-second lease (renewed every 10 seconds) and batch
records retained for 14 days. Each batch permits at most three attempts, with
5/10-second retry backoff and 5-second polling. Successful batches are not repeated;
new batches observed while an older batch runs are skipped. Tasks run independently.
Redis failures prevent new executions; renewal failure cancels the handler.
Tasks must honor cancellation and tolerate duplicates after lease expiry or Redis
failover. Shutdown joins handlers before Wire closes Redis and SQL.
Register additional tasks in main with a stable name, interval, timeout and handler.
Keep names/intervals stable across a rolling deployment; change schedules with a
coordinated rollout. Scheduler prefixes must distinguish environments sharing Redis.
No tasks or scheduler run by default. Registering cleanup requires Redis for scheduling; SQL idempotency itself only requires SQL. Event publication remains after
commit and is not atomic with the database transaction.

Unkeyed calls do not create request records. Direct service/usecase calls bypass
Redis middleware; Sync always uses the injected unary client and fails closed if
that client is absent.

MCP retry example (send this same argument object again if the response is lost):

```json
{
  "name": "TodoService_CreateTodo",
  "arguments": {
    "requestId": "f47ac10b-58cc-4372-a567-0e02b2c3d479",
    "todo": {"title": "Idempotent write"}
  }
}
```

HTTP write routes keep their current body mappings: `request_id` is a query
parameter for Create, Update, and Delete. The generated HTTP client handles this
automatically. MCP and SyncTodos carry `requestId` in their JSON request object.
The create tool remains conditionally idempotent; no unconditional MCP
`idempotent` hint is advertised.

The optional SQL-mode schema is created only by explicitly running
`idem.Migrate(ctx, d.DB(ctx))` during deployment. `data.database.auto_migrate`
creates only Todo storage.
For deployments with it disabled, apply this additive migration **before**
upgrading the application; no existing Todo data needs conversion:

```sql
CREATE TABLE IF NOT EXISTS todo_mutations (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  operation VARCHAR(255) NOT NULL,
  request_id CHAR(36) NOT NULL,
  fingerprint CHAR(64) NOT NULL,
  result LONGBLOB,
  created_at DATETIME(6) NOT NULL,
  expires_at DATETIME(6) NOT NULL,
  PRIMARY KEY (id),
  UNIQUE KEY mutation_request_id (request_id),
  KEY mutation_expiry (expires_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
```

If upgrading from the previous `(operation, request_id)` unique index, first
check for IDs that were used by multiple operations:

```sql
SELECT request_id, COUNT(*) FROM todo_mutations
GROUP BY request_id HAVING COUNT(*) > 1;
```

Resolve these records before switching the constraint; do not silently discard
unexpired successful results. When there are no duplicate IDs, apply:

```sql
ALTER TABLE todo_mutations
  ADD UNIQUE KEY mutation_request_id (request_id),
  DROP INDEX mutation_request;
```

The explicit idempotency migration adds the new unique index but does not remove the legacy composite
index; it fails if duplicate IDs exist. Apply the explicit migration above when
upgrading an existing table instead of relying on `CREATE TABLE IF NOT EXISTS`.

SQL mode now stores full RPC operation names. For an existing table, widen the
column before enabling it:

```sql
ALTER TABLE todo_mutations MODIFY operation VARCHAR(255) NOT NULL;
```

Legacy records used `created`/`updated`/`deleted`; coordinate their expiry or
migration before changing to canonical RPC names. Do not silently treat them as
new requests. Production migrations are performed separately from application startup.

This implements request identification as described by
[AIP-155](https://google.aip.dev/155), not a complete conversion of all routes to
Google resource naming conventions. Event publication remains best-effort after
commit: a crash can lose a notification, and replay deliberately does not
republish it. RabbitMQ redelivery is still possible. This change does not add
outbox delivery guarantees, etags, or consumer-side deduplication.

## Todo Events and Watch

Create, update, and delete publish distinct business events after the SQL
transaction commits. The broker schema lives in `api/todo/v1/event.proto`
and is generated by `make api`; biz remains protobuf-free.

| Enum | Message | Business payload |
| --- | --- | --- |
| `EVENT_TODO_CREATED` | `TodoCreatedEvent` | Created `todo` snapshot |
| `EVENT_TODO_UPDATED` | `TodoUpdatedEvent` | `before` and `after` snapshots |
| `EVENT_TODO_DELETED` | `TodoDeletedEvent` | Last active `before` snapshot |

Each message owns its event ID and `event_time`; no wire `action` string selects
its meaning. `(pubsub.v1.event_message)` binds each enum to its protobuf type, checked
by both publisher and typed subscriber. Consumers use subscriber.Subscribe with
DoSomethingOnTodoCreated, DoSomethingOnTodoUpdated, and DoSomethingOnTodoDeleted
methods on TodoService. Pubsub decodes the corresponding protobuf message;
service logs event ID, action, parent, and Todo ID directly, without business
validation or a usecase call.
The shared annotation is defined in `kit/pubsub/pubsub.proto`, with generated Go
bindings in `kit/pubsub/pubsubpb`. Consumers currently do not deliver live Watch notifications.

`biz.PubRepo` exposes `TodoCreated`, `TodoUpdated`, and `TodoDeleted`
with domain arguments. Its data implementation owns protobuf conversion, event IDs,
and timestamps; service only decodes incoming events. `biz.Transaction.ExecTx`
wraps locked before-image reads and CRUD. Explicit SQL-mode requests additionally
check and save request records in that transaction. Redis-mode and unkeyed writes
skip SQL request records. Delete events
use the observed state with deleted status and the notification time; their
updated timestamp is not the exact stored timestamp.
Publication has a two-second timeout independent of caller cancellation. A
publication failure is logged with event and Todo IDs; the committed write still
returns success. There is no transactional outbox: crash/failure gaps can lose
events. RabbitMQ delivery may duplicate or reorder events; message IDs alone do
not deduplicate them.

This replaces the former `EVENT_TODO_CHANGED`/`TodoChanged` envelope. Its enum
number and name are reserved, and the new events use independent routing keys.
Deploy publishers and consumers together and drain or remove obsolete
subscriptions/messages. Old changed-event and JSON payloads are not consumed by
the new subscriptions.

Each instance has three durable subscriptions:
`todo-watch.<INSTANCE_ID>.created`, `.updated`, and `.deleted`.
Consumers currently only log events in service; they do not forward
them to local Watch connections. Ordering across subscriptions is not guaranteed.
Retired instance subscriptions need operator cleanup in RabbitMQ; do not
generate a new instance ID on each restart. Malformed protobuf follows pubsub's dead-letter policy; consumers do not validate
event fields.

`WatchTodos` retains its snapshot and local streaming infrastructure, but broker
events currently do not produce live updates. Requery to obtain current state.

Each Watch has a 64-event buffer. Overflow ends that connection with
`RESOURCE_EXHAUSTED` (`TODO_WATCH_OVERFLOW`) instead of blocking broker consumers.
HTTP SSE writes also have a ten-second write deadline. Unary request timeouts
remain enabled; Watch streams use disconnect cancellation instead of that timeout.
Disconnected clients do not accumulate replayable per-client queues.
`SyncTodos` continues to echo only its own operations; its writes also publish
normal events consumed by the log-only handler.

## Integration Tests

Unit/storage tests need no broker. The optional integration test requires a
**disposable** MySQL database, RabbitMQ and Redis; it creates test records and durable
queues. With the local Compose services running:

```bash
go test -race ./...
TEST_DATABASE_SOURCE='root:root@tcp(127.0.0.1:3306)/test?parseTime=true&loc=UTC' \
TEST_RABBITMQ_URL='amqp://guest:guest@127.0.0.1:5672/' \
TEST_REDIS_ADDR=127.0.0.1:6379 \
go test -p 1 -race -tags=integration ./cmd/server \
  -run 'Test(MySQLRabbitMQTodoLifecycle|MCPTodoLifecycle|MySQLConcurrentIdempotency)$' -v
```

The integration test checks MySQL filtering and CRUD, two-instance message
consumption through business-handler logs, and successful writes during publication failure.
The MCP integration test uses the SDK client over HTTP and real gRPC to exercise
Todo CRUD, SQL filtering, field masks, validation, and error mapping against MySQL.
It checks replay across MCP, HTTP and gRPC in both Redis and SQL modes, and independent execution of SyncTodos commands. The concurrent
idempotency test uses independent MySQL pools and reconstructs services to check
persistence across restarts.

## Docker

```bash
# Run from this repository's root directory.
docker build --build-arg VERSION="$(git describe --tags --always)" -t <your-image-name> .
docker run --rm -p 8000:8000 -p 9000:9000 \
  -v </path/to/your/configs>:/data/conf:ro \
  <your-image-name>
```

The image runs as UID/GID `65532:65532`; mounted configuration files must be
readable by that user. Configuration is supplied at runtime, not bundled into the
image. Set database, RabbitMQ and Redis addresses to hosts reachable from inside
the container (the sample configuration's `127.0.0.1` addresses refer to the
container itself). Override arguments with `docker run <image> -conf <path>`.
The image defaults to version `dev` when `VERSION` is not supplied.

GitHub Actions runs dependency verification, vet, race tests, MySQL/RabbitMQ/Redis
integration tests, and builds and smoke-tests this runtime image, including
`/readyz`, `/healthz` and `/metrics`. Go is selected from `go.mod` and passed into
the Docker build. The workflow does not push images or deploy services.

## Observability

The application initializes OpenTelemetry before constructing clients. Logs are
JSON on stdout, with `service.name`, `service.version`, `service.id`, and trace/span
IDs when a context is available. Default service identity is `kratos-layout` / `dev`;
The application passes its `kit/project.Identity` to the components that use
it. The app name comes from `cmd/server/main.go`. Build flags can override
the version:

```sh
go build -ldflags "-X github.com/lwbio/kit/project.Version=x.y.z" ./cmd/server
```

Makefile and Dockerfile use the fixed linker path above. Messaging namespace and instance_id remain
independent configuration; instrumentation scopes identify stable package paths.

HTTP (including `/mcp`), gRPC unary/streaming, MCP tool calls, the internal MCP gRPC
client, GORM, Redis, and pubsub publishing/consumption participate in tracing.
W3C `traceparent`/`tracestate` and baggage propagate across supported transports.
HTTP and gRPC access logs report status and duration without request bodies.
Streaming request duration is measured when the stream ends. MCP tool failures
have their own outcome metric because an HTTP 200 can contain a tool error.
GORM spans exclude query variables and Redis spans exclude command arguments;
`data.database.debug` still enables SQL logging for development.

| Endpoint | Purpose |
| --- | --- |
| `GET /metrics` | Prometheus scrape: process/Go, HTTP/gRPC, storage pools, pubsub and application metrics |
| `GET /healthz` | Process liveness; independent of storage availability |
| `GET /readyz` | One-second bounded check of SQL, enabled Redis, and pubsub `Ready` state; returns 503 on failure |

Use `/readyz` for dependency readiness. The built-in gRPC health service retains
Kratos lifecycle semantics and does **not** replace this dependency check. Async
readiness uses its current connection state rather than publishing a probe event.
Probe and metrics requests are excluded from HTTP request tracing/access logging.

Prometheus should scrape `host:8000/metrics`. Application metric names before
Prometheus normalization include `mcp.tool.duration`, `mutation.requests`
(`executed`, `replay`, `conflict`, `error`), `mutation.cleanup.duration`,
`mutation.cleanup.deleted`, `mutation.cleanup.last_success`, and
`todo.watch.overflow`; `idempotency.executions` records Redis execution outcomes. Request IDs and Todo IDs are not metric labels. Existing
`pubsub.*` instrumentation shares this application's meter provider.

Trace export is enabled when either OTLP endpoint variable is set. For example,
with an existing OTLP/HTTP collector:

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 \
OTEL_TRACES_SAMPLER=parentbased_traceidratio \
OTEL_TRACES_SAMPLER_ARG=0.1 \
go run ./cmd/server -conf ./configs

curl -f http://127.0.0.1:8000/healthz
curl -f http://127.0.0.1:8000/readyz
curl -fsS http://127.0.0.1:8000/metrics
```

The exporter uses OTLP/HTTP protobuf, including standard
`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, headers and TLS environment options; these
variables do not use the `KRATOS_` prefix. Without an endpoint, traces still supply
log correlation but are not exported. Shutdown flushes telemetry after application
and data cleanup. No collector or dashboard is started by the template's Compose
file. Keep operational endpoints behind your deployment's network/access controls.

### AIP API contract checks

Run `make lint-api` to check every public proto using api-linter **v2.4.1**.
The target builds an import descriptor set with Buf, then fails on lint findings;
CI runs the same command. `make lint` remains the source-formatting command.

Project IDs contain 1–63 lowercase letters, digits or hyphens, start with a
letter, and end with a letter or digit. Todo IDs use canonical lowercase UUIDs.
Resource-name helpers are generated from google.api.resource and file-level
resource_definition annotations by kit/resourcename, invoked through Buf by
make api. The API package owns ProjectName and TodoName with flat string fields,
ParseProjectName/ParseTodoName, Validate, and String. No constructors, text
marshalling, or parent methods are generated. String formats without validation
and returns an empty string for nil; Validate rejects nil, empty variables, and
embedded slashes. Parsing does not normalize or URL-decode input.

Single patterns with complete variable segments and singleton static suffixes
are supported. Unsupported target definitions and Go symbol collisions fail
code generation. Dependencies are not generated. Unsupported resource references
(including external packages, wildcard types, child_type, and repeated fields)
are skipped with stderr diagnostics. Supported string references in the same Go
package generate methods such as req.ParseNameResource() and
req.ParseParentResource(); nil requests and empty optional fields return errors.

Service validates project ID and canonical UUID policies separately. Biz and
data use pointers to the generated value types; protobuf DTOs stay at the
service boundary. Storage converts UUID strings at its boundary.

Todo resources use `name: "projects/{project}/todos/{uuid}"`. Create and List use
`/v1/{parent=projects/*}/todos`; Get, PATCH Update and Delete use
`/v1/{name=projects/*/todos/*}`. Create, List and Watch require an explicit parent;
examples use `projects/default`. List additionally accepts `projects/-` to query
all projects in the current database. This template has no project authorization;
future authorization must constrain that query. Cross-project lists reject
explicit order_by and use ascending (parent, id) keyset pagination. Tokens bind
the parent scope and filter; page_size may change. Replies always contain actual
project names. Other operations require a concrete project. Database failures
fail the entire query rather than returning partial results.

Projects are query scopes without a
Project CRUD API or existence check. The response exposes
`create_time`, `update_time` and output-only `state`; List returns
`ListTodosResponse`. These replace the old id/status/timestamp fields and routes,
so HTTP, gRPC and MCP callers must regenerate/update their clients.

Omitting `update_mask` updates populated mutable fields; setting an empty mask
performs no write and emits no event. Output-only fields in masks are ignored.
Use an explicit mask to clear a string or set `completed` to false; `*` replaces
all mutable fields. Delete remains non-recoverable through the public API;
internal storage retains a tombstone. Watch uses `/v1/{parent=projects/*}/todos:watch` and the
Kratos WebSocket Sync example uses `/v1/todos:sync`.

Scoped lint exceptions are documented beside the affected declarations: this
data-plane example assigns IDs on the server, streaming RPCs share an event
envelope, Kratos generates WebSocket bindings from an HTTP annotation, and the
broker contract preserves its existing routing package and JSON field names.
These exceptions do not disable checks on the rest of the API.

### Field validation and partial updates

Length, UUID, format and nonblank rules are declared on their protobuf fields,
using predefined Protovalidate rules wherever possible: `string.max_len` for
lengths and `string.uuid` plus `string.pattern` for UUIDv4. The Unicode nonblank
title constraint also uses `string.pattern`. No Todo request uses message-level CEL.
`validate.Validator()` requires no RPC registration. A request with a
`google.protobuf.FieldMask update_mask` uses its `(validate.v1.fieldmask)`
annotation to identify the `object` and allowed mutable `rules`.
Invalid or missing mask annotations fail server initialization. The schema is cached.

`validate.UpdatePaths(req)` is shared by middleware and service. It returns the
effective paths without mutating the request, preserving idempotency fingerprints.
Only selected resource fields are validated during updates; resource identifiers
are always checked. Output-only fields are skipped. Outside updates, identifiers
may be omitted but are validated when supplied. Other request fields, including
request_id, are still validated normally.

Sync marks its resource and mask fields `(validate.v1.delegated) = true`: their
field validation is skipped at the stream boundary and is not re-run by direct
service calls. Other Sync fields are validated at receive time. Update masks still
pass through service conversion. Biz does not repeat length, format or nonblank checks.

The MCP generator supports partial-update input schemas. For
requests with `google.protobuf.FieldMask update_mask`, resource identifiers stay
required and constrained while mutable value validation is delegated to the
upstream mask-aware validator. Create and output schemas retain their constraints.
`make api` invokes the generator directly; no patch scripts are needed.

MCP tools advertise input schemas but do not execute their field rules or apply
input defaults. Generated handlers still decode ProtoJSON (rejecting unknown
fields and incompatible types) and clear output-only values before gRPC. The
gRPC `validate.Validator()` is the authoritative request validator for every
operation. Successful responses still undergo output schema validation after
result processors. Regenerate bindings when upgrading the MCP runtime/generator.

MCP input schema validation can be enabled with
`protomcp.WithToolInputValidation(true)` when calling `protomcp.New`.
The default is false; this template explicitly passes false in
`internal/server/mcp.go` to keep field validation in gRPC. Enabling the option
also enables SDK input defaults and validates the advertised schema (Update
resource value constraints still depend on the backend's field-mask handling).
Output validation and protobuf decoding are always retained.

Runtime and `go tool protoc-gen-mcp` resolve through the same pinned GitHub
replacement in `go.mod`. To develop protomcp locally, use a temporary Go workspace
or local replacement, then restore the pinned remote dependency before committing.
Run `make api` after changing the generator version.


### Shared list parsing

`kit/aip.Parse(req)` parses pagination, filtering and ordering without changing
its protobuf input. `ListTodos` and the `WatchTodos` initial snapshot both use it.
Field annotations in `kit/aip/list.proto` define endpoint-specific policies:

```proto
int32 page_size = 1 [
  (buf.validate.field).int32.gte = 0
];
string filter = 3 [
  (aip.v1.filtering) = {
    resource: "todo.v1.Todo"
    fields: ["title", "completed", "create_time"]
  }
];
string order_by = 4 [
  (aip.v1.ordering) = {
    resource: "todo.v1.Todo"
    fields: ["title", "create_time"]
  }
];
```

The resource must be linked into the binary's protobuf descriptor registry.
Fields use protobuf names; scalar types, timestamps and durations are inferred.
Repeated/map fields, unsigned integers, enums and other message-valued leaves
are currently rejected as policy errors. Invalid or missing annotations produce
Kratos `INTERNAL`; invalid request parameters produce `INVALID_ARGUMENT` with the
parameter name. Domain-specific filter execution checks remain in the Todo
compiler, and storage column mappings remain in data.

Pagination defaults are defined in `kit/aip/pagination`: zero uses the default
20; request sizes above the maximum 100 are capped. `aip.Parse(req)` retains the
token binding at the service boundary and exposes `List.Page` with only a size
and immutable cursor for the usecase/repo.

`kit/gormquery` owns sorting, seek predicates, fetching `Size + 1`,
trimming the extra row, and extracting the last returned row's cursor. Data
uses PO `SortableFields()` and `ReadOnlyFields()` methods with cached GORM
metadata. Primary keys are always sortable and read-only; other columns default
to writable and non-sortable. `Validate[T]` checks configuration at construction;
`Filter[T]`, `Find[T]` and `Updates[T]` share the cache without a repo model member. Invalid model
configuration fails repo construction. Service translates API time field names
to internal names for both List and Watch. API `name` filtering and ordering are
not supported; internal ID remains the pagination tie-breaker.
The repo and usecase return `(items, nextCursor, error)`; a nil `*pagination.Cursor` means no
next page. Data converts PO to DO and passes the cursor through. Biz adds the active-status filter; data applies only the supplied filter. Only service
calls `list.NextPageToken(nextCursor)` to format the response token. Watch reuses
the same query and ignores the next cursor. Base queries must not supply their
own ORDER BY, LIMIT or OFFSET. Nullable sort values are not currently supported.

Queries use lexicographic range predicates (including mixed ASC/DESC), never
`OFFSET`. A unique Todo ID is appended as a tie-breaker unless already ordered,
following the final requested sort direction (ascending by default). This lets
single-field descending sorts scan the same composite index backward.
Tokens carry the sort values, so deleting the anchor row does not break paging.

Tokens bind the parent, filter, order and other request fields with a deterministic
SHA-256 digest; page size may change. List tokens also work for Watch's initial
snapshot with the same query. Old offset and version-1 cursor tokens are rejected; restart at the first
page. The digest is not a signature. Tokens have no expiry, and pagination is not
a snapshot: concurrent changes to sorting/filtering fields can move rows between
pages. The schema adds parent/status/sort/ID indexes for default and common
single-field orders; arbitrary sort combinations and filters may need additional
indexes to avoid sorting or scanning costs.

Future middleware can call the same parser and attach the result with
`aip.NewContext(ctx, list)`. Consumers use `aip.FromContext(ctx)`; absence returns
`false` and never triggers implicit parsing. Treat the result and its nested
filter/order values as read-only. This template currently uses explicit parsing;
it does not install list middleware.


### Todo domain signatures

Required scope parameters are explicit; optional query/write settings remain
functional options. Create and Update fill the caller's domain object only on
success (including a saved-result replay) and return only an error:

```go
CreateTodo(ctx context.Context, parent *v1.ProjectName, todo *Todo, opts ...idem.WriteOption) error
GetTodo(ctx context.Context, name *v1.TodoName) (*Todo, error)
ListTodos(ctx context.Context, parent *v1.ProjectName, opts ...ListOption) ([]*Todo, error)
UpdateTodo(ctx context.Context, todo *Todo, fields []string, opts ...idem.WriteOption) error
DeleteTodo(ctx context.Context, name *v1.TodoName, opts ...idem.WriteOption) error
```

`Todo.Project` and the PO `Project` column both store the project ID.
Service converts API resource names at the transport boundary. Existing parent-column databases require a separate migration. The usecase supplies the repo
list scope by ANDing `project = "..."` into `ListOptions.Filter` and the create scope through `Todo.Project`:

```go
ListTodos(context.Context, ...ListOption) ([]*Todo, *pagination.Cursor, error)
CreateTodo(context.Context, *Todo) error
```

Repo `DeleteTodo` physically removes rows, including soft-deleted rows, scoped by
parent and ID. The usecase implements business deletion through
`repo.UpdateTodo(ctx, todo, []string{"status"})`, retaining the row and publishing
a deletion event with its last active snapshot through `TodoDeleted(ctx, todo)`. Biz controls Active → Deleted transitions; repositories do not impose status
policy. Public UpdateTodo keeps state read-only.

Repo lookup is named `GetTodo` and reads any status; biz checks visibility.
Biz reads and locks the row inside its transaction before checking state and
updating. Repo Update writes selected columns including zero values, fills the
written timestamp, and does not reread or start a transaction. Empty repo update
fields are a no-op; empty usecase update fields return the existing resource
without publishing an event. A full update must explicitly list all mutable fields. The service
continues to infer/expand API update masks before calling the usecase.
`WithRequest(Request{ID: requestID, Operation: operation, Fingerprint: fingerprint})` enables the SQL idempotency
example for non-transport callers, which must supply a fingerprint of their full
input including resource scope. For HTTP/gRPC, middleware fingerprints the complete
request, including parent/name; business code does not rebuild or rehash identity.
This is scope isolation, not an authorization system.

Parent is stored in Todo rows and broker snapshots, and Watch filters both the
snapshot and live events by parent. This changes resource names and routes;
regenerate clients and update event producers/consumers together. Existing local
rows and old event payloads without a parent are not assigned to projects/default
automatically. This template change does not migrate existing production data.

Broker event snapshots reuse the API `Todo` message (`name`, `state`,
`create_time`, `update_time`). This replaces the former `TodoState` wire format;
upgrade publishers and consumers together and drain or clear old queued events
before switching. Created events carry `todo`, updates carry `before/after`, and
deletions retain the last active `before` snapshot.

Event messages and the event enum use protobuf package `todo.v1`. Async event
operations therefore use `todo.v1.Event.EVENT_TODO_CREATED` (and the corresponding
UPDATED/DELETED names); publishers and subscribers must use the same package version.


SQL request replay uses a versioned result envelope: Create/Update store the
returned Todo, while Delete stores only a success marker. The usecases call `ExecTx(ctx, fn, idem.WithIdempotency(request, result))`; the data adapter delegates
request checks, replay and persistence to `kit/idem` within that transaction. After commit,
`ErrIdempotencyReplayed` identifies successful replay; usecases return success
without publishing another event. Ordinary ExecTx calls do no idempotency work.
Old unversioned `TodoChange` records are rejected rather than replayed or executed
again; existing deployments must expire or migrate those records before switching.


SQL idempotency initialization is explicit: use the normal `NewTransaction(d)`,
run `idem.Migrate(ctx, d.DB(ctx))` during deployment, then opt individual calls in
with `idem.WithIdempotency(request, &localResult)`. Normal Todo auto-migration
does not create the request table. A missing table fails the transaction without
executing the business callback. Optionally register a task calling `idem.CleanExpired(ctx, d.DB(ctx), time.Now())`
in main; the default task list is empty and starts no scheduler.
Zero-value requests use ordinary transactions. Nonzero requests require ID,
Operation and Fingerprint. Results must be non-nil pointers, or nil for success-only
operations; callers read them only after success or `ErrIdempotencyReplayed`.

Request identity, write/transaction options, the replay marker, SQL model,
serialization, metrics and Kratos errors live in `kit/idem`, with no dependency
on biz, service or data. Data supplies the transaction runner and context-bound
connection; biz retains resource checks and post-commit event publication.
Redis and SQL identity conflicts both use `REQUEST_ID_CONFLICT`.


The local pubsub runtime uses RabbitMQ 4.2+ quorum queues and confirmed mandatory
publishing. Each subscription has durable retry queues (default delays 1s, 10s,
60s) and a dead-letter queue. Permanent failures and exhausted retries go to
dead letters; malformed protobuf is a permanent failure. Delivery is at least
once: business consumers must tolerate duplicates. A publish outcome of
`ErrUnknown` is not evidence of failure; retry with the returned message ID only
when the caller accepts the possibility of duplicate delivery.

Wire headers use `pubsub-*`; event exchanges are
`<namespace>.pubsub.v1.events`, and subscription queues are
`<namespace>.pubsub.v1.event.<identity-hash>`. There is no legacy protocol support.
The runtime restores connections and individual consumers; readiness is false
while either is recovering. Subscriber Stop drains consumers, while Data cleanup
also stops the shared runtime on failed startup. Metrics use `pubsub.*` and the
instrumentation scope is the pubsub package path.

Run broker-backed pubsub tests against a disposable RabbitMQ 4.2+ instance:

```sh
# Run from a checkout of github.com/lwbio/kit.
PUBSUB_TEST_AMQP_URL=amqp://guest:guest@127.0.0.1:5672/ go test -race ./pubsub/...
```

## External Storage gRPC example

The standalone example contract is in `kit/storage/v1/storage.proto`. It has no
private module dependency and is not registered on this application's servers.
`make api` generates protobuf and gRPC bindings only for this contract.

Business code depends on `biz.Storager`; `data.NewStorage` adapts it to the remote
protocol. The adapter owns its connection independently of `Data`, returns the
interface plus a Wire cleanup, and uses OpenTelemetry client instrumentation.
External protobuf types remain inside the adapter; they do not cross the biz
interface. Wire injects `biz.Storager` into `biz.Usecase` through its constructor and stores it
as `uc.storager`. The startup object does not expose it. Todo RPCs are unchanged.

Configure the optional client under `service.storage`:

```yaml
service:
  storage:
    addr: ""                    # Empty disables the client.
    parent: projects/default
    insecure: true              # Explicit plaintext for local development.
    timeout: 5s                 # GetObjectUrl.
    transfer_timeout: 600s      # Entire upload/download, including reader usage.
```

Set `KRATOS_STORAGE_ADDR`, `KRATOS_STORAGE_PARENT`, and
`KRATOS_STORAGE_INSECURE` through the environment.
With `insecure: false`, the client validates TLS using the system CA store;
there is no token, mTLS, or forwarding of incoming credentials. Connections are
lazy: enabling the example does not make remote availability a startup or
readiness prerequisite. Calling the disabled client returns STORAGE_UNAVAILABLE.

`Upload` uses a client stream: first send parent/filename metadata, then content
chunks of at most 256 KiB, and finish with EOF. The external server must discard
interrupted partial uploads and commit only after EOF. `Download` consumes a
server stream incrementally and holds at most one content chunk. Empty files
are supported. There is no resume or automatic application retry. A lost upload
response can leave the commit outcome unknown; the API has no deduplication key.

For example, a business helper can use the interface without protobuf types:

```go
func copyThroughStorage(
    ctx context.Context,
    storage biz.Storager,
    src io.Reader,
    dst io.Writer,
) (string, error) {
    name, err := storage.Upload(ctx, "example.bin", src)
    if err != nil {
        return "", err
    }
    reader, err := storage.Download(ctx, name)
    if err != nil {
        return "", err
    }
    defer reader.Close()
    if _, err := io.Copy(dst, reader); err != nil {
        return "", err
    }
    return storage.GenLink(ctx, name)
}
```

Always close the returned download reader, including on partial reads; Close
cancels a blocked remote read. Upload does not close the supplied source. An
arbitrary blocking `io.Reader` cannot be interrupted by context alone, so callers
must provide cancellation-aware sources when necessary. Caller deadlines take
precedence over configured timeouts. Cancellation and deadline errors are
preserved; remote status messages are mapped to local errors without exposing
upstream internal details.

The existing data test file hosts a temporary gRPC server to exercise multi-chunk
and empty transfers, cancellation, deadlines, errors and cleanup:

```sh
go test -race ./internal/data -run '^TestStorage'
```

Shared outbound transport defaults live in `kit/grpcclient`:
`New(Config{Addr: addr, Insecure: insecure}, opts...)` returns the connection,
Wire-compatible cleanup, and error. An empty address returns a nil connection;
the adapter decides how disabled calls behave. The constructor configures TLS,
OpenTelemetry and disabled configured retries; additional `grpc.DialOption`s can
set service-specific limits. `Timeout` validates optional protobuf durations;
adapters retain responsibility for the lifetime of unary and streaming deadlines.

`kit/stream.SendChunks` and `kit/stream.NewReader` provide protocol-independent
chunked upload and pull-based download support. Adapters translate chunks to
protobuf messages and map upstream errors before returning them to these helpers.
Neither shared package imports application configuration, biz, or Storage types.

Idempotency state-machine tests use the same `idem.Server` constructor as runtime
code. `idem.WithStore(store)` overrides the Redis adapter; without it, the supplied
Redis client and prefix retain their existing behavior. Outbound messaging in data
may serialize event protobufs and resource snapshots; ordinary database repos
remain DTO-free, as specified in AGENTS.md.
