# Lab 4 — Message broker in Go

Complete **Part 1 (HTTP), Tasks 1–3** and **Part 2 (gRPC), Tasks 1–3**. Both transports reuse the same concurrent, persistent broker core, while their servers and console clients remain separate programs.

## Build and test

Requirements: **Go 1.24+**, macOS or Linux, and `make`. Internet access is needed for the first dependency download. The HTTP implementation itself uses only the standard library; external Go dependencies provide gRPC and Protocol Buffers for Part 2.

```sh
make build                  # HTTP and gRPC broker/publisher/subscriber binaries
make test                   # unit, HTTP/gRPC integration, and SIGKILL recovery tests
make race                   # same tests with Go's race detector (requires a C compiler)
make check                  # vet + race tests + build
```

`protoc` is **not** needed for a normal build: generated Go files are included.

## Run Part 2: gRPC

Prepare credentials as for Part 1, then start the gRPC-only broker:

```sh
cp tokens.example.json tokens.json
chmod 600 tokens.json
./bin/grpc-broker -listen :50051 -data ./data-grpc -tokens ./tokens.json -log ./grpc-broker.log
```

Start two subscribers in separate terminals:

```sh
./bin/grpc-subscriber -broker localhost:50051 -topic grades
```

Then start the publishers:

```sh
export BROKER_TOKEN=teacher-demo-token-change-me
./bin/grpc-publisher -broker localhost:50051 -topic grades -sender teacher
```

```sh
export BROKER_TOKEN=ana-demo-token-change-me
./bin/grpc-publisher -broker localhost:50051 -topic grades -sender Ana
```

The subscriber output is the same as in Part 1. For two computers, bind to `:50051`, allow TCP port 50051 through the firewall and use the broker computer's LAN address in both clients. This lab setup uses plaintext HTTP/2, so use it only on a trusted lab network.

The gRPC publisher sends `authorization: Bearer TOKEN` metadata. A missing or unknown token returns `Unauthenticated`; a valid token used for a forbidden topic or another sender returns `PermissionDenied`. `Publish` is unary, `Subscribe` is server-streaming, and `ListTopics` is unary. The optional `-after` cursor replays retained messages and then follows live delivery; automatic reconnection resumes after the last displayed ID.

Part 2 uses the same atomic snapshots as Part 1. Restart `grpc-broker` with the same `-data` directory and the next message ID continues without losing acknowledged messages.

## Run Part 1: HTTP with two publishers and two subscribers

Prepare credentials (the example tokens are public, for local demonstration only):

```sh
cp tokens.example.json tokens.json
chmod 600 tokens.json
./bin/broker -listen :8080 -data ./data -tokens ./tokens.json -log ./broker.log
```

In **two separate terminals**, start subscribers **before** publishing:

```sh
./bin/subscriber -broker http://localhost:8080 -topic grades
```

In another terminal:

```sh
export BROKER_TOKEN=teacher-demo-token-change-me
./bin/publisher -broker http://localhost:8080 -topic grades -sender teacher
# Type: Lab 3 grades are online
```

And in a fourth terminal:

```sh
export BROKER_TOKEN=ana-demo-token-change-me
./bin/publisher -broker http://localhost:8080 -topic grades -sender Ana
# Type any lines, simultaneously with the other publisher.
```

Each subscriber prints:

```text
[grades] teacher: Lab 3 grades are online
[grades] Ana: Hello
```

The publisher prints the assigned ID and time after each accepted line. Empty lines are valid messages. EOF ends publishing; Ctrl+C stops any program. Publisher status goes to stdout; subscriber connection/retry diagnostics go to stderr, leaving message output on stdout. A token can alternatively be supplied with `-token TOKEN`, but environment variables avoid exposing it in shell history and process arguments.

For two computers, bind the broker to `:8080` (the default), allow TCP port 8080 through the firewall, and replace `localhost` in the clients with the broker computer's LAN IP, for example `http://192.168.1.20:8080`. Publishers and subscribers do not need each other's addresses. Any number can join or leave while the broker runs.

## HTTP API

### Publish

```sh
curl -i http://localhost:8080/topics/grades/messages \
  -H 'Authorization: Bearer teacher-demo-token-change-me' \
  -H 'Content-Type: application/json' \
  -d '{"sender":"teacher","body":"Lab 3 grades are online"}'
```

Successful response: **202 Accepted**, `Content-Type: application/json`:

```json
{"id":1,"topic":"grades","sender":"teacher","body":"Lab 3 grades are online","time":"2026-01-01T12:00:00Z"}
```

IDs start at 1 **independently in each topic**; times are UTC RFC 3339 (possibly with fractional seconds). Acknowledgment means the complete message has been persisted and queued; it does not wait for any subscriber.

### Subscribe

```sh
curl -N http://localhost:8080/topics/grades/stream
```

Response: **200 OK**, `Content-Type: application/x-ndjson`. The response stays open and contains **one full JSON message per line**, in increasing ID order. JSON escaping means even a body containing a newline remains one wire-format line. Headers are flushed immediately, before the first message. There are no SSE `data:` prefixes and no enclosing JSON array.

By default a new subscription receives only messages accepted **after its registration**. Optional replay is supported:

```sh
curl -N 'http://localhost:8080/topics/grades/stream?after=0'  # all history, then live
./bin/subscriber -topic grades -after 10                   # IDs 11 onward, then live
```

A cursor must be between 0 and the topic's last ID. An invalid/future cursor gets 400. The `X-Subscription-Cursor` response header gives the subscription's starting boundary. The console subscriber uses that boundary and then its last displayed ID to reconnect automatically after a disconnect or broker restart, without repeating displayed messages in that process. Use `-reconnect=false` to disable retries. To resume after **restarting the subscriber itself**, pass `-after LAST_ID`; its cursor is not saved locally.

Delivery is once and in order **within a connected stream**. As with the lab's protocol, there is no subscriber acknowledgment: a successful socket write cannot guarantee that an application displayed a message before it crashed. Replay is explicit; this is not a claim of end-to-end exactly-once delivery across client crashes. Deleting the broker's data invalidates old cursors.

### List topics

```sh
curl http://localhost:8080/topics
```

Response: **200 OK**, sorted by topic name:

```json
[{"topic":"grades","size":2},{"topic":"news","size":1}]
```

`size` is the number of **retained messages**, not the number of currently pending deliveries. Topics are created on first publish or subscribe; a topic with no messages may have size 0. Empty topics are not persisted until their first message. There is no delete endpoint.

### Errors and validation

Errors have the form `{"error":"description"}`. Failed requests are logged.

| Condition | Response |
| --- | --- |
| Missing, malformed, or unknown bearer token on publish | 401 + `WWW-Authenticate: Bearer` |
| Known token without permission for the topic | 403 |
| Sender differs from token's publisher name | 403 (prevents impersonation) |
| Invalid JSON, missing/null/wrong-type fields, unknown fields, invalid topic/cursor | 400 |
| JSON request larger than 1 MiB | 413 |
| Unsupported method on a known endpoint | 405 + `Allow` |
| Unknown path | 404 |
| Disk/persistence failure | 503; no successful acknowledgment |

Topics use 1–100 ASCII letters, digits, `.`, `_`, or `-`; `.` and `..` alone are forbidden. Sender names are 1–200 bytes and cannot be whitespace-only. Both `sender` and `body` must be strings. Publishing is the only authenticated operation; reading topics/streams is public, as required by the lab.

## Task 2 — persistence and restart demonstration

All retained messages are stored in per-topic JSON snapshots in `-data`. A publish:

1. Locks its topic and allocates the next ID.
2. Writes the new complete snapshot to a temporary file **in the same directory**.
3. Syncs and closes that file, atomically renames it over the old snapshot, then syncs the directory.
4. Makes the message available to the background delivery worker and returns 202.

Thus killing the broker during a replacement leaves the old or new valid snapshot, not a truncated live file. Temporary files left by a crash are ignored. Corrupt committed snapshots cause startup to fail rather than silently discard data. A process-level advisory file lock prevents two brokers from writing the same data directory; the OS releases the lock after a crash. Use a local filesystem with atomic rename and file/directory sync support, not a network share.

Demonstration:

1. Publish several lines and note the last acknowledged ID.
2. Stop the broker with Ctrl+C, or find its PID and run `kill -9 PID`.
3. Restart with **the same `-data` directory**.
4. `GET /topics` shows the retained sizes; the next publish continues the IDs.
5. Start `subscriber -topic grades -after 0` to show all saved messages, then new ones.

If the broker commits a message but dies before its HTTP response reaches the publisher, the publisher cannot know whether it succeeded. The publisher reports errors and **does not automatically retry** uncertain publishes, which could create duplicates. A rare failure syncing the directory after rename is also treated as uncertain: the message is retained in memory to avoid reusing its ID, but the request is not acknowledged as successful.

## Task 3 — credentials

The token file is a JSON array:

```json
[
  {"token":"a-long-random-secret","publisher":"teacher","topics":["grades"]},
  {"token":"another-secret","publisher":"Ana","topics":["grades","news"]}
]
```

Permissions are exact topic names, **not** patterns or wildcards. Malformed configuration, empty credentials, duplicate tokens, or invalid allowed topics prevent startup. Tokens are loaded once at startup; restart the broker to apply changes. Keep real `tokens.json` private; it is gitignored. Do not use the checked-in example secrets outside a demo. Plain HTTP exposes bearer tokens on the network: use a trusted lab LAN, or add TLS before deployment. Tokens and message bodies are not written to broker logs.

## Concurrency, delivery, and logging

- `net/http` handles requests concurrently. A broker mutex protects the topic map/lifecycle; each topic has its own mutex for IDs, history, delivery position, and subscriptions.
- The retained history doubles as an ordered queue. A **background worker per topic** consumes new entries and wakes subscribed streams. Each stream has its own cursor, so a message fans out to every registered subscriber exactly once in increasing ID order.
- HTTP handlers do the actual network writes. No shared broker/topic lock is held during a write, so a slow/disconnected subscriber cannot stall publishers or healthy subscribers.
- Slow readers use cursors into retained history instead of accumulating separate unbounded mailbox copies. Each network write has a deadline (`-write-timeout`, default 5s). Failed/disconnected streams are unregistered. Idle streams have no overall response timeout.
- Ctrl+C/SIGTERM closes the broker, wakes idle streams, and shuts down HTTP gracefully. SIGKILL recovery relies on the atomic persistence protocol instead.
- JSON logs are appended to `-log` (default `broker.log`) and stderr. Each request has a start and completion record; every attempted message delivery has its own record. Records contain time, client address, topic, message ID (`0` when not applicable), and result. Request completions also include the HTTP status. Delivery `ok` means the server successfully wrote/flushed the response, not that the reader acknowledged it.

This intentionally small lab design retains all history in memory and rewrites a topic's complete snapshot on each publish. It favors clear, explainable crash safety over throughput for huge histories. It is not a production-scale broker.

## Part 2 — protobuf definitions and implementation

Contract: [`api/proto/broker.proto`](api/proto/broker.proto).

- `Broker.Publish(PublishRequest) -> PublishReply`: topic/sender/body in; assigned ID and full message out.
- `Broker.Subscribe(SubscribeRequest) -> stream Message`: topic and optional replay cursor.
- `Broker.ListTopics(ListTopicsRequest) -> ListTopicsReply`: retained sizes.
- `Message`: the lab's exact field numbers/types, including `google.protobuf.Timestamp`.
- Authentication is sent in `authorization: Bearer TOKEN` gRPC metadata, **not** in the protobuf message. The server returns `Unauthenticated` / `PermissionDenied` as specified in the lab.

Generated files are checked in under [`gen/broker/v1/`](gen/broker/v1/): `broker.pb.go` and `broker_grpc.pb.go`. These compile in the normal build/test commands and expose both gRPC client and server bindings. The contract tests check protobuf round-tripping, optional cursor presence, and the server-streaming method descriptor.

To regenerate:

```sh
# macOS:
brew install protobuf
# Debian/Ubuntu alternative:
# sudo apt install protobuf-compiler
make proto
make check
```

The generation script installs project-local, **pinned** plugins:

- `protoc-gen-go v1.36.6`
- `protoc-gen-go-grpc v1.5.1`

Generation was tested with `protoc 36.2`; use the same compiler version for byte-for-byte identical generated files. The runtime modules are pinned in `go.mod` / `go.sum`. Do not edit generated bindings by hand. The gRPC-only entry points are `cmd/grpc-broker`, `cmd/grpc-publisher`, and `cmd/grpc-subscriber`; the transport implementation is in `internal/grpcapi` and its shared client is in `internal/grpcclient`.

## Source map and defense checklist

| Requirement | Implementation / demonstration |
| --- | --- |
| Three console programs | `cmd/broker`, `cmd/publisher`, `cmd/subscriber` |
| Topic registry, IDs, lifecycle | `internal/broker/broker.go` |
| Message model and topic validation | `internal/broker/message.go` |
| Background delivery queue and per-reader cursors | `internal/broker/delivery.go`, `internal/broker/subscription.go` |
| HTTP routing, responses and request logging | `internal/httpapi/server.go` |
| Publish validation and streaming responses | `internal/httpapi/publish.go`, `internal/httpapi/stream.go` |
| Shared HTTP client and subscriber stream processing | `internal/client/client.go`, `cmd/subscriber/stream.go` |
| Atomic persistence, continuous IDs after restart | `internal/broker/store.go`; restart / SIGKILL tests |
| Shared bearer credentials and topic permissions | `internal/auth/auth.go`, `tokens.example.json` |
| Request and delivery logs | `broker.log`, `grpc-broker.log`, transport API packages |
| Protobuf contract and generated bindings | `api/proto/broker.proto`, `gen/broker/v1`, `make proto` |
| gRPC server, metadata auth and streaming | `internal/grpcapi/server.go`, `internal/grpcclient/client.go` |
| Tests | `internal/broker/broker_test.go`, `internal/httpapi/server_test.go`, `internal/grpcapi/server_test.go`, `cmd/subscriber/stream_test.go`, `gen/broker/v1/contract_test.go` |

The core is transport-independent: storage handles disk operations, delivery workers advance topic queues, and subscriptions own reader cursors. HTTP and gRPC handlers handle only transport concerns. Lock ownership and the broker-before-topic lock order are documented beside the shared state. The subscriber keeps connection/retry control separate from message decoding and output.

Tests cover both transports, concurrent publishers and identical ordered streams, topic isolation, replay/live boundaries, restart recovery, actual process kill during snapshot replacement, exclusive directory locking, corrupt storage, failed persistence without skipped IDs, shutdown, blocked/disconnected writers, auth status codes, malformed/oversized HTTP requests, and request/delivery logs.

Before defense, **review the code, commit it, push it to your repository, and send that URL to the teacher**. Be ready to explain the queue/cursors, locks, atomic rename, bearer metadata permissions, and gRPC stream handling; the lab explicitly requires explaining and modifying the code at defense.
