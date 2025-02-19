// TODO: address edge case in README.md
# Resumable Stream Router

A compact bidirectional gRPC event router with per-topic ordering, bounded replay, reconnect-from-sequence semantics, acknowledgements, and explicit slow-consumer protection.

It focuses on behavior that matters in real-time systems. Clients do not pretend a connection is reliable forever: they remember the last processed sequence, reconnect with `after_sequence`, replay retained events, then continue live.

## Run

Requirements: Go 1.24+ and `make`.

```sh
make check
make run
```

Subscribe in a second terminal:

```sh
make subscribe
```

Publish in a third:

```sh
make publish
```

The server listens on `:9090`. Use `-retention 1000` to change the in-memory event window.

## Protocol

`router.v1.StreamRouter/Connect` is one bidirectional gRPC stream. A client first sends:

```json
{"kind":"hello","client_id":"dashboard-1","topic":"alerts","after_sequence":41}
```

The server replies with `ready`, replays retained events after sequence 41, and continues with live events. The client sends acknowledgement frames as it processes them. Publishers send valid JSON in a `publish` frame on the same connection.

```text
client                    router
  |------ hello ----------->|
  |<----- ready ------------|
  |<----- event 42 ---------|
  |------ ack 42 ---------->|
  |------ publish --------->|
  |<----- ordered event ----|
```

## Failure behavior

- Every topic has one monotonic sequence assigned under a lock.
- A resume older than the retained window fails clearly with `FailedPrecondition` and the first available sequence.
- Each subscriber has a bounded queue. A slow consumer is disconnected rather than delaying publishers; it reconnects from its last acknowledgement.
- Messages are capped at 64 KiB and must contain valid JSON.

The default store is intentionally memory-only, so process restart resets sequences. Production evolution would persist the topic log in NATS JetStream, Kafka, or a replicated log while retaining this reconnect contract, and would add mTLS plus topic authorization.

Like the ledger project, this uses a readable JSON gRPC codec and a hand-written service descriptor. The transport and streaming semantics are real gRPC/HTTP2; a multi-language deployment should move the stable contract into Protocol Buffers.
