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

