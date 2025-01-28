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

