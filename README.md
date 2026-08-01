# Flux

Flux is a small, single-node durable pub/sub broker written in Go. It uses a raw TCP binary protocol, append-only per-partition logs, and pull-based durable consumers.

## Guarantees

- Per-partition publish order.
- At-least-once delivery: a record is replayed until its durable consumer ACK is persisted.
- A publish is acknowledged only after the configured `fsync` batch completes.
- Startup truncates incomplete trailing records and rebuilds sparse segment indexes.

Flux is not replicated. An acknowledged record survives a process or OS crash after its `fsync`, but not disk or node failure. A batched `fsync` policy trades a bounded acknowledgement delay for throughput.

## Run

```sh
cp flux.example.json flux.json
go run ./cmd/fluxd -config flux.json
go run ./cmd/flux publish -topic 1 -partition 0 -data hello
go run ./cmd/flux consume -topic 1 -partition 0 -consumer demo -start earliest
go run ./cmd/flux consume -topic 1 -partition 0 -consumer demo -start latest -follow
go run ./cmd/flux seek -topic 1 -partition 0 -consumer demo -to earliest
go run ./cmd/flux committed -topic 1 -partition 0 -consumer demo
```

Use `-follow` to keep fetching new messages until interrupted. `-poll` sets the delay between empty fetches (default `500ms`).

The config uses static topics. `sync_interval` accepts Go durations; use `"0s"` for `fsync` per publish. Closed segments are removed every minute when either `retention_age` or `retention_bytes` is exceeded. A durable consumer that falls behind the earliest retained offset receives an error, but can use `flux seek` (or client `Seek`) to reset position to `earliest`, `latest`, or a target offset.

## Protocol

Each frame is big-endian:

```text
[4 bytes body length][1 byte type][2 bytes topic ID][1 byte flags][payload]
```

Payloads are bounded to 4 MiB. Client operations are `PUBLISH`, `SUBSCRIBE`, `FETCH`, `ACK`, `NACK`, `HEARTBEAT`, `SEEK`, and `COMMITTED`. `SUBSCRIBE` establishes a named consumer and first-use start (`earliest` or `latest`). `FETCH` returns an ordered bounded batch. `ACK` commits a contiguous offset; `NACK` advances nothing. `SEEK` repositions consumer offsets. `COMMITTED` queries current committed offsets.

The public Go client is in [`client`](client). It serializes requests per TCP connection; use separate clients for concurrent publishers.

## Storage

Each topic partition has 128 MiB append-only `.log` segments by default and matching sparse `.idx` files. Records are length-delimited and contain their monotonically increasing offset. The consumer metadata log is append-only and is synced for every ACK.

## Benchmark

Start the broker with the desired `sync_interval`, then run:

```sh
go run ./cmd/fluxbench -messages 100000 -concurrency 4 -payload-bytes 256
```

It prints successful message count, throughput, and publish p50/p99 latency. Record machine details, config, payload size, concurrency, partition count, and `fsync` policy with any published numbers.

## Verification

```sh
go test ./...
go test -race ./...
go vet ./...
```

Tests cover framing validation, sparse multi-segment reads, incomplete-record recovery, durable ACK persistence, and replay after reconnect.

## Deliberately out of scope

Consumer groups, authentication/TLS, dynamic topic administration, replication, and disk-failure tolerance.
