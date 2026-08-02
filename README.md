# Flux

Flux is a small, single-node durable pub/sub broker written in Go. It uses a raw TCP binary protocol, append-only per-partition logs, and pull-based durable consumers.

## Guarantees

- Per-partition publish order.
- At-least-once delivery: a record is replayed until its durable consumer ACK is persisted.
- Idempotent deduplication: duplicate publishes with identical producer ID and sequence number return the assigned offset without duplicating log appends.
- A publish is acknowledged only after the configured `fsync` batch completes.
- Startup truncates incomplete trailing records and rebuilds sparse segment indexes.

Flux is not replicated. An acknowledged record survives a process or OS crash after its `fsync`, but not disk or node failure. A batched `fsync` policy trades a bounded acknowledgement delay for throughput.

## Architecture

```mermaid
flowchart TD
    Client["Go Client / CLI"] -->|TCP Binary Frames| Server["Broker Conn Handler"]
    Server -->|Channel Request| Partition["Partition Worker Loop"]
    Server -->|Commit / Seek| ConsumerStore["Consumer Store"]

    subgraph Storage ["Partition Storage Engine"]
        Partition -->|Append Record| ActiveLog["Active .log Segment"]
        Partition -->|Sparse Entry| IndexFile["Sparse .idx Index"]
        Partition -->|Batch Fsync| Disk[("Persistent Disk")]
        Partition -->|Dedup Index| DedupMap["Sequence Dedup Map"]
    end

    subgraph DurableState ["Consumer Metadata"]
        ConsumerStore -->|Append & Sync| ConsumerLog["consumers.log"]
    end
```

### Core Subsystems

#### 1. Binary Wire Protocol (`internal/protocol`)
Clients communicate over TCP using a custom big-endian framed protocol. Each frame contains a 4-byte body length header, 1-byte operation type, 2-byte topic ID, 1-byte flags, and bounded payload (up to 4 MiB). Operations include `PUBLISH`, `SUBSCRIBE`, `FETCH`, `ACK`, `NACK`, `HEARTBEAT`, `SEEK`, and `COMMITTED`. Setting `FlagIdempotent` (`0x01`) on `PUBLISH` frames passes `producerID` and `seqNum` for deduplication.

#### 2. Lock-Free Partition Concurrency (`internal/broker`)
To eliminate lock contention on storage paths, each topic partition executes a single-threaded actor-style worker loop (`partition.run()`).
- **Publish & Deduplication**: Requests are batched in an internal queue channel. For idempotent requests, an in-memory sequence map (`dedup[producerID][seqNum]`) checks prior appends and returns existing offsets on retries.
- **Read & Bounds Queries**: Processed sequentially through partition channels, ensuring strict order without log mutexes.
- **Retention Enforcement**: Closed log segments exceeding `retention_age` or `retention_bytes` are automatically pruned during flush ticks.

#### 3. Storage & Indexing Engine (`internal/storage/log.go`)
- **Append-Only Segments**: Log data is stored in 128 MiB `.log` segments. Records are formatted as `[4-byte data length][8-byte offset][payload]`.
- **Sparse Indexing**: Matching `.idx` files store 16-byte index entries `[8-byte offset][8-byte position]` every `N` records (default 64). Reads use binary search over sparse index entries to seek directly to target log offsets.
- **Crash Recovery**: Startup scans the active segment, truncates un-synced/incomplete trailing bytes from ungraceful crashes, and rebuilds missing sparse index entries.

#### 4. Durable Consumer State (`internal/storage/consumers.go`)
Consumer offset positions are tracked independently from partition logs in an append-only `consumers.log` file. Each `ACK` or `SEEK` appends a 14+N byte position entry and triggers an immediate `fsync`, guaranteeing durable consumer position recovery across broker restarts.

## Run

```sh
cp flux.example.json flux.json
go run ./cmd/fluxd -config flux.json
go run ./cmd/flux publish -topic 1 -partition 0 -data hello
go run ./cmd/flux publish -topic 1 -partition 0 -producer prod-1 -seq 1 -data hello
go run ./cmd/flux consume -topic 1 -partition 0 -consumer demo -start earliest
go run ./cmd/flux consume -topic 1 -partition 0 -consumer demo -start latest -follow
go run ./cmd/flux seek -topic 1 -partition 0 -consumer demo -to earliest
go run ./cmd/flux committed -topic 1 -partition 0 -consumer demo
```

Use `-follow` to keep fetching new messages until interrupted. `-poll` sets the delay between empty fetches (default `500ms`). Pass `-producer <id>` and `-seq <n>` to `flux publish` for idempotent retries.

The config uses static topics. `sync_interval` accepts Go durations; use `"0s"` for `fsync` per publish. Closed segments are removed every minute when either `retention_age` or `retention_bytes` is exceeded. A durable consumer that falls behind the earliest retained offset receives an error, but can use `flux seek` (or client `Seek`) to reset position to `earliest`, `latest`, or a target offset.

## Protocol

Each frame is big-endian:

```text
[4 bytes body length][1 byte type][2 bytes topic ID][1 byte flags][payload]
```

Payloads are bounded to 4 MiB. Client operations are `PUBLISH`, `SUBSCRIBE`, `FETCH`, `ACK`, `NACK`, `HEARTBEAT`, `SEEK`, and `COMMITTED`. `PUBLISH` frames with `Flags = 0x01` (`FlagIdempotent`) carry `[partition:2B][producerID_len:2B][producerID][seqNum:8B][data_len:4B][data]` for deduplication. `SUBSCRIBE` establishes a named consumer and first-use start (`earliest` or `latest`). `FETCH` returns an ordered bounded batch. `ACK` commits a contiguous offset; `NACK` advances nothing. `SEEK` repositions consumer offsets. `COMMITTED` queries current committed offsets.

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
