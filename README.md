# Flux

Flux is a single-node, Kafka-wire-protocol event streaming broker written in Go.
It stores records in a crash-safe segmented log and implements the classic
Kafka consumer-group protocol (join, sync, heartbeat, leave, committed offsets).

Flux is an experiment in how much of the Kafka protocol a small, readable
codebase can implement correctly. It is not a drop-in replacement for Apache
Kafka: it is single-node, replication and transactions are not implemented,
and only the API subset below is advertised.

## Status

Experimental. `go test -race ./...` passes. Throughput and latency benchmarks
are produced by `cmd/fluxbench`, which writes a report with its host and
methodology notes to `benchmarks/results.json`.

## Implemented API subset

| API | Key | Versions | Notes |
| --- | --- | --- | --- |
| Produce | 0 | 0-3 | v2 record batches, uncompressed only, idempotent sequence tracking |
| Fetch | 1 | 0-4 | long-polling, per-partition max bytes, whole batches |
| ListOffsets | 2 | 0-2 | earliest, latest, timestamp lookup |
| Metadata | 3 | 0-4 | single broker, auto-create |
| OffsetCommit | 8 | 0-2 | generation/member fencing |
| OffsetFetch | 9 | 0-1 | |
| FindCoordinator | 10 | 0-1 | group coordinator only |
| JoinGroup | 11 | 0-2 | classic eager protocol |
| Heartbeat | 12 | 0-1 | |
| LeaveGroup | 13 | 0-1 | |
| SyncGroup | 14 | 0-1 | broker relays leader-computed assignments |
| DescribeGroups | 15 | 0-1 | |
| ListGroups | 16 | 0-1 | |
| ApiVersions | 18 | 0-3 | flexible v3 handshake |
| CreateTopics | 19 | 0-2 | |
| InitProducerId | 22 | 0 | idempotent producers, no transactions |

Everything outside these ranges is rejected. Compression (gzip, snappy, lz4,
zstd), transactions, replication, ACLs, and flexible versions other than
ApiVersions v3 are **not** implemented.

## Quick start

```sh
make build
./bin/flux broker --listen 127.0.0.1:9092 --data-dir ./flux-data
```

In another shell:

```sh
./bin/flux topic create --topic events --partitions 3
./bin/flux produce --topic events --count 1000 --size 128 --batch-size 100
./bin/flux topic describe --topic events
./bin/flux consume --topic events --from earliest --max 100
./bin/flux consume --topic events --group workers --from earliest --max 100
```

Any Kafka client that stays inside the advertised versions can connect. The
interop tests drive Flux with [franz-go](https://github.com/twmb/franz-go),
which is a test-only dependency; the broker, client and CLI never import it.

## Architecture

- `internal/storage` — one directory per partition. Segment files are named by
  base offset and store Kafka v2 record batches back to back. Every batch is
  CRC32C-validated before it is written, and every segment is rescanned on
  startup so a partial tail left by a crash is truncated. Sparse index files
  map relative offsets to file positions. Retention runs by size and time and
  never deletes the active segment.
- `internal/record` — Kafka v2 batch encode/decode, CRC32C, record values and
  headers.
- `internal/protocol` — versioned Kafka request/response structs and the
  primitive codec, including the flexible ApiVersions v3 handshake.
- `internal/broker` — topic management, Produce/Fetch/ListOffsets/Metadata,
  the consumer-group coordinator, and a persistent offset journal.
- `internal/client` — a pooled Go client used by the CLI, tests and benchmarks.
- `internal/cli` — the `flux` command.
- `cmd/fluxbench` — in-process benchmark harness.

### Durability

Each append validates the batch CRC before writing. `--fsync` selects the
policy: `never` (page cache only), `interval` (periodic fsync, default 100 ms)
or `always` (fsync before the append is acknowledged). Sealed segments are
synced before a roll, and directory entries are synced when files are created
or removed. Committed consumer offsets are stored in a CRC-checked append-only
journal that is replayed and truncated on startup.

## Testing

```sh
make test      # go test ./...
make race      # go test -race ./...
make vet
make fmt-check
```

The broker tests include raw-wire protocol tests and franz-go interoperability
tests for produce/fetch, consumer groups and concurrent producers. Storage
tests cover crash recovery, partial tails, CRC corruption, retention, index
rollback and address-space overflow, plus a fuzz target for `Append`.

## Benchmarks

```sh
make bench     # writes benchmarks/results.json
```

`cmd/fluxbench` starts a broker on loopback, runs produce-throughput,
produce-latency, end-to-end latency, consumer-throughput and fsync on/off
cases, and records the host, kernel, CPU, disk, filesystem, Go version and
commit in the report. Numbers are loopback, single-host, unreplicated and
specific to that machine; the harness documents its methodology and
limitations in the JSON output.

## License

MIT. See [LICENSE](LICENSE).
