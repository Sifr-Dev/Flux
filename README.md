# Flux

**English** | [العربية](README.ar.md)

An experimental single-node event streaming broker in Go that speaks the Kafka
wire protocol. It keeps records in a crash-safe segmented log and implements the
classic consumer-group protocol (join, sync, heartbeat, leave, committed
offsets). Existing Kafka clients can connect if they stay inside the advertised
API versions.

Go 1.26 or newer and `make`.

It asks how much of Kafka a small, readable codebase can implement correctly. It
is not a replacement for Apache Kafka: one node, no replication, no transactions.

## Limitations

- Single node. No replication, no leader election, no transactions.
- Only the API subset listed below is advertised. Clients that need anything
  else fail.
- Experimental: no production use is claimed.
- Compression, ACLs and flexible versions other than ApiVersions v3 are not
  implemented.

## Install

From source:

```sh
git clone https://github.com/Sifr-Dev/Flux.git
cd Flux
make build
```

## Quick start

```sh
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

### Measured run

`benchmarks/results.json` records the full report (including per-case parameters
and the harness's methodology and limits). The run below used fsync=never unless
a row says otherwise, acks=1, no keys, and fixed-size ASCII values. Every case
verified the broker's stored record count with ListOffsets before reporting.

| | |
| --- | --- |
| Host | one Linux machine, broker and clients on loopback |
| CPU | AMD Ryzen 7 7435HS, 16 hardware threads |
| Memory | 15 GiB |
| Kernel | 7.3.4-zen2-2-zen |
| Disk | NVMe `nvme0n1`: Micron MTFDKBA512QFM-1BD1AABGB (476.9 GB) |
| Data filesystem | XFS (`/var/tmp`) |
| Go | go1.27.4 |

**Producer throughput** (single broker, loopback TCP, in-process client):

| Case | Records | Value | Batch | Partitions | Producers | rec/s | MiB/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| produce-1p-1kb-b1 | 20,000 | 1 KiB | 1 | 1 | 4 | 20,629 | 20.15 |
| produce-1p-1kb-b100 | 200,000 | 1 KiB | 100 | 1 | 1 | 83,704 | 81.74 |
| produce-1p-1kb-b1000 | 400,000 | 1 KiB | 1,000 | 1 | 1 | 105,235 | 102.77 |
| produce-1p-100b-b100 | 500,000 | 100 B | 100 | 1 | 1 | 346,057 | 33.00 |
| produce-1p-10kb-b100 | 40,000 | 10 KiB | 100 | 1 | 1 | 12,847 | 125.46 |
| produce-4p-1kb-b100 | 400,000 | 1 KiB | 100 | 4 | 1 | 94,854 | 92.63 |
| produce-8p-1kb-b100 | 800,000 | 1 KiB | 100 | 8 | 1 | 90,922 | 88.79 |
| produce-1p-1kb-b100 fsync=always | 20,000 | 1 KiB | 100 | 1 | 1 | 21,098 | 20.60 |

**Produce latency** (one record per request, batch size 1, after 200 warmup
records; nearest-rank percentiles over 2,000 samples):

| fsync | p50 | p95 | p99 | mean | max |
| --- | ---: | ---: | ---: | ---: | ---: |
| never | 50.5 µs | 110.8 µs | 341.4 µs | 69.9 µs | 3.41 ms |
| always | 2,295 µs | 4,711.7 µs | 6,232.7 µs | 3,240.7 µs | 184.5 ms |

**End-to-end latency** (timestamp in value, 200 records/s for 5 s, 1,000
samples):

| p50 | p95 | p99 | mean | max |
| ---: | ---: | ---: | ---: | ---: |
| 0.29 ms | 0.62 ms | 1.41 ms | 0.36 ms | 11.24 ms |

**Consumer throughput** (200,000 records, 4 partitions, one direct consumer per
partition, 8 MiB fetches, 100 ms max wait): **244,221 rec/s, 238.50 MiB/s**
(0.819 s).

### Method

- Single host: broker and clients share CPU, page cache and the same NVMe
  device, communicating over loopback TCP. One broker node, no replication.
- Each throughput case writes to a fresh topic and verifies the stored record
  count. Producer throughput is wall time from first send to final flush
  acknowledgement, divided by acknowledged records.
- The fsync=always throughput case stores 20,000 records while the non-fsync
  cases store more; compare rates, not totals.
- The fsync suite runs a second broker instance in the same process with its own
  data directory; each append waits for both segment and index fsync.
- Percentiles are nearest-rank from one run and are not confidence intervals.

### Benchmark limits

- Loopback single-host numbers include client and broker on the same cores; they
  are not a cluster benchmark and not a Kafka comparison. **Apache Kafka was not
  run on this host, so no comparison is reported.**
- Records are uncompressed. Flux rejects compressed batches by design, so
  compression throughput is not measured.
- fsync=never acknowledges data in the OS page cache; those rates measure
  throughput, not durability.
- fsync=always fsyncs once per batch (100 records here), not once per record.
- The bundled client is synchronous per flush and has no retry/backoff tuning.
- Run-to-run variance on a shared host can be large; the benchmark data
  (~2.5 GB per full run) is left under `/var/tmp` and is not cleaned up.

## License

MIT. See [LICENSE](LICENSE).
