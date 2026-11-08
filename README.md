<p align="center"><img src="assets/brand/product.svg" alt="Flux" width="64" height="64"></p>

# Flux

**English** | [العربية](README.ar.md)

Flux is a single-node event streaming broker written in Go that
speaks the Kafka wire protocol. It stores records in a crash-safe segmented log,
serves long-polling fetches, and implements the classic consumer-group protocol:
join, sync, heartbeat, leave, generation fencing and committed offsets. Existing
Kafka clients connect when they stay inside the advertised API versions.

Flux is built for local development, CI pipelines and embedded event streams
where a Kafka cluster is more infrastructure than the job needs. It is not a
drop-in replacement for Apache Kafka: one node, no replication, no transactions
and no compression.

Go 1.26 or newer and `make` are required to build. The quick start drives Flux
with [kcat](https://github.com/edenhill/kcat) through Docker; any Kafka client
that stays inside the supported API subset can connect the same way.

## Install

```sh
git clone https://github.com/Sifr-Dev/Flux.git
cd Flux
make build
```

The build writes `bin/flux` and `bin/fluxbench`.

## Releases

Flux 1.0.0 is the current release. Static archives for linux amd64/arm64,
darwin amd64/arm64 and windows amd64, plus `SHA256SUMS`, are attached to the
[GitHub Release](https://github.com/Sifr-Dev/Flux/releases/tag/v1.0.0).
`flux version` prints `flux 1.0.0`. See the [changelog](CHANGELOG.md).

## Quick start

Start the broker:

```sh
./bin/flux broker --listen 127.0.0.1:9092 --data-dir ./flux-data
```

In a second shell, create a topic and produce three JSON records with kcat. kcat
prints nothing when every record is acknowledged.

```sh
./bin/flux topic create --topic events --partitions 3

printf '{"event":"created","id":1}\n{"event":"updated","id":2}\n{"event":"deleted","id":3}\n' \
  | docker run --rm -i --network host edenhill/kcat:1.7.1 \
      -b 127.0.0.1:9092 -t events -P -p 0
```

Consume them from the beginning:

```sh
docker run --rm --network host edenhill/kcat:1.7.1 \
  -b 127.0.0.1:9092 -t events -C -p 0 -o beginning -e -u
```

```text
{"event":"created","id":1}
{"event":"updated","id":2}
{"event":"deleted","id":3}
% Reached end of topic events [0] at offset 3: exiting
```

The broker stores the records and reports the high watermark:

```sh
./bin/flux topic describe --topic events
```

```text
topic events
partition  leader  earliest  latest  lag
0          1       0        3     3
1          1       0        0     0
2          1       0        0     0
```

The same kcat binary can join a consumer group and commit its offsets:

```sh
timeout 45 docker run --rm --network host edenhill/kcat:1.7.1 \
  -b 127.0.0.1:9092 -G workers -o beginning -e -u events
```

```text
% Waiting for group rebalance
% Group workers rebalanced (memberid rdkafka-1796185360956611991-1): assigned: events [0], events [1], events [2]
% Reached end of topic events [1] at offset 0
% Reached end of topic events [2] at offset 0
{"event":"created","id":1}
{"event":"updated","id":2}
{"event":"deleted","id":3}
% Reached end of topic events [0] at offset 3: exiting
% Group workers rebalanced (memberid rdkafka-1796185360956611991-1): revoked: events [0], events [1], events [2]
```

```sh
./bin/flux groups offsets --group workers
```

```text
events	0	3
```

`flux` also has first-party `produce`, `consume`, `topic` and `groups`
subcommands. They use the same wire protocol and are useful when a second
container is inconvenient.

## Supported API subset

`ApiVersions` advertises exactly these keys and ranges:

| API | Key | Versions | Behaviour |
| --- | --- | --- | --- |
| Produce | 0 | 0-3 | Kafka v2 record batches, uncompressed, acks 0/1/-1, idempotent sequence tracking |
| Fetch | 1 | 0-4 | long polling, per-partition byte limit, whole batches |
| ListOffsets | 2 | 0-2 | earliest, latest and timestamp lookup |
| Metadata | 3 | 0-4 | one broker, optional topic auto-creation |
| OffsetCommit | 8 | 0-2 | generation and member fencing |
| OffsetFetch | 9 | 0-1 | committed offsets and metadata |
| FindCoordinator | 10 | 0-1 | group coordinator only |
| JoinGroup | 11 | 0-2 | classic eager consumer-group protocol |
| Heartbeat | 12 | 0-1 | session refresh and generation fencing |
| LeaveGroup | 13 | 0-1 | explicit departure |
| SyncGroup | 14 | 0-1 | relays the leader-computed assignment |
| DescribeGroups | 15 | 0-1 | state, protocol and members |
| ListGroups | 16 | 0-1 | group ids and protocol type |
| ApiVersions | 18 | 0-3 | flexible v3 handshake |
| CreateTopics | 19 | 0-2 | explicit topic creation |
| InitProducerId | 22 | 0 | idempotent producers, no transactions |

A request for an API key outside this table, or for a version outside its
advertised range, closes the connection without a Kafka error response.
`ApiVersions` is the exception: an unsupported version receives a v0
`UNSUPPORTED_VERSION` body that still lists the supported ranges.

## What is not implemented

- Replication, leader election, cluster membership and multi-broker metadata.
- Transactions, exactly-once semantics and control batches.
- Compression: gzip, snappy, lz4 and zstd batches are rejected.
- TLS, SASL, ACLs and quotas. The listener is plaintext TCP.
- Flexible encoding except ApiVersions v3. Other APIs use classic encoding.
- DeleteTopics, DescribeConfigs, AlterConfigs, DeleteGroups, OffsetDelete,
  DescribeCluster, DescribeLogDirs and the rest of the admin API.
- Cooperative-sticky assignment and static group membership. The broker relays
  assignments; the client-side assignors are `range` and `sticky`.
- Log compaction, tiered storage and multiple listeners.

## Documentation

- [Architecture](docs/architecture.md): segment format, recovery, request
  handling and group coordination.
- [Verification](docs/verification.md): what the test suites cover and how the
  broker is exercised with independent clients.
- [Benchmarks](docs/benchmarks.md): measured throughput and latency on one
  Linux host.
- [Limits](docs/limits.md): operational and protocol boundaries.
- [Documentation in Arabic](docs/ar/): the deep documents in Arabic.
- [Changelog](CHANGELOG.md): the 1.0.0 release notes.

## Testing

```sh
make test
make race
make vet
make fmt-check
```

The broker tests include raw-wire protocol tests and franz-go interoperability
tests. franz-go is a test-only dependency; the broker, client and CLI never
import it. See [Verification](docs/verification.md) for the full inventory.

<p align="center"><picture><source media="(prefers-color-scheme: light)" srcset="assets/brand/lockup-horizontal-light.svg"><img src="assets/brand/lockup-horizontal-dark.svg" alt="Sifr" width="240"></picture><br><sub><a href="https://sifr.is-a.dev/p/flux/">Flux</a> · part of <a href="https://sifr.is-a.dev">Sifr</a></sub></p>

## License

MIT. See [LICENSE](LICENSE).
