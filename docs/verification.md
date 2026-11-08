# Verification

**English** | [العربية](ar/verification.md)

Flux is verified at three levels: unit tests for the log, record and protocol
layers, in-process integration tests for the broker, and interoperability tests
that drive the broker with independent Kafka clients. The full suite runs without
external services.

## Commands

```sh
make test       # go test ./...
make race       # go test -race -timeout 600s ./...
make vet        # go vet ./...
make fmt-check  # fail if cmd or internal is not gofmt-clean
```

The last run of `go test ./...` and `go test -race -count=1 -timeout 600s ./...`
on this host (Linux 7.3.6, Go 1.27.4) passed for every package. These are the
race-run timings:

```text
ok  github.com/Sifr-Dev/Flux/internal/broker    9.458s
ok  github.com/Sifr-Dev/Flux/internal/cli       1.037s
ok  github.com/Sifr-Dev/Flux/internal/client    1.018s
ok  github.com/Sifr-Dev/Flux/internal/protocol  1.020s
ok  github.com/Sifr-Dev/Flux/internal/record    1.018s
ok  github.com/Sifr-Dev/Flux/internal/storage   1.391s
```

## Storage and recovery

`internal/storage` tests operate on real files and cover the failure modes that
matter for a segmented log:

| Test | What it verifies |
| --- | --- |
| `TestAppendFetchRoundtrip` | Offsets, ordering, whole-batch fetches and high watermarks |
| `TestRecoveryTruncatesPartialTail` | A crash mid-append loses only the partial tail |
| `TestRecoveryTruncatesCorruptCRC` | A corrupted batch is removed with everything after it |
| `TestRecoveryDropsEverythingAfterCorruption` | Recovery stops at the first invalid byte, not at the first invalid batch |
| `TestTimestampLookup` | Timestamp indexing and the earliest/latest sentinels |
| `TestRetentionBySize` | Oldest sealed segments are removed and the active segment survives |
| `TestRetentionByTime` | Time retention uses the segment's newest record |
| `TestConcurrentAppendFetch` | Appends and fetches under the race detector |
| `TestWaitForData` | Long-poll wakeups, timeout and cancellation |
| `TestAppendRollsBeforeAddressingOverflow` | A segment rolls before 32-bit index fields overflow |
| `TestAppendFailureRollsBackIndex` | A failed data write removes the index entry that preceded it |
| `TestRollSealsDirtySegment` | A segment is synced before it stops being active |
| `TestOpenRejectsOffsetGap` | A hole between segments refuses to open |
| `TestEmptySegmentAndIndexFiles` | Empty tails recover without inventing offsets |
| `FuzzAppend` | Arbitrary bytes never panic the append path or corrupt recovery |

The append fuzz target is seeded with valid batches and runs under `go test`.
`TestAppendRandomPayloads` exercises the same path with deterministic random
input.

## Record and protocol

`internal/record` tests batch construction, validation, CRC rejection,
compression rejection, offset delta rules, null keys and values, and batch-set
decoding. `internal/protocol` tests the primitive codec, classic and flexible
headers, golden ApiVersions v0 bytes, every implemented request and response
roundtrip, flexible ApiVersions v3, and the advertised version table. The
protocol tests are independent of the broker, and the golden bytes plus the
independent-client tests guard against a codec change that encodes and decodes
symmetrically but no longer matches Kafka.

## Broker integration

`internal/broker` runs a real broker on an ephemeral loopback port:

- Produce, Fetch and Metadata over raw connections.
- CreateTopics success and error paths.
- Empty batches, acks 0, 1 and -1, and compressed batch rejection.
- Long polling wakes a blocked fetch when a record arrives.
- ApiVersions negotiation over a raw v3 connection.
- Idempotent produce, duplicate retries and epoch fencing.
- Join, assignment, generation fencing, member expiry and a full group consumer
  path.
- Offset commit persistence across a broker restart.
- Concurrent producers sharing a topic.

## Independent clients

The interoperability tests in `internal/broker/interop_franz_test.go` use
[franz-go](https://github.com/twmb/franz-go), a separately developed Kafka
client. The dependency is test-only. The tests cover:

- `TestFranzGoProduceFetch`: idempotent produce, metadata, auto-creation,
  ListOffsets and Fetch across three partitions.
- `TestFranzGoConsumerGroup`: group join, partition assignment, consumption and
  offset commit through franz-go's group consumer.
- `TestFranzGoConcurrentProduce`: several producers writing to one topic at once.

The quick start in the README uses kcat 1.7.1 with librdkafka 1.8.2. The direct
consumer and group consumer transcripts in that file were captured from runs
against a local Flux broker. kcat completed produce, direct fetch and group
consumption against the advertised API subset, including the offset commit and
leave path at group shutdown.

To repeat the client check:

```sh
./bin/flux broker --listen 127.0.0.1:9092 --data-dir ./flux-data
./bin/flux topic create --topic events --partitions 3
printf '{"event":"created","id":1}\n' \
  | docker run --rm -i --network host edenhill/kcat:1.7.1 \
      -b 127.0.0.1:9092 -t events -P -p 0
docker run --rm --network host edenhill/kcat:1.7.1 \
  -b 127.0.0.1:9092 -t events -C -p 0 -o beginning -e -u
```

## What is not covered

- Multi-node behaviour, because Flux has no replication or cluster protocol.
- TLS and SASL, because the listener has neither.
- Transactions, compression, log compaction and tiered storage, because the
  broker rejects those features.
- Long-running soak tests with sustained disk pressure or deliberate power loss.
  Recovery is tested by truncating and corrupting files on disk, not by pulling
  power from the host.
- Network partitions, packet loss and high-latency links between client and
  broker.
- Windows and non-Linux filesystems. Paths, fsync and directory sync follow
  POSIX semantics.
