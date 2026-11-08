# Limits

**English** | [العربية](ar/limits.md)

Flux is deliberately narrow. This page records the boundaries of the current
implementation so they are not discovered in production.

## Deployment

- One broker node. There is no replication, leader election, controller quorum,
  rack awareness or cross-node rebalancing.
- One data directory and one plaintext TCP listener per process.
- One broker process per data directory. Two brokers pointed at the same files
  will corrupt them.
- No TLS, SASL, ACLs or quotas. Any client that can reach the port can create,
  read and write topics and commit offsets.

## Protocol

- Only the API keys and versions listed in the README are accepted. An unknown
  key or an out-of-range version closes the connection without a Kafka error
  response. ApiVersions is answered with an `UNSUPPORTED_VERSION` v0 body.
- Flexible encoding is implemented for ApiVersions v3 only. Every other
  implemented API uses classic encoding and classic versions.
- Produce accepts Kafka v2 record batches only, magic byte 2.
- Record batches must be uncompressed. gzip, snappy, lz4 and zstd return
  `UNSUPPORTED_COMPRESSION`.
- Transactions, control batches and exactly-once semantics are not implemented.
  A transactional Produce is rejected with `UNSUPPORTED_FOR_MESSAGE_FORMAT`, and
  InitProducerId with a transactional id is rejected the same way.
- Idempotent producer state is per partition and in memory. Producer ids are
  assigned from a process-local counter and sequence state resets on restart.
  Duplicate detection is reliable for the lifetime of one broker process, not
  across a restart.
- The listener has no request pipelining limit beyond one goroutine per
  connection. Frames above 100 MiB are rejected and the connection is closed.
- Produce batches above 16 MiB are rejected (`MESSAGE_TOO_LARGE`). This limit is
  separate from the 100 MiB request frame limit.
- Fetch batches are returned whole. A single batch larger than the requested
  fetch limit is still returned so the consumer can make progress.
- `max_wait_ms` is capped at 30 seconds. A non-positive request `max_bytes`
  falls back to 50 MiB.

## Consumer groups

- The classic eager protocol only, JoinGroup v0 to v2 and SyncGroup v0 to v1.
  Cooperative-sticky assignment, static membership (JoinGroup v5+) and the
  KIP-848 consumer protocol are not implemented.
- The broker does not compute assignments. It elects the lexicographically first
  member as leader and relays the assignment bytes the leader sends. The bundled
  client provides range and sticky assignors; other clients must supply an
  assignor that works with the advertised versions.
- Group membership, generation, leader and assignments live in memory. A broker
  restart loses every group and every in-flight rebalance. Committed offsets
  survive in `__flux/offsets.log`; clients rejoin and resume from those offsets.
- Group ids are not deleted automatically. An empty group stays in ListGroups
  until the process restarts, with its committed offsets intact.
- Group metadata has no authorization checks, and DeleteGroups is not implemented.

## Storage

- Segments are addressed with 32-bit positions and 32-bit relative offsets, so a
  segment cannot exceed 2 GiB. The default roll threshold is 64 MiB.
- `--segment-mb` values above 2 GiB are rejected at startup.
- Retention operates on sealed segments only. The active segment is never
  deleted, even if it alone exceeds the size or time limit. Size and time
  retention run on a 30-second timer; size is not checked at roll time.
- Time retention uses the newest record timestamp in a segment. Segments with no
  records do not expire by time.
- Topic deletion and partition expansion are not implemented. CreateTopics can
  create a topic with a fixed partition count; there is no DeleteTopics or
  CreatePartitions.
- Log compaction is not implemented. Every record stays until segment retention
  removes it.
- Topic metadata is stored in `topics.json`. Editing it by hand while the broker
  runs is unsupported.
- Offset commits are fsynced only with `--fsync always`. With `interval` and
  `never`, committed offsets follow the OS page cache and a host crash can lose
  recent commits.
- The offset journal is compacted by writing a snapshot and renaming it.
  A crash during compaction leaves either the old journal or the new snapshot,
  never a mix.

## Durability matrix

| Setting | Append acknowledged after | Data at risk on host crash | Offset commits fsynced |
| --- | --- | --- | --- |
| `--fsync never` | Page cache write | All data since the last OS flush | No |
| `--fsync interval` | Page cache write, background sync every 100 ms | Up to one fsync interval | No |
| `--fsync always` | Segment and index fsync | No acknowledged record | Yes |

Recovery truncates a partial or corrupt tail in every mode, so a crash does not
leave an unreadable log. Durability and consistency are separate guarantees:
`never` and `interval` keep the log consistent but can lose recently
acknowledged records.

## Operations

- There is no metrics endpoint, health endpoint or admin HTTP port. Operational
  state is available through the Kafka APIs, the `flux` CLI and the broker log
  written to stderr.
- The broker has no built-in rate limiting, connection limit or memory budget.
  Each connection holds two 64 KiB buffers, and an accepted request frame can be
  up to 100 MiB while it is decoded.
- The process does not daemonize and does not reload configuration. Restart it
  to change flags.
- Only Linux and other POSIX systems are supported. The storage layer depends on
  directory fsync and atomic rename semantics.
