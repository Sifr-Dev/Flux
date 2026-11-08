# Architecture

**English** | [العربية](ar/architecture.md)

Flux is one Go process that owns one data directory and listens on one TCP port.
There is no cluster, no controller quorum and no replication. Every topic
partition is an independent append-only log, and the broker keeps the Kafka
protocol state needed to serve that log: offsets, watermarks, producer
sequences and consumer groups.

## Packages

| Package | Responsibility |
| --- | --- |
| `internal/storage` | Segmented partition log, sparse index, recovery, retention, fsync |
| `internal/record` | Kafka v2 record batch validation, CRC32C, encode and decode |
| `internal/protocol` | Versioned request and response structs, primitive codec, flexible ApiVersions v3 |
| `internal/broker` | TCP server, topic registry, request handlers, group coordinator, offset journal |
| `internal/client` | Pooled Go client used by the CLI, tests and benchmarks |
| `internal/cli` | The `flux` command |
| `cmd/fluxbench` | In-process benchmark harness |

## On-disk layout

```text
data-dir/
  topics.json                    topic names and partition counts
  __flux/
    offsets.log                  committed consumer offsets
  events/
    0/
      00000000000000000000.log   active or sealed segment
      00000000000000000000.index sparse offset index
    1/
      ...
```

`topics.json` is rewritten through a temporary file and an atomic rename, then
the data directory is synced. The broker reads it on startup and opens every
partition it names.

## Segment format

A partition directory contains segment files named by their base offset with
twenty decimal digits, plus one sparse index per segment. A segment is a
sequence of Kafka v2 record batches stored back to back with no extra framing.
Flux does not re-encode records: it validates the batch, patches the base offset
and writes the same bytes that a consumer will receive.

The v2 batch header is 61 bytes. The CRC32C field covers the batch from byte 21
to the end, which excludes the base offset, the batch length and the CRC itself.
Kafka assigns offsets outside the checksum for exactly this reason, so Flux can
stamp the broker-assigned base offset without recomputing the CRC. The record
array remains client-built and is validated as received.

Validation happens before any write:

- magic byte must be 2
- the declared batch length must match the buffer
- the CRC32C must match
- the compression codec must be 0 (uncompressed)
- record count must be between 1 and 1,000,000
- the last offset delta must equal the record count minus one, so offsets stay
  contiguous

Each segment keeps an in-memory table of batch metadata: base offset, last
offset, maximum timestamp, file position and byte size. That table makes offset
lookups binary searches over memory while the batch bytes stay on disk. The
sparse index stores 8-byte entries in Kafka's layout, a 32-bit relative offset
and a 32-bit file position, written at the current append position when at
least `--index-interval-bytes` (4096 by default) have passed since the previous
entry. A read seeks to the indexed position and scans the in-memory table from
there.

The active segment rolls when the next batch would push it past
`--segment-mb` (64 MiB by default) or past the 32-bit addressing limit shared by
the index position and relative offset. Sealed segments are never written again.
Retention deletes the oldest sealed segments by size, by time, or by both, and
never deletes the active segment. Deleting a segment moves the log start offset
to the base of the next segment.

## Append and durability

An append takes the partition write lock, validates the batch, patches the base
offset, and writes the batch bytes. If a sparse index entry is due, it is written
before the batch and removed again if the batch write fails, so the index never
points at bytes that do not exist. A failed short write truncates the file back
to the previous size.

The `--fsync` flag selects the durability policy:

| Policy | Behaviour |
| --- | --- |
| `never` | Return after the write reaches the page cache. A crash can lose recent appends, but recovery still produces a consistent log. |
| `interval` | Mark the segment dirty and sync it from a background loop every `--fsync-interval` (100 ms by default). At most one interval of acknowledged data is at risk. |
| `always` | Sync the segment and its index before the append is acknowledged. |

A segment is always synced before it is sealed and replaced as the active
segment. Creating or deleting segment files syncs the partition directory.
`Close` syncs every remaining dirty segment and index.

The broker defaults to `interval`. The standalone storage package defaults to
`never`, which keeps unit tests and the benchmark's non-durable cases fast.

Committed offsets live in `__flux/offsets.log`. Each record is an 8-byte header
(4-byte payload length, 4-byte CRC32C) followed by a JSON object with group,
topic, partition, offset and metadata. Replay stops at the first incomplete or
corrupt record and truncates the file at that point. The journal is rewritten as
a snapshot once it passes 8 MiB. The journal is fsynced per commit only when the
broker runs with `--fsync always`; with the other policies it follows the page
cache.

## Recovery

`storage.Open` lists the `.log` files in a partition directory, sorts them by
base offset and opens each one. For every segment, recovery scans from byte zero:

1. Read a 61-byte header and the declared batch length.
2. Reject the tail if the length is impossible or the batch crosses the file
   end.
3. Validate the magic byte, CRC32C, compression codec, record count and offset
   delta.
4. Require the first batch in a segment to start at the segment's base offset and
   every later batch to start at the previous last offset plus one.

The first byte that fails becomes the truncation point. Recovery truncates the
file there and syncs it, then rebuilds the sparse index from the surviving batch
table. A crash during an append therefore loses the partial batch and keeps every
complete batch that reached the file.

After the per-segment scan, the log checks that segments form one contiguous
offset range. A gap between two segments, or an empty segment that is not the
active tail, is an error and the partition refuses to open. Serving a log with
holes would silently skip records, so the broker treats that state as corruption
rather than repairing it.

The broker writes `topics.json` through a temporary file and rename, so a crash
mid-update leaves either the old manifest or the new one. Partition directories
are created before the manifest entry, so a manifest never names a directory that
does not exist.

## Request handling

The listener accepts TCP connections and gives each one a goroutine with 64 KiB
read and write buffers. A request is framed by a 4-byte length, and frames above
100 MiB are rejected. The header carries API key, API version, correlation id and
client id. `ParseRequestHeader` applies flexible tagged fields only for
`ApiVersions` v3.

The request header and body are decoded into versioned structs. The dispatcher
checks the advertised range for the key. An unknown key or an out-of-range
version closes the connection, except for `ApiVersions`, which answers with a v0
body carrying `UNSUPPORTED_VERSION` and the supported range table. Responses use
a v0 response header (correlation id only), including the flexible ApiVersions
handshake, which matches Kafka's behaviour for that API.

### Produce

Produce accepts Kafka v2 batches only. The partition append validates the batch
and returns the assigned base offset. Log append time is -1 because Flux keeps
the client's timestamps. A batch with a non-negative producer id enters the
idempotent path: Flux tracks producer epoch and sequence per partition, rejects
an older epoch, rejects a sequence gap, and maps a duplicate retry back to the
offsets assigned the first time. The tracking table is in memory only and resets
when the broker restarts. `acks=0` produces no response, `acks=1` and `acks=-1`
respond after the append honours the configured fsync policy. Transactional or
control batches are rejected.

### Fetch

Fetch serves whole batches, never partial batches. It walks the requested
partitions, starts at the requested offset, appends batches until the per-
partition or request byte limit is reached, and returns at least one batch when
the offset has data so a consumer can always make progress. The high watermark
is the next offset to be assigned. The last stable offset equals the high
watermark because there are no open transactions.

When a partition has no data at the requested offset, the broker waits on the
partition's data notification channel until the request's `max_wait_ms` expires,
new data arrives, or the 30-second server cap is reached. This is the long-poll
path that keeps consumer fetches from spinning.

### Metadata and offsets

Metadata reports one broker node, the cluster id and every requested topic with
its partitions, leader, replicas and in-sync replicas all set to the single node.
With auto-creation enabled, a Metadata request can create a missing topic using
`--default-partitions` partitions. CreateTopics validates Kafka topic naming,
requires replication factor 1 (or -1), and rejects manual partition assignments.
ListOffsets resolves earliest, latest and timestamp lookups against the log.

## Group coordination

Flux implements the classic eager consumer-group protocol. `FindCoordinator`
always returns the single broker for any group. Group state lives in memory and
is protected by a per-group mutex and condition variable. The coordinator runs a
reaper every 500 ms.

A group moves through these states:

| State | Meaning |
| --- | --- |
| `Empty` | No members. Committed offsets remain. |
| `PreparingRebalance` | Members are joining and the coordinator waits for rejoins. |
| `CompletingRebalance` | The leader computes assignments and followers wait for SyncGroup. |
| `Stable` | Assignments are distributed and heartbeats are accepted. |

A JoinGroup with an empty member id allocates a member id from the client id,
the current time and a sequence counter. The first join of an empty single-member
group is held for `InitialRebalanceDelay` (1 second) to collect other members
before assigning, matching Kafka's initial rebalance delay. Every join in a
rebalance must arrive before the rebalance deadline, which is the largest
rebalance timeout among members with a one-second floor. Late members are
evicted. The leader is the lexicographically first member id when a leader is
needed.

The leader receives the member list and each member's protocol metadata, runs a
client-side assignor, and sends the resulting assignment bytes in SyncGroup.
Flux does not interpret the assignment payload. Followers block in SyncGroup
until the leader syncs. If the leader never syncs before the sync deadline, the
coordinator starts a new rebalance rather than leaving the group stuck.

Heartbeat validates the member and generation, refreshes the session, and returns
`REBALANCE_IN_PROGRESS` while a rebalance is preparing. A member whose session
expires is removed and a rebalance starts if others remain. LeaveGroup removes
the member immediately and starts a rebalance when the group is not empty.

OffsetCommit with a generation of zero or greater and a non-empty member id is
fenced: the member must exist, the generation must match, and the group must not
be preparing a rebalance. Commits that do not carry member identity are accepted
without fencing. OffsetFetch reads the offset journal and returns -1 for a
partition that has never been committed.

Group membership, assignments and generations are not persisted. A broker
restart loses the groups; clients rejoin on their next session and continue from
the offsets stored in `__flux/offsets.log`.

## Concurrency

Each connection is handled by one goroutine, and requests on a connection are
processed in order. Partition logs use an `RWMutex`: appends and retention take
the write lock, fetches take the read lock. The group coordinator holds a
per-group lock for state transitions and releases it while waiters block on the
condition variable. The offset journal serialises commits with its own mutex and
compacts under the same lock, so readers never observe a partially rewritten
file.
