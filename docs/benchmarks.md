# Benchmarks

**English** | [العربية](ar/benchmarks.md)

The harness starts a Flux broker in the same process, connects a client over
loopback TCP, and runs produce, fetch and latency workloads. Every case writes to
a fresh topic and verifies the stored record count with ListOffsets before it
reports a rate.

```sh
make bench     # builds bin/fluxbench and writes benchmarks/results.json
```

The committed report is `benchmarks/results.json`. It records the parameters,
methodology and limitations alongside the numbers.

## Host

| | |
| --- | --- |
| Host | `mobilis`, one Linux machine, broker and clients on loopback |
| CPU | AMD Ryzen 7 7435HS, 8 cores, 16 hardware threads |
| Memory | 15 GiB |
| Kernel | 7.3.6-zen1-1-zen |
| Disk | NVMe `nvme0n1`: Micron MTFDKBA512QFM-1BD1AABGB, 476.9 GB |
| Data filesystem | XFS |
| Data path | `/var/tmp` |
| Go | go1.27.4 |
| Broker | flux 1.0.0 |
| Commit | 3ac5f9c |
| Run | 2026-12-02T04:19:16Z |

## Producer throughput

Records have no key and fixed-size ASCII values. `acks=1`, `fsync=never` unless
the row says otherwise. Batch is the number of records per flush.

| Case | Records | Value | Batch | Partitions | Producers | Seconds | rec/s | MiB/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| produce-1p-1kb-b1 | 20,000 | 1 KiB | 1 | 1 | 4 | 0.1946 | 102,770 | 100.36 |
| produce-1p-1kb-b100 | 200,000 | 1 KiB | 100 | 1 | 1 | 0.6137 | 325,866 | 318.23 |
| produce-1p-1kb-b1000 | 400,000 | 1 KiB | 1,000 | 1 | 1 | 1.2316 | 324,780 | 317.17 |
| produce-1p-100b-b100 | 500,000 | 100 B | 100 | 1 | 1 | 0.3600 | 1,388,882 | 132.45 |
| produce-1p-10kb-b100 | 40,000 | 10 KiB | 100 | 1 | 1 | 1.3515 | 29,597 | 289.03 |
| produce-4p-1kb-b100 | 400,000 | 1 KiB | 100 | 4 | 1 | 1.2383 | 323,024 | 315.45 |
| produce-8p-1kb-b100 | 800,000 | 1 KiB | 100 | 8 | 1 | 2.4032 | 332,887 | 325.08 |
| produce-1p-1kb-b100, fsync=always | 20,000 | 1 KiB | 100 | 1 | 1 | 0.6877 | 29,083 | 28.40 |

Throughput is wall time from the first Send to the final Flush acknowledgement,
divided by the acknowledged record count. The fsync=always row fsyncs once per
batch of 100 records, not once per record.

## Produce latency

One record per Produce request, batch size 1, after 200 discarded warmup
records. Percentiles are nearest-rank over 2,000 samples, except the fsync=always
case, which uses 300 samples.

| fsync | p50 | p95 | p99 | Mean | Max |
| --- | ---: | ---: | ---: | ---: | ---: |
| never | 18.8 µs | 30.7 µs | 49.7 µs | 21.0 µs | 231.3 µs |
| always | 1,883.6 µs | 2,673.6 µs | 11,584.3 µs | 2,238.0 µs | 13,444.8 µs |

## End-to-end latency

The producer embeds a UnixNano timestamp in the first 8 payload bytes and the
consumer subtracts it. The producer sends 200 records per second for 5 seconds
and the consumer polls continuously. All 1,000 records were received.

| p50 | p95 | p99 | Mean | Max |
| ---: | ---: | ---: | ---: | ---: |
| 0.12 ms | 0.17 ms | 0.23 ms | 0.13 ms | 0.35 ms |

## Consumer throughput

Four partitions, 200,000 records of 1 KiB, one direct consumer per partition,
8 MiB fetch limit and 100 ms maximum wait:

| Records | Seconds | rec/s | MiB/s |
| ---: | ---: | ---: | ---: |
| 200,000 | 0.4139 | 483,232 | 471.91 |

## Method

- Broker and clients share the same CPU, page cache, memory and NVMe device.
  Traffic is loopback TCP on one node with no replication.
- Each produce case uses a fresh topic. The stored record count is verified with
  ListOffsets after Flush.
- Payloads are fixed-size ASCII bytes with no key. The producer is the bundled
  synchronous client with no retry tuning.
- The fsync suite runs a second broker instance in the same process with its own
  data directory. Every append waits for the segment and index fsync.
- The non-fsync throughput cases store 200,000 records or more; the fsync=always
  throughput case stores 20,000. Compare rates, not totals.
- Percentiles come from one run and are not confidence intervals.

A second full run on the same host and commit produced 367,164 rec/s for
produce-1p-1kb-b100, 278,093 rec/s for produce-1p-1kb-b1000 and 439,122 rec/s
for consume-4p-1kb. Single runs move with CPU frequency, page cache state and
other load on the host.

## Limits

- These are single-host loopback numbers. They do not describe a cluster and they
  are not a comparison with Apache Kafka. Kafka was not run on this host.
- Records are uncompressed. Flux rejects compressed batches, so compression
  throughput is not measured.
- `fsync=never` acknowledges data in the OS page cache. Those rates measure
  throughput, not durability.
- The client is synchronous per flush and performs no retries. A tuned producer
  with more outstanding requests would change the numbers.
- The benchmark writes about 2.5 GB per full run below `/var/tmp` and does not
  delete it.
