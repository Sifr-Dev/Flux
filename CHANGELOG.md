# Changelog

All notable changes to Flux are recorded here. The format follows Keep a
Changelog, and the project uses semantic versioning.

## 1.0.0 - 2026-12-03

First release whose version is declared consistently in the code, the project
metadata, the documentation and every packaging recipe. The earlier `v0.1.0`
tag shipped a build that reported `flux 1.0.0` yet was packaged as `0.1.0`;
`1.0.0` replaces it.

### Added

- Single-node Kafka wire-protocol broker covering Produce 0-3, Fetch 0-4,
  ListOffsets 0-2, Metadata 0-4, OffsetCommit 0-2, OffsetFetch 0-1,
  FindCoordinator 0-1, JoinGroup 0-2, Heartbeat 0-1, LeaveGroup 0-1,
  SyncGroup 0-1, DescribeGroups 0-1, ListGroups 0-1, ApiVersions 0-3,
  CreateTopics 0-2 and InitProducerId 0.
- Kafka v2 record batches with CRC validation, uncompressed payloads, acks
  0/1/-1 and per-partition idempotent producer sequence tracking with epoch
  fencing. Unsupported keys and versions are refused rather than guessed.
- Classic eager consumer groups: join, sync, heartbeat, leave, leader relay,
  generation fencing, member expiry, range and sticky assignors, and committed
  offsets that survive a broker restart.
- Crash-safe segmented log: CRC-framed batches, sparse offset and timestamp
  indexes, 32-bit addressing, atomic segment roll, fsync policies (`always`,
  `interval`, `never`), size and time retention, and recovery that truncates a
  partial tail and stops at the first invalid byte.
- `flux` CLI with `broker`, `topic`, `produce`, `consume`, `groups` and
  `version` commands, plus `fluxbench` for the reproducible benchmark harness.
- Interoperability tests against franz-go and a captured kcat session against
  the advertised API subset.
- Single-host benchmarks of produce and consumer throughput, produce latency
  and end-to-end latency in `benchmarks/results.json`, with the method and its
  limits recorded alongside the numbers.
- Packaging recipes for Debian, Fedora, openSUSE, Gentoo and Nix, all built
  from the release tag tarball.
- Tag-driven release workflow: vet and race tests, five static archives
  (`linux/amd64`, `linux/arm64`, `darwin/amd64`, `darwin/arm64`,
  `windows/amd64`), a `SHA256SUMS` file and a published GitHub Release with
  reproducible archive metadata.

### Changed

- `internal/cli.Version` is a `var` with the default `1.0.0`, so release builds
  can stamp the tag with `-ldflags "-X .../internal/cli.Version=<version>"`.
- `project.json` declares `version: 1.0.0`, and the READMEs and this changelog
  state the same release.

### Fixed

- Linker version stamping works again. The previous tag declared the version as
  a `const`, which made `-X` silently ineffective, so every package needed a
  `const`-to-`var` backport patch. Those patches are gone; the tag carries the
  fix.
