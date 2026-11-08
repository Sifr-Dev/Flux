# Distribution packaging

Source recipes for Flux 1.0.0. No channel has been submitted to a
distribution, and nothing here is signed. There is no AUR recipe: AUR is out of
scope for this repository.

| Channel | Recipe | Built package | State |
| --- | --- | --- | --- |
| Debian | `debian/` | `flux_1.0.0-1_amd64.deb` | built, inspected and installed into a temporary dpkg root |
| Fedora | `fedora/flux.spec` | `flux-1.0.0-1.x86_64.rpm` | built, inspected and installed into a temporary rpm root |
| openSUSE | `opensuse/flux.spec` | `flux-1.0.0-0.x86_64.rpm` | built, inspected and installed into a temporary rpm root |
| Gentoo | `gentoo/flux-1.0.0.ebuild` | source ebuild | statically checked and built outside Portage; not emerged |
| Nix | `nix/default.nix` | `flux-1.0.0` | built with `buildGoModule`, checks and binary run |

## Version and source

The latest release tag is `v1.0.0`, so every recipe builds the tag tarball,
never a branch or commit archive.

| Item | Value |
| --- | --- |
| Tarball | `https://github.com/Sifr-Dev/Flux/archive/refs/tags/v1.0.0.tar.gz` |
| SHA256 | `d1c01190fe56680750e430b03c97f7b0ac8c312f5a64a3ac255c4ab63e394885` |
| Size | 112586 bytes |
| Archive root | `Flux-1.0.0` |
| Go requirement | 1.26 or newer (`go.mod` declares `go 1.26.0`) |

`cmd/flux` imports only the standard library. The `franz-go` requirement in
`go.mod` is test-only: `internal/broker/interop_franz_test.go` is the only file
that imports it. The binary therefore builds without a vendor tree or network
access. The packaging test steps run the self-contained suites and skip that
one interoperability test.

### Tagged version string

The `v1.0.0` tag declares `var Version = "1.0.0"` in `internal/cli/cli.go`, so
`-ldflags "-X github.com/Sifr-Dev/Flux/internal/cli.Version=<version>"` stamps
the release version and `flux version` reports it. No recipe carries a source
patch for this any more.

The earlier `v0.1.0` tag declared the same value as a `const`, which made `-X`
silently ineffective. Every recipe used to carry a one-line `const` to `var`
backport for that tag. `v1.0.0` promotes it in the source, so the backport and
the per-recipe `Patch0`/`PATCHES` entries are gone. The release workflow checks
the linux/amd64 archive with `flux version` before it publishes, so a future
tag that breaks stamping fails the release instead of shipping quietly.

### Pinned hashes

| Purpose | Value |
| --- | --- |
| Gentoo `Manifest` SHA256 | `d1c01190fe56680750e430b03c97f7b0ac8c312f5a64a3ac255c4ab63e394885` |
| Gentoo `Manifest` BLAKE2B | `db5f38a012679dc55a78c2b4f3f7dbf84324e6b73f5f49125619433ba1d6af7e7b37d31c5b7129a08a4d67abd6deb6fa4f972a18ef3f57fb45747f9150ea8d22` |
| Nix `fetchFromGitHub` NAR hash | `sha256-7hABq5vKymgn75R9qiiCULTxV7xFGqANAlLNDAW11rE=` |
| Nix `vendorHash` | `sha256-I3PSLqoR4bNchtlVmAKc8tKZQs8Qhwau4fV+eIoe4H0=` |

The Nix source hash is the NAR hash of the unpacked tag tree, not the tarball
hash. `vendorHash` is unchanged from 0.1.0 because `go.mod` and `go.sum` did
not change; `buildGoModule` vendors the module graph even though the binary
does not need those modules.

## Rebuilding

### Debian

On a Debian or Ubuntu host with `debhelper` and `golang-go`:

```sh
tar xf flux-1.0.0.tar.gz
cp -a packaging/debian Flux-1.0.0/debian
cd Flux-1.0.0
dpkg-buildpackage -us -uc -b
```

The verified path on this host does not need debhelper:

```sh
packaging/debian/build-deb.sh [output-directory]
# default output: dist/
```

The script checks the tarball SHA256, runs the build and test targets from
`debian/rules`, stages the same tree and calls `dpkg-deb --build
--root-owner-group`. It writes `dist/flux_1.0.0-1_<arch>.deb`. There is no
patch series: `debian/patches/` was removed with the 1.0.0 recipes.

### Fedora

```sh
topdir=$(mktemp -d)
mkdir -p "$topdir"/{BUILD,BUILDROOT,RPMS,SOURCES,SPECS,SRPMS}
curl -fsSL \
  https://github.com/Sifr-Dev/Flux/archive/refs/tags/v1.0.0.tar.gz \
  -o "$topdir/SOURCES/flux-1.0.0.tar.gz"
rpmbuild -ba --define "_topdir $topdir" packaging/fedora/flux.spec
```

Install `golang >= 1.26` and drop `--nodeps` on a real Fedora builder.

### openSUSE

Same as Fedora, using `packaging/opensuse/flux.spec`. Its `BuildRequires` is
the `golang(API) >= 1.26` capability rather than the Fedora package name.

### Gentoo

The ebuild is written for a local overlay, for example
`net-misc/flux/flux-1.0.0.ebuild`. Copy the ebuild, `Manifest` and `metadata.xml`
together, then:

```sh
ebuild flux-1.0.0.ebuild manifest   # only after changing the tarball
emerge --ask =net-misc/flux-1.0.0
```

`Manifest` pins the distfile. There is no `files/` patch any more, so the
directory is empty and was removed. Regenerate the manifest if the tag is ever
rewritten.

### Nix

```sh
nix-build -E 'with import <nixpkgs> {}; callPackage ./packaging/nix/default.nix {}'
./result/bin/flux version
```

On this host `/nix` is root-owned and no daemon is running, so the verified
build used a private store:

```sh
nix-build --store /tmp/nixroot/store --option sandbox false \
  -E 'with import (fetchTarball "https://channels.nixos.org/nixpkgs-unstable/nixexprs.tar.zst") {}; callPackage ./packaging/nix/default.nix {}'
```

## What was verified

- **Debian 1.0.0-1, amd64**: `build-deb.sh` checked the tag tarball SHA256,
  built and tested from the clean tarball with no patch series;
  `dpkg-deb -I` reports the expected control fields; `dpkg-deb -c` lists
  `/usr/bin/flux` and `/usr/share/doc/flux/*`; `dpkg --root` installed it into
  an empty temporary dpkg database (`ii flux 1.0.0-1 amd64`); the installed
  binary prints `flux 1.0.0`. It is statically linked.
- **Fedora 1.0.0-1, x86_64**: `rpmbuild -ba` completed, including `%check`
  (`internal/protocol`, `internal/storage`, `internal/record`, `internal/cli`
  and `internal/client` all `ok`); `rpm -qpi` and `rpm -qpl` inspected;
  installed with `rpm --root` into an empty temporary rpm database and the
  installed binary prints `flux 1.0.0`.
- **openSUSE 1.0.0-0, x86_64**: `rpmbuild -ba` completed; `rpm -qpl` inspected;
  installed with `rpm --root` into an empty temporary rpm database and the
  installed binary prints `flux 1.0.0`.
- **Gentoo**: `bash -n` on the ebuild; no patch is applied; a build and the
  five test suites pass from the tag tarball with `GOPROXY=off` and an empty
  `GOMODCACHE`; `Manifest` SHA256 and BLAKE2B match the downloaded tarball.
- **Nix**: `fetchFromGitHub` and `vendorHash` accepted; `buildGoModule`
  completed `checkPhase` with the five self-contained suites green; the built
  binary prints `flux 1.0.0`.
- **Release**: the `v1.0.0` workflow published five archives and `SHA256SUMS`;
  the downloaded linux/amd64 archive passes its checksum and its binary prints
  `flux 1.0.0`.

## Not verified / pending

- Nothing has been submitted to Debian, Fedora, openSUSE, Gentoo or Nixpkgs.
  No package is signed and no source package was uploaded.
- The Debian `dpkg-buildpackage`/debhelper path was not exercised because
  debhelper is not installed on this Arch host. The `.deb` was assembled with
  `dpkg-deb` from the same `debian/rules` targets via `build-deb.sh`.
- The RPMs were built with `rpmbuild --nodeps`; the `BuildRequires` entries
  were not resolved on a real Fedora or openSUSE builder. `rpmlint`/`osc`
  checks were not run.
- The Gentoo ebuild was not emerged: the host is Arch Linux with no Portage
  tree. No `pkgcheck` run.
- The Nix expression was built against the moving `nixpkgs-unstable` channel,
  not a pinned nixpkgs revision.
- Only x86_64/amd64 artefacts were produced. The `~arm64` Gentoo keyword and
  the RPM `ExclusiveArch` implications have not been built.
- `lintian`, `sbuild`, `mock`, `obs-build` and `nix flake check` were not run.
