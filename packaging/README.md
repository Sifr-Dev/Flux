# Distribution packaging

Source recipes for Flux 0.1.0. No channel has been submitted to a
distribution, and nothing here is tagged, signed or published. There is no AUR
recipe: AUR is out of scope for this repository.

| Channel | Recipe | Built package | State |
| --- | --- | --- | --- |
| Debian | `debian/` | `flux_0.1.0-1_amd64.deb` | built, inspected and installed into a temporary dpkg root |
| Fedora | `fedora/flux.spec` | `flux-0.1.0-1.x86_64.rpm` | built, inspected and unpacked |
| openSUSE | `opensuse/flux.spec` | `flux-0.1.0-0.x86_64.rpm` | built, inspected and unpacked |
| Gentoo | `gentoo/flux-0.1.0.ebuild` | source ebuild | statically checked and built outside Portage; not emerged |
| Nix | `nix/default.nix` | `flux-0.1.0` | built with `buildGoModule`, checks and binary run |

## Version and source

The latest release tag is `v0.1.0`, so every recipe builds the tag tarball,
never a branch or commit archive.

| Item | Value |
| --- | --- |
| Tarball | `https://github.com/Sifr-Dev/Flux/archive/refs/tags/v0.1.0.tar.gz` |
| SHA256 | `10b9c420bde90c7b49179ff0f10d494591897577ca7e6939a9f4903c2884a3ab` |
| Archive root | `Flux-0.1.0` |
| Go requirement | 1.26 or newer (`go.mod` declares `go 1.26.0`) |

`cmd/flux` imports only the standard library. The `franz-go` requirement in
`go.mod` is test-only: `internal/broker/interop_franz_test.go` is the only file
that imports it. The binary therefore builds without a vendor tree or network
access. The packaging test steps run the self-contained suites and skip that
one interoperability test.

### Tagged version string

The `v0.1.0` tag declares `const Version = "1.0.0"` in
`internal/cli/cli.go`. That makes `-X` silently ineffective, so an unmodified
tag build reports `flux 1.0.0` even though the package is 0.1.0. Current `main`
(`e60c72f`) changes it to `var`. Each recipe carries the same one-line
backport and stamps `0.1.0` at link time, so every installed binary here
reports the package version.

### Pinned hashes

| Purpose | Value |
| --- | --- |
| Gentoo `Manifest` SHA256 | `10b9c420bde90c7b49179ff0f10d494591897577ca7e6939a9f4903c2884a3ab` |
| Gentoo `Manifest` BLAKE2B | `ff402fc6e66262db9b1c41235f18ee67fe87cc7ed38da50b005f3c9acc64d62bbd8a45a448398a44b00fec464487a144236372b4a737c1c3d69eb6a2c1c4a2b1` |
| Nix `fetchFromGitHub` NAR hash | `sha256-qGg6TW7P3VIIsoKCeoQoAHmp0UbWRIBUmtErSw8FH2Q=` |
| Nix `vendorHash` | `sha256-I3PSLqoR4bNchtlVmAKc8tKZQs8Qhwau4fV+eIoe4H0=` |

The Nix source hash is the NAR hash of the unpacked tag tree, not the tarball
hash. `vendorHash` is non-null because `buildGoModule` vendors the module graph
even though the binary does not need those modules.

## Rebuilding

### Debian

On a Debian or Ubuntu host with `debhelper` and `golang-go`:

```sh
tar xf flux-0.1.0.tar.gz
cp -a packaging/debian Flux-0.1.0/debian
cd Flux-0.1.0
dpkg-buildpackage -us -uc -b
```

The verified path on this host does not need debhelper:

```sh
packaging/debian/build-deb.sh [output-directory]
# default output: dist/
```

The script checks the tarball SHA256, applies `debian/patches`, runs the build
and test targets from `debian/rules`, stages the same tree and calls
`dpkg-deb --build --root-owner-group`. It writes
`dist/flux_0.1.0-1_<arch>.deb`.

### Fedora

```sh
topdir=$(mktemp -d)
mkdir -p "$topdir"/{BUILD,BUILDROOT,RPMS,SOURCES,SPECS,SRPMS}
curl -fsSL \
  https://github.com/Sifr-Dev/Flux/archive/refs/tags/v0.1.0.tar.gz \
  -o "$topdir/SOURCES/flux-0.1.0.tar.gz"
cp packaging/fedora/flux-version-overridable.patch "$topdir/SOURCES/"
rpmbuild -ba --define "_topdir $topdir" packaging/fedora/flux.spec
```

Install `golang >= 1.26` and drop `--nodeps` on a real Fedora builder.

### openSUSE

Same as Fedora, using `packaging/opensuse/flux.spec` and
`packaging/opensuse/flux-version-overridable.patch`.

### Gentoo

The ebuild is written for a local overlay, for example
`net-misc/flux/flux-0.1.0.ebuild`. Copy the ebuild, `Manifest` and `metadata.xml`
together, then:

```sh
ebuild flux-0.1.0.ebuild manifest   # only after changing the tarball
emerge --ask =net-misc/flux-0.1.0
```

`Manifest` pins the distfile; `files/` holds the version patch. Regenerate the
manifest if the tag is ever rewritten.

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

- **Debian 0.1.0-1, amd64**: `dpkg-deb -I` reports the expected control fields;
  `dpkg-deb -c` lists `/usr/bin/flux` and `/usr/share/doc/flux/*`;
  `dpkg --root` installed it into an empty temporary dpkg database (`ii flux
  0.1.0-1 amd64`); the installed binary runs `flux version` and prints
  `flux 0.1.0`. It is statically linked.
- **Fedora 0.1.0-1, x86_64**: `rpmbuild -ba` completed, including `%check`
  (`internal/protocol`, `internal/storage`, `internal/record`, `internal/cli`
  and `internal/client` all `ok`); `rpm -qpi` and `rpm -qpl` inspected;
  extracted with `rpm2cpio | cpio` and `flux version` prints `flux 0.1.0`.
- **openSUSE 0.1.0-0, x86_64**: `rpmbuild -ba` completed; `rpm -qpl` inspected;
  extracted and `flux version` prints `flux 0.1.0`.
- **Gentoo**: `bash -n` on the ebuild; the version patch applies cleanly to the
  tag with `patch --dry-run`; the build and the five test suites pass with
  `GOPROXY=off` and an empty `GOMODCACHE`; `Manifest` hashes match the
  downloaded tarball.
- **Nix**: `fetchFromGitHub` hash and `vendorHash` accepted; `buildGoModule`
  completed `checkPhase` with the five self-contained suites green; the built
  binary prints `flux 0.1.0`.

## Not verified / pending

- Nothing has been submitted to Debian, Fedora, openSUSE, Gentoo or Nixpkgs.
  No package is signed and no source package was uploaded.
- The Debian `dpkg-buildpackage`/debhelper path was not exercised because
  debhelper is not installed on this Arch host. The `.deb` was assembled with
  `dpkg-deb` from the same `debian/rules` targets via `build-deb.sh`.
- The RPMs were built with `rpmbuild --nodeps`; the `BuildRequires: golang >=
  1.26` entries were not resolved on a real Fedora or openSUSE builder.
  `rpmlint`/`osc` checks were not run.
- The Gentoo ebuild was not emerged: the host is Arch Linux with no Portage
  tree. No `pkgcheck` run.
- The Nix expression was built against the moving `nixpkgs-unstable` channel,
  not a pinned nixpkgs revision.
- Only x86_64/amd64 artefacts were produced. The `~arm64` Gentoo keyword and
  the RPM `ExclusiveArch` implications have not been built.
- `lintian`, `sbuild`, `mock`, `obs-build` and `nix flake check` were not run.
