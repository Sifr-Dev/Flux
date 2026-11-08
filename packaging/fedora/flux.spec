# Built from the v1.0.0 tag tarball:
#   SHA256 (flux-1.0.0.tar.gz) = d1c01190fe56680750e430b03c97f7b0ac8c312f5a64a3ac255c4ab63e394885
%global debug_package %{nil}

Name:           flux
Version:        1.0.0
Release:        1%{?dist}
Summary:        Single-node event streaming broker speaking the Kafka protocol
License:        MIT
URL:            https://github.com/Sifr-Dev/Flux
Source0:        %{url}/archive/refs/tags/v%{version}.tar.gz#/%{name}-%{version}.tar.gz
BuildRequires:  golang >= 1.26

%description
Flux is an experimental single-node event streaming broker written in Go.
It speaks the Kafka wire protocol, stores records in a crash-safe segmented
log, serves long-polling fetches and implements the classic consumer-group
protocol: join, sync, heartbeat, leave, generation fencing and committed
offsets.

Flux is intended for local development, CI pipelines and embedded event
streams where a full Kafka cluster is more infrastructure than the job
needs. It is not a drop-in replacement for Apache Kafka: one node, no
replication, no transactions and no compression.

%prep
%autosetup -n Flux-%{version}

%build
export GOTOOLCHAIN=local
export GOFLAGS=-mod=mod
export CGO_ENABLED=0
go build -trimpath -buildvcs=false \
  -ldflags "-X github.com/Sifr-Dev/Flux/internal/cli.Version=%{version}" \
  -o bin/flux ./cmd/flux

# The franz-go interoperability test needs a populated module cache; run the
# suites that build from the module itself.
%check
go test ./internal/protocol ./internal/storage ./internal/record \
  ./internal/cli ./internal/client

%install
install -Dpm 0755 bin/flux %{buildroot}%{_bindir}/flux

%files
%{_bindir}/flux
%license LICENSE
%doc README.md README.ar.md

%changelog
* Thu Dec 03 2026 Mohamed Salahy <264395179+mohamedsalahi@users.noreply.github.com> - 1.0.0-1
- New upstream release 1.0.0
- Drop the version-overridable backport; the tag declares Version as a var
