#
# spec file for package flux
#
# Copyright (c) 2026 Mohamed Salahy
#
# All modifications and additions to the file contributed by third parties
# remain the property of their copyright owners, unless otherwise agreed
# upon. The license for this file, and modifications and additions to the
# file, is the same license as for the pristine package itself (unless the
# license for the pristine package is not an Open Source License, in which
# case the license is the MIT License). An "Open Source License" is a
# license that conforms to the Open Source Definition (Version 1.9)
# published by the Open Source Initiative.

# Please submit bugfixes or comments via https://bugs.opensuse.org/
#

# Built from the v1.0.0 tag tarball:
#   SHA256 (flux-1.0.0.tar.gz) = d1c01190fe56680750e430b03c97f7b0ac8c312f5a64a3ac255c4ab63e394885
%global debug_package %{nil}

Name:           flux
Version:        1.0.0
Release:        0
Summary:        Single-node event streaming broker speaking the Kafka protocol
License:        MIT
Group:          System/Daemon
URL:            https://github.com/Sifr-Dev/Flux
Source0:        %{url}/archive/refs/tags/v%{version}.tar.gz#/%{name}-%{version}.tar.gz
BuildRequires:  golang(API) >= 1.26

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
* Thu Dec 03 2026 Mohamed Salahy <264395179+mohamedsalahi@users.noreply.github.com> - 1.0.0
- New upstream release 1.0.0
- Drop the version-overridable backport; the tag declares Version as a var
