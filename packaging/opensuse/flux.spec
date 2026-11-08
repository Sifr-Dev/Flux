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

# Built from the v0.1.0 tag tarball:
#   SHA256 (flux-0.1.0.tar.gz) = 10b9c420bde90c7b49179ff0f10d494591897577ca7e6939a9f4903c2884a3ab
%global debug_package %{nil}

Name:           flux
Version:        0.1.0
Release:        0
Summary:        Single-node event streaming broker speaking the Kafka protocol
License:        MIT
Group:          System/Daemon
URL:            https://github.com/Sifr-Dev/Flux
Source0:        %{url}/archive/refs/tags/v%{version}.tar.gz#/%{name}-%{version}.tar.gz
Patch0:         flux-version-overridable.patch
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
%autosetup -n Flux-%{version} -p1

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
* Thu Dec 03 2026 Mohamed Salahy <264395179+mohamedsalahi@users.noreply.github.com> - 0.1.0
- Initial package
