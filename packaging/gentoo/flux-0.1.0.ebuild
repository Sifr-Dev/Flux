EAPI=8

# Upstream tag tarball. The hash is the SHA256 of that tarball, not of a tree
# unpacked from it:
#   SHA256 (flux-0.1.0.tar.gz) = 10b9c420bde90c7b49179ff0f10d494591897577ca7e6939a9f4903c2884a3ab
DESCRIPTION="Single-node event streaming broker speaking the Kafka protocol"
HOMEPAGE="https://github.com/Sifr-Dev/Flux"
SRC_URI="https://github.com/Sifr-Dev/Flux/archive/refs/tags/v${PV}.tar.gz -> ${P}.tar.gz"

S="${WORKDIR}/Flux-${PV}"

LICENSE="MIT"
SLOT="0"
KEYWORDS="~amd64 ~arm64"
IUSE=""

# go.mod declares go 1.26.0.
BDEPEND=">=dev-lang/go-1.26"

PATCHES=( "${FILESDIR}/${P}-version-overridable.patch" )

# cmd/flux has no third-party imports, so no vendored module tree is needed.
# Keep the build offline and reproducible across phases.
export GOTOOLCHAIN=local
export GOFLAGS="-mod=mod -buildvcs=false"
export CGO_ENABLED=0

src_compile() {
	go build -trimpath \
		-ldflags "-X github.com/Sifr-Dev/Flux/internal/cli.Version=${PV}" \
		-o bin/flux ./cmd/flux || die
}

# The franz-go interoperability test needs a populated module cache and the
# network. These suites build from the module itself.
src_test() {
	go test ./internal/protocol ./internal/storage ./internal/record \
		./internal/cli ./internal/client || die
}

src_install() {
	dobin bin/flux
	dodoc README.md README.ar.md LICENSE
}
