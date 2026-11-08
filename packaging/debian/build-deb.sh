#!/usr/bin/env bash
#
# Build the Flux .deb without debhelper. debhelper is available on Debian and
# Ubuntu, but not on the Arch host where this recipe was verified. The steps
# mirror debian/rules and produce the same staged tree dpkg-buildpackage would.
#
# Usage: packaging/debian/build-deb.sh [output-directory]
#
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
DEBIAN="$ROOT/packaging/debian"
DEB_VERSION=$(dpkg-parsechangelog -l "$DEBIAN/changelog" -S Version)
VERSION=${DEB_VERSION%-*}
TARBALL_SHA256=10b9c420bde90c7b49179ff0f10d494591897577ca7e6939a9f4903c2884a3ab
OUT=${1:-$ROOT/dist}

for tool in dpkg dpkg-deb dpkg-parsechangelog go patch curl tar; do
	command -v "$tool" >/dev/null || {
		echo "missing build tool: $tool" >&2
		exit 1
	}
done

WORK=$(mktemp -d "${TMPDIR:-/tmp}/flux-deb.XXXXXX")
trap 'rm -rf "$WORK"' EXIT

TARBALL="$WORK/flux-$VERSION.tar.gz"
if [ -n "${FLUX_TARBALL:-}" ]; then
	cp "$FLUX_TARBALL" "$TARBALL"
else
	curl -fsSL -o "$TARBALL" \
		"https://github.com/Sifr-Dev/Flux/archive/refs/tags/v$VERSION.tar.gz"
fi
printf '%s  %s\n' "$TARBALL_SHA256" "$TARBALL" | sha256sum -c -

tar xzf "$TARBALL" -C "$WORK"
SRC="$WORK/Flux-$VERSION"
cp -a "$DEBIAN" "$SRC/debian"
chmod +x "$SRC/debian/rules"

while IFS= read -r patch_name; do
	case "$patch_name" in ''|'#'*) continue ;; esac
	patch -d "$SRC" -p1 < "$SRC/debian/patches/$patch_name"
done < "$SRC/debian/patches/series"

make -C "$SRC" -f debian/rules override_dh_auto_build
make -C "$SRC" -f debian/rules override_dh_auto_test
make -C "$SRC" -f debian/rules override_dh_auto_install

stage="$SRC/debian/flux"
docdir="$stage/usr/share/doc/flux"
mkdir -p "$docdir" "$stage/DEBIAN"
install -m644 "$SRC/debian/copyright" "$docdir/copyright"
install -m644 "$SRC/README.md" "$docdir/README.md"
install -m644 "$SRC/README.ar.md" "$docdir/README.ar.md"
gzip -9n -c "$SRC/debian/changelog" > "$docdir/changelog.Debian.gz"
chmod 644 "$docdir"/*

arch=$(dpkg --print-architecture)
installed_size=$(du -sk "$stage" | cut -f1)
{
	printf 'Package: flux\n'
	printf 'Version: %s\n' "$DEB_VERSION"
	printf 'Architecture: %s\n' "$arch"
	printf 'Maintainer: Mohamed Salahy <264395179+mohamedsalahi@users.noreply.github.com>\n'
	printf 'Installed-Size: %s\n' "$installed_size"
	printf 'Section: net\n'
	printf 'Priority: optional\n'
	printf 'Homepage: https://github.com/Sifr-Dev/Flux\n'
	sed -n '/^Description:/,$p' "$SRC/debian/control"
} > "$stage/DEBIAN/control"
chmod 644 "$stage/DEBIAN/control"
chmod 755 "$stage/DEBIAN"

(cd "$stage" && find . -type f ! -path './DEBIAN/*' -printf '%P\0' |
	sort -z | xargs -0 md5sum > DEBIAN/md5sums)
chmod 644 "$stage/DEBIAN/md5sums"

mkdir -p "$OUT"
artifact="$OUT/flux_${DEB_VERSION}_${arch}.deb"
dpkg-deb --build --root-owner-group "$stage" "$artifact"
echo "$artifact"
