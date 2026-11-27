#!/bin/sh
# Installs nucladbd and nucladb-cli:
#
#   curl -fsSL https://raw.githubusercontent.com/Rakshit-gen/NuclaDB/main/install.sh | sh
#
# Downloads the release for your OS and architecture from GitHub Releases,
# checks its SHA256, and puts both binaries in ~/.local/bin. If there's no
# release to download and Go is installed, it builds them with go install.
#
#   NUCLADB_VERSION   version to install (default: latest)
#   NUCLADB_BIN_DIR   install directory (default: $HOME/.local/bin)
#   NUCLADB_RELEASE_URL  where the archives and checksums.txt live
#                        (default: the GitHub release for the version)
set -eu

REPO="Rakshit-gen/nucladb"
VERSION="${NUCLADB_VERSION:-latest}"
BIN_DIR="${NUCLADB_BIN_DIR:-$HOME/.local/bin}"

die() { printf 'error: %s\n' "$*" >&2; exit 1; }

go_install() {
  command -v go >/dev/null 2>&1 || die "$1, and Go isn't installed to build from source (https://go.dev/dl/)"
  echo "$1; building with go install instead"
  GOBIN="$BIN_DIR" go install "github.com/$REPO/cmd/nucladbd@latest"
  GOBIN="$BIN_DIR" go install "github.com/$REPO/cmd/nucladb-cli@latest"
}

os=$(uname -s); arch=$(uname -m)
case "$os" in Linux) os=linux ;; Darwin) os=darwin ;; *) die "unsupported OS: $os" ;; esac
case "$arch" in x86_64|amd64) arch=amd64 ;; arm64|aarch64) arch=arm64 ;; *) die "unsupported architecture: $arch" ;; esac
command -v curl >/dev/null 2>&1 || die "needs curl"
mkdir -p "$BIN_DIR"

if [ "$VERSION" = latest ]; then
  VERSION=$(curl -fsSL "https://api.github.com/repos/$REPO/releases/latest" 2>/dev/null |
    sed -n 's/.*"tag_name":[[:space:]]*"\([^"]*\)".*/\1/p' | head -n1) || true
fi

if [ -z "$VERSION" ]; then
  go_install "no release found"
else
  tag=$VERSION
  case "$tag" in v*) ;; *) tag="v$tag" ;; esac
  archive="nucladb_${tag#v}_${os}_${arch}.tar.gz"
  base="${NUCLADB_RELEASE_URL:-https://github.com/$REPO/releases/download/$tag}"
  tmp=$(mktemp -d "${TMPDIR:-/tmp}/nucladb.XXXXXX")
  trap 'rm -rf "$tmp"' EXIT
  echo "downloading $archive"
  curl -fsSL "$base/$archive" -o "$tmp/$archive" || die "download failed: $base/$archive"
  curl -fsSL "$base/checksums.txt" -o "$tmp/checksums.txt" || die "could not download checksums.txt"
  want=$(grep " $archive\$" "$tmp/checksums.txt" | awk '{print $1}')
  if command -v sha256sum >/dev/null 2>&1; then got=$(sha256sum "$tmp/$archive" | awk '{print $1}')
  else got=$(shasum -a 256 "$tmp/$archive" | awk '{print $1}'); fi
  [ -n "$want" ] && [ "$want" = "$got" ] || die "checksum mismatch for $archive"
  tar -xzf "$tmp/$archive" -C "$tmp"
  for b in nucladbd nucladb-cli; do
    mv "$tmp/$b" "$BIN_DIR/$b" && chmod +x "$BIN_DIR/$b"
  done
fi

echo "installed nucladbd and nucladb-cli to $BIN_DIR"
case ":$PATH:" in
  *":$BIN_DIR:"*) ;;
  *) echo "add it to your PATH: export PATH=\"$BIN_DIR:\$PATH\"" ;;
esac
echo "then try: nucladb-cli quickstart"
