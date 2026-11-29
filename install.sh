#!/bin/sh
# Installs nucladbd and nucladb-cli. Pin the script and the release to
# the same version:
#
#   v=v1.2.3   # the release you want
#   curl -fsSL "https://raw.githubusercontent.com/Rakshit-gen/NuclaDB/$v/install.sh" | NUCLADB_VERSION=$v sh
#
# Downloads the release for your OS and architecture from GitHub Releases
# and checks its SHA256 against checksums.txt. Releases after v0.5.1 are
# signed by the release workflow, and the signature must check out before
# anything is installed: with cosign (the Sigstore bundle on
# checksums.txt) if it's installed, or else with a logged-in gh (the
# build provenance attestation on the archive). Both tie the signature to
# this repository's release workflow and the requested tag. v0.5.1 and
# earlier are unsigned, so only their checksum is checked.
# Both binaries go in ~/.local/bin.
#
#   NUCLADB_VERSION      version to install (default: latest)
#   NUCLADB_BIN_DIR      install directory (default: $HOME/.local/bin)
#   NUCLADB_VERIFY       require: also refuse unsigned old releases
#                        none: skip the signature check (checksum only)
#                        (default: check the signature on signed releases)
#   NUCLADB_BUILD_FROM_SOURCE
#                        1: build the requested version with go install
#                        instead of downloading a release (no signature
#                        check, so not allowed with NUCLADB_VERIFY=require)
#   NUCLADB_RELEASE_URL  where the archives and checksums.txt live
#                        (default: the GitHub release for the version)
set -eu

REPO="Rakshit-gen/NuclaDB"
VERSION="${NUCLADB_VERSION:-latest}"
BIN_DIR="${NUCLADB_BIN_DIR:-$HOME/.local/bin}"
VERIFY="${NUCLADB_VERIFY:-}"
WORKFLOW="https://github.com/$REPO/.github/workflows/release.yml"

die() { printf 'error: %s\n' "$*" >&2; exit 1; }
warn() { printf 'warning: %s\n' "$*" >&2; }

# Tags released before signing began. Every other tag must be signed.
UNSIGNED=" v0.1.0 v0.2.0 v0.3.0 v0.4.0 v0.5.0 v0.5.1 "

case "$VERIFY" in ""|require|none) ;; *) die "NUCLADB_VERIFY must be empty, require or none, got $VERIFY" ;; esac
if [ "${NUCLADB_BUILD_FROM_SOURCE:-}" = 1 ] && [ "$VERIFY" = require ]; then
  die "NUCLADB_BUILD_FROM_SOURCE=1 skips the signature check, so it can't be used with NUCLADB_VERIFY=require"
fi
mkdir -p "$BIN_DIR"

if [ "${NUCLADB_BUILD_FROM_SOURCE:-}" = 1 ]; then
  command -v go >/dev/null 2>&1 || die "NUCLADB_BUILD_FROM_SOURCE=1 needs Go (https://go.dev/dl/)"
  ref=$VERSION
  case "$ref" in latest|v*) ;; *) ref="v$ref" ;; esac
  echo "building $ref with go install"
  GOBIN="$BIN_DIR" go install "github.com/Rakshit-gen/nucladb/cmd/nucladbd@$ref"
  GOBIN="$BIN_DIR" go install "github.com/Rakshit-gen/nucladb/cmd/nucladb-cli@$ref"
else
  os=$(uname -s); arch=$(uname -m)
  case "$os" in Linux) os=linux ;; Darwin) os=darwin ;; *) die "unsupported OS: $os" ;; esac
  case "$arch" in x86_64|amd64) arch=amd64 ;; arm64|aarch64) arch=arm64 ;; *) die "unsupported architecture: $arch" ;; esac
  command -v curl >/dev/null 2>&1 || die "needs curl"

  if [ "$VERSION" = latest ]; then
    VERSION=$(curl -fsSL "https://api.github.com/repos/$REPO/releases/latest" 2>/dev/null |
      sed -n 's/.*"tag_name":[[:space:]]*"\([^"]*\)".*/\1/p' | head -n1) || true
    [ -n "$VERSION" ] || die "couldn't find the latest release; set NUCLADB_VERSION, or NUCLADB_BUILD_FROM_SOURCE=1 to build with Go"
  fi
  tag=$VERSION
  case "$tag" in v*) ;; *) tag="v$tag" ;; esac
  archive="nucladb_${tag#v}_${os}_${arch}.tar.gz"
  base="${NUCLADB_RELEASE_URL:-https://github.com/$REPO/releases/download/$tag}"
  tmp=$(mktemp -d "${TMPDIR:-/tmp}/nucladb.XXXXXX")
  trap 'rm -rf "$tmp"' EXIT

  echo "downloading $archive"
  curl -fsSL "$base/$archive" -o "$tmp/$archive" || die "download failed: $base/$archive"
  curl -fsSL "$base/checksums.txt" -o "$tmp/checksums.txt" || die "could not download checksums.txt"

  # The signature covers checksums.txt (cosign) or the archive itself
  # (gh), so it is checked before the checksum is trusted.
  case "$UNSIGNED" in
    *" $tag "*)
      [ "$VERIFY" != require ] || die "$tag predates signed releases; NUCLADB_VERIFY=require refuses it"
      warn "$tag predates signed releases; checking the SHA256 only" ;;
    *)
      if [ "$VERIFY" = none ]; then
        warn "NUCLADB_VERIFY=none: not checking the signature, only the SHA256"
      elif command -v cosign >/dev/null 2>&1; then
        curl -fsSL "$base/checksums.txt.sigstore.json" -o "$tmp/checksums.txt.sigstore.json" ||
          die "$tag has no signature (checksums.txt.sigstore.json)"
        cosign verify-blob --bundle "$tmp/checksums.txt.sigstore.json" \
          --certificate-identity "$WORKFLOW@refs/tags/$tag" \
          --certificate-oidc-issuer https://token.actions.githubusercontent.com \
          "$tmp/checksums.txt" >/dev/null 2>&1 ||
          die "checksums.txt is not signed by $REPO's release workflow for $tag"
        echo "signature checked with cosign"
      elif command -v gh >/dev/null 2>&1 && gh auth status >/dev/null 2>&1; then
        gh attestation verify "$tmp/$archive" --repo "$REPO" \
          --signer-workflow "$REPO/.github/workflows/release.yml" \
          --source-ref "refs/tags/$tag" >/dev/null 2>&1 ||
          die "$archive has no attestation from $REPO's release workflow for $tag"
        echo "signature checked with gh"
      else
        die "can't check the signature on $tag: install cosign or log in to gh, or set NUCLADB_VERIFY=none to skip it"
      fi ;;
  esac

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
