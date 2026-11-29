#!/usr/bin/env bash
# Downloads everything the benchmark needs that isn't checked into the
# repo: the standard SIFT-small ANN dataset (plus SIFT-1M with SIFT1M=1)
# and a native Qdrant binary.
# Neither is committed — the dataset is a third-party corpus, and the
# Qdrant binary is a 70MB+ platform-specific executable.
set -euo pipefail
cd "$(dirname "$0")"

echo "==> Downloading siftsmall dataset (texmex corpus)..."
mkdir -p data
if [ ! -f data/siftsmall/siftsmall_base.fvecs ]; then
  curl -fsSL -o data/siftsmall.tar.gz "ftp://ftp.irisa.fr/local/texmex/corpus/siftsmall.tar.gz"
  tar xzf data/siftsmall.tar.gz -C data
  rm data/siftsmall.tar.gz
else
  echo "    already present, skipping"
fi

if [ "${SIFT1M:-0}" = 1 ]; then
  echo "==> Downloading SIFT-1M (168MB compressed, ~550MB extracted)..."
  if [ ! -f data/sift/sift_base.fvecs ]; then
    curl -fsSL -o data/sift.tar.gz "ftp://ftp.irisa.fr/local/texmex/corpus/sift.tar.gz"
    tar xzf data/sift.tar.gz -C data
    rm data/sift.tar.gz
  else
    echo "    already present, skipping"
  fi
fi

if [ "${SIFT1M:-0}" = 1 ]; then
  shasum -a 256 -c sift.sha256
else
  awk '$2 ~ /^data\/siftsmall\// { print }' sift.sha256 | shasum -a 256 -c
fi

VERSION=v1.19.0
echo "==> Downloading Qdrant $VERSION..."
mkdir -p .qdrant-bin
if ! .qdrant-bin/qdrant --version 2>/dev/null | grep -qx "qdrant ${VERSION#v}"; then
  OS="$(uname -s)"
  ARCH="$(uname -m)"
  case "$OS-$ARCH" in
    Darwin-arm64) TARGET="aarch64-apple-darwin" ;;
    Darwin-x86_64) TARGET="x86_64-apple-darwin" ;;
    Linux-x86_64) TARGET="x86_64-unknown-linux-gnu" ;;
    Linux-aarch64) TARGET="aarch64-unknown-linux-gnu" ;;
    *) echo "unsupported platform $OS-$ARCH; download a Qdrant release manually from https://github.com/qdrant/qdrant/releases" >&2; exit 1 ;;
  esac
  curl -fsSL -o .qdrant-bin/qdrant.tar.gz "https://github.com/qdrant/qdrant/releases/download/${VERSION}/qdrant-${TARGET}.tar.gz"
  tar xzf .qdrant-bin/qdrant.tar.gz -C .qdrant-bin
  rm .qdrant-bin/qdrant.tar.gz
  chmod +x .qdrant-bin/qdrant
else
  echo "    already present, skipping"
fi

echo "==> Done. Run: go build -o ../bin/nucladbd ../cmd/nucladbd && go run ./cmd/compare"
