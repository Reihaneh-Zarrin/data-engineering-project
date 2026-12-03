#!/usr/bin/env bash
set -euo pipefail

VERSION="4.0.3"
ARCHIVE_URL="https://releases.starrocks.io/starrocks/StarRocks-${VERSION}-ubuntu-amd64.tar.gz"

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FE_DIR="$ROOT_DIR/starrocks/fe"
BE_DIR="$ROOT_DIR/starrocks/be"

if [[ -x "$FE_DIR/bin/start_fe.sh" && -x "$BE_DIR/bin/start_backend.sh" ]]; then
    echo "StarRocks files are already prepared."
    exit 0
fi

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

echo "Downloading StarRocks $VERSION..."
curl -fL "$ARCHIVE_URL" -o "$TMP_DIR/starrocks.tar.gz"

echo "Extracting package..."
tar -xzf "$TMP_DIR/starrocks.tar.gz" -C "$TMP_DIR"

DIST_DIR="$TMP_DIR/StarRocks-${VERSION}-ubuntu-amd64"

mkdir -p "$FE_DIR" "$BE_DIR"

cp -a "$DIST_DIR/fe/." "$FE_DIR/"
cp -a "$DIST_DIR/be/." "$BE_DIR/"

echo "StarRocks preparation completed."
