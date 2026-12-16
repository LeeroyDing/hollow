#!/bin/sh
# One-line installer for Hollow (macOS & Linux, amd64 & arm64).
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/wspl/hollow/main/scripts/install.sh | sh
# Optional env vars:
#   HOLLOW_VERSION=v0.1.0   Install a specific release tag (default: latest)
#   INSTALL_DIR=/path       Target bin directory (default: /usr/local/bin or ~/.local/bin)
set -eu

REPO="wspl/hollow"

need_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "error: required command not found: $1" >&2
    exit 1
  fi
}

need_cmd curl
need_cmd tar

OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
case "$OS" in
  darwin|linux) ;;
  *)
    echo "error: unsupported OS '$OS' (use scripts/install.ps1 on Windows)" >&2
    exit 1
    ;;
esac

RAW_ARCH="$(uname -m)"
case "$RAW_ARCH" in
  x86_64|amd64) ARCH="amd64" ;;
  arm64|aarch64) ARCH="arm64" ;;
  *)
    echo "error: unsupported architecture '$RAW_ARCH'" >&2
    exit 1
    ;;
esac

if [ -n "${HOLLOW_VERSION:-}" ]; then
  VER="$HOLLOW_VERSION"
else
  # Resolve latest tag via HTTP redirect (avoids unauthenticated GitHub API rate limits).
  FINAL_URL="$(curl -fsSLI -o /dev/null -w '%{url_effective}' "https://github.com/${REPO}/releases/latest")"
  VER="${FINAL_URL##*/}"
  if [ -z "$VER" ] || [ "$VER" = "latest" ]; then
    echo "error: failed to resolve latest release tag from ${FINAL_URL}" >&2
    exit 1
  fi
fi

ARCHIVE="hollow_${VER}_${OS}_${ARCH}.tar.gz"
BASE_URL="https://github.com/${REPO}/releases/download/${VER}"

TMP="$(mktemp -d)"
cleanup() { rm -rf "$TMP"; }
trap cleanup EXIT INT TERM

echo "Downloading Hollow ${VER} (${OS}/${ARCH})..."
curl -fsSL "${BASE_URL}/${ARCHIVE}" -o "${TMP}/${ARCHIVE}"
curl -fsSL "${BASE_URL}/checksums.txt" -o "${TMP}/checksums.txt"

EXPECTED="$(awk -v f="$ARCHIVE" '$2 == f { print $1 }' "${TMP}/checksums.txt")"
if [ -z "$EXPECTED" ]; then
  echo "error: checksum entry for ${ARCHIVE} not found in checksums.txt" >&2
  exit 1
fi

if command -v sha256sum >/dev/null 2>&1; then
  ACTUAL="$(sha256sum "${TMP}/${ARCHIVE}" | awk '{ print $1 }')"
elif command -v shasum >/dev/null 2>&1; then
  ACTUAL="$(shasum -a 256 "${TMP}/${ARCHIVE}" | awk '{ print $1 }')"
else
  echo "warning: sha256sum/shasum not found, skipping checksum verification" >&2
  ACTUAL="$EXPECTED"
fi

if [ "$ACTUAL" != "$EXPECTED" ]; then
  echo "error: checksum mismatch for ${ARCHIVE} (expected ${EXPECTED}, got ${ACTUAL})" >&2
  exit 1
fi

tar -xzf "${TMP}/${ARCHIVE}" -C "$TMP"
BIN_SRC="${TMP}/hollow_${VER}_${OS}_${ARCH}/hollow"

if [ -n "${INSTALL_DIR:-}" ]; then
  TARGET_DIR="$INSTALL_DIR"
elif [ -w "/usr/local/bin" ]; then
  TARGET_DIR="/usr/local/bin"
elif [ "$(id -u)" -eq 0 ]; then
  TARGET_DIR="/usr/local/bin"
else
  TARGET_DIR="${HOME}/.local/bin"
fi

mkdir -p "$TARGET_DIR"
chmod +x "$BIN_SRC"
if [ -w "$TARGET_DIR" ]; then
  mv -f "$BIN_SRC" "${TARGET_DIR}/hollow"
else
  sudo mv -f "$BIN_SRC" "${TARGET_DIR}/hollow"
fi

echo "Installed to ${TARGET_DIR}/hollow"
"${TARGET_DIR}/hollow" version

case ":${PATH}:" in
  *":${TARGET_DIR}:"*) ;;
  *)
    echo "Note: add ${TARGET_DIR} to your PATH, e.g.:"
    echo "  export PATH=\"${TARGET_DIR}:\$PATH\""
    ;;
esac
