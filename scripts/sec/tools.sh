#!/usr/bin/env bash
# Install the release tools at pinned versions into target/sec-tools/bin, and
# print that path on the last line:
#   scripts/sec/tools.sh <trivy|syft|cosign>...
#
# Each download is checked against the sha256 written here before it is
# unpacked. The tools are not the vendors' GitHub Actions because a tag of an
# action can be moved to other code, and a hash cannot.
#
# To bump one: take a release at least two weeks old, and change the version and
# both hashes, from the checksums file of that release. Dependabot does not
# read this file. The scarab-ci repositories and Scarab itself pin the same
# versions.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BIN="$ROOT/target/sec-tools/bin"
TMP="$ROOT/target/sec-tools/dl"
mkdir -p "$BIN" "$TMP"

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64) PLAT=linux-x64 ;;
  Darwin-arm64) PLAT=darwin-arm64 ;;
  *) echo "error: no pinned tools for $(uname -s)-$(uname -m); add them to scripts/sec/tools.sh" >&2; exit 1 ;;
esac

TRIVY_VERSION=0.77.0
SYFT_VERSION=1.58.0
COSIGN_VERSION=v3.1.7

# url  sha256  member-in-archive (-: the download is the binary)
spec() {
  local gh=https://github.com
  case "$1-$PLAT" in
    trivy-linux-x64)
      echo "$gh/aquasecurity/trivy/releases/download/v$TRIVY_VERSION/trivy_${TRIVY_VERSION}_Linux-64bit.tar.gz c9504e6ff8184b91e8e7266c84ad8538f76347f1e5488e07cb083855883cd9a6 trivy" ;;
    trivy-darwin-arm64)
      echo "$gh/aquasecurity/trivy/releases/download/v$TRIVY_VERSION/trivy_${TRIVY_VERSION}_macOS-ARM64.tar.gz 83a0ed9b360e31c07b9bdfed3dadea01136f83fbe3b7f6f57112b2aa033783c5 trivy" ;;
    syft-linux-x64)
      echo "$gh/anchore/syft/releases/download/v$SYFT_VERSION/syft_${SYFT_VERSION}_linux_amd64.tar.gz 8bf6b1b9f1cd0b9eaca595f8f4b45f5d2815850a5b0f78d31fac0023772d24e8 syft" ;;
    syft-darwin-arm64)
      echo "$gh/anchore/syft/releases/download/v$SYFT_VERSION/syft_${SYFT_VERSION}_darwin_arm64.tar.gz 24818be31c9473ad791e80802412e0942da8a2747facb53432b0c3053a699053 syft" ;;
    cosign-linux-x64)
      echo "$gh/sigstore/cosign/releases/download/$COSIGN_VERSION/cosign-linux-amd64 51c91de4d1a42872db0067b48518175e8cb08f6c1d53c21bdc8cb1c552f53afe -" ;;
    cosign-darwin-arm64)
      echo "$gh/sigstore/cosign/releases/download/$COSIGN_VERSION/cosign-darwin-arm64 b631fe3891235e5359c0564b789b958862b36cb16ef476954caac7e57c150522 -" ;;
    *) return 1 ;;
  esac
}

sha256() { if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1; }

(( $# )) || { echo "usage: tools.sh <trivy|syft|cosign>..." >&2; exit 2; }
for tool in "$@"; do
  line="$(spec "$tool")" || { echo "error: no pinned tool named $tool" >&2; exit 1; }
  read -r url want member <<<"$line"
  stamp="$BIN/.$tool.sha256"
  if [[ -x "$BIN/$tool" && -f "$stamp" && "$(cat "$stamp")" == "$want" ]]; then
    continue
  fi
  file="$TMP/$(basename "$url")"
  echo "==> $tool: $(basename "$url")"
  curl -fsSL --retry 3 -o "$file" "$url"
  got="$(sha256 "$file")"
  if [[ "$got" != "$want" ]]; then
    echo "error: $tool sha256 mismatch: got $got, want $want ($url)" >&2
    rm -f "$file"
    exit 1
  fi
  if [[ "$member" == "-" ]]; then
    install -m 0755 "$file" "$BIN/$tool"
  else
    tar -xzf "$file" -C "$TMP" "$member"
    install -m 0755 "$TMP/$member" "$BIN/$tool"
  fi
  echo "$want" > "$stamp"
done

echo "$BIN"
