#!/usr/bin/env bash
# Scan published images for known CVEs, by digest and for both platforms:
#   scripts/sec/image_scan.sh <image>[:tag][@digest]...
#
# Exit 1: a critical finding that has a fix. Exit 2: an image was not scanned,
# or its base is past its end of life. A critical finding without a fix does
# not fail, because there is nothing to do about it. An exemption goes in
# .trivyignore.yaml, with its reason. In CI the results are also in the job
# summary.
set -uo pipefail

(( $# )) || { echo "usage: image_scan.sh <image ref>..." >&2; exit 2; }

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT" || exit 2
TRIVY="$(scripts/sec/tools.sh trivy | tail -1)/trivy" || exit 2
OUT="$ROOT/target/sec-images"
mkdir -p "$OUT"
SUMMARY="${GITHUB_STEP_SUMMARY:-/dev/null}"

found=0 broken=0
for ref in "$@"; do
  name="${ref%@*}"
  image="$name"
  # A colon after the last slash starts a tag; one before it is a port.
  [[ "${name##*/}" == *:* ]] && image="${name%:*}"
  case "$ref" in
    *@sha256:*) digest="${ref#*@}" ;;
    *)
      if ! digest="$(docker buildx imagetools inspect "$ref" --format '{{.Manifest.Digest}}')"; then
        echo "error: cannot read $ref" >&2
        echo "- \`$ref\`: **not found**" >> "$SUMMARY"
        broken=1
        continue
      fi
      ;;
  esac
  for platform in linux/amd64 linux/arm64; do
    echo "==> $name $digest $platform"
    "$TRIVY" image --quiet --image-src remote --platform "$platform" \
      --scanners vuln --severity CRITICAL --ignore-unfixed --ignorefile .trivyignore.yaml \
      --exit-code 10 --exit-on-eol 11 --output "$OUT/table.txt" "$image@$digest"
    status=$?
    cat "$OUT/table.txt" 2>/dev/null
    case "$status" in
      0) verdict="no critical finding with a fix" ;;
      10) verdict="**critical finding with a fix**"; found=1 ;;
      # A distribution past its end of life gets no fixes, so "no finding with a
      # fix" would say nothing about it.
      11) verdict="**base image past its end of life**"; broken=1 ;;
      *) verdict="**not scanned**"; broken=1 ;;
    esac
    echo "    $verdict"
    echo "- \`$name\` \`$digest\` $platform: $verdict" >> "$SUMMARY"
    if (( status == 10 )); then
      { echo '```'; cat "$OUT/table.txt"; echo '```'; } >> "$SUMMARY"
    fi
    rm -f "$OUT/table.txt"
  done
done

if (( broken )); then echo "error: an image was not scanned, or its base is past its end of life" >&2; exit 2; fi
if (( found )); then echo "error: a critical finding has a fix: bump the base image or the package" >&2; exit 1; fi
