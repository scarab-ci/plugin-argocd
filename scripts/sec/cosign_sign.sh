#!/usr/bin/env bash
# Sign an image digest with cosign, keyless, and check the signature:
#   scripts/sec/cosign_sign.sh <ref>@sha256:<digest> <certificate identity>
#
# Runs in a GitHub Actions job with `id-token: write`, logged in to the
# registry. The identity is the workflow file and ref that run it. The check is
# the command the README gives, so a signature nobody could verify fails the
# job that made it.
set -euo pipefail

ref="${1:?usage: cosign_sign.sh <ref@digest> <identity>}"
identity="${2:?usage: cosign_sign.sh <ref@digest> <identity>}"
if [[ ! "$ref" =~ @sha256:[0-9a-f]{64}$ ]]; then
  echo "error: $ref names no digest; a tag can move after it is signed" >&2
  exit 2
fi
cosign="$("$(dirname "${BASH_SOURCE[0]}")/tools.sh" cosign | tail -1)/cosign"
"$cosign" sign --yes "$ref"
"$cosign" verify "$ref" \
  --certificate-identity "$identity" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com > /dev/null
echo "signed $ref as $identity"
