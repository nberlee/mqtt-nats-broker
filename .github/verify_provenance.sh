#!/bin/sh
# Verifies that this repository's release workflow built each artifact for the tag it runs
# for, with the command docs/INSTALLATION.md ("Verify a release") gives users. An artifact is
# a file or oci://<repository>@<digest>. The first one without such an attestation fails it.
# Needs GH_TOKEN, GITHUB_REPOSITORY and GITHUB_REF.
set -eu
test "$#" -gt 0 || { echo "no artifact to verify" >&2; exit 1; }
for artifact; do
  gh attestation verify "$artifact" --repo "$GITHUB_REPOSITORY" \
    --signer-workflow "$GITHUB_REPOSITORY/.github/workflows/release.yml" \
    --source-ref "$GITHUB_REF" --deny-self-hosted-runners
  echo "verified $artifact"
done
