#!/bin/sh
# Fail when the generated engine manifest changed between two revisions
# without a MANIFEST_VERSION bump.
#
#   check-manifest-bump.sh <base> <head>
#
# Compares docs/reference/engine-manifest.json at <base> and <head>: when
# the content differs, crates/cello/container_engine_manifest.rs must bump
# MANIFEST_VERSION (cello-engine/v1 -> /v2, ...). The `cello_version` stamp
# is release metadata, not content: `cello engine-manifest` stamps the
# building crate's version, so every release re-stamps it. It is normalized
# away before comparing — `jq 'del(.cello_version)'` when jq is installed
# (all CI runners), else deleting the exact key line with sed (the
# generator emits `"cello_version": "<semver>",` on its own line in stable
# key order, so the line match is exact). The sed stays narrow on purpose:
# a value-shape change of the stamp (say the generator emitted a number)
# is flagged by sed but still exempted by jq, and the generator always
# emits a quoted string — broadening sed past the quoted-string shape
# would let same-line content ride the exempted line. A change that keeps the
# content identical (a mechanical refactor, or a bare re-stamp) needs no bump. A
# manifest that is new at <head> needs no bump either.
#
# The manifest-drift CI job runs this on the merge base with origin/main.
set -eu

base=${1:?usage: check-manifest-bump.sh <base> <head>}
head=${2:?usage: check-manifest-bump.sh <base> <head>}

manifest_path=website/docs/reference/engine-manifest.json
generator_path=crates/cello/src/container/engine_manifest.rs

have() {
  git cat-file -e "$1:$2" 2>/dev/null
}

if ! have "$base" "$manifest_path"; then
  echo "manifest is new at $head: no bump to check"
  exit 0
fi
# The manifest at <rev> with the release stamp normalized away: two
# manifests that differ only in `cello_version` compare equal.
normalized_manifest() {
  if command -v jq >/dev/null 2>&1; then
    git show "$1:$manifest_path" | jq -S 'del(.cello_version)'
  else
    git show "$1:$manifest_path" | sed '/^[[:space:]]*"cello_version":[[:space:]]*"[^"]*",[[:space:]]*$/d'
  fi
}
if have "$head" "$manifest_path" \
  && [ "$(normalized_manifest "$base")" = "$(normalized_manifest "$head")" ]; then
  echo "manifest content unchanged (a bare cello_version re-stamp needs no bump)"
  exit 0
fi
old_ver=$(git show "$base:$generator_path" | sed -n 's/^pub const MANIFEST_VERSION[^"]*"\([^"]*\)".*/\1/p')
new_ver=$(git show "$head:$generator_path" | sed -n 's/^pub const MANIFEST_VERSION[^"]*"\([^"]*\)".*/\1/p')
[ -n "${new_ver:-}" ] || {
  echo "refusing: MANIFEST_VERSION is missing at $head" >&2
  exit 1
}
if [ "${old_ver:-}" = "$new_ver" ]; then
  echo "the generated manifest changed but MANIFEST_VERSION is still $new_ver" >&2
  echo "bump it (cello-engine/vN -> /vN+1), regenerate docs/reference/engine-manifest.json, and note the change in the release notes" >&2
  exit 1
fi
echo "manifest $old_ver -> $new_ver"
