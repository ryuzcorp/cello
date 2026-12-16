#!/usr/bin/env bash
# Tests for `scripts/check-manifest-bump.sh` against throwaway git repos.
#
# The script compares docs/reference/engine-manifest.json at two revisions
# with the `cello_version` release stamp normalized away (jq's
# `del(.cello_version)` when jq is on PATH, else a sed on the exact key
# line), so a bare re-stamp passes while any other content move still needs
# a MANIFEST_VERSION bump. Every content case runs twice: once with the
# normal PATH (the jq branch) and once with an isolated PATH holding only
# symlinks to sh, git and sed (the sed fallback).
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
script=$root/scripts/check-manifest-bump.sh
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

manifest_path=website/docs/reference/engine-manifest.json
generator_path=crates/cello/src/container/engine_manifest.rs

failures=0
fail() {
  echo "FAIL: $*" >&2
  failures=$((failures + 1))
}
ok() { echo "ok: $*"; }

SH=$(command -v sh)

# A PATH without jq: symlinks to everything the script needs but jq.
# (git works through a symlink: it falls back to its compiled-in exec dir.)
# `type -P`, not `command -v`: only a real file can be symlinked, while a
# function or alias name would print bare and leave a dangling link.
nojq=$tmp/nojq-bin
mkdir -p "$nojq"
for tool in sh git sed; do
  target=$(type -P "$tool")
  [ -n "$target" ] || { fail "tool not on PATH as a file: $tool"; continue; }
  ln -s "$target" "$nojq/$tool"
done

# --- repo fixtures -------------------------------------------------------

# make_repo <dir> <manifest-version> <cello-stamp>: inits a repo with the
# generator at <manifest-version> and a two-request manifest stamped
# <cello-stamp>; prints nothing (rev looked up per case).
make_repo() {
  local dir=$1 version=$2 stamp=$3
  mkdir -p "$dir/$(dirname "$manifest_path")" "$dir/$(dirname "$generator_path")"
  generator_src "$version" >"$dir/$generator_path"
  manifest_src "$stamp" "$version" >"$dir/$manifest_path"
  git -C "$dir" init -q -b main
  git -C "$dir" -c user.name=t -c user.email=t@t add -A
  git -C "$dir" -c user.name=t -c user.email=t@t commit -qm base
}

generator_src() {
  printf '//! test fixture\npub const MANIFEST_VERSION: &str = "%s";\n' "$1"
}
manifest_src() {
  # $1 stamp, $2 manifest version, $3 extra request entry (optional).
  {
    printf '{\n  "cello_version": "%s",\n  "manifest_version": "%s",\n  "requests": [\n    {"method": "GET", "path": "/version"}' "$1" "$2"
    [ -z "${3:-}" ] || printf ',\n    %s' "$3"
    printf '\n  ]\n}\n'
  }
}
rev() { git -C "$1" rev-parse "$2"; }

commit_head() {
  local dir=$1
  git -C "$dir" -c user.name=t -c user.email=t@t add -A
  git -C "$dir" -c user.name=t -c user.email=t@t commit -qm head
}

# run_check <repo> <base> <head> <path-mode>: runs the script with cwd in
# the repo (git rev:path needs it) and an empty environment; prints rc.
run_check() {
  local dir=$1 base=$2 head=$3 mode=$4 path rc=0
  if [ "$mode" = nojq ]; then path=$nojq; else path=$PATH; fi
  (cd "$dir" && env -i PATH="$path" "$SH" "$script" "$base" "$head" >"$tmp/out" 2>"$tmp/err") || rc=$?
  echo "$rc"
}

# check_both_modes <name> <repo> <base> <head> <want-rc>: asserts the exit
# in both PATH modes.
check_both_modes() {
  local name=$1 dir=$2 base=$3 head=$4 want=$5 rc
  for mode in jq nojq; do
    rc=$(run_check "$dir" "$base" "$head" "$mode")
    if [ "$rc" != "$want" ]; then
      fail "$name [$mode]: exit $rc, want $want: $(cat "$tmp/out" "$tmp/err")"
      return
    fi
  done
  ok "$name (jq + sed paths)"
}

# --- cases ---------------------------------------------------------------

case_version_only_passes() {
  local dir=$tmp/version-only
  make_repo "$dir" cello-engine/v1 0.3.6
  local base; base=$(rev "$dir" HEAD)
  manifest_src 0.3.7 cello-engine/v1 >"$dir/$manifest_path"
  commit_head "$dir"
  check_both_modes version-only "$dir" "$base" "$(rev "$dir" HEAD)" 0
}

case_content_move_without_bump_fails() {
  local dir=$tmp/content-no-bump
  make_repo "$dir" cello-engine/v1 0.3.6
  local base; base=$(rev "$dir" HEAD)
  manifest_src 0.3.7 cello-engine/v1 '{"method": "POST", "path": "/images/load"}' >"$dir/$manifest_path"
  commit_head "$dir"
  check_both_modes content-without-bump "$dir" "$base" "$(rev "$dir" HEAD)" 1
  grep -q MANIFEST_VERSION "$tmp/err" || fail "content-without-bump: stderr names no MANIFEST_VERSION"
}

case_content_move_with_bump_passes() {
  local dir=$tmp/content-bump
  make_repo "$dir" cello-engine/v1 0.3.6
  local base; base=$(rev "$dir" HEAD)
  generator_src cello-engine/v2 >"$dir/$generator_path"
  manifest_src 0.3.7 cello-engine/v2 '{"method": "POST", "path": "/images/load"}' >"$dir/$manifest_path"
  commit_head "$dir"
  check_both_modes content-with-bump "$dir" "$base" "$(rev "$dir" HEAD)" 0
}

case_identical_passes() {
  local dir=$tmp/identical
  make_repo "$dir" cello-engine/v1 0.3.6
  check_both_modes identical "$dir" "$(rev "$dir" HEAD)" "$(rev "$dir" HEAD)" 0
}

case_new_manifest_passes() {
  local dir=$tmp/new-manifest
  mkdir -p "$dir/$(dirname "$generator_path")"
  generator_src cello-engine/v1 >"$dir/$generator_path"
  git -C "$dir" init -q -b main
  git -C "$dir" -c user.name=t -c user.email=t@t add -A
  git -C "$dir" -c user.name=t -c user.email=t@t commit -qm base
  local base; base=$(rev "$dir" HEAD)
  mkdir -p "$dir/$(dirname "$manifest_path")"
  manifest_src 0.3.7 cello-engine/v1 >"$dir/$manifest_path"
  commit_head "$dir"
  check_both_modes new-manifest "$dir" "$base" "$(rev "$dir" HEAD)" 0
}

case_bump_without_content_passes() {
  local dir=$tmp/bump-no-content
  make_repo "$dir" cello-engine/v1 0.3.6
  local base; base=$(rev "$dir" HEAD)
  generator_src cello-engine/v2 >"$dir/$generator_path"
  manifest_src 0.3.7 cello-engine/v2 >"$dir/$manifest_path"
  commit_head "$dir"
  check_both_modes bump-without-content "$dir" "$base" "$(rev "$dir" HEAD)" 0
}

for test in $(declare -F | awk '$3 ~ /^case_/ { print $3 }'); do
  "$test"
done

# Removed here as well as in the EXIT trap: a shell that sources this file
# instead of executing it (which some harnesses do) never runs the trap, and a
# leaked case directory is a bug in its own right.
rm -rf "$tmp"

if [ "$failures" -ne 0 ]; then
  echo "$failures failure(s)" >&2
  exit 1
fi
echo "all check-manifest-bump tests passed"
