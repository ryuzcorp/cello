#!/usr/bin/env bash
# Run after Swatinem/rust-cache restores target/. The cache keeps only each
# profile's build/, deps/ and .fingerprint/, but rusty_v8's build script
# downloads librusty_v8.a into <profile>/gn_out. When v8 has to relink on a
# restored cache (one of its dependencies was rebuilt, e.g. after a profile
# override changed), its build-script run still looks fresh, so the archive is
# never fetched again and the link fails with "could not find native static
# library `rusty_v8`". Drop v8's fingerprints whenever gn_out is gone, so its
# build script runs and fetches the archive.
set -euo pipefail

target=${CARGO_TARGET_DIR:-target}
for profile in "$target"/*/; do
	[ -d "$profile.fingerprint" ] || continue
	[ -d "${profile}gn_out" ] && continue
	rm -rf "$profile".fingerprint/v8-* "$profile"build/v8-*
done
