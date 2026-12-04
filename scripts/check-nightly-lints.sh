#!/usr/bin/env bash
# Checks all crates of the workspace on a pinned nightly toolchain with the
# unstable `non_exhaustive_omitted_patterns` lint. With this lint, a `match`
# that names a variant of a `#[non_exhaustive]` enum of another crate, for
# example of the Rust Driver, must name every known variant of that enum. This
# applies also when a `Result` or a tuple contains the enum. So in such a
# match, a `_` arm cannot silently catch a known variant.
# The lint checks only a `match` expression, and only if the match names at
# least one variant of the enum. For example, it does not check a match whose
# only error arm is `Err(_)` or `Err(e)`. It also does not check `matches!(…)`,
# `if let`, `while let` or `let … else`.
#
# Only this check uses nightly. Stable builds, clippy and tests do not need it.
#
# Usage:
#   scripts/check-nightly-lints.sh
#   NIGHTLY_TOOLCHAIN=nightly scripts/check-nightly-lints.sh
#
# The check uses the lowest versions that Cargo.toml allows for the direct
# dependencies, for example the `scylla` bound. A user of scylla-cdc can
# resolve a newer driver, but the code can name only the variants of the
# bound, because a newer name does not compile with an older driver. So a new
# driver release does not make this check fail. When you raise the `scylla`
# bound, the check fails at each match that hides a variant of the new
# driver. Then name the variant.
set -euo pipefail
cd "$(dirname "$0")/.."

# The pinned toolchain. The pin is manual, because this repo has no Renovate.
# To bump it:
#   1. Set the date below to a newer nightly-YYYY-MM-DD.
#   2. Run this script and fix the new findings.
#   3. If rustc itself fails (an internal compiler error, or an error in a
#      dependency), the nightly is broken: try another date.
# To try another nightly once, set NIGHTLY_TOOLCHAIN.
NIGHTLY_TOOLCHAIN="${NIGHTLY_TOOLCHAIN:-nightly-2026-11-24}"

if ! command -v rustup >/dev/null 2>&1; then
    echo "check-nightly-lints.sh needs rustup to install $NIGHTLY_TOOLCHAIN." >&2
    exit 1
fi

# Install the toolchain only when the probe does not find it. The probe needs
# no network, and it does not update an installed `nightly`. Without
# RUSTUP_AUTO_INSTALL=0, rustup installs a missing toolchain during the probe,
# with the default profile. The install does not update rustup itself.
if ! RUSTUP_AUTO_INSTALL=0 rustup which --toolchain "$NIGHTLY_TOOLCHAIN" rustc \
    >/dev/null 2>&1; then
    rustup toolchain install --no-self-update --profile minimal "$NIGHTLY_TOOLCHAIN"
fi

# Resolve each direct dependency to the lowest version that Cargo.toml allows.
# Cargo writes this resolution to a separate lock file, so your Cargo.lock does
# not change. Cargo reads a relative path from the current directory, which is
# the root of the repo.
mkdir -p target/nightly-lints
lock_config='resolver.lockfile-path="target/nightly-lints/Cargo.lock"'
cargo "+${NIGHTLY_TOOLCHAIN}" update --quiet -Z direct-minimal-versions \
    --config "$lock_config"
scylla_id=$(cargo "+${NIGHTLY_TOOLCHAIN}" pkgid scylla --config "$lock_config")
echo "Checking with ${scylla_id##*#}."

# The cfg makes the crate roots deny the lint. RUSTFLAGS replaces a RUSTFLAGS
# of the caller, for example a `-D warnings`: the crate roots already make the
# lint an error, and other nightly warnings must not fail the check. Cargo
# prefers CARGO_ENCODED_RUSTFLAGS to RUSTFLAGS, so a value of the caller would
# drop the cfg, and the check would pass without the lint.
unset CARGO_ENCODED_RUSTFLAGS
export RUSTFLAGS="--cfg nightly_lints"

# All targets of all workspace crates. This includes the targets that the
# clippy job of CI checks (`--tests`). A separate target directory keeps the
# nightly artifacts apart from the stable ones.
cargo "+${NIGHTLY_TOOLCHAIN}" check --workspace --all-targets \
    --target-dir target/nightly-lints --config "$lock_config"
