set shell := ["bash", "-euo", "pipefail", "-c"]

# List available recipes.
default:
    @just --list

# Verify that `--no-default-features` pulls in zero normal or build dependencies.
check-zero-deps:
    #!/usr/bin/env bash
    set -euo pipefail
    deps="$(cargo tree -p sole-writer --no-default-features -e normal,build --depth 1 --prefix none | tail -n +2)"
    if [[ -n "$deps" ]]; then
        echo "Expected zero dependencies under --no-default-features, found:" >&2
        echo "$deps" >&2
        exit 1
    fi

# Format check, zero-dep check, clippy/rustdoc (-D warnings), and tests across the feature matrix.
check: check-zero-deps
    cargo fmt --all -- --check
    cargo clippy --workspace --no-default-features --all-targets -- -D warnings
    cargo clippy --workspace --no-default-features --features test-support --all-targets -- -D warnings
    cargo clippy --workspace --no-default-features --features durable,test-support --all-targets -- -D warnings
    cargo clippy --workspace --no-default-features --features rusqlite-bundled --all-targets -- -D warnings
    cargo clippy --workspace --no-default-features --features rusqlite-bundled,macros --all-targets -- -D warnings
    cargo clippy --workspace --no-default-features --features rusqlite-bundled,macros,durable,test-support --all-targets -- -D warnings
    cargo clippy --workspace --no-default-features --features sqlx-sqlite --all-targets -- -D warnings
    cargo clippy --workspace --all-targets -- -D warnings
    cargo clippy --workspace --all-features --all-targets -- -D warnings
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --no-default-features
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --no-default-features --features durable
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --no-default-features --features rusqlite-bundled,macros
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --no-default-features --features rusqlite-bundled,macros,durable
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features
    cargo test --workspace --no-default-features
    cargo test --workspace --no-default-features --features test-support
    cargo test --workspace --no-default-features --features durable,test-support
    cargo test --workspace --no-default-features --features rusqlite-bundled
    cargo test --workspace --no-default-features --features rusqlite-bundled,macros
    cargo test --workspace --no-default-features --features rusqlite-bundled,macros,durable,test-support
    cargo test --workspace --no-default-features --features sqlx-sqlite
    cargo test --workspace
    cargo test --workspace --features durable
    cargo test --workspace --all-features

# Run all property-based test suites (core, rusqlite + durable, sqlx + durable, and journal framing).
proptest cases="256":
    PROPTEST_CASES={{cases}} cargo test --no-default-features --test properties_core
    PROPTEST_CASES={{cases}} cargo test --no-default-features --features rusqlite-bundled,macros,durable --test properties_rusqlite
    PROPTEST_CASES={{cases}} cargo test --all-features --test properties
    PROPTEST_CASES={{cases}} cargo test --features durable --lib durable::journal::tests::proptest_

# Check that libFuzzer targets compile (run inside `nix develop .#fuzz`).
fuzz-check:
    RUSTFLAGS="--cfg fuzzing" cargo check --manifest-path fuzz/Cargo.toml --bins

# Run the durable journal libFuzzer target for `seconds` (run inside `nix develop .#fuzz`).
fuzz seconds="30":
    cargo fuzz run durable_journal -- -max_total_time={{seconds}}

# Run mutation testing over `src/` and `macros/src/` with cargo-mutants.
# Unsets CARGO_TARGET_DIR so parallel mutant workers keep isolated build directories,
# and bounds proptest cases/shrinking (overrideable) so per-mutant runs fail fast.
[positional-arguments]
mutants *args:
    env -u CARGO_TARGET_DIR PROPTEST_CASES="${PROPTEST_CASES:-8}" PROPTEST_MAX_SHRINK_ITERS="${PROPTEST_MAX_SHRINK_ITERS:-0}" cargo mutants --test-tool nextest --all-features "$@"
