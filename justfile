set shell := ["bash", "-euo", "pipefail", "-c"]

# List available recipes.
default:
    @just --list

# Format check, clippy (-D warnings), and all unit + integration + property tests across feature sets.
check:
    cargo fmt --all -- --check
    cargo clippy --workspace --no-default-features --all-targets -- -D warnings
    cargo clippy --workspace --all-targets -- -D warnings
    cargo clippy --workspace --all-features --all-targets -- -D warnings
    cargo test --workspace --no-default-features
    cargo test --workspace
    cargo test --workspace --features durable
    cargo test --workspace --all-features

# Run property-based tests (concurrent linearizability, idempotency, rollback, and journal framing).
proptest cases="256":
    PROPTEST_CASES={{cases}} cargo test --all-features --test properties
    PROPTEST_CASES={{cases}} cargo test --features durable --lib durable::journal::tests::proptest_

# Check that libFuzzer targets compile (run inside `nix develop .#fuzz`).
fuzz-check:
    RUSTFLAGS="--cfg fuzzing" cargo check --manifest-path fuzz/Cargo.toml --bins

# Run the durable journal libFuzzer target for `seconds` (run inside `nix develop .#fuzz`).
fuzz seconds="30":
    cargo fuzz run durable_journal -- -max_total_time={{seconds}}

# Run mutation testing over `src/` and `macros/src/` with cargo-mutants.
# Unsets CARGO_TARGET_DIR so parallel mutant workers keep isolated build directories.
[positional-arguments]
mutants *args:
    env -u CARGO_TARGET_DIR cargo mutants --test-tool nextest --all-features "$@"
