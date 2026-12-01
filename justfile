# berglens — a read-only lens onto Apache Iceberg
# https://github.com/hupe1980/berglens
#
# Run `just --list` to see all available recipes.

default:
    @just --list

fmt:
    cargo fmt --all

test:
    cargo test --all-features

# The local gate: what the Spec Kit after_implement hook runs.
ci:
    cargo fmt --all -- --check
    cargo clippy --all-targets --all-features -- -D warnings
    cargo test --all-features
    cargo package --locked --allow-dirty
