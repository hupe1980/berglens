# berglens — a read-only lens onto Apache Iceberg
# https://github.com/hupe1980/berglens
#
# Run `just --list` to see all available recipes.

default:
    @just --list

fmt:
    cargo fmt --all

# Build the UI into ui/dist, which the binary embeds (Node 24)
ui:
    cd ui && npm ci --no-audit --no-fund && npm run build

# The UI with hot reload against a running `berglens serve` on :7070
ui-dev:
    cd ui && npm run dev

# Documentation screenshots, light and dark, from a real berglens over the example lake
shots: ui
    cargo build
    cd ui && npm run shots

# The docs site at http://127.0.0.1:1111
site:
    cd site && zola serve

test:
    cargo test --all-features

# Run a query against a catalog: just query http://127.0.0.1:8181 "select 1"
query catalog sql:
    cargo run --quiet -- --catalog {{catalog}} query "{{sql}}"

# The local gate: what the Spec Kit after_implement hook runs.
ci:
    cargo fmt --all -- --check
    cargo clippy --all-targets --all-features -- -D warnings
    cargo test --all-features
    @if command -v cargo-deny >/dev/null; then cargo deny check advisories bans licenses sources; else echo "cargo-deny not installed: skipped (CI runs it)"; fi
    cargo package --allow-dirty --no-verify --quiet

# ============================================================================
# Release (`.github/workflows/release.yml` runs on a `v*` tag)
# ============================================================================

# Everything a release verifies before anything irreversible: the gate, then the crate as
# crates.io would receive it, built from the packaged copy with the UI embedded
pre-release: ui ci formula-check
    BERGLENS_REQUIRE_UI=1 cargo package --locked --allow-dirty

# The container image, the way the release builds it: a static musl binary (compiled in a musl
# container, so this works on macOS too), then a distroless image around it
image tag="berglens:dev": ui
    mkdir -p dist
    docker run --rm -v "$PWD":/src:ro -v "$PWD/dist":/out -w /src \
        -e CARGO_TARGET_DIR=/tmp/target -e BERGLENS_REQUIRE_UI=1 rust:1.95-alpine sh -c '\
            apk add --no-cache musl-dev cmake make perl protobuf-dev >/dev/null && \
            cargo build --release --locked && \
            cp /tmp/target/release/berglens \
               /out/berglens-$(uname -m | sed "s/x86_64/amd64/;s/aarch64/arm64/")'
    docker build -t {{tag}} .

# Render the Homebrew formula with dummy checksums and check its Ruby
formula-check:
    #!/usr/bin/env bash
    set -euo pipefail
    sums="$(mktemp)"
    for t in aarch64-apple-darwin aarch64-unknown-linux-musl x86_64-unknown-linux-musl; do
      printf '%064d  berglens-v0.0.0-%s.tar.gz\n' 0 "$t"
    done > "$sums"
    packaging/homebrew/formula.sh 0.0.0 "$sums" | ruby -c
    # A missing checksum must fail the render, never ship a formula without it.
    grep -v x86_64 "$sums" > "$sums.short"
    if packaging/homebrew/formula.sh 0.0.0 "$sums.short" >/dev/null 2>&1; then
      echo "formula.sh rendered without the x86_64 checksum" >&2; exit 1
    fi
    echo "a missing checksum fails the render"
