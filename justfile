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
