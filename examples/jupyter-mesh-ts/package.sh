#!/bin/sh
# Build and package the TypeScript `jupyter-mesh` Wasm component as a standalone
# mesh-llm plugin archive.
#
# Usage:
#   ./package.sh [worker|coordinator] [output.tar.gz]
set -eu

ROLE="${1:-worker}"
SCRIPT_DIR="$(CDPATH= cd -- "$(dirname "$0")" && pwd)"
REPO_ROOT="$(CDPATH= cd -- "$SCRIPT_DIR/../.." && pwd)"
OUT_ARCHIVE="${2:-$SCRIPT_DIR/dist/jupyter-mesh-ts-${ROLE}.tar.gz}"

case "$ROLE" in
  worker)      POLICY_SRC="$SCRIPT_DIR/plugin.worker.toml" ;;
  coordinator) POLICY_SRC="$SCRIPT_DIR/plugin.coordinator.toml" ;;
  *)
    echo "usage: $0 [worker|coordinator] [output.tar.gz]" >&2
    exit 2
    ;;
esac

echo "1/4 Building TypeScript jupyter-mesh Wasm component..."
npm run --prefix "$SCRIPT_DIR" build

echo "2/4 Building mesh-llm-wasm-host..."
cargo build \
  --manifest-path "$REPO_ROOT/crates/mesh-llm-wasm-host/Cargo.toml" \
  --release

WASM_BIN="$SCRIPT_DIR/dist/jupyter-mesh.wasm"
HOST_BIN="$REPO_ROOT/crates/mesh-llm-wasm-host/target/release/mesh-llm-wasm-host"

STAGE_PARENT="$(mktemp -d "${TMPDIR:-/tmp}/jupyter-mesh-ts-pkg.XXXXXX")"
trap 'rm -rf "$STAGE_PARENT"' EXIT
STAGE="$STAGE_PARENT/jupyter-mesh"
mkdir -p "$STAGE"

cp "$WASM_BIN" "$STAGE/jupyter-mesh.wasm"
cp "$POLICY_SRC" "$STAGE/jupyter-mesh.toml"
cp "$HOST_BIN" "$STAGE/mesh-llm-wasm-host"
cp -R "$REPO_ROOT/examples/jupyter-mesh/bundle" "$STAGE/bundle"

cat > "$STAGE/plugin.toml" <<'EOF'
name = "jupyter-mesh"
version = "0.2.0"
description = "Run Jupyter kernels locally or across mesh-llm peers (TypeScript Wasm)"
command = "jupyter-mesh"
EOF

cat > "$STAGE/jupyter-mesh" <<'EOF'
#!/bin/sh
set -eu
DIR="$(CDPATH= cd -- "$(dirname "$0")" && pwd)"
exec "$DIR/mesh-llm-wasm-host" --plugin "$DIR/jupyter-mesh.wasm" "$@"
EOF
chmod 0755 "$STAGE/jupyter-mesh"

echo "3/4 Generating plugin-manifest.json..."
"$HOST_BIN" --plugin "$STAGE/jupyter-mesh.wasm" --print-package-manifest \
  > "$STAGE/plugin-manifest.json"

echo "4/4 Packing archive..."
mkdir -p "$(dirname "$OUT_ARCHIVE")"
tar -C "$STAGE_PARENT" -czf "$OUT_ARCHIVE" jupyter-mesh

echo "Built: $OUT_ARCHIVE"
echo "Install with:"
echo "  mesh-llm plugins install --archive \"$OUT_ARCHIVE\" --name jupyter-mesh --version 0.2.0"
