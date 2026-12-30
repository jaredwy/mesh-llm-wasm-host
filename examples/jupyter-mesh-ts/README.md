# Running Jupyter Kernels on the Mesh — TypeScript Edition (`jupyter-mesh-ts`)

A parallel **TypeScript → WebAssembly Component** implementation of [`examples/jupyter-mesh`](../jupyter-mesh/README.md) targeting the exact same `mesh-llm:plugin@0.2.0` WIT world and `"jupyter"` mesh channel protocol.

It proves polyglot interoperability on `mesh-llm-wasm-host`:

- A **TypeScript coordinator** (running with zero `[http]`/`[websocket]` grants) discovers and executes cells on a **Rust worker**.
- A **Rust coordinator** discovers and executes cells on a **TypeScript worker**.
- Both directions are verified automatically in [`crates/mesh-llm-wasm-host/tests/jupyter_mesh_ts_e2e.rs`](../../crates/mesh-llm-wasm-host/tests/jupyter_mesh_ts_e2e.rs).

---

## Toolchain & Build Pipeline

```
TypeScript (src/*.ts)
  ├── jco types          -> src/generated/*.d.ts   (strict types directly from WIT)
  ├── tsc --noEmit       -> static type checking against WIT imports/exports
  ├── esbuild            -> dist/bundle.js         (single ESM bundle, WIT imports kept external)
  └── componentize-js    -> dist/jupyter-mesh.wasm (WASI Preview 2 component, ~12.6 MiB w/ StarlingMonkey)
```

### Quickstart

```sh
# 1. Install JS/TS build dependencies (Node >= 22)
npm install --prefix examples/jupyter-mesh-ts

# 2. Generate WIT .d.ts bindings, typecheck, bundle, and componentize
npm run --prefix examples/jupyter-mesh-ts build

# 3. Run the TypeScript single-node + Rust<->TypeScript interop E2E tests
#    (build the Rust example too if you want the cross-language test to run)
cargo build --manifest-path examples/jupyter-mesh/Cargo.toml --target wasm32-wasip2 --release
cargo test --manifest-path crates/mesh-llm-wasm-host/Cargo.toml --test jupyter_mesh_ts_e2e
```

### Packaging for `mesh-llm`

```sh
./examples/jupyter-mesh-ts/package.sh worker       # or: coordinator
mesh-llm plugins install \
  --archive examples/jupyter-mesh-ts/dist/jupyter-mesh-ts-worker.tar.gz \
  --name jupyter-mesh \
  --version 0.2.0
```

Configuration in `~/.mesh-llm/config.toml` and all 7 MCP tools (`list_nodes`, `list_kernels`, `start_kernel`, `execute_cell`, `interrupt_kernel`, `stop_kernel`, `get_request`) are identical to the [Rust guide](../jupyter-mesh/README.md).

---

## Rust vs TypeScript Trade-offs on `mesh-llm-wasm-host`

| Property | Rust (`examples/jupyter-mesh`) | TypeScript (`examples/jupyter-mesh-ts`) |
| --- | --- | --- |
| Component binary size | ~525 KiB | ~12.6 MiB (embeds StarlingMonkey JS engine) |
| Recommended `max_memory_bytes` | 64 MiB | 128 MiB |
| First-load JIT compile time | ~100 ms | ~1–2 s |
| Security boundary | Identical (`PolicyEngine`, default-deny) | Identical (`PolicyEngine`, default-deny) |
| Mesh wire compatibility | Shared `"jupyter"` JSON schema | Shared `"jupyter"` JSON schema |

---

## Known `componentize-js` 0.19.3 Pitfalls (and How This Example Avoids Them)

Two real upstream toolchain edge cases surfaced while building this example and are enforced by the build scripts here:

1. **Avoid StarlingMonkey's built-in `fetch()` inside custom WIT exports (double-free trap in `post_call`):**
   - **Symptom:** Calling `fetch()` (or exporting `async` WIT functions) under `componentize-js 0.19.3` traps in `post_call -> JS_free -> dlfree` on export return.
   - **Cause:** `wit-component` wires StarlingMonkey's `wasi:io/poll#poll` and `wasi:io/streams#input-stream.read` lowers to `$cabi_realloc`, which pushes every allocated pointer into `post_call`'s cleanup vector. StarlingMonkey's C++ `fetch`/event-loop code frees those buffers itself, so `post_call` double-frees them.
   - **Rule:** Pass `disableFeatures: ['http', 'fetch-event']` to `componentize(...)`, keep all WIT exports synchronous, and call `wasi:http/outgoing-handler@0.2.12` + `wasi:io/streams@0.2.12` directly through JS WIT bindings (see [`scripts/wit-world.mjs`](scripts/wit-world.mjs) and [`src/http.ts`](src/http.ts)), calling `[Symbol.dispose]()` on child WASI resources before `finish()`. This also lets the plugin import `wasi:cli/environment@0.2.12` so secrets (`JUPYTER_TOKEN`) stay in `[env] allowed_vars` rather than TOML.
2. **Strict WIT 1.0 identifier grammar:**
   - **Symptom:** `componentize-js`'s `wit-parser` rejects hyphenated words starting with a digit (e.g. `x86-64`).
   - **Rule:** Keep WIT identifiers strictly `[a-z][a-z0-9]*(-[a-z][a-z0-9]*)*` (e.g. `x8664` in `wit/host-info.wit`, which generates the same Rust `HostArch::X8664` variant while staying compatible with every polyglot WIT parser).
