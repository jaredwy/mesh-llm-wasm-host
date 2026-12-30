# mesh-llm Wasm Plugin Host

Permissioned WebAssembly (Wasmtime Component Model) plugin host for `mesh-llm`, running directly in the host runtime with default-deny per-plugin allowlists.

## Structure

- `config.example.toml` — Example operator-controlled hot-loader configuration.
- `plugin.example.toml` — Example per-plugin permission manifest (`plugin.toml`).
- `crates/mesh-llm-wasm-host/` — Wasmtime Component Model host crate:
  - `wit/` — WIT interfaces (`mesh-llm:plugin@0.2.0`: `types`, `host-info`, `mcp`, `inference`, `status`, `websocket`, `process`, `timers`, `mesh`, `mesh-streams`, `world`).
  - `src/engine.rs` — Async Wasmtime `Engine` with a dedicated 50ms OS-thread epoch ticker.
  - `src/policy.rs` — Default-deny allowlist `PolicyEngine` and required-permission verification.
  - `src/config.rs` — TOML config deserialization (`PluginManifestFile`, `WasiSpec`) and `GlobSet` compilation.
  - `src/host.rs` — Generated WIT host traits (`host_info`, `mcp_client`, `inference`, `status`, `websocket`, `process`, `timers`, `mesh`, `mesh_streams`) and `HostBackend` abstraction.
  - `src/actor.rs` — Long-lived stateful `PluginActor` (single `Store` + mailbox for tools, health, streams, and async `HostEvent`s).
  - `src/network.rs` — DNS-pinned outbound HTTP (`wasi:http`) and WebSocket enforcement.
  - `src/process.rs` — Allowlisted child-process spawning with bounded stdio, `env_clear`, and concurrency caps.
  - `src/timers.rs` — Host-driven one-shot and repeating timers delivered via `event-handler::on-event`.
  - `src/mesh_streams.rs` — Bulk file transfer over mesh side-streams with streaming SHA-256 and path confinement.
  - `src/runtime.rs` — Per-call `deadline_unix_ms` timeout enforcement.
  - `src/managed.rs` — `ManagedPlugin` using `InstancePre` to safely discard and re-instantiate poisoned `Store`s after traps or timeouts.
  - `src/hot_reload.rs` — Polling hot-loader for `plugins_dir`.
  - `src/main.rs` — Supports both dedicated single-plugin mode (`--plugin <path.wasm> [--print-package-manifest]`) and legacy hot-loader mode (`invoke_wasm_tool`, `list_wasm_plugins`, `scan_wasm_plugins`).
  - `src/lib.rs` — Top-level `WasmHostManager` wiring.
- `examples/jupyter-mesh/` — End-to-end Rust multi-node Jupyter kernel plugin and step-by-step developer guide ([`examples/jupyter-mesh/README.md`](examples/jupyter-mesh/README.md)).
- `examples/jupyter-mesh-ts/` — Parallel TypeScript (`componentize-js`) multi-node Jupyter kernel plugin demonstrating polyglot Rust↔TypeScript interoperability over `mesh-llm:plugin@0.2.0` ([`examples/jupyter-mesh-ts/README.md`](examples/jupyter-mesh-ts/README.md)).

## Running modes

### Dedicated single-plugin mode (recommended)

```sh
mesh-llm-wasm-host --plugin /path/to/my-plugin.wasm
mesh-llm-wasm-host --plugin /path/to/my-plugin.wasm --print-package-manifest
```

Each Wasm component registers directly as its own `mesh-llm` plugin with top-level MCP tools, typed `[plugin.settings]` validation, mesh channel subscriptions, side-streams, and optional web UI bundles. Permissions are loaded from `<stem>.toml` next to the `.wasm` file (`my-plugin.wasm` → `my-plugin.toml`). See [`examples/jupyter-mesh/README.md`](examples/jupyter-mesh/README.md) for a complete build, packaging, and multi-node walkthrough.

### Hot-loader mode

`~/.mesh-llm/wasm-host.toml` holds host settings (`plugins_dir`, `poll_interval_secs`, default `max_memory_bytes` / `max_execution_ms`). Each plugin in `plugins_dir` is configured by a sibling `<stem>.toml` (`plugins/<name>/plugin.wasm` → `plugins/<name>/plugin.toml`); see [`plugin.example.toml`](plugin.example.toml). No manifest file means every capability is denied.

## Per-plugin manifests (`<name>.toml`)

A manifest grants capabilities explicitly — `[http]`, `[websocket]`, `[fs]`, `[env]`, `[process]`, `[timers]`, `[mesh]`, `[mcp]`, `[inference]`, `[status]` — plus memory/execution limits and `[config]` defaults for `lifecycle::init`.

If the component's `get-manifest` lists a capability in `required-permissions` (`net:http`, `net:websocket`, `timers`, `mesh:channel:<name>`, `mesh:streams`, `process:<exe>`) and the manifest does not grant it, the plugin is refused at load.

### Outbound network

* **HTTP** — guests use standard `wasi:http/outgoing-handler`. Every request is checked (scheme, host, port, method), the host is resolved by wasm-host, and the connection is pinned to the checked IPs (no DNS-rebinding window). Redirects aren't followed, so each hop is validated. Responses are capped at `max_response_bytes`.
* **WebSocket** — `mesh-llm:plugin/websocket` (`wit/websocket.wit`): `connect`/`send`/`receive`/`close` with the same validation, a per-instance connection cap, and `max_frame_bytes` on both directions.
* Names resolving to loopback/private/link-local addresses are refused unless the allowlist names that exact IP or `localhost`, or `allow_private_ips = true`.
* Raw `wasi:sockets` remain denied.
