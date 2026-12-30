# mesh-llm Wasm Plugin Host

Permissioned WebAssembly (Wasmtime Component Model) plugin host for `mesh-llm`, running directly in the host runtime with default-deny per-plugin allowlists.

## Structure

- `config.example.toml` — Example operator-controlled allowlist configuration.
- `plugin.example.toml` — Example per-plugin manifest (`plugin.toml`).
- `crates/mesh-llm-wasm-host/` — Wasmtime Component Model host crate:
  - `wit/` — WIT interfaces (`mesh-llm:plugin@0.2.0`: `types`, `host-info`, `mcp`, `inference`, `status`, `websocket`, `process`, `timers`, `mesh`, `mesh-streams`, `world`).
  - `src/engine.rs` — Async Wasmtime `Engine` with a dedicated 50ms OS-thread epoch ticker.
  - `src/policy.rs` — Default-deny allowlist `PolicyEngine` and network permission validation.
  - `src/config.rs` — TOML config deserialization (`PluginManifestFile`, `WasiSpec`) and `GlobSet` compilation.
  - `src/host.rs` — Generated WIT host traits (`host_info`, `mcp_client`, `inference`, `status`, `websocket`, `process`, `timers`, `mesh`, `mesh_streams`) and `HostBackend` abstraction.
  - `src/network.rs` — DNS-pinned outbound HTTP (`wasi:http`) and WebSocket enforcement.
  - `src/runtime.rs` — Per-call `deadline_unix_ms` timeout enforcement.
  - `src/managed.rs` — `ManagedPlugin` using `InstancePre` to safely discard and re-instantiate poisoned `Store`s after traps or timeouts.
  - `src/hot_reload.rs` — Polling hot-loader for `plugins_dir`.
  - `src/main.rs` — `mesh-llm` plugin entrypoint exposing `invoke_wasm_tool`, `list_wasm_plugins`, and `scan_wasm_plugins`.
  - `src/lib.rs` — Top-level `WasmHostManager` wiring.

## Per-plugin manifests (`plugin.toml`)

Each plugin is configured by a `plugin.toml` next to its component
(`plugins/<name>/plugin.wasm` → `plugins/<name>/plugin.toml`); see
[`plugin.example.toml`](plugin.example.toml). It holds that plugin's grants —
`[http]`, `[websocket]`, `[fs]`, `[env]`, `[runtime]`, `[mcp]`, `[inference]`,
`[status]` — its limits, and its `[config]` for `lifecycle::init`. No file
means everything is denied. Changing the file hot-reloads the plugin.

`~/.mesh-llm/wasm-host.toml` holds only host settings (`plugins_dir`,
`poll_interval_secs`, default `max_memory_bytes` / `max_execution_ms`).
Plugin sections left there are ignored with a warning.

If the component's own `get-manifest` lists `net:http` or `net:websocket` as
**required** and `plugin.toml` doesn't grant it, the plugin is refused at load.

### Outbound network

* **HTTP** — guests use standard `wasi:http/outgoing-handler`. Every request is
  checked (scheme, host, port, method), the host is resolved by wasm-host, and
  the connection is pinned to the checked IPs (no DNS-rebinding window).
  Redirects aren't followed, so each hop is validated. Responses are capped at
  `max_response_bytes`.
* **WebSocket** — `mesh-llm:plugin/websocket` (`wit/websocket.wit`):
  `connect`/`send`/`receive`/`close` with the same validation, a per-instance
  connection cap, and `max_frame_bytes` on both directions.
* Names resolving to loopback/private/link-local addresses are refused unless
  the allowlist names that exact IP or `localhost`, or `allow_private_ips = true`.
* Raw `wasi:sockets` remain denied.
