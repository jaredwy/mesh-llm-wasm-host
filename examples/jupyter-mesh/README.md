# Running Jupyter Kernels on the Mesh (`jupyter-mesh`)

An end-to-end example and guide for building a multi-node `mesh-llm:plugin@0.2.0` WebAssembly component that runs Jupyter kernels locally and across `mesh-llm` peers.

It demonstrates every core pattern of `mesh-llm-wasm-host`:

- **Outbound HTTP (`wasi:http/outgoing-handler`)** for Jupyter Server's REST API (`/api/kernelspecs`, `/api/kernels`, `/api/kernels/{id}`, `/api/kernels/{id}/interrupt`).
- **Outbound WebSocket (`mesh-llm:plugin/websocket`)** for the Jupyter Kernel Wire Protocol v5.3 (`/api/kernels/{id}/channels`).
- **Peer-to-peer mesh channels (`mesh-llm:plugin/mesh`)** for automatic worker capability discovery (`peer-up` / `peer-down` + `ping` / `pong`) and remote cell dispatch.
- **Non-blocking single-`Store` remote RPC with watchdog timers (`mesh-llm:plugin/timers`)**, avoiding deadlocks inside the stateful `PluginActor`.
- **Default-deny role separation**: a coordinator node runs with **zero** `[http]` or `[websocket]` permissions; a worker node pins HTTP/WS strictly to its own local Jupyter Server and reads its auth token from an allowlisted environment variable rather than a config file.

---

## Architecture

```
Coordinator node (worker = false)                 Worker node (worker = true)
  plugin policy: [mesh] + [timers] ONLY             plugin policy: [mesh] + [timers]
  (NO [http], NO [websocket], NO [fs])                             + [http]/[websocket] -> 127.0.0.1:8888
                                                                   + [env] -> JUPYTER_TOKEN
  ┌───────────────────────────────┐                 ┌───────────────────────────────┐
  │  mesh-llm-wasm-host --plugin  │                 │  mesh-llm-wasm-host --plugin  │
  │  ┌─────────────────────────┐  │                 │  ┌─────────────────────────┐  │
  │  │   jupyter-mesh.wasm     │  │  mesh channel   │  │   jupyter-mesh.wasm     │  │
  │  │  (wasm32-wasip2 actor)  │◄─┼─── "jupyter" ───┼─►│  (wasm32-wasip2 actor)  │  │
  │  └─────────────────────────┘  │  peer_up/down   │  └────────┬───────────┬────┘  │
  └───────────────────────────────┘                 └───────────┼───────────┼───────┘
                                                           wasi:http   mesh:websocket
                                                                │           │
                                                                ▼           ▼
                                                       ┌─────────────────────────┐
                                                       │   Local Jupyter Server  │
                                                       │   http://127.0.0.1:8888 │
                                                       │  (python3 / GPU / etc.) │
                                                       └─────────────────────────┘
```

### Why remote calls return a `request_id` (Single-`Store` Actor Rule)

A Wasm component runs inside a single-threaded `Store<PluginState>` owned by `PluginActor`. Tool calls (`mcp-provider::invoke-tool`) and asynchronous host notifications (`event-handler::on-event`) execute **sequentially** on that `Store`.

- If a coordinator blocked inside `invoke_tool("execute_cell")` waiting for a remote peer's `ChannelMessage` reply, the actor could never enter `on-event` to receive the reply — it would deadlock.
- Instead, remote operations follow a **dispatch + watchdog + poll** pattern:
  1. `start_kernel`, `execute_cell`, `interrupt_kernel`, or `stop_kernel` targeting a remote peer generates a random `request_id`, schedules a `timers::set-timeout` watchdog, sends a correlated message on channel `"jupyter"`, and immediately returns `{"status": "pending", "request_id": "...", "peer_id": "..."}`.
  2. When the worker finishes, it sends `*_reply` with the same `correlation_id`. The coordinator's `on-event` validates that `source_peer_id` matches the peer the request was dispatched to (preventing cross-peer reply spoofing), cancels the watchdog timer, and stores the result.
  3. Callers read the result with `get_request({"request_id": "..."})`. If the peer disconnects (`PeerDown`) or the watchdog fires (`TimerFired`), the request transitions cleanly to `"failed"` or `"timed_out"`.
- **Local** calls (targeting the node's own Jupyter Server) execute directly and return the completed result in one round trip.

---

## Security Boundaries

| Boundary | Enforcement |
| --- | --- |
| Coordinator egress | `plugin.coordinator.toml` omits `[http]` and `[websocket]`; host rejects any outbound network call before a socket opens. |
| Worker egress | `plugin.worker.toml` pins `[http]` and `[websocket]` to `127.0.0.1:8888` / `localhost:8888`. `PolicyHttpHooks` pins resolved IPs and disables auto-redirects; raw `wasi:sockets` are never linked. |
| Remote peer untrusted input | Workers re-validate `KernelId` (`[A-Za-z0-9_-]{1,128}`), `KernelName`, `code` size (`<= 512 KiB`), and `timeout_ms` (`1..=300000`) on every inbound mesh message. Peers can never supply a `jupyter_url` or auth token. |
| Secret hygiene | Auth tokens are read from an allowlisted env var (`JUPYTER_TOKEN`) rather than stored in TOML, sent via `Authorization: token ...` (REST) and percent-encoded `?token=...` (WS), and redacted from error strings. |
| Reply spoofing | Coordinator binds every `request_id` to its `target_peer_id` and ignores replies from any other `source_peer_id`. |
| Fail-closed manifest | `required_permissions = ["mesh:channel:jupyter", "timers"]` refuses to load if the operator did not grant the channel or timers; `optional_permissions = ["net:http", "net:websocket"]` lets coordinators run without network grants. |

---

## Source Layout

- [`Cargo.toml`](Cargo.toml) — `cdylib` crate targeting `wasm32-wasip2` (`wit-bindgen 0.57`, `wasip2 1.0.4`, `serde_json`, `getrandom`).
- [`src/types.rs`](src/types.rs) — Validated domain newtypes (`KernelId`, `KernelName`, `TimeoutMs`, `JupyterEndpoint`), RFC 3986 percent-encoding, secret redaction, and the typed `MeshPayload` wire enum.
- [`src/http.rs`](src/http.rs) — Minimal Jupyter REST client over `wasi:http/outgoing-handler` (`list_kernelspecs`, `list_kernels`, `start_kernel`, `interrupt_kernel`, `stop_kernel`).
- [`src/ws.rs`](src/ws.rs) — Jupyter Kernel Wire Protocol v5.3 client over `mesh-llm:plugin/websocket` (filters frames by `parent_header.msg_id`, caps stream/output sizes, closes cleanly).
- [`src/lib.rs`](src/lib.rs) — Exports `lifecycle`, `mcp-provider`, and `event-handler`; manages peer table, kernel auto-routing, correlated remote requests, and watchdog timers.
- [`plugin.worker.toml`](plugin.worker.toml) / [`plugin.coordinator.toml`](plugin.coordinator.toml) — Role-specific operator permission manifests.
- [`bundle/register-mesh-plugin-ui.js`](bundle/register-mesh-plugin-ui.js) — Built-in **Jupyter** console page mounted inside `mesh-llm`'s web UI (`http://127.0.0.1:3131`) for starting/stopping kernels and running interactive cells (including PNG/JPEG plot outputs and `Shift+Enter` execution).
- [`package.sh`](package.sh) — Builds `jupyter-mesh.wasm`, generates `plugin-manifest.json`, and packs a `mesh-llm plugins install --archive` tarball.

---

## Prerequisites

1. Rust toolchain with the WASI Preview 2 target:
   ```sh
   rustup target add wasm32-wasip2
   ```
2. A local Jupyter Server on any node you want to act as a **worker** (choose one):
   - **Quickest with `uv`** (no virtualenv management):
     ```sh
     export JUPYTER_TOKEN="$(openssl rand -hex 24)"
     uvx --with ipykernel jupyter-server \
       --ServerApp.ip=127.0.0.1 \
       --ServerApp.port=8888 \
       --IdentityProvider.token="$JUPYTER_TOKEN" \
       --no-browser
     ```
   - **Docker** (isolated container per worker, e.g. GPU/CUDA or custom Python stack):
     ```sh
     export JUPYTER_TOKEN="$(openssl rand -hex 24)"
     docker run --rm -p 127.0.0.1:8888:8888 \
       -e JUPYTER_TOKEN="$JUPYTER_TOKEN" \
       quay.io/jupyter/minimal-notebook:latest \
       start-notebook.py --ServerApp.port=8888
     ```

---

## Step 1: Build and Run the Automated E2E Suite

First, compile the Wasm component and run the host's integration tests (which spin up fake Jupyter REST + WebSocket servers and test both single-node execution and a two-node coordinator/worker mesh):

```sh
# From the repository root:
cargo build \
  --manifest-path examples/jupyter-mesh/Cargo.toml \
  --target wasm32-wasip2 \
  --release

cargo test \
  --manifest-path crates/mesh-llm-wasm-host/Cargo.toml \
  --test jupyter_mesh_e2e
```

---

## Step 2: Package and Install into `mesh-llm`

Build a standalone plugin archive for the node's role (`worker` or `coordinator`) and install it:

```sh
# On a worker node (running local Jupyter Server on 127.0.0.1:8888):
./examples/jupyter-mesh/package.sh worker
mesh-llm plugins install \
  --archive examples/jupyter-mesh/target/jupyter-mesh-worker.tar.gz \
  --name jupyter-mesh \
  --version 0.2.0

# On a coordinator-only node (no local Jupyter needed):
./examples/jupyter-mesh/package.sh coordinator
mesh-llm plugins install \
  --archive examples/jupyter-mesh/target/jupyter-mesh-coordinator.tar.gz \
  --name jupyter-mesh \
  --version 0.2.0
```

Enable the plugin in `~/.mesh-llm/config.toml`:

```toml
# Worker node:
[[plugin]]
name = "jupyter-mesh"
enabled = true

[plugin.settings]
jupyter_url = "http://127.0.0.1:8888"
token_env = "JUPYTER_TOKEN"
worker = true
```

```toml
# Coordinator-only node:
[[plugin]]
name = "jupyter-mesh"
enabled = true

[plugin.settings]
worker = false
```

Validate the config and start `mesh-llm` (with `JUPYTER_TOKEN` in the worker's environment):

```sh
mesh-llm config validate
JUPYTER_TOKEN="$JUPYTER_TOKEN" mesh-llm serve
```

> **Note:** On a worker node whose Jupyter Server runs on a different port or host, update both `allowed_hosts` in `jupyter-mesh.toml` (under `~/.mesh-llm/plugins/jupyter-mesh/0.2.0/`) and `jupyter_url` in `[plugins.jupyter-mesh.settings]`. `jupyter-mesh.toml` is the hard security ceiling; settings can never widen it.

---

## Step 3: Using the MCP Tools

Once running, `jupyter-mesh` exposes 7 top-level MCP tools:

1. **Discover nodes and available kernelspecs:**
   ```json
   // Tool: list_nodes
   { "refresh": true }
   ```
   Returns `this_node` and `peers` with `usable`, `kernelspecs` (e.g. `["python3"]`), and active `kernels`.

2. **Start a kernel** (omit `peer_id` to auto-select local or the highest-VRAM available remote worker):
   ```json
   // Tool: start_kernel
   { "kernel_name": "python3" }
   ```
   - Local target returns immediately: `{"status": "completed", "peer_id": "...", "kernel": {"id": "...", "name": "python3", ...}}`.
   - Remote target returns: `{"status": "pending", "request_id": "req-...", "peer_id": "worker-peer", "operation": "start_kernel"}`. Poll `get_request({"request_id": "req-..."})` for the new `kernel.id`.

3. **Execute a cell** (auto-routes to whichever peer owns `kernel_id`, or pass `peer_id` explicitly):
   ```json
   // Tool: execute_cell
   {
     "kernel_id": "<id-from-start_kernel>",
     "code": "import platform; print(platform.node()); 6 * 7",
     "timeout_ms": 30000
   }
   ```
   - Local target returns the result directly; remote target returns `request_id` for `get_request`.
   - Completed result shape:
     ```json
     {
       "status": "ok",
       "peer_id": "worker-peer",
       "kernel_id": "...",
       "execution_count": 1,
       "stdout": "worker-host\n",
       "stderr": "",
       "outputs": [
         { "type": "execute_result", "data": { "text/plain": "42" }, "metadata": {} }
       ],
       "error": null
     }
     ```

4. **List, interrupt, or stop kernels:**
   - `list_kernels` (`{}` or `{"peer_id": "..."}`)
   - `interrupt_kernel` (`{"kernel_id": "..."}`)
   - `stop_kernel` (`{"kernel_id": "..."}`)

---

## Adapting This Pattern for Your Own Plugin

To turn `examples/jupyter-mesh` into a template for another stateful mesh plugin:

1. Point `wit_bindgen::generate!` at `crates/mesh-llm-wasm-host/wit` (`world: "mesh-plugin"`).
2. Declare **only** the minimal `required_permissions` every role needs, putting role-specific grants (`net:http`, `net:websocket`, `process:<exe>`, `mesh:streams`) in `optional_permissions` so coordinator nodes stay default-deny.
3. Keep every `invoke-tool` call non-blocking with respect to remote peers: dispatch on a mesh channel with a `correlation_id`, arm a `timers::set-timeout` watchdog, validate `source_peer_id` on the reply in `on-event`, and expose a poll tool.
4. Package with `mesh-llm-wasm-host --plugin <name>.wasm --print-package-manifest` so `mesh-llm` gets your typed `[plugin.settings]` schema, top-level MCP tools, and mesh channel routing automatically.
