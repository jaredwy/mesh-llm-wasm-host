#![allow(clippy::result_large_err)] // tungstenite handshake callback signature

//! End-to-end tests for the TypeScript `examples/jupyter-mesh-ts` Wasm component
//! and bidirectional cross-language interoperability with the Rust
//! `examples/jupyter-mesh` Wasm component on the shared `"jupyter"` mesh channel.
//!
//! Skipped unless the component(s) have been built:
//!   npm run --prefix examples/jupyter-mesh-ts build
//!   cargo build --manifest-path examples/jupyter-mesh/Cargo.toml --target wasm32-wasip2 --release

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::RwLock;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::Message;

use mesh_llm_wasm_host::actor::{PluginActor, PreparedPlugin};
use mesh_llm_wasm_host::config::{
    HttpPermissionsConfig, MeshPermissionsConfig, PluginManifestFile, TimerPermissionsConfig,
    WebSocketPermissionsConfig,
};
use mesh_llm_wasm_host::engine::WasmEngine;
use mesh_llm_wasm_host::host::{
    exports::mesh_llm::plugin::event_handler::HostEvent,
    mesh_llm::plugin::{
        inference::{CompletionRequest, CompletionResponse},
        mcp_client::{ToolCallRequest, ToolCallResponse, ToolDescriptor},
        mesh::{IncomingChannelMessage, MeshEvent, OutgoingChannelMessage, PeerInfo},
        status::StatusSnapshot,
        types::{MeshEventKind, PluginError},
    },
    HostBackend,
};

const TEST_TOKEN: &str = "s3cret/+";
const TS_MEMORY_BYTES: usize = 128 << 20;

fn ts_component_path() -> Option<PathBuf> {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/jupyter-mesh-ts/dist/jupyter-mesh.wasm");
    p.is_file().then_some(p)
}

fn rust_component_path() -> Option<PathBuf> {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/jupyter-mesh/target/wasm32-wasip2/release/jupyter_mesh.wasm");
    p.is_file().then_some(p)
}

#[derive(Default)]
struct FakeJupyterState {
    kernels: HashMap<String, Value>,
    next_id: u64,
    ws_paths: Vec<String>,
    auth_headers: Vec<String>,
    interrupted: Vec<String>,
}

fn ws_reply(channel: &str, msg_type: &str, parent: &Value, content: Value) -> Message {
    Message::text(
        json!({
            "channel": channel,
            "header": {
                "msg_id": format!("srv-{msg_type}"),
                "msg_type": msg_type,
                "session": "srv",
                "username": "kernel",
                "date": "",
                "version": "5.3",
            },
            "parent_header": parent,
            "metadata": {},
            "content": content,
        })
        .to_string(),
    )
}

async fn spawn_fake_jupyter() -> (u16, Arc<Mutex<FakeJupyterState>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let state = Arc::new(Mutex::new(FakeJupyterState::default()));
    let state_bg = Arc::clone(&state);

    tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
            let st = Arc::clone(&state_bg);
            tokio::spawn(async move {
                let mut peek = [0u8; 1024];
                let n = match sock.peek(&mut peek).await {
                    Ok(n) if n > 0 => n,
                    _ => return,
                };
                let head = String::from_utf8_lossy(&peek[..n]).to_ascii_lowercase();
                if head.contains("upgrade: websocket") {
                    handle_ws(sock, st).await;
                } else {
                    handle_http(sock, st).await;
                }
            });
        }
    });

    (port, state)
}

async fn handle_ws(sock: tokio::net::TcpStream, st: Arc<Mutex<FakeJupyterState>>) {
    let seen = Arc::clone(&st);
    let cb = |req: &Request, resp: Response| {
        seen.lock().unwrap().ws_paths.push(req.uri().to_string());
        Ok(resp)
    };
    let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(sock, cb).await else {
        return;
    };
    while let Some(Ok(Message::Text(t))) = ws.next().await {
        let req: Value = serde_json::from_str(&t).unwrap();
        let parent = req["header"].clone();
        let code = req["content"]["code"].as_str().unwrap().to_string();
        let other = json!({"msg_id": "someone-else"});

        let mut out = vec![
            ws_reply("iopub", "status", &parent, json!({"execution_state": "busy"})),
            ws_reply(
                "iopub",
                "stream",
                &other,
                json!({"name": "stdout", "text": "UNRELATED NOISE"}),
            ),
        ];
        if code.contains("raise") {
            out.push(ws_reply(
                "iopub",
                "error",
                &parent,
                json!({
                    "ename": "ValueError",
                    "evalue": "boom",
                    "traceback": ["tb1", "tb2"],
                }),
            ));
            out.push(ws_reply(
                "shell",
                "execute_reply",
                &parent,
                json!({"status": "error", "execution_count": 2}),
            ));
        } else {
            out.push(ws_reply(
                "iopub",
                "stream",
                &parent,
                json!({"name": "stdout", "text": format!("ran:{code}\n")}),
            ));
            out.push(ws_reply(
                "iopub",
                "execute_result",
                &parent,
                json!({"data": {"text/plain": "42"}, "metadata": {}, "execution_count": 1}),
            ));
            out.push(ws_reply(
                "shell",
                "execute_reply",
                &parent,
                json!({"status": "ok", "execution_count": 1}),
            ));
        }
        out.push(ws_reply("iopub", "status", &parent, json!({"execution_state": "idle"})));
        for m in out {
            let _ = ws.send(m).await;
        }
    }
}

async fn handle_http(mut sock: tokio::net::TcpStream, st: Arc<Mutex<FakeJupyterState>>) {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        let Ok(n) = sock.read(&mut tmp).await else {
            return;
        };
        if n == 0 {
            return;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };

    let head_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = head_str.lines();
    let req_line = lines.next().unwrap_or("");
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("");

    let mut content_len: usize = 0;
    let mut auth = None;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                content_len = v.trim().parse().unwrap_or(0);
            } else if k.eq_ignore_ascii_case("authorization") {
                auth = Some(v.trim().to_string());
            }
        }
    }
    while buf.len() < header_end + content_len {
        let Ok(n) = sock.read(&mut tmp).await else {
            return;
        };
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    let body_bytes = &buf[header_end..(header_end + content_len).min(buf.len())];

    if let Some(a) = &auth {
        st.lock().unwrap().auth_headers.push(a.clone());
    }
    if auth.as_deref() != Some(&format!("token {TEST_TOKEN}")) {
        let resp = "HTTP/1.1 403 Forbidden\r\ncontent-length: 9\r\nconnection: close\r\n\r\nforbidden";
        let _ = sock.write_all(resp.as_bytes()).await;
        return;
    }

    let (status, payload) = match (method, path) {
        ("GET", "/api/kernelspecs") => (
            "200 OK",
            json!({
                "default": "python3",
                "kernelspecs": {
                    "python3": { "name": "python3" },
                    "ir": { "name": "ir" },
                }
            })
            .to_string(),
        ),
        ("GET", "/api/kernels") => {
            let list: Vec<Value> = st.lock().unwrap().kernels.values().cloned().collect();
            ("200 OK", Value::Array(list).to_string())
        }
        ("POST", "/api/kernels") => {
            let req: Value = serde_json::from_slice(body_bytes).unwrap_or_else(|_| json!({}));
            let name = req["name"].as_str().unwrap_or("python3").to_string();
            let mut g = st.lock().unwrap();
            g.next_id += 1;
            let id = format!("kern-{}", g.next_id);
            let k = json!({
                "id": id,
                "name": name,
                "execution_state": "idle",
                "connections": 0,
            });
            g.kernels.insert(id, k.clone());
            ("201 Created", k.to_string())
        }
        ("POST", p) if p.starts_with("/api/kernels/") && p.ends_with("/interrupt") => {
            let id = p
                .trim_start_matches("/api/kernels/")
                .trim_end_matches("/interrupt");
            let mut g = st.lock().unwrap();
            if g.kernels.contains_key(id) {
                g.interrupted.push(id.to_string());
                ("204 No Content", String::new())
            } else {
                ("404 Not Found", json!({"message": "not found"}).to_string())
            }
        }
        ("DELETE", p) if p.starts_with("/api/kernels/") => {
            let id = p.trim_start_matches("/api/kernels/");
            let mut g = st.lock().unwrap();
            if g.kernels.remove(id).is_some() {
                ("204 No Content", String::new())
            } else {
                ("404 Not Found", json!({"message": "not found"}).to_string())
            }
        }
        _ => ("404 Not Found", json!({"message": "unknown route"}).to_string()),
    };

    let resp = format!(
        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{payload}",
        payload.len()
    );
    let _ = sock.write_all(resp.as_bytes()).await;
}

#[derive(Default)]
struct MeshSwitch {
    nodes: RwLock<HashMap<String, Arc<PluginActor>>>,
}

struct NodeBackend {
    peer_id: String,
    switch: Arc<MeshSwitch>,
}

fn unused<T>() -> Result<T, PluginError> {
    Err(PluginError::Internal("unused".into()))
}

#[async_trait]
impl HostBackend for NodeBackend {
    async fn call_mcp_tool(&self, _: &str, _: ToolCallRequest) -> Result<ToolCallResponse, PluginError> { unused() }
    async fn read_mcp_resource(&self, _: &str, _: &str) -> Result<Vec<u8>, PluginError> { unused() }
    async fn list_all_mcp_tools(&self) -> Result<Vec<ToolDescriptor>, PluginError> { unused() }
    async fn chat_complete(&self, _: &str, _: CompletionRequest) -> Result<CompletionResponse, PluginError> { unused() }
    async fn list_all_models(&self) -> Result<Vec<String>, PluginError> { unused() }
    async fn publish_status(&self, _: &str, _: StatusSnapshot) -> Result<(), PluginError> { unused() }
    async fn clear_status(&self, _: &str) -> Result<(), PluginError> { unused() }

    fn local_peer_id(&self) -> String {
        self.peer_id.clone()
    }

    async fn send_channel_message(
        &self,
        _plugin_id: &str,
        msg: OutgoingChannelMessage,
    ) -> Result<(), PluginError> {
        let target = {
            let guard = self.switch.nodes.read().await;
            guard.get(&msg.target_peer_id).cloned()
        };
        if let Some(actor) = target {
            let _ = actor.push_event(HostEvent::ChannelMessage(IncomingChannelMessage {
                channel: msg.channel,
                source_peer_id: self.peer_id.clone(),
                message_kind: msg.message_kind,
                correlation_id: msg.correlation_id,
                body: msg.body,
            }));
        }
        Ok(())
    }
}

fn worker_manifest(port: u16) -> PluginManifestFile {
    let mut mf = PluginManifestFile::default();
    mf.id = Some("jupyter-mesh".into());
    mf.max_memory_bytes = Some(TS_MEMORY_BYTES);
    mf.max_execution_ms = Some(20_000);
    mf.http = HttpPermissionsConfig {
        enabled: true,
        allowed_hosts: vec![format!("127.0.0.1:{port}")],
        allow_insecure_http: true,
        allowed_methods: vec!["GET".into(), "POST".into(), "DELETE".into()],
        ..Default::default()
    };
    mf.websocket = WebSocketPermissionsConfig {
        enabled: true,
        allowed_hosts: vec![format!("127.0.0.1:{port}")],
        allow_insecure_ws: true,
        max_connections_per_plugin: 4,
        max_frame_bytes: 4 * 1024 * 1024,
        ..Default::default()
    };
    mf.timers = TimerPermissionsConfig {
        enabled: true,
        max_timers: 16,
        min_interval_ms: 20,
    };
    mf.mesh = MeshPermissionsConfig {
        enabled: true,
        channels: vec!["jupyter".into()],
        events: vec!["peer_up".into(), "peer_down".into()],
        allow_streams: false,
        ..Default::default()
    };
    mf
}

fn coordinator_manifest() -> PluginManifestFile {
    let mut mf = PluginManifestFile::default();
    mf.id = Some("jupyter-mesh".into());
    mf.max_memory_bytes = Some(TS_MEMORY_BYTES);
    mf.max_execution_ms = Some(15_000);
    mf.timers = TimerPermissionsConfig {
        enabled: true,
        max_timers: 16,
        min_interval_ms: 20,
    };
    mf.mesh = MeshPermissionsConfig {
        enabled: true,
        channels: vec!["jupyter".into()],
        events: vec!["peer_up".into(), "peer_down".into()],
        allow_streams: false,
        ..Default::default()
    };
    mf
}

async fn spawn_node(
    engine: Arc<WasmEngine>,
    wasm: &Path,
    switch: Arc<MeshSwitch>,
    peer_id: &str,
    mf: PluginManifestFile,
    settings: Value,
) -> Arc<PluginActor> {
    let policy = mf.build_policy().unwrap();
    let wasi = mf.wasi_spec().unwrap();
    let backend = Arc::new(NodeBackend {
        peer_id: peer_id.into(),
        switch: Arc::clone(&switch),
    });
    let prepared = PreparedPlugin::prepare(
        engine,
        wasm,
        Some("jupyter-mesh"),
        policy,
        wasi,
        backend,
        "{}".into(),
        TS_MEMORY_BYTES,
        20_000,
    )
    .await
    .unwrap();
    let actor = Arc::new(prepared.start(Some(&settings.to_string())).await.unwrap());
    switch
        .nodes
        .write()
        .await
        .insert(peer_id.into(), Arc::clone(&actor));
    actor
}

async fn poll_request(actor: &PluginActor, request_id: &str) -> Value {
    for _ in 0..80 {
        let raw = actor
            .invoke_tool(
                "get_request".into(),
                json!({ "request_id": request_id }).to_string(),
                None,
            )
            .await
            .unwrap();
        let v: Value = serde_json::from_str(&raw).unwrap();
        if v["status"] != "pending" {
            return v;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("request {request_id} did not settle");
}

#[tokio::test(flavor = "multi_thread")]
async fn ts_single_node_jupyter_lifecycle_and_validation() {
    let Some(wasm) = ts_component_path() else {
        eprintln!("skipping: examples/jupyter-mesh-ts/dist/jupyter-mesh.wasm not built");
        return;
    };

    let (port, fake) = spawn_fake_jupyter().await;
    let engine = Arc::new(WasmEngine::new(Duration::from_millis(50)).unwrap());
    let switch = Arc::new(MeshSwitch::default());

    let node = spawn_node(
        engine,
        &wasm,
        switch,
        "ts-local",
        worker_manifest(port),
        json!({
            "jupyter_url": format!("http://127.0.0.1:{port}"),
            "token": TEST_TOKEN,
            "worker": true,
        }),
    )
    .await;

    let health = node.health().await.unwrap();
    assert!(health.contains("runtime=ts"), "{health}");
    assert!(health.contains("local_jupyter=true"), "{health}");
    assert!(!health.contains(TEST_TOKEN), "token leaked into health");

    let nodes: Value = serde_json::from_str(
        &node.invoke_tool("list_nodes".into(), "{}".into(), None).await.unwrap(),
    )
    .unwrap();
    assert_eq!(nodes["this_node"]["runtime"], "typescript");
    assert_eq!(nodes["this_node"]["kernelspecs"], json!(["ir", "python3"]));

    // Start kernel via fetch() -> wasi:http
    let started: Value = serde_json::from_str(
        &node
            .invoke_tool("start_kernel".into(), json!({"kernel_name": "python3"}).to_string(), None)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(started["status"], "completed");
    let kernel_id = started["kernel"]["id"].as_str().unwrap().to_string();

    // Execute ok & error cells over mesh-llm:plugin/websocket
    let exec_ok: Value = serde_json::from_str(
        &node
            .invoke_tool(
                "execute_cell".into(),
                json!({"kernel_id": kernel_id, "code": "6 * 7"}).to_string(),
                None,
            )
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(exec_ok["status"], "ok");
    assert_eq!(exec_ok["stdout"], "ran:6 * 7\n");
    assert_eq!(exec_ok["outputs"][0]["data"]["text/plain"], "42");

    let exec_err: Value = serde_json::from_str(
        &node
            .invoke_tool(
                "execute_cell".into(),
                json!({"kernel_id": kernel_id, "code": "raise ValueError('boom')"}).to_string(),
                None,
            )
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(exec_err["status"], "error");
    assert_eq!(exec_err["error"]["ename"], "ValueError");

    {
        let g = fake.lock().unwrap();
        assert!(g.ws_paths[0].ends_with("&token=s3cret%2F%2B"), "{:?}", g.ws_paths);
        assert!(g.auth_headers.iter().all(|h| h == &format!("token {TEST_TOKEN}")));
    }

    node.invoke_tool("interrupt_kernel".into(), json!({"kernel_id": kernel_id}).to_string(), None)
        .await
        .unwrap();
    node.invoke_tool("stop_kernel".into(), json!({"kernel_id": kernel_id}).to_string(), None)
        .await
        .unwrap();
    assert!(fake.lock().unwrap().kernels.is_empty());

    // Input validation -> typed PluginError::InvalidArgument across JS/Wasm boundary
    for (tool, bad) in [
        ("execute_cell", json!({"kernel_id": "../../api/contents", "code": "1"})),
        ("execute_cell", json!({"kernel_id": "kern-1", "code": "1", "timeout_ms": 0})),
        ("start_kernel", json!({"kernel_name": "../evil"})),
    ] {
        let r = node.invoke_tool(tool.into(), bad.to_string(), None).await;
        assert!(
            matches!(r, Err(PluginError::InvalidArgument(_))),
            "{tool} {bad}: {r:?}"
        );
    }

    node.shutdown().await;
}

/// Proves polyglot WIT Component Model interop in BOTH directions:
/// 1. TypeScript coordinator (zero HTTP/WS grants) -> Rust worker
/// 2. Rust coordinator (zero HTTP/WS grants)       -> TypeScript worker
#[tokio::test(flavor = "multi_thread")]
async fn cross_language_rust_and_typescript_mesh_interop() {
    let (Some(ts_wasm), Some(rs_wasm)) = (ts_component_path(), rust_component_path()) else {
        eprintln!("skipping: build both examples/jupyter-mesh and examples/jupyter-mesh-ts first");
        return;
    };

    let (port, fake) = spawn_fake_jupyter().await;
    let engine = Arc::new(WasmEngine::new(Duration::from_millis(50)).unwrap());

    for (case_name, coord_wasm, worker_wasm, coord_id, worker_id) in [
        ("ts-coord -> rust-worker", &ts_wasm, &rs_wasm, "ts-coord", "rust-worker"),
        ("rust-coord -> ts-worker", &rs_wasm, &ts_wasm, "rust-coord", "ts-worker"),
    ] {
        let switch = Arc::new(MeshSwitch::default());
        let coord = spawn_node(
            Arc::clone(&engine),
            coord_wasm,
            Arc::clone(&switch),
            coord_id,
            coordinator_manifest(),
            json!({ "worker": false }),
        )
        .await;
        let worker = spawn_node(
            Arc::clone(&engine),
            worker_wasm,
            Arc::clone(&switch),
            worker_id,
            worker_manifest(port),
            json!({
                "jupyter_url": format!("http://127.0.0.1:{port}"),
                "token": TEST_TOKEN,
                "worker": true,
            }),
        )
        .await;

        coord
            .push_event(HostEvent::MeshEvent(MeshEvent {
                kind: MeshEventKind::PeerUp,
                local_peer_id: coord_id.into(),
                peer: PeerInfo {
                    peer_id: worker_id.into(),
                    vram_bytes: 32 << 30,
                    role: "Worker".into(),
                    version: "0.80.0".into(),
                },
            }))
            .unwrap();

        let mut discovered = false;
        for _ in 0..80 {
            let nodes: Value = serde_json::from_str(
                &coord.invoke_tool("list_nodes".into(), "{}".into(), None).await.unwrap(),
            )
            .unwrap();
            if nodes["peers"][worker_id]["usable"] == true {
                discovered = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(discovered, "{case_name}: coordinator did not discover worker");

        let start_pending: Value = serde_json::from_str(
            &coord
                .invoke_tool("start_kernel".into(), json!({"kernel_name": "python3"}).to_string(), None)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(start_pending["peer_id"], worker_id, "{case_name}");
        let start_done = poll_request(&coord, start_pending["request_id"].as_str().unwrap()).await;
        assert_eq!(start_done["status"], "completed", "{case_name}: {start_done}");
        let kernel_id = start_done["result"]["kernel"]["id"].as_str().unwrap().to_string();

        let exec_pending: Value = serde_json::from_str(
            &coord
                .invoke_tool(
                    "execute_cell".into(),
                    json!({"kernel_id": kernel_id, "code": case_name}).to_string(),
                    None,
                )
                .await
                .unwrap(),
        )
        .unwrap();
        let exec_done = poll_request(&coord, exec_pending["request_id"].as_str().unwrap()).await;
        assert_eq!(exec_done["status"], "completed", "{case_name}: {exec_done}");
        assert_eq!(exec_done["result"]["peer_id"], worker_id, "{case_name}");
        assert_eq!(exec_done["result"]["stdout"], format!("ran:{case_name}\n"), "{case_name}");
        assert_eq!(exec_done["result"]["outputs"][0]["data"]["text/plain"], "42", "{case_name}");

        let stop_pending: Value = serde_json::from_str(
            &coord
                .invoke_tool("stop_kernel".into(), json!({"kernel_id": kernel_id}).to_string(), None)
                .await
                .unwrap(),
        )
        .unwrap();
        let stop_done = poll_request(&coord, stop_pending["request_id"].as_str().unwrap()).await;
        assert_eq!(stop_done["status"], "completed", "{case_name}: {stop_done}");

        coord.shutdown().await;
        worker.shutdown().await;
    }

    assert!(fake.lock().unwrap().kernels.is_empty());
}
