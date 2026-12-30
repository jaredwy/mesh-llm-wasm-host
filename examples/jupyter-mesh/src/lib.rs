mod http;
mod types;
mod ws;

use std::cell::RefCell;
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

wit_bindgen::generate!({
    path: "../../crates/mesh-llm-wasm-host/wit",
    world: "mesh-plugin",
});

use exports::mesh_llm::plugin::event_handler::{Guest as EventGuest, HostEvent};
use exports::mesh_llm::plugin::lifecycle::Guest as LifecycleGuest;
use exports::mesh_llm::plugin::mcp_provider::{ExposedTool, Guest as McpGuest};
use mesh_llm::plugin::host_info::{self, HostArch, HostOs};
use mesh_llm::plugin::mesh::{
    self, IncomingChannelMessage, MeshEvent, OutgoingChannelMessage, PeerInfo,
};
use mesh_llm::plugin::mesh_streams::{IncomingStreamRequest, StreamAction};
use mesh_llm::plugin::timers::{self, TimerHandle};
use mesh_llm::plugin::types::{
    Manifest, MeshEventKind, PluginError, SettingDescriptor, SettingType, WebUiDescriptor,
    WebUiPage,
};

use crate::http::HttpError;
use crate::types::{
    random_hex, ExecutionResult, JupyterEndpoint, KernelId, KernelName, KernelSummary, MeshPayload,
    NodeSummary, TimeoutMs, DEFAULT_CTRL_TIMEOUT_MS, DEFAULT_EXEC_TIMEOUT_MS, MAX_CODE_BYTES,
};

const CHANNEL: &str = "jupyter";
const REMOTE_WATCHDOG_SLACK_MS: u64 = 5_000;
const MAX_STORED_REQUESTS: usize = 128;

#[derive(Clone, Debug)]
struct RemotePeer {
    info: PeerInfo,
    summary: Option<NodeSummary>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum RequestStatus {
    Pending,
    Completed,
    Failed,
    TimedOut,
}

#[derive(Clone, Debug)]
struct TrackedRequest {
    request_id: String,
    operation: &'static str,
    target_peer_id: String,
    status: RequestStatus,
    result: Option<Value>,
    error: Option<String>,
    timer: Option<TimerHandle>,
}

impl TrackedRequest {
    fn to_json(&self) -> Value {
        json!({
            "request_id": self.request_id,
            "operation": self.operation,
            "peer_id": self.target_peer_id,
            "status": self.status,
            "result": self.result,
            "error": self.error,
        })
    }
}

#[derive(Default)]
struct State {
    local_peer_id: String,
    os: String,
    arch: String,
    worker: bool,
    endpoint: Option<JupyterEndpoint>,
    token: Option<String>,
    local_reachable: bool,
    local_error: Option<String>,
    local_kernelspecs: Vec<String>,
    local_kernels: Vec<KernelSummary>,
    peers: BTreeMap<String, RemotePeer>,
    requests: BTreeMap<String, TrackedRequest>,
    request_order: Vec<String>,
}

thread_local! {
    static STATE: RefCell<State> = RefCell::new(State::default());
}

#[derive(Debug, Default, Deserialize)]
struct InitConfig {
    #[serde(default)]
    jupyter_url: Option<String>,
    #[serde(default)]
    token: Option<String>,
    #[serde(default)]
    token_env: Option<String>,
    #[serde(default)]
    worker: Option<bool>,
}

struct JupyterMeshPlugin;

export!(JupyterMeshPlugin);

impl LifecycleGuest for JupyterMeshPlugin {
    fn get_manifest() -> Manifest {
        Manifest {
            id: "jupyter-mesh".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            description: "Run Jupyter kernels locally or across mesh-llm peers over WASI HTTP, WebSocket, and mesh channels.".into(),
            required_permissions: vec![
                format!("mesh:channel:{CHANNEL}"),
                "timers".into(),
            ],
            optional_permissions: vec![
                "net:http".into(),
                "net:websocket".into(),
            ],
            channels: vec![CHANNEL.into()],
            mesh_events: vec![MeshEventKind::PeerUp, MeshEventKind::PeerDown],
            settings: vec![
                SettingDescriptor {
                    key: "jupyter_url".into(),
                    value_type: SettingType::Text,
                    default_json: Some("\"\"".into()),
                    description: "Base URL of this node's local Jupyter Server (empty for coordinator-only nodes).".into(),
                },
                SettingDescriptor {
                    key: "token_env".into(),
                    value_type: SettingType::Text,
                    default_json: Some("\"JUPYTER_TOKEN\"".into()),
                    description: "Name of an allowlisted environment variable holding the Jupyter auth token.".into(),
                },
                SettingDescriptor {
                    key: "worker".into(),
                    value_type: SettingType::Boolean,
                    default_json: Some("true".into()),
                    description: "Advertise local Jupyter kernels to the mesh (requires jupyter_url).".into(),
                },
            ],
            web_ui: Some(WebUiDescriptor {
                bundle_dir: "bundle".into(),
                pages: vec![WebUiPage {
                    id: "notebook".into(),
                    label: "Jupyter".into(),
                    route: "notebook".into(),
                    entry_script: "register-mesh-plugin-ui.js".into(),
                    primary: true,
                }],
            }),
        }
    }

    fn init(config: String) -> Result<(), PluginError> {
        let cfg: InitConfig = if config.trim().is_empty() {
            InitConfig::default()
        } else {
            serde_json::from_str(&config)
                .map_err(|e| PluginError::InvalidArgument(format!("invalid config JSON: {e}")))?
        };

        let raw_url = cfg
            .jupyter_url
            .filter(|s| !s.trim().is_empty())
            .or_else(|| std::env::var("JUPYTER_URL").ok().filter(|s| !s.trim().is_empty()));

        let endpoint = match raw_url {
            Some(url) => Some(JupyterEndpoint::parse(&url).map_err(PluginError::InvalidArgument)?),
            None => None,
        };

        let token_env = cfg
            .token_env
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "JUPYTER_TOKEN".into());
        let token = cfg
            .token
            .filter(|s| !s.is_empty())
            .or_else(|| std::env::var(&token_env).ok().filter(|s| !s.is_empty()));

        let worker = cfg.worker.unwrap_or(endpoint.is_some()) && endpoint.is_some();

        let platform = host_info::get_platform();
        let os = format_os(platform.os);
        let arch = format_arch(platform.arch);

        STATE.with(|cell| {
            let mut st = cell.borrow_mut();
            st.local_peer_id = if platform.local_peer_id.is_empty() {
                "local".into()
            } else {
                platform.local_peer_id
            };
            st.os = os.into();
            st.arch = arch.into();
            st.worker = worker;
            st.endpoint = endpoint;
            st.token = token;
            st.local_reachable = false;
            st.local_error = None;
            st.local_kernelspecs.clear();
            st.local_kernels.clear();
        });

        refresh_local_snapshot();
        Ok(())
    }

    fn health() -> Result<String, PluginError> {
        STATE.with(|cell| {
            let st = cell.borrow();
            let usable_peers = st
                .peers
                .values()
                .filter(|p| {
                    p.summary
                        .as_ref()
                        .is_some_and(|s| s.worker && s.jupyter_reachable)
                })
                .count();
            Ok(format!(
                "ok peer={} worker={} local_jupyter={} kernelspecs={} remote_workers={usable_peers}",
                st.local_peer_id,
                st.worker,
                st.local_reachable,
                st.local_kernelspecs.len(),
            ))
        })
    }

    fn shutdown() {
        STATE.with(|cell| {
            let mut st = cell.borrow_mut();
            for req in st.requests.values_mut() {
                if let Some(t) = req.timer.take() {
                    let _ = timers::cancel(t);
                }
            }
            st.requests.clear();
            st.request_order.clear();
        });
    }
}

impl McpGuest for JupyterMeshPlugin {
    fn list_tools() -> Vec<ExposedTool> {
        vec![
            ExposedTool {
                name: "list_nodes".into(),
                description: "List this node and all mesh peers with their Jupyter worker status, available kernelspecs, and active kernels.".into(),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "refresh": { "type": "boolean", "description": "Re-probe local Jupyter and ping mesh peers." }
                    }
                })
                .to_string(),
            },
            ExposedTool {
                name: "list_kernels".into(),
                description: "List active Jupyter kernels on a specific peer or across the entire mesh.".into(),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "peer_id": { "type": "string", "description": "Optional peer_id (or 'local'). Omit to list all nodes." }
                    }
                })
                .to_string(),
            },
            ExposedTool {
                name: "start_kernel".into(),
                description: "Start a Jupyter kernel locally (synchronous) or on a remote mesh peer (returns pending request_id for get_request).".into(),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "kernel_name": { "type": "string", "description": "Kernelspec name (default: 'python3')." },
                        "peer_id": { "type": "string", "description": "Target peer_id. Omit to auto-select local or best remote worker." },
                        "timeout_ms": { "type": "integer", "minimum": 1, "maximum": 300000 }
                    }
                })
                .to_string(),
            },
            ExposedTool {
                name: "execute_cell".into(),
                description: "Execute code in a Jupyter kernel over WebSocket (local runs synchronously; remote dispatches via mesh channel and returns request_id for get_request).".into(),
                input_schema: json!({
                    "type": "object",
                    "required": ["kernel_id", "code"],
                    "properties": {
                        "kernel_id": { "type": "string" },
                        "code": { "type": "string" },
                        "peer_id": { "type": "string", "description": "Target peer_id. Omit to auto-route by kernel ownership." },
                        "timeout_ms": { "type": "integer", "minimum": 1, "maximum": 300000 }
                    }
                })
                .to_string(),
            },
            ExposedTool {
                name: "interrupt_kernel".into(),
                description: "Send an interrupt signal to a running Jupyter kernel (local or remote peer).".into(),
                input_schema: json!({
                    "type": "object",
                    "required": ["kernel_id"],
                    "properties": {
                        "kernel_id": { "type": "string" },
                        "peer_id": { "type": "string" },
                        "timeout_ms": { "type": "integer", "minimum": 1, "maximum": 300000 }
                    }
                })
                .to_string(),
            },
            ExposedTool {
                name: "stop_kernel".into(),
                description: "Shut down a Jupyter kernel (local or remote peer).".into(),
                input_schema: json!({
                    "type": "object",
                    "required": ["kernel_id"],
                    "properties": {
                        "kernel_id": { "type": "string" },
                        "peer_id": { "type": "string" },
                        "timeout_ms": { "type": "integer", "minimum": 1, "maximum": 300000 }
                    }
                })
                .to_string(),
            },
            ExposedTool {
                name: "get_request".into(),
                description: "Fetch the status and result of an asynchronous remote mesh kernel operation by request_id.".into(),
                input_schema: json!({
                    "type": "object",
                    "required": ["request_id"],
                    "properties": {
                        "request_id": { "type": "string" }
                    }
                })
                .to_string(),
            },
        ]
    }

    fn invoke_tool(tool_name: String, arguments_json: String) -> Result<String, PluginError> {
        let args: Value = if arguments_json.trim().is_empty() {
            json!({})
        } else {
            serde_json::from_str(&arguments_json)
                .map_err(|e| PluginError::InvalidArgument(format!("invalid arguments JSON: {e}")))?
        };

        let out = match tool_name.as_str() {
            "list_nodes" => tool_list_nodes(&args)?,
            "list_kernels" => tool_list_kernels(&args)?,
            "start_kernel" => tool_start_kernel(&args)?,
            "execute_cell" => tool_execute_cell(&args)?,
            "interrupt_kernel" => tool_interrupt_kernel(&args)?,
            "stop_kernel" => tool_stop_kernel(&args)?,
            "get_request" => tool_get_request(&args)?,
            other => return Err(PluginError::NotFound(format!("unknown tool '{other}'"))),
        };
        Ok(out.to_string())
    }
}

impl EventGuest for JupyterMeshPlugin {
    fn on_event(event: HostEvent) {
        match event {
            HostEvent::MeshEvent(ev) => handle_mesh_event(ev),
            HostEvent::ChannelMessage(msg) => handle_channel_message(msg),
            HostEvent::TimerFired(handle) => handle_timer_fired(handle),
            HostEvent::ProcessExited(_) | HostEvent::TransferCompleted(_) => {}
        }
    }

    fn on_open_stream(_req: IncomingStreamRequest) -> Result<StreamAction, PluginError> {
        Err(PluginError::PermissionDenied(
            "jupyter-mesh does not serve mesh streams".into(),
        ))
    }
}

fn tool_list_nodes(args: &Value) -> Result<Value, PluginError> {
    if args.get("refresh").and_then(Value::as_bool).unwrap_or(false) {
        refresh_local_snapshot();
        broadcast_to_peers(&MeshPayload::Ping {
            sender: local_summary(),
        });
    }

    Ok(STATE.with(|cell| {
        let st = cell.borrow();
        let mut peers = serde_json::Map::new();
        for (peer_id, peer) in &st.peers {
            peers.insert(
                peer_id.clone(),
                json!({
                    "vram_bytes": peer.info.vram_bytes,
                    "role": peer.info.role,
                    "version": peer.info.version,
                    "summary": peer.summary,
                    "usable": peer.summary.as_ref().is_some_and(|s| s.worker && s.jupyter_reachable),
                }),
            );
        }
        json!({
            "this_node": {
                "peer_id": st.local_peer_id,
                "os": st.os,
                "arch": st.arch,
                "worker": st.worker,
                "jupyter_configured": st.endpoint.is_some(),
                "jupyter_reachable": st.local_reachable,
                "kernelspecs": st.local_kernelspecs,
                "kernels": st.local_kernels,
                "error": st.local_error,
            },
            "peers": peers,
        })
    }))
}

fn tool_list_kernels(args: &Value) -> Result<Value, PluginError> {
    let filter_peer = args.get("peer_id").and_then(Value::as_str);

    let local_id = STATE.with(|c| c.borrow().local_peer_id.clone());
    let include_local = filter_peer.is_none_or(|p| p == "local" || p == local_id);
    if include_local {
        refresh_local_snapshot();
    }

    STATE.with(|cell| {
        let st = cell.borrow();
        let mut entries = Vec::new();
        if include_local && st.endpoint.is_some() {
            for k in &st.local_kernels {
                entries.push(json!({
                    "peer_id": st.local_peer_id,
                    "local": true,
                    "kernel": k,
                }));
            }
        }
        for (peer_id, peer) in &st.peers {
            if filter_peer.is_some_and(|p| p != peer_id) {
                continue;
            }
            if let Some(summary) = &peer.summary {
                for k in &summary.kernels {
                    entries.push(json!({
                        "peer_id": peer_id,
                        "local": false,
                        "kernel": k,
                    }));
                }
            }
        }
        Ok(json!({ "kernels": entries }))
    })
}

fn tool_start_kernel(args: &Value) -> Result<Value, PluginError> {
    let raw_name = args
        .get("kernel_name")
        .and_then(Value::as_str)
        .unwrap_or("python3");
    let kernel_name = KernelName::parse(raw_name).map_err(PluginError::InvalidArgument)?;
    let timeout = parse_timeout(args, DEFAULT_CTRL_TIMEOUT_MS)?;

    let target = resolve_target_for_start(args.get("peer_id").and_then(Value::as_str), &kernel_name)?;
    match target {
        Target::Local => {
            let (endpoint, token, local_peer_id) = require_local_endpoint()?;
            let kernel = http::start_kernel(&endpoint, token.as_deref(), &kernel_name, timeout.as_u64())
                .map_err(http_to_plugin_error)?;
            refresh_local_snapshot();
            broadcast_node_update();
            Ok(json!({
                "status": "completed",
                "peer_id": local_peer_id,
                "kernel": kernel,
            }))
        }
        Target::Remote(peer_id) => {
            let req = dispatch_remote(
                "start_kernel",
                peer_id,
                MeshPayload::StartKernel {
                    kernel_name: kernel_name.as_str().to_string(),
                },
                watchdog_budget_ms(timeout.as_u64()),
            )?;
            Ok(req)
        }
    }
}

fn tool_execute_cell(args: &Value) -> Result<Value, PluginError> {
    let raw_id = args
        .get("kernel_id")
        .and_then(Value::as_str)
        .ok_or_else(|| PluginError::InvalidArgument("missing required string 'kernel_id'".into()))?;
    let kernel_id = KernelId::parse(raw_id).map_err(PluginError::InvalidArgument)?;

    let code = args
        .get("code")
        .and_then(Value::as_str)
        .ok_or_else(|| PluginError::InvalidArgument("missing required string 'code'".into()))?;
    if code.len() > MAX_CODE_BYTES {
        return Err(PluginError::InvalidArgument(format!(
            "code exceeds {MAX_CODE_BYTES} byte limit"
        )));
    }

    let timeout = parse_timeout(args, DEFAULT_EXEC_TIMEOUT_MS)?;
    let target = resolve_target_for_kernel(args.get("peer_id").and_then(Value::as_str), &kernel_id)?;

    match target {
        Target::Local => {
            let (endpoint, token, local_peer_id) = require_local_endpoint()?;
            let res = ws::execute_cell_local(
                &endpoint,
                token.as_deref(),
                &local_peer_id,
                &kernel_id,
                code,
                timeout,
            )?;
            serde_json::to_value(res).map_err(|e| PluginError::Internal(e.to_string()))
        }
        Target::Remote(peer_id) => dispatch_remote(
            "execute_cell",
            peer_id,
            MeshPayload::ExecuteCell {
                kernel_id: kernel_id.as_str().to_string(),
                code: code.to_string(),
                timeout_ms: timeout.as_u64(),
            },
            watchdog_budget_ms(timeout.as_u64()),
        ),
    }
}

fn tool_interrupt_kernel(args: &Value) -> Result<Value, PluginError> {
    let raw_id = args
        .get("kernel_id")
        .and_then(Value::as_str)
        .ok_or_else(|| PluginError::InvalidArgument("missing required string 'kernel_id'".into()))?;
    let kernel_id = KernelId::parse(raw_id).map_err(PluginError::InvalidArgument)?;
    let timeout = parse_timeout(args, DEFAULT_CTRL_TIMEOUT_MS)?;
    let target = resolve_target_for_kernel(args.get("peer_id").and_then(Value::as_str), &kernel_id)?;

    match target {
        Target::Local => {
            let (endpoint, token, local_peer_id) = require_local_endpoint()?;
            http::interrupt_kernel(&endpoint, token.as_deref(), &kernel_id, timeout.as_u64())
                .map_err(http_to_plugin_error)?;
            Ok(json!({
                "status": "completed",
                "peer_id": local_peer_id,
                "kernel_id": kernel_id.as_str(),
            }))
        }
        Target::Remote(peer_id) => dispatch_remote(
            "interrupt_kernel",
            peer_id,
            MeshPayload::InterruptKernel {
                kernel_id: kernel_id.as_str().to_string(),
            },
            watchdog_budget_ms(timeout.as_u64()),
        ),
    }
}

fn tool_stop_kernel(args: &Value) -> Result<Value, PluginError> {
    let raw_id = args
        .get("kernel_id")
        .and_then(Value::as_str)
        .ok_or_else(|| PluginError::InvalidArgument("missing required string 'kernel_id'".into()))?;
    let kernel_id = KernelId::parse(raw_id).map_err(PluginError::InvalidArgument)?;
    let timeout = parse_timeout(args, DEFAULT_CTRL_TIMEOUT_MS)?;
    let target = resolve_target_for_kernel(args.get("peer_id").and_then(Value::as_str), &kernel_id)?;

    match target {
        Target::Local => {
            let (endpoint, token, local_peer_id) = require_local_endpoint()?;
            http::stop_kernel(&endpoint, token.as_deref(), &kernel_id, timeout.as_u64())
                .map_err(http_to_plugin_error)?;
            refresh_local_snapshot();
            broadcast_node_update();
            Ok(json!({
                "status": "completed",
                "peer_id": local_peer_id,
                "kernel_id": kernel_id.as_str(),
            }))
        }
        Target::Remote(peer_id) => dispatch_remote(
            "stop_kernel",
            peer_id,
            MeshPayload::StopKernel {
                kernel_id: kernel_id.as_str().to_string(),
            },
            watchdog_budget_ms(timeout.as_u64()),
        ),
    }
}

fn tool_get_request(args: &Value) -> Result<Value, PluginError> {
    let request_id = args
        .get("request_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| PluginError::InvalidArgument("missing required string 'request_id'".into()))?;

    STATE.with(|cell| {
        let st = cell.borrow();
        st.requests
            .get(request_id)
            .map(TrackedRequest::to_json)
            .ok_or_else(|| PluginError::NotFound(format!("unknown request_id '{request_id}'")))
    })
}

enum Target {
    Local,
    Remote(String),
}

fn resolve_target_for_start(
    explicit_peer: Option<&str>,
    kernel_name: &KernelName,
) -> Result<Target, PluginError> {
    STATE.with(|cell| {
        let st = cell.borrow();
        if let Some(peer) = explicit_peer {
            if peer == "local" || peer == st.local_peer_id {
                return Ok(Target::Local);
            }
            if !st.peers.contains_key(peer) {
                return Err(PluginError::NotFound(format!("unknown peer '{peer}'")));
            }
            return Ok(Target::Remote(peer.to_string()));
        }

        if st.endpoint.is_some()
            && (st.local_kernelspecs.is_empty()
                || st
                    .local_kernelspecs
                    .iter()
                    .any(|s| s == kernel_name.as_str()))
        {
            return Ok(Target::Local);
        }

        let best = st
            .peers
            .iter()
            .filter_map(|(id, p)| {
                let summary = p.summary.as_ref()?;
                if !summary.worker || !summary.jupyter_reachable {
                    return None;
                }
                let has_spec = summary.kernelspecs.is_empty()
                    || summary.kernelspecs.iter().any(|s| s == kernel_name.as_str());
                if !has_spec {
                    return None;
                }
                Some((id, p.info.vram_bytes, summary.kernels.len()))
            })
            .min_by(|a, b| b.1.cmp(&a.1).then_with(|| a.2.cmp(&b.2)).then_with(|| a.0.cmp(b.0)));

        if let Some((peer_id, _, _)) = best {
            Ok(Target::Remote(peer_id.clone()))
        } else if st.endpoint.is_some() {
            Ok(Target::Local)
        } else {
            Err(PluginError::NotFound(format!(
                "no local or remote Jupyter worker available for kernelspec '{}'",
                kernel_name.as_str()
            )))
        }
    })
}

fn resolve_target_for_kernel(
    explicit_peer: Option<&str>,
    kernel_id: &KernelId,
) -> Result<Target, PluginError> {
    STATE.with(|cell| {
        let st = cell.borrow();
        if let Some(peer) = explicit_peer {
            if peer == "local" || peer == st.local_peer_id {
                return Ok(Target::Local);
            }
            if !st.peers.contains_key(peer) {
                return Err(PluginError::NotFound(format!("unknown peer '{peer}'")));
            }
            return Ok(Target::Remote(peer.to_string()));
        }

        if st.local_kernels.iter().any(|k| k.id == kernel_id.as_str()) {
            return Ok(Target::Local);
        }
        for (peer_id, peer) in &st.peers {
            if peer
                .summary
                .as_ref()
                .is_some_and(|s| s.kernels.iter().any(|k| k.id == kernel_id.as_str()))
            {
                return Ok(Target::Remote(peer_id.clone()));
            }
        }
        if st.endpoint.is_some() {
            Ok(Target::Local)
        } else {
            Err(PluginError::NotFound(format!(
                "kernel '{}' not found on any known peer (specify peer_id or run list_nodes)",
                kernel_id.as_str()
            )))
        }
    })
}

fn dispatch_remote(
    operation: &'static str,
    target_peer_id: String,
    payload: MeshPayload,
    watchdog_ms: u64,
) -> Result<Value, PluginError> {
    let request_id = format!("req-{}", random_hex(8));
    let timer = timers::set_timeout(watchdog_ms)?;

    if let Err(err) = send_mesh(&target_peer_id, Some(&request_id), &payload) {
        let _ = timers::cancel(timer);
        return Err(err);
    }

    let tracked = TrackedRequest {
        request_id: request_id.clone(),
        operation,
        target_peer_id,
        status: RequestStatus::Pending,
        result: None,
        error: None,
        timer: Some(timer),
    };
    let reply = tracked.to_json();

    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        st.requests.insert(request_id.clone(), tracked);
        st.request_order.push(request_id);
        while st.request_order.len() > MAX_STORED_REQUESTS {
            let oldest = st.request_order.remove(0);
            if let Some(mut evicted) = st.requests.remove(&oldest) {
                if let Some(t) = evicted.timer.take() {
                    let _ = timers::cancel(t);
                }
            }
        }
    });

    Ok(reply)
}

fn handle_mesh_event(ev: MeshEvent) {
    let is_peer_up = matches!(ev.kind, MeshEventKind::PeerUp);
    let peer_id = ev.peer.peer_id.clone();

    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        if !ev.local_peer_id.is_empty() {
            st.local_peer_id = ev.local_peer_id.clone();
        }
        match ev.kind {
            MeshEventKind::PeerUp => {
                st.peers
                    .entry(peer_id.clone())
                    .and_modify(|p| p.info = ev.peer.clone())
                    .or_insert(RemotePeer {
                        info: ev.peer,
                        summary: None,
                    });
            }
            MeshEventKind::PeerDown => {
                st.peers.remove(&peer_id);
                for req in st.requests.values_mut() {
                    if matches!(req.status, RequestStatus::Pending) && req.target_peer_id == peer_id
                    {
                        if let Some(t) = req.timer.take() {
                            let _ = timers::cancel(t);
                        }
                        req.status = RequestStatus::Failed;
                        req.error = Some(format!("peer '{peer_id}' disconnected"));
                    }
                }
            }
        }
    });

    if is_peer_up {
        refresh_local_snapshot();
        let _ = send_mesh(
            &peer_id,
            None,
            &MeshPayload::Ping {
                sender: local_summary(),
            },
        );
    }
}

fn handle_channel_message(msg: IncomingChannelMessage) {
    if msg.channel != CHANNEL {
        return;
    }
    let Ok(payload) = serde_json::from_slice::<MeshPayload>(&msg.body) else {
        return;
    };

    match payload {
        MeshPayload::Ping { sender } => {
            record_peer_summary(&msg.source_peer_id, sender);
            refresh_local_snapshot();
            let _ = send_mesh(
                &msg.source_peer_id,
                None,
                &MeshPayload::Pong {
                    sender: local_summary(),
                },
            );
        }
        MeshPayload::Pong { sender } | MeshPayload::NodeUpdate { sender } => {
            record_peer_summary(&msg.source_peer_id, sender);
        }
        MeshPayload::StartKernel { kernel_name } => {
            handle_remote_start_kernel(&msg.source_peer_id, msg.correlation_id.as_deref(), &kernel_name);
        }
        MeshPayload::StartKernelReply {
            ok,
            kernel,
            kernels,
            error,
        } => {
            update_peer_kernels(&msg.source_peer_id, kernels);
            complete_request(
                &msg.source_peer_id,
                msg.correlation_id.as_deref(),
                ok,
                kernel.map(|k| json!({ "kernel": k })),
                error,
            );
        }
        MeshPayload::ExecuteCell {
            kernel_id,
            code,
            timeout_ms,
        } => {
            handle_remote_execute_cell(
                &msg.source_peer_id,
                msg.correlation_id.as_deref(),
                &kernel_id,
                &code,
                timeout_ms,
            );
        }
        MeshPayload::ExecuteCellReply { ok, result, error } => {
            let val = result.and_then(|r| serde_json::to_value(r).ok());
            complete_request(
                &msg.source_peer_id,
                msg.correlation_id.as_deref(),
                ok,
                val,
                error,
            );
        }
        MeshPayload::InterruptKernel { kernel_id } => {
            handle_remote_interrupt_kernel(
                &msg.source_peer_id,
                msg.correlation_id.as_deref(),
                &kernel_id,
            );
        }
        MeshPayload::InterruptKernelReply { ok, error } => {
            complete_request(
                &msg.source_peer_id,
                msg.correlation_id.as_deref(),
                ok,
                Some(json!({ "interrupted": ok })),
                error,
            );
        }
        MeshPayload::StopKernel { kernel_id } => {
            handle_remote_stop_kernel(
                &msg.source_peer_id,
                msg.correlation_id.as_deref(),
                &kernel_id,
            );
        }
        MeshPayload::StopKernelReply { ok, kernels, error } => {
            update_peer_kernels(&msg.source_peer_id, kernels);
            complete_request(
                &msg.source_peer_id,
                msg.correlation_id.as_deref(),
                ok,
                Some(json!({ "stopped": ok })),
                error,
            );
        }
    }
}

fn handle_remote_start_kernel(source_peer: &str, corr: Option<&str>, raw_name: &str) {
    let reply = match require_worker_endpoint() {
        Err(e) => MeshPayload::StartKernelReply {
            ok: false,
            kernel: None,
            kernels: vec![],
            error: Some(e),
        },
        Ok((endpoint, token, _)) => match KernelName::parse(raw_name) {
            Err(e) => MeshPayload::StartKernelReply {
                ok: false,
                kernel: None,
                kernels: local_kernels_copy(),
                error: Some(e),
            },
            Ok(name) => match http::start_kernel(&endpoint, token.as_deref(), &name, DEFAULT_CTRL_TIMEOUT_MS) {
                Ok(kernel) => {
                    refresh_local_snapshot();
                    MeshPayload::StartKernelReply {
                        ok: true,
                        kernel: Some(kernel),
                        kernels: local_kernels_copy(),
                        error: None,
                    }
                }
                Err(e) => MeshPayload::StartKernelReply {
                    ok: false,
                    kernel: None,
                    kernels: local_kernels_copy(),
                    error: Some(format_http_error(e)),
                },
            },
        },
    };
    let _ = send_mesh(source_peer, corr, &reply);
}

fn handle_remote_execute_cell(
    source_peer: &str,
    corr: Option<&str>,
    raw_id: &str,
    code: &str,
    timeout_ms: u64,
) {
    let reply = match run_remote_cell(raw_id, code, timeout_ms) {
        Ok(res) => MeshPayload::ExecuteCellReply {
            ok: true,
            result: Some(res),
            error: None,
        },
        Err(err) => MeshPayload::ExecuteCellReply {
            ok: false,
            result: None,
            error: Some(err),
        },
    };
    let _ = send_mesh(source_peer, corr, &reply);
}

fn run_remote_cell(raw_id: &str, code: &str, timeout_ms: u64) -> Result<ExecutionResult, String> {
    let (endpoint, token, local_peer_id) = require_worker_endpoint()?;
    let kernel_id = KernelId::parse(raw_id)?;
    if code.len() > MAX_CODE_BYTES {
        return Err(format!("code exceeds {MAX_CODE_BYTES} byte limit"));
    }
    let timeout = TimeoutMs::parse(timeout_ms)?;
    ws::execute_cell_local(
        &endpoint,
        token.as_deref(),
        &local_peer_id,
        &kernel_id,
        code,
        timeout,
    )
    .map_err(|e| format!("{e:?}"))
}

fn handle_remote_interrupt_kernel(source_peer: &str, corr: Option<&str>, raw_id: &str) {
    let reply = match (require_worker_endpoint(), KernelId::parse(raw_id)) {
        (Err(e), _) | (_, Err(e)) => MeshPayload::InterruptKernelReply {
            ok: false,
            error: Some(e),
        },
        (Ok((endpoint, token, _)), Ok(kernel_id)) => {
            match http::interrupt_kernel(&endpoint, token.as_deref(), &kernel_id, DEFAULT_CTRL_TIMEOUT_MS) {
                Ok(()) => MeshPayload::InterruptKernelReply {
                    ok: true,
                    error: None,
                },
                Err(e) => MeshPayload::InterruptKernelReply {
                    ok: false,
                    error: Some(format_http_error(e)),
                },
            }
        }
    };
    let _ = send_mesh(source_peer, corr, &reply);
}

fn handle_remote_stop_kernel(source_peer: &str, corr: Option<&str>, raw_id: &str) {
    let reply = match (require_worker_endpoint(), KernelId::parse(raw_id)) {
        (Err(e), _) | (_, Err(e)) => MeshPayload::StopKernelReply {
            ok: false,
            kernels: local_kernels_copy(),
            error: Some(e),
        },
        (Ok((endpoint, token, _)), Ok(kernel_id)) => {
            match http::stop_kernel(&endpoint, token.as_deref(), &kernel_id, DEFAULT_CTRL_TIMEOUT_MS) {
                Ok(()) => {
                    refresh_local_snapshot();
                    MeshPayload::StopKernelReply {
                        ok: true,
                        kernels: local_kernels_copy(),
                        error: None,
                    }
                }
                Err(e) => MeshPayload::StopKernelReply {
                    ok: false,
                    kernels: local_kernels_copy(),
                    error: Some(format_http_error(e)),
                },
            }
        }
    };
    let _ = send_mesh(source_peer, corr, &reply);
}

fn complete_request(
    source_peer: &str,
    corr: Option<&str>,
    ok: bool,
    result: Option<Value>,
    error: Option<String>,
) {
    let Some(request_id) = corr else { return };
    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        let Some(req) = st.requests.get_mut(request_id) else {
            return;
        };
        // Reject replies from a peer other than the one we dispatched to.
        if req.target_peer_id != source_peer || !matches!(req.status, RequestStatus::Pending) {
            return;
        }
        if let Some(t) = req.timer.take() {
            let _ = timers::cancel(t);
        }
        if ok {
            req.status = RequestStatus::Completed;
            req.result = result;
            req.error = None;
        } else {
            req.status = RequestStatus::Failed;
            req.result = None;
            req.error = error.or_else(|| Some("remote peer reported failure".into()));
        }
    });
}

fn handle_timer_fired(handle: TimerHandle) {
    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        for req in st.requests.values_mut() {
            if req.timer == Some(handle) && matches!(req.status, RequestStatus::Pending) {
                req.timer = None;
                req.status = RequestStatus::TimedOut;
                req.error = Some(format!(
                    "remote peer '{}' did not reply before watchdog expired",
                    req.target_peer_id
                ));
                break;
            }
        }
    });
}

fn record_peer_summary(source_peer: &str, mut summary: NodeSummary) {
    summary.peer_id = source_peer.to_string();
    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        let entry = st.peers.entry(source_peer.to_string()).or_insert_with(|| {
            RemotePeer {
                info: PeerInfo {
                    peer_id: source_peer.to_string(),
                    vram_bytes: 0,
                    role: String::new(),
                    version: String::new(),
                },
                summary: None,
            }
        });
        entry.summary = Some(summary);
    });
}

fn update_peer_kernels(source_peer: &str, kernels: Vec<KernelSummary>) {
    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        if let Some(peer) = st.peers.get_mut(source_peer) {
            if let Some(summary) = &mut peer.summary {
                summary.kernels = kernels;
            }
        }
    });
}

fn refresh_local_snapshot() {
    let maybe = STATE.with(|cell| {
        let st = cell.borrow();
        st.endpoint.clone().map(|ep| (ep, st.token.clone()))
    });
    let Some((endpoint, token)) = maybe else {
        return;
    };

    let specs = http::list_kernelspecs(&endpoint, token.as_deref(), 5_000);
    let kernels = http::list_kernels(&endpoint, token.as_deref(), 5_000);

    STATE.with(|cell| {
        let mut st = cell.borrow_mut();
        match (specs, kernels) {
            (Ok(s), Ok(k)) => {
                st.local_reachable = true;
                st.local_error = None;
                st.local_kernelspecs = s;
                st.local_kernels = k;
            }
            (Err(e), _) | (_, Err(e)) => {
                st.local_reachable = false;
                st.local_error = Some(format_http_error(e));
            }
        }
    });
}

fn local_summary() -> NodeSummary {
    STATE.with(|cell| {
        let st = cell.borrow();
        NodeSummary {
            peer_id: st.local_peer_id.clone(),
            os: st.os.clone(),
            arch: st.arch.clone(),
            worker: st.worker,
            jupyter_reachable: st.local_reachable,
            kernelspecs: st.local_kernelspecs.clone(),
            kernels: st.local_kernels.clone(),
        }
    })
}

fn local_kernels_copy() -> Vec<KernelSummary> {
    STATE.with(|cell| cell.borrow().local_kernels.clone())
}

fn require_local_endpoint() -> Result<(JupyterEndpoint, Option<String>, String), PluginError> {
    STATE.with(|cell| {
        let st = cell.borrow();
        let ep = st.endpoint.clone().ok_or_else(|| {
            PluginError::NotFound(
                "this node has no local jupyter_url configured (pass a remote peer_id)".into(),
            )
        })?;
        Ok((ep, st.token.clone(), st.local_peer_id.clone()))
    })
}

fn require_worker_endpoint() -> Result<(JupyterEndpoint, Option<String>, String), String> {
    STATE.with(|cell| {
        let st = cell.borrow();
        if !st.worker {
            return Err("this peer has worker=false and does not accept remote Jupyter jobs".into());
        }
        let ep = st
            .endpoint
            .clone()
            .ok_or_else(|| "this peer has no local jupyter_url configured".to_string())?;
        Ok((ep, st.token.clone(), st.local_peer_id.clone()))
    })
}

fn send_mesh(
    target_peer_id: &str,
    correlation_id: Option<&str>,
    payload: &MeshPayload,
) -> Result<(), PluginError> {
    let body = serde_json::to_vec(payload)
        .map_err(|e| PluginError::Internal(format!("serialize mesh payload: {e}")))?;
    mesh::send_channel_message(&OutgoingChannelMessage {
        channel: CHANNEL.into(),
        target_peer_id: target_peer_id.into(),
        message_kind: payload.message_kind().into(),
        correlation_id: correlation_id.map(ToOwned::to_owned),
        body,
    })
}

fn broadcast_node_update() {
    broadcast_to_peers(&MeshPayload::NodeUpdate {
        sender: local_summary(),
    });
}

fn broadcast_to_peers(payload: &MeshPayload) {
    let peer_ids: Vec<String> = STATE.with(|c| c.borrow().peers.keys().cloned().collect());
    for peer_id in peer_ids {
        let _ = send_mesh(&peer_id, None, payload);
    }
}

fn watchdog_budget_ms(timeout_ms: u64) -> u64 {
    timeout_ms.saturating_add(timeout_ms.min(REMOTE_WATCHDOG_SLACK_MS))
}

fn parse_timeout(args: &Value, default_ms: u64) -> Result<TimeoutMs, PluginError> {
    let raw = match args.get("timeout_ms") {
        None | Some(Value::Null) => default_ms,
        Some(v) => v
            .as_u64()
            .ok_or_else(|| PluginError::InvalidArgument("timeout_ms must be a positive integer".into()))?,
    };
    TimeoutMs::parse(raw).map_err(PluginError::InvalidArgument)
}

fn http_to_plugin_error(err: HttpError) -> PluginError {
    match err {
        HttpError::PermissionDenied(m) => PluginError::PermissionDenied(m),
        HttpError::Timeout => PluginError::Timeout,
        HttpError::NotFound(m) => PluginError::NotFound(m),
        HttpError::Transport(m) => PluginError::Internal(m),
        HttpError::UnexpectedStatus { status, body } => {
            PluginError::Internal(format!("Jupyter HTTP {status}: {body}"))
        }
    }
}

fn format_http_error(err: HttpError) -> String {
    match err {
        HttpError::PermissionDenied(m) | HttpError::NotFound(m) | HttpError::Transport(m) => m,
        HttpError::Timeout => "Jupyter HTTP request timed out".into(),
        HttpError::UnexpectedStatus { status, body } => format!("Jupyter HTTP {status}: {body}"),
    }
}

fn format_os(os: HostOs) -> &'static str {
    match os {
        HostOs::Macos => "macos",
        HostOs::Linux => "linux",
        HostOs::Windows => "windows",
        HostOs::Other => "other",
    }
}

fn format_arch(arch: HostArch) -> &'static str {
    match arch {
        HostArch::Aarch64 => "aarch64",
        HostArch::X8664 => "x86_64",
        HostArch::Other => "other",
    }
}
