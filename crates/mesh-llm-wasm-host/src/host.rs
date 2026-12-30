use crate::mesh_streams::StreamTransferManager;
use crate::network::{connect_pinned, resolve_checked, PolicyHttpHooks, WebSocketTable};
use crate::policy::PolicyEngine;
use crate::process::ProcessManager;
use crate::runtime::now_unix_ms;
use crate::timers::TimerManager;
use async_trait::async_trait;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::Duration;
use tokio::io::AsyncRead;
use tokio::sync::mpsc;
use wasmtime::component::{Linker, ResourceTable};
use wasmtime::{Engine, ResourceLimiter};
use wasmtime_wasi::{WasiCtx, WasiCtxView, WasiView};
use wasmtime_wasi_http::{WasiHttpCtx, WasiHttpCtxView, WasiHttpView};
wasmtime::component::bindgen!({
    path: "wit",
    world: "mesh-plugin",
    imports: { default: async },
    exports: { default: async },
    additional_derives: [serde::Serialize, serde::Deserialize],
});

use mesh_llm::plugin::{
    host_info::{self, HostArch, HostOs, PlatformInfo},
    inference::{self, CompletionRequest, CompletionResponse},
    mcp_client::{self, ToolCallRequest, ToolCallResponse, ToolDescriptor},
    mesh::{self, OutgoingChannelMessage},
    mesh_streams::{self, FetchFileRequest, TransferHandle},
    process::{self, ExitStatus, ProcessHandle, SpawnRequest},
    status::{self, StatusSnapshot},
    timers::{self, TimerHandle},
    types::{self, PluginError},
    websocket::{self, CloseInfo, WsEvent, WsMessage},
};

pub struct PluginResourceLimiter {
    pub max_memory_bytes: usize,
    pub max_table_elements: usize,
}

impl ResourceLimiter for PluginResourceLimiter {
    fn memory_growing(
        &mut self,
        _current: usize,
        desired: usize,
        _maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        Ok(desired <= self.max_memory_bytes)
    }

    fn table_growing(
        &mut self,
        _current: usize,
        desired: usize,
        _maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        Ok(desired <= self.max_table_elements)
    }
}

#[async_trait]
pub trait HostBackend: Send + Sync {
    async fn call_mcp_tool(
        &self,
        plugin_id: &str,
        req: ToolCallRequest,
    ) -> Result<ToolCallResponse, PluginError>;

    async fn read_mcp_resource(&self, plugin_id: &str, uri: &str) -> Result<Vec<u8>, PluginError>;

    async fn list_all_mcp_tools(&self) -> Result<Vec<ToolDescriptor>, PluginError>;

    async fn chat_complete(
        &self,
        plugin_id: &str,
        req: CompletionRequest,
    ) -> Result<CompletionResponse, PluginError>;

    async fn list_all_models(&self) -> Result<Vec<String>, PluginError>;

    async fn publish_status(
        &self,
        plugin_id: &str,
        snapshot: StatusSnapshot,
    ) -> Result<(), PluginError>;

    async fn clear_status(&self, plugin_id: &str) -> Result<(), PluginError>;

    fn local_peer_id(&self) -> String {
        String::new()
    }

    async fn send_channel_message(
        &self,
        _plugin_id: &str,
        _msg: OutgoingChannelMessage,
    ) -> Result<(), PluginError> {
        Err(PluginError::PermissionDenied(
            "mesh channel messaging is not enabled in this host".into(),
        ))
    }

    async fn open_mesh_stream(
        &self,
        _plugin_id: &str,
        _target_peer_id: &str,
        _channel: &str,
        _metadata_json: Option<&str>,
        _idle_timeout: Duration,
    ) -> Result<Box<dyn AsyncRead + Send + Unpin>, PluginError> {
        Err(PluginError::PermissionDenied(
            "mesh streams are not enabled in this host".into(),
        ))
    }
}

pub struct PluginState {
    pub plugin_id: String,
    policy: PolicyEngine,
    pub backend: Arc<dyn HostBackend>,
    pub wasi: WasiCtx,
    pub http: WasiHttpCtx,
    /// Enforces `policy.http` on every `wasi:http` outgoing request.
    http_hooks: PolicyHttpHooks,
    pub websockets: WebSocketTable,
    pub processes: ProcessManager,
    pub timers: TimerManager,
    pub transfers: StreamTransferManager,
    base_env: Vec<(String, String)>,
    event_tx: Option<mpsc::UnboundedSender<exports::mesh_llm::plugin::event_handler::HostEvent>>,
    pub table: ResourceTable,
    pub limiter: PluginResourceLimiter,
    pub active_deadline_unix_ms: Arc<AtomicU64>,
}

impl PluginState {
    pub fn new(
        plugin_id: impl Into<String>,
        policy: PolicyEngine,
        backend: Arc<dyn HostBackend>,
        wasi: WasiCtx,
        limiter: PluginResourceLimiter,
    ) -> Self {
        Self::with_runtime(plugin_id, policy, backend, wasi, limiter, Vec::new(), None)
    }

    pub fn with_runtime(
        plugin_id: impl Into<String>,
        policy: PolicyEngine,
        backend: Arc<dyn HostBackend>,
        wasi: WasiCtx,
        limiter: PluginResourceLimiter,
        base_env: Vec<(String, String)>,
        event_tx: Option<mpsc::UnboundedSender<exports::mesh_llm::plugin::event_handler::HostEvent>>,
    ) -> Self {
        let plugin_id = plugin_id.into();
        let processes = ProcessManager::new(
            plugin_id.clone(),
            policy.process.clone(),
            policy.fs.clone(),
            base_env.clone(),
            event_tx.clone(),
        );
        let timers = TimerManager::new(policy.timers.clone(), event_tx.clone());
        let transfers = StreamTransferManager::new(
            plugin_id.clone(),
            policy.mesh.clone(),
            policy.fs.clone(),
            Arc::clone(&backend),
            event_tx.clone(),
        );
        Self {
            http_hooks: PolicyHttpHooks::new(plugin_id.clone(), &policy.http),
            plugin_id,
            policy,
            backend,
            wasi,
            http: WasiHttpCtx::new(),
            websockets: WebSocketTable::default(),
            processes,
            timers,
            transfers,
            base_env,
            event_tx,
            table: ResourceTable::new(),
            limiter,
            active_deadline_unix_ms: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn policy(&self) -> &PolicyEngine {
        &self.policy
    }

    /// Replace the identity and policy (rebuilding derived hooks and managers).
    pub fn set_identity(&mut self, plugin_id: impl Into<String>, policy: PolicyEngine) {
        self.plugin_id = plugin_id.into();
        self.http_hooks = PolicyHttpHooks::new(self.plugin_id.clone(), &policy.http);
        self.processes = ProcessManager::new(
            self.plugin_id.clone(),
            policy.process.clone(),
            policy.fs.clone(),
            self.base_env.clone(),
            self.event_tx.clone(),
        );
        self.timers = TimerManager::new(policy.timers.clone(), self.event_tx.clone());
        self.transfers = StreamTransferManager::new(
            self.plugin_id.clone(),
            policy.mesh.clone(),
            policy.fs.clone(),
            Arc::clone(&self.backend),
            self.event_tx.clone(),
        );
        self.policy = policy;
    }

    pub fn reap_event(&mut self, event: &exports::mesh_llm::plugin::event_handler::HostEvent) {
        use exports::mesh_llm::plugin::event_handler::HostEvent;
        match event {
            HostEvent::ProcessExited(ev) => self.processes.reap(ev.handle),
            HostEvent::TransferCompleted(ev) => self.transfers.reap(ev.handle),
            _ => {}
        }
    }

    /// Milliseconds left before the active guest-call deadline, if one is set.
    fn remaining_ms(&self) -> Option<u64> {
        match self.active_deadline_unix_ms.load(Ordering::Relaxed) {
            0 => None,
            d => Some(d.saturating_sub(now_unix_ms())),
        }
    }

    /// `requested` clamped to the remaining guest-call deadline.
    fn bounded(&self, requested: Duration) -> Result<Duration, PluginError> {
        match self.remaining_ms() {
            Some(0) => Err(PluginError::Timeout),
            Some(ms) => Ok(requested.min(Duration::from_millis(ms))),
            None => Ok(requested),
        }
    }
}

impl WasiHttpView for PluginState {
    fn http(&mut self) -> WasiHttpCtxView<'_> {
        WasiHttpCtxView {
            ctx: &mut self.http,
            table: &mut self.table,
            hooks: &mut self.http_hooks,
        }
    }
}

impl WasiView for PluginState {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

impl types::Host for PluginState {}

impl host_info::Host for PluginState {
    async fn get_platform(&mut self) -> PlatformInfo {
        let os = match std::env::consts::OS {
            "macos" => HostOs::Macos,
            "linux" => HostOs::Linux,
            "windows" => HostOs::Windows,
            _ => HostOs::Other,
        };
        let arch = match std::env::consts::ARCH {
            "aarch64" => HostArch::Aarch64,
            "x86_64" => HostArch::X8664,
            _ => HostArch::Other,
        };
        PlatformInfo {
            os,
            arch,
            local_peer_id: self.backend.local_peer_id(),
        }
    }
}

impl process::Host for PluginState {
    async fn spawn(&mut self, req: SpawnRequest) -> Result<ProcessHandle, PluginError> {
        self.processes.spawn(req)
    }

    async fn run(&mut self, req: SpawnRequest) -> Result<ExitStatus, PluginError> {
        let budget = self.remaining_ms().map(Duration::from_millis);
        self.processes.run(req, budget).await
    }

    async fn poll(&mut self, proc: ProcessHandle) -> Result<Option<ExitStatus>, PluginError> {
        self.processes.poll(proc)
    }

    async fn wait(
        &mut self,
        proc: ProcessHandle,
        timeout_ms: Option<u64>,
    ) -> Result<Option<ExitStatus>, PluginError> {
        let timeout = match timeout_ms {
            Some(ms) => Some(self.bounded(Duration::from_millis(ms))?),
            None => self.remaining_ms().map(Duration::from_millis),
        };
        self.processes.wait(proc, timeout).await
    }

    async fn kill(&mut self, proc: ProcessHandle) -> Result<(), PluginError> {
        self.processes.kill(proc)
    }
}

impl timers::Host for PluginState {
    async fn set_timeout(&mut self, delay_ms: u64) -> Result<TimerHandle, PluginError> {
        self.timers.set_timeout(delay_ms)
    }

    async fn set_interval(&mut self, interval_ms: u64) -> Result<TimerHandle, PluginError> {
        self.timers.set_interval(interval_ms)
    }

    async fn cancel(&mut self, timer: TimerHandle) -> Result<(), PluginError> {
        self.timers.cancel(timer)
    }
}

impl mesh::Host for PluginState {
    async fn send_channel_message(
        &mut self,
        msg: OutgoingChannelMessage,
    ) -> Result<(), PluginError> {
        self.policy.mesh.check_channel(&msg.channel)?;
        self.backend.send_channel_message(&self.plugin_id, msg).await
    }
}

impl mesh_streams::Host for PluginState {
    async fn start_fetch_file(
        &mut self,
        req: FetchFileRequest,
    ) -> Result<TransferHandle, PluginError> {
        self.transfers.start_fetch_file(req)
    }

    async fn cancel_transfer(&mut self, transfer: TransferHandle) -> Result<(), PluginError> {
        self.transfers.cancel_transfer(transfer)
    }
}

impl mcp_client::Host for PluginState {
    async fn call_tool(&mut self, req: ToolCallRequest) -> Result<ToolCallResponse, PluginError> {
        self.policy.check_mcp_call(&req.server, &req.tool)?;
        self.backend.call_mcp_tool(&self.plugin_id, req).await
    }

    async fn read_resource(&mut self, uri: String) -> Result<Vec<u8>, PluginError> {
        self.policy.check_mcp_resource(&uri)?;
        self.backend.read_mcp_resource(&self.plugin_id, &uri).await
    }

    async fn list_allowed_tools(&mut self) -> Result<Vec<ToolDescriptor>, PluginError> {
        let all_tools = self.backend.list_all_mcp_tools().await?;
        let allowed = all_tools
            .into_iter()
            .filter(|t| self.policy.check_mcp_call(&t.server, &t.tool).is_ok())
            .collect();
        Ok(allowed)
    }
}

impl inference::Host for PluginState {
    async fn chat_complete(
        &mut self,
        mut req: CompletionRequest,
    ) -> Result<CompletionResponse, PluginError> {
        self.policy.check_inference(&req)?;
        if req.max_tokens.is_none() {
            req.max_tokens = self.policy.inference_max_tokens;
        }
        self.backend.chat_complete(&self.plugin_id, req).await
    }

    async fn list_allowed_models(&mut self) -> Result<Vec<String>, PluginError> {
        if !self.policy.inference_allow {
            return Ok(Vec::new());
        }
        let all_models = self.backend.list_all_models().await?;
        let allowed = all_models
            .into_iter()
            .filter(|m| self.policy.inference_models.is_match(m))
            .collect();
        Ok(allowed)
    }
}

impl status::Host for PluginState {
    async fn publish(&mut self, snapshot: StatusSnapshot) -> Result<(), PluginError> {
        self.policy.check_status_publish()?;
        self.backend.publish_status(&self.plugin_id, snapshot).await
    }

    async fn clear(&mut self) -> Result<(), PluginError> {
        self.policy.check_status_publish()?;
        self.backend.clear_status(&self.plugin_id).await
    }
}

fn ws_err(e: tokio_tungstenite::tungstenite::Error) -> PluginError {
    use tokio_tungstenite::tungstenite::{error::CapacityError, Error};
    match e {
        Error::Capacity(CapacityError::MessageTooLong { size, max_size }) => {
            PluginError::InvalidArgument(format!("websocket message of {size} bytes exceeds limit ({max_size})"))
        }
        Error::Capacity(c) => PluginError::InvalidArgument(format!("websocket capacity: {c}")),
        // Handshake refused by the server: keep the status meaningful to the guest.
        Error::Http(resp) => {
            let status = resp.status();
            let msg = format!("websocket handshake rejected: HTTP {status}");
            match status.as_u16() {
                401 | 403 => PluginError::PermissionDenied(msg),
                404 | 410 => PluginError::NotFound(msg),
                400..=499 => PluginError::InvalidArgument(msg),
                _ => PluginError::Internal(msg),
            }
        }
        other => PluginError::Internal(format!("websocket error: {other}")),
    }
}

impl websocket::Host for PluginState {
    async fn connect(
        &mut self,
        url: String,
        subprotocols: Vec<String>,
    ) -> Result<websocket::Connection, PluginError> {
        use tokio_tungstenite::tungstenite::{
            client::IntoClientRequest, http::HeaderValue, protocol::WebSocketConfig,
        };

        let policy = self.policy.websocket.clone();
        let (uri, target) = policy.check_url(&url).map_err(|reason| {
            crate::wh_info!("{}: denied websocket connect: {reason}", self.plugin_id);
            PluginError::PermissionDenied(reason)
        })?;
        if self.websockets.len() >= policy.max_connections {
            return Err(PluginError::RateLimited(format!(
                "websocket connection limit ({}) reached",
                policy.max_connections
            )));
        }

        let timeout = self.bounded(Duration::from_millis(policy.connect_timeout_ms))?;
        let started = std::time::Instant::now();
        let addrs = resolve_checked(&target, policy.allow_private_ips, timeout)
            .await
            .map_err(|reason| {
                crate::wh_info!("{}: denied websocket connect: {reason}", self.plugin_id);
                PluginError::PermissionDenied(reason)
            })?;
        let timeout = timeout.saturating_sub(started.elapsed());
        let stream = connect_pinned(&target, &addrs, timeout)
            .await
            .map_err(PluginError::Internal)?;

        let mut request = uri
            .into_client_request()
            .map_err(|e| PluginError::InvalidArgument(format!("websocket request: {e}")))?;
        if !subprotocols.is_empty() {
            let joined = subprotocols.join(", ");
            let value = HeaderValue::from_str(&joined)
                .map_err(|_| PluginError::InvalidArgument("invalid subprotocol".into()))?;
            request.headers_mut().insert("sec-websocket-protocol", value);
        }

        let config = WebSocketConfig::default()
            .max_frame_size(Some(policy.max_frame_bytes))
            .max_message_size(Some(policy.max_frame_bytes));

        let timeout = timeout.saturating_sub(started.elapsed());
        let (ws, _response) = tokio::time::timeout(
            timeout,
            tokio_tungstenite::client_async_with_config(request, stream, Some(config)),
        )
        .await
        .map_err(|_| PluginError::Timeout)?
        .map_err(ws_err)?;

        let id = self.websockets.insert(ws);
        crate::wh_debug!("{}: websocket #{id} connected to {url}", self.plugin_id);
        Ok(id)
    }

    async fn send(&mut self, conn: websocket::Connection, msg: WsMessage) -> Result<(), PluginError> {
        use futures_util::SinkExt;
        use tokio_tungstenite::tungstenite::Message;

        let max = self.policy.websocket.max_frame_bytes;
        let frame = match msg {
            WsMessage::Text(t) => {
                if t.len() > max {
                    return Err(PluginError::InvalidArgument(format!(
                        "websocket message of {} bytes exceeds limit ({max})",
                        t.len()
                    )));
                }
                Message::text(t)
            }
            WsMessage::Binary(b) => {
                if b.len() > max {
                    return Err(PluginError::InvalidArgument(format!(
                        "websocket message of {} bytes exceeds limit ({max})",
                        b.len()
                    )));
                }
                Message::binary(b)
            }
        };
        let timeout = self.bounded(Duration::from_secs(30))?;
        let ws = self
            .websockets
            .get_mut(conn)
            .ok_or_else(|| PluginError::NotFound(format!("websocket connection {conn}")))?;
        match tokio::time::timeout(timeout, ws.send(frame)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => {
                self.websockets.remove(conn);
                Err(ws_err(e))
            }
            Err(_) => Err(PluginError::Timeout),
        }
    }

    async fn receive(
        &mut self,
        conn: websocket::Connection,
        timeout_ms: Option<u64>,
    ) -> Result<Option<WsEvent>, PluginError> {
        use futures_util::StreamExt;
        use tokio_tungstenite::tungstenite::Message;

        // No explicit timeout means "until the guest-call deadline".
        let requested = Duration::from_millis(timeout_ms.unwrap_or(u64::MAX / 2));
        let timeout = self.bounded(requested)?;
        let deadline = tokio::time::Instant::now() + timeout;

        let ws = self
            .websockets
            .get_mut(conn)
            .ok_or_else(|| PluginError::NotFound(format!("websocket connection {conn}")))?;

        loop {
            let next = match tokio::time::timeout_at(deadline, ws.next()).await {
                Err(_) => return Ok(None),
                Ok(next) => next,
            };
            let event = match next {
                Some(Ok(Message::Text(t))) => WsEvent::Message(WsMessage::Text(t.to_string())),
                Some(Ok(Message::Binary(b))) => WsEvent::Message(WsMessage::Binary(b.to_vec())),
                Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => continue,
                Some(Ok(Message::Close(frame))) => {
                    self.websockets.remove(conn);
                    WsEvent::Closed(frame.map(|f| CloseInfo {
                        code: f.code.into(),
                        reason: f.reason.to_string(),
                    }))
                }
                None => {
                    self.websockets.remove(conn);
                    WsEvent::Closed(None)
                }
                Some(Err(e)) => {
                    self.websockets.remove(conn);
                    return Err(ws_err(e));
                }
            };
            return Ok(Some(event));
        }
    }

    async fn close(
        &mut self,
        conn: websocket::Connection,
        code: Option<u16>,
        reason: Option<String>,
    ) -> Result<(), PluginError> {
        use tokio_tungstenite::tungstenite::protocol::{frame::coding::CloseCode, CloseFrame};

        let frame = code.map(|c| CloseFrame {
            code: CloseCode::from(c),
            reason: reason.unwrap_or_default().into(),
        });
        let timeout = self.bounded(Duration::from_secs(5))?;
        let mut ws = self
            .websockets
            .remove(conn)
            .ok_or_else(|| PluginError::NotFound(format!("websocket connection {conn}")))?;
        // Best effort: the handle is released whether or not the peer acks.
        let _ = tokio::time::timeout(timeout, ws.close(frame)).await;
        Ok(())
    }
}

pub fn build_linker(engine: &Engine) -> anyhow::Result<Linker<PluginState>> {
    let mut linker = Linker::new(engine);
    wasmtime_wasi::p2::add_to_linker_async(&mut linker)?;
    wasmtime_wasi_http::p2::add_only_http_to_linker_async(&mut linker)?;
    MeshPlugin::add_to_linker::<_, wasmtime::component::HasSelf<_>>(&mut linker, |state| state)?;
    Ok(linker)
}
