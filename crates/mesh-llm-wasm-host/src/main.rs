use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, RwLock,
};
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use mesh_llm_plugin::proto::{self, mesh_event::Kind, StreamMode, StreamPurpose};
use mesh_llm_plugin::{
    bind_side_stream, config_boolean, config_enum, config_float, config_integer, config_path,
    config_schema, config_setting, config_string, events, mcp, mesh, package_manifest_json, plugin,
    plugin_server_info, web_ui, web_ui_bundle, web_ui_page, DeclarativePluginBuilder, Plugin,
    PluginContext, PluginError as SdkPluginError, PluginMetadata, PluginRuntime,
    PluginStartupPolicy, SimplePlugin,
};
use mesh_llm_wasm_host::actor::{PluginActor, PreparedPlugin};
use mesh_llm_wasm_host::config::{PluginManifestFile, WasiSpec};
use mesh_llm_wasm_host::engine::WasmEngine;
use mesh_llm_wasm_host::host::{
    exports::mesh_llm::plugin::event_handler::HostEvent,
    mesh_llm::plugin::{
        inference::{CompletionRequest, CompletionResponse},
        mcp_client::{ToolCallRequest, ToolCallResponse, ToolDescriptor},
        mesh::{IncomingChannelMessage, MeshEvent, OutgoingChannelMessage, PeerInfo},
        mesh_streams::{IncomingStreamRequest, StreamAction},
        status::StatusSnapshot,
        types::{MeshEventKind, PluginError, SettingType},
    },
    HostBackend,
};
use mesh_llm_wasm_host::hot_reload::{PluginHotLoader, PolicyResolver};
use mesh_llm_wasm_host::mesh_streams;
use mesh_llm_wasm_host::policy::PolicyEngine;
use mesh_llm_wasm_host::runtime::now_unix_ms;
use mesh_llm_wasm_host::{wh_debug, wh_info};
use schemars::JsonSchema;
use serde::Deserialize;
use tokio::io::AsyncRead;
use tokio::sync::RwLock as AsyncRwLock;

tokio::task_local! {
    static ACTIVE_CTX: PluginContext<'static>;
}

const STATUS_FRESH_FOR: Duration = Duration::from_secs(60);
const STREAM_ACCEPT_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Deserialize)]
struct WasmHostConfig {
    plugins_dir: PathBuf,
    #[serde(default = "default_poll_interval_secs")]
    poll_interval_secs: u64,
    #[serde(default = "default_max_memory_bytes")]
    max_memory_bytes: usize,
    #[serde(default = "default_max_execution_ms")]
    max_execution_ms: u64,
    #[serde(default)]
    http: Option<toml::Value>,
    #[serde(default)]
    websocket: Option<toml::Value>,
    #[serde(default)]
    fs: Option<toml::Value>,
    #[serde(default)]
    env: Option<toml::Value>,
    #[serde(default)]
    runtime: Option<toml::Value>,
}

impl WasmHostConfig {
    fn misplaced_plugin_sections(&self) -> Vec<&'static str> {
        [
            ("http", self.http.is_some()),
            ("websocket", self.websocket.is_some()),
            ("fs", self.fs.is_some()),
            ("env", self.env.is_some()),
            ("runtime", self.runtime.is_some()),
        ]
        .into_iter()
        .filter_map(|(k, present)| present.then_some(k))
        .collect()
    }
}

fn default_poll_interval_secs() -> u64 {
    2
}
fn default_max_memory_bytes() -> usize {
    64 * 1024 * 1024
}
fn default_max_execution_ms() -> u64 {
    10_000
}

fn load_config() -> Result<WasmHostConfig> {
    let home = std::env::var("HOME").context("HOME environment variable not set")?;
    let path = PathBuf::from(home).join(".mesh-llm/wasm-host.toml");
    let raw = std::fs::read_to_string(&path)
        .with_context(|| format!("failed to read {}", path.display()))?;
    toml::from_str(&raw).with_context(|| format!("failed to parse {}", path.display()))
}

#[derive(Default)]
struct MeshHostBackend {
    /// Persistent host context captured in `on_initialize` (used by background
    /// tasks such as mesh channel sends and bulk stream fetches).
    persistent_ctx: AsyncRwLock<Option<PluginContext<'static>>>,
    local_peer_id: RwLock<String>,
}

impl MeshHostBackend {
    async fn set_persistent_ctx(&self, ctx: PluginContext<'static>) {
        *self.persistent_ctx.write().await = Some(ctx);
    }

    fn set_local_peer_id(&self, peer_id: &str) {
        if !peer_id.is_empty() {
            *self.local_peer_id.write().unwrap() = peer_id.to_string();
        }
    }

    async fn resolve_ctx(&self) -> Result<PluginContext<'static>, PluginError> {
        if let Ok(ctx) = ACTIVE_CTX.try_with(|ctx| ctx.owned()) {
            return Ok(ctx);
        }
        self.persistent_ctx
            .read()
            .await
            .as_ref()
            .map(|ctx| ctx.owned())
            .ok_or_else(|| PluginError::Internal("no active mesh-llm PluginContext".into()))
    }
}

#[async_trait]
impl HostBackend for MeshHostBackend {
    async fn call_mcp_tool(
        &self,
        _plugin_id: &str,
        _req: ToolCallRequest,
    ) -> Result<ToolCallResponse, PluginError> {
        Err(PluginError::PermissionDenied(
            "outbound MCP tool calls from Wasm guests are not enabled in wasm-host".into(),
        ))
    }

    async fn read_mcp_resource(
        &self,
        _plugin_id: &str,
        _uri: &str,
    ) -> Result<Vec<u8>, PluginError> {
        Err(PluginError::PermissionDenied(
            "outbound MCP resource reads from Wasm guests are not enabled in wasm-host".into(),
        ))
    }

    async fn list_all_mcp_tools(&self) -> Result<Vec<ToolDescriptor>, PluginError> {
        Ok(Vec::new())
    }

    async fn chat_complete(
        &self,
        _plugin_id: &str,
        req: CompletionRequest,
    ) -> Result<CompletionResponse, PluginError> {
        let ctx = self.resolve_ctx().await?;
        ctx.request_host::<_, CompletionResponse>("inference/chat_completions", &req)
            .await
            .map_err(|e| PluginError::Internal(format!("inference request failed: {e}")))
    }

    async fn list_all_models(&self) -> Result<Vec<String>, PluginError> {
        Ok(Vec::new())
    }

    async fn publish_status(
        &self,
        _plugin_id: &str,
        snapshot: StatusSnapshot,
    ) -> Result<(), PluginError> {
        let mut ctx = self.resolve_ctx().await?;
        ctx.publish_status(&snapshot, STATUS_FRESH_FOR)
            .await
            .map(|_| ())
            .map_err(|e| PluginError::Internal(format!("publish_status failed: {e}")))
    }

    async fn clear_status(&self, _plugin_id: &str) -> Result<(), PluginError> {
        let mut ctx = self.resolve_ctx().await?;
        ctx.withdraw_status()
            .await
            .map_err(|e| PluginError::Internal(format!("withdraw_status failed: {e}")))
    }

    fn local_peer_id(&self) -> String {
        self.local_peer_id.read().unwrap().clone()
    }

    async fn send_channel_message(
        &self,
        _plugin_id: &str,
        msg: OutgoingChannelMessage,
    ) -> Result<(), PluginError> {
        let mut ctx = self.resolve_ctx().await?;
        let proto_msg = proto::ChannelMessage {
            channel: msg.channel,
            target_peer_id: msg.target_peer_id,
            message_kind: msg.message_kind,
            correlation_id: msg.correlation_id.unwrap_or_default(),
            body: msg.body,
            ..Default::default()
        };
        ctx.send_channel_message(proto_msg)
            .await
            .map_err(|e| PluginError::Internal(format!("send_channel_message failed: {e}")))
    }

    async fn open_mesh_stream(
        &self,
        _plugin_id: &str,
        target_peer_id: &str,
        channel: &str,
        metadata_json: Option<&str>,
        idle_timeout: Duration,
    ) -> Result<Box<dyn AsyncRead + Send + Unpin>, PluginError> {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let mut ctx = self.resolve_ctx().await?;
        let stream_id = format!(
            "wasm-xfer-{:x}-{}",
            now_unix_ms(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        let req = proto::OpenMeshStreamRequest {
            stream_id,
            target_peer_id: target_peer_id.to_string(),
            channel: channel.to_string(),
            purpose: StreamPurpose::BulkTransfer as i32,
            mode: StreamMode::RawBytes as i32,
            bidirectional: false,
            content_type: Some("application/octet-stream".into()),
            metadata_json: metadata_json.map(str::to_string),
            idle_timeout_ms: Some(idle_timeout.as_millis().min(u64::MAX as u128) as u64),
            ..Default::default()
        };
        let stream = ctx
            .connect_mesh_stream(req)
            .await
            .map_err(|e| PluginError::Internal(format!("connect_mesh_stream failed: {e}")))?;
        let (read, _write) = stream.into_split();
        Ok(Box::new(read))
    }
}

#[derive(Debug, Deserialize, JsonSchema)]
struct InvokeWasmToolInput {
    plugin_id: String,
    tool_name: String,
    #[serde(default = "default_args")]
    arguments_json: String,
}

fn default_args() -> String {
    "{}".to_string()
}

#[derive(Debug, Deserialize, JsonSchema)]
struct EmptyInput {}

/// Build a native `SimplePlugin` masquerading as a single Wasm component plugin:
/// exposes its own ID, MCP tools, config schema, Web UI bundle, mesh channels,
/// peer events, health check, and bulk stream serving.
fn build_dedicated_plugin(
    prepared: Arc<PreparedPlugin>,
    backend: Arc<MeshHostBackend>,
) -> SimplePlugin {
    let manifest = &prepared.manifest;
    let plugin_id = manifest.id.clone();
    let actor_slot: Arc<AsyncRwLock<Option<Arc<PluginActor>>>> = Arc::new(AsyncRwLock::new(None));

    let metadata = PluginMetadata::new(
        manifest.id.clone(),
        manifest.version.clone(),
        plugin_server_info(
            manifest.id.clone(),
            manifest.version.clone(),
            manifest.id.clone(),
            manifest.description.clone(),
            None::<String>,
        ),
    );

    let mut builder = DeclarativePluginBuilder::new(metadata)
        .startup_policy(PluginStartupPolicy::Any);

    // 1. Typed `[plugin.settings]` schema
    if !manifest.settings.is_empty() {
        let mut schema = config_schema(&manifest.id);
        for s in &manifest.settings {
            let val_schema = match &s.value_type {
                SettingType::Boolean => config_boolean(),
                SettingType::Text => config_string(),
                SettingType::Integer => config_integer(),
                SettingType::Number => config_float(),
                SettingType::Path => config_path(),
                SettingType::EnumValues(vals) => config_enum(vals.iter().cloned()),
            };
            let mut setting = config_setting(&s.key, val_schema).description(&s.description);
            if let Some(default_json) = &s.default_json {
                if let Ok(val) = serde_json::from_str::<serde_json::Value>(default_json) {
                    setting = setting.default_value(&val);
                }
            }
            schema = schema.setting(setting);
        }
        builder = builder.config_item(schema);
    }

    // 2. Web UI bundle & pages
    if let Some(ui) = &manifest.web_ui {
        let mut ui_builder = web_ui().bundle(web_ui_bundle("main", &ui.bundle_dir));
        for page in &ui.pages {
            let mut p = web_ui_page(&page.id, &page.label, &page.route, &page.entry_script)
                .bundle_id("main");
            if page.primary {
                p = p.primary_placement();
            }
            ui_builder = ui_builder.page(p);
        }
        builder = builder.web_ui_item(ui_builder);
    }

    // 3. Mesh channels & peer lifecycle subscriptions (gated by plugin.toml policy)
    if prepared.policy.mesh.allow {
        for ch in &manifest.channels {
            if prepared.policy.mesh.channels.contains(ch) {
                builder = builder.mesh_item(mesh::channel(ch));
            }
        }
        for ev in &manifest.mesh_events {
            match ev {
                MeshEventKind::PeerUp if prepared.policy.mesh.allow_peer_up => {
                    builder = builder.event_item(events::peer_up());
                }
                MeshEventKind::PeerDown if prepared.policy.mesh.allow_peer_down => {
                    builder = builder.event_item(events::peer_down());
                }
                _ => {}
            }
        }
    }

    // 4. Direct top-level MCP tools
    for tool in &prepared.tools {
        let tool_name = tool.name.clone();
        let slot = Arc::clone(&actor_slot);
        builder = builder.mcp_item(
            mcp::tool(&tool.name)
                .description(&tool.description)
                .handle(move |args: serde_json::Value, ctx| {
                    let slot = Arc::clone(&slot);
                    let tool_name = tool_name.clone();
                    let host_ctx = ctx.owned();
                    Box::pin(async move {
                        let actor = slot
                            .read()
                            .await
                            .clone()
                            .ok_or_else(|| anyhow::anyhow!("plugin not initialized"))?;
                        let args_json = args.to_string();
                        let out = ACTIVE_CTX
                            .scope(host_ctx, async move {
                                actor.invoke_tool(tool_name, args_json, None).await
                            })
                            .await
                            .map_err(|e| anyhow::anyhow!("{e:?}"))?;
                        Ok(serde_json::from_str::<serde_json::Value>(&out)
                            .unwrap_or(serde_json::Value::String(out)))
                    })
                }),
        );
    }

    // 5. Lifecycle, health, mesh events, channel messages, and inbound bulk streams
    let init_prepared = Arc::clone(&prepared);
    let init_slot = Arc::clone(&actor_slot);
    let init_backend = Arc::clone(&backend);

    let health_slot = Arc::clone(&actor_slot);
    let event_slot = Arc::clone(&actor_slot);
    let event_backend = Arc::clone(&backend);
    let msg_slot = Arc::clone(&actor_slot);
    let stream_slot = Arc::clone(&actor_slot);
    let stream_policy = prepared.policy.clone();
    let stream_plugin_id = plugin_id.clone();

    builder
        .build()
        .on_initialize(move |request, context| {
            let prepared = Arc::clone(&init_prepared);
            let slot = Arc::clone(&init_slot);
            let backend = Arc::clone(&init_backend);
            let host_ctx = context.owned();
            Box::pin(async move {
                backend.set_persistent_ctx(host_ctx).await;
                let actor = prepared
                    .start(Some(&request.settings_json))
                    .await
                    .map_err(|e| SdkPluginError::startup_disabled(format!("{e:#}")))?;
                *slot.write().await = Some(Arc::new(actor));
                Ok(())
            })
        })
        .with_health(move |_ctx| {
            let slot = Arc::clone(&health_slot);
            Box::pin(async move {
                let actor = slot
                    .read()
                    .await
                    .clone()
                    .ok_or_else(|| anyhow::anyhow!("plugin not initialized"))?;
                actor
                    .health()
                    .await
                    .map_err(|e| anyhow::anyhow!("health check failed: {e:?}"))
            })
        })
        .on_mesh_event(move |event, _ctx| {
            let slot = Arc::clone(&event_slot);
            let backend = Arc::clone(&event_backend);
            Box::pin(async move {
                backend.set_local_peer_id(&event.local_peer_id);
                let kind = match Kind::try_from(event.kind).unwrap_or(Kind::Unspecified) {
                    Kind::PeerUp => MeshEventKind::PeerUp,
                    Kind::PeerDown => MeshEventKind::PeerDown,
                    _ => return Ok(()),
                };
                let Some(peer) = event.peer else {
                    return Ok(());
                };
                if let Some(actor) = slot.read().await.clone() {
                    let _ = actor.push_event(HostEvent::MeshEvent(MeshEvent {
                        kind,
                        local_peer_id: event.local_peer_id,
                        peer: PeerInfo {
                            peer_id: peer.peer_id,
                            vram_bytes: peer.vram_bytes,
                            role: format!("{:?}", peer.role),
                            version: peer.version,
                        },
                    }));
                }
                Ok(())
            })
        })
        .on_channel_message(move |message, _ctx| {
            let slot = Arc::clone(&msg_slot);
            Box::pin(async move {
                if let Some(actor) = slot.read().await.clone() {
                    let _ = actor.push_event(HostEvent::ChannelMessage(IncomingChannelMessage {
                        channel: message.channel,
                        source_peer_id: message.source_peer_id,
                        message_kind: message.message_kind,
                        correlation_id: (!message.correlation_id.is_empty())
                            .then_some(message.correlation_id),
                        body: message.body,
                    }));
                }
                Ok(())
            })
        })
        .on_open_stream(move |request, _ctx| {
            let slot = Arc::clone(&stream_slot);
            let policy = stream_policy.clone();
            let plugin_id = stream_plugin_id.clone();
            Box::pin(async move {
                let actor = slot
                    .read()
                    .await
                    .clone()
                    .ok_or_else(|| SdkPluginError::internal("plugin not initialized"))?;
                let wit_req = IncomingStreamRequest {
                    stream_id: request.stream_id.clone(),
                    content_type: request.content_type.clone(),
                    correlation_id: request.correlation_id.clone(),
                    metadata_json: request.metadata_json.clone(),
                };
                let action = actor
                    .on_open_stream(wit_req)
                    .await
                    .map_err(|e| SdkPluginError::invalid_params(format!("{e:?}")))?;
                match action {
                    StreamAction::Reject(reason) => Err(SdkPluginError::invalid_params(reason)),
                    StreamAction::ServeFile(spec) => {
                        let (canon_path, _) = mesh_streams::validate_serve_spec(
                            &spec,
                            &policy.fs,
                            &policy.mesh,
                        )
                        .await
                        .map_err(|e| SdkPluginError::invalid_params(format!("{e:?}")))?;

                        let listener = bind_side_stream(&plugin_id, &request.stream_id)
                            .await
                            .map_err(|e| SdkPluginError::internal(e.to_string()))?;
                        let response = listener.open_stream_response(&request);
                        let framing = spec.framing;
                        let stream_id = request.stream_id.clone();
                        tokio::spawn(async move {
                            let res: Result<u64> = async {
                                let stream =
                                    tokio::time::timeout(STREAM_ACCEPT_TIMEOUT, listener.accept())
                                        .await
                                        .context("peer never connected")??;
                                let (_read, write) = stream.into_split();
                                mesh_streams::stream_file_to_writer(&canon_path, framing, write)
                                    .await
                            }
                            .await;
                            match res {
                                Ok(len) => {
                                    wh_debug!("{plugin_id}: stream {stream_id} sent {len} bytes")
                                }
                                Err(err) => {
                                    wh_info!("{plugin_id}: stream {stream_id} send failed: {err:#}")
                                }
                            }
                        });
                        Ok(Some(response))
                    }
                }
            })
        })
}

async fn run_dedicated(wasm_path: PathBuf, print_package_manifest: bool) -> Result<()> {
    let wasm_engine = Arc::new(WasmEngine::new(Duration::from_millis(50))?);
    let backend = Arc::new(MeshHostBackend::default());
    let file = PluginManifestFile::load_for(&wasm_path)?;
    let policy = match &file {
        Some(f) => f.build_policy()?,
        None => PolicyEngine::default_deny(),
    };
    let wasi = match &file {
        Some(f) => f.wasi_spec()?,
        None => WasiSpec::default(),
    };
    let config_json = file
        .as_ref()
        .map_or_else(|| "{}".to_string(), |f| f.config_json());
    let max_memory_bytes = file
        .as_ref()
        .and_then(|f| f.max_memory_bytes)
        .unwrap_or_else(default_max_memory_bytes);
    let max_execution_ms = file
        .as_ref()
        .and_then(|f| f.max_execution_ms)
        .unwrap_or_else(default_max_execution_ms);

    let prepared = Arc::new(
        PreparedPlugin::prepare(
            wasm_engine,
            &wasm_path,
            file.as_ref().and_then(|f| f.id.as_deref()),
            policy,
            wasi,
            backend.clone(),
            config_json,
            max_memory_bytes,
            max_execution_ms,
        )
        .await?,
    );

    let plugin = build_dedicated_plugin(prepared, backend);
    if print_package_manifest {
        let manifest = plugin.manifest().context("wasm plugin package manifest")?;
        println!("{}", package_manifest_json(&manifest)?);
        return Ok(());
    }
    PluginRuntime::run(plugin).await
}

async fn run_hot_loader() -> Result<()> {
    let cfg = load_config()?;
    wh_info!(
        "starting v{} pid={} plugins_dir={} poll={}s mode=host-only debug={}",
        env!("CARGO_PKG_VERSION"),
        std::process::id(),
        cfg.plugins_dir.display(),
        cfg.poll_interval_secs,
        mesh_llm_wasm_host::hot_reload::debug_enabled()
    );
    wh_debug!(
        "mesh env: endpoint={:?} transport={:?} name={:?}",
        std::env::var("MESH_LLM_PLUGIN_ENDPOINT").ok(),
        std::env::var("MESH_LLM_PLUGIN_TRANSPORT").ok(),
        std::env::var("MESH_LLM_PLUGIN_NAME").ok()
    );
    let backend = Arc::new(MeshHostBackend::default());

    for key in cfg.misplaced_plugin_sections() {
        wh_info!(
            "wasm-host.toml has a [{key}] section, which is per-plugin now and is IGNORED here; \
             move it into <plugin>/plugin.toml"
        );
    }

    let policy_resolver: PolicyResolver = Arc::new(move |wasm_path, file| {
        let Some(file) = file else {
            return Ok(PolicyEngine::default_deny());
        };
        file.build_policy().map_err(|e| {
            anyhow::anyhow!(
                "invalid permissions in {}: {e:#}",
                PluginManifestFile::path_for(wasm_path).display()
            )
        })
    });

    let loader = Arc::new(PluginHotLoader::new(
        cfg.plugins_dir.clone(),
        backend,
        policy_resolver,
        cfg.max_memory_bytes,
        cfg.max_execution_ms,
    ));

    let initial = loader.scan_once().await?;
    wh_info!(
        "initial scan: loaded={:?} failed={}",
        initial.loaded,
        initial.failed.len()
    );
    tokio::spawn(
        loader
            .clone()
            .watch_loop(Duration::from_secs(cfg.poll_interval_secs)),
    );

    let invoke_loader = loader.clone();
    let scan_loader = loader.clone();
    let list_loader = loader.clone();

    let plugin = plugin! {
        metadata: PluginMetadata::new(
            "wasm-host",
            env!("CARGO_PKG_VERSION"),
            plugin_server_info(
                "wasm-host",
                env!("CARGO_PKG_VERSION"),
                "Wasm Plugin Host",
                "Hot-loads and executes sandboxed Wasm component plugins",
                None::<String>,
            ),
        ),
        mcp: [
            mcp::tool("invoke_wasm_tool")
                .input::<InvokeWasmToolInput>()
                .description("Invoke a tool exported by a hot-loaded Wasm plugin.")
                .handle(move |req, ctx| {
                    let loader = invoke_loader.clone();
                    let host_ctx = ctx.owned();

                    Box::pin(async move {
                        let out = ACTIVE_CTX
                            .scope(host_ctx, async move {
                                loader
                                    .invoke_tool(
                                        &req.plugin_id,
                                        req.tool_name,
                                        req.arguments_json,
                                        None,
                                    )
                                    .await
                            })
                            .await
                            .map_err(|e| anyhow::anyhow!("wasm tool error: {e:?}"))?;

                        let val = serde_json::from_str::<serde_json::Value>(&out)
                            .unwrap_or(serde_json::Value::String(out));
                        Ok(val)
                    })
                }),
            mcp::tool("scan_wasm_plugins")
                .input::<EmptyInput>()
                .description(
                    "Trigger a hot-reload scan. Returns what changed in this scan plus all \
                     currently loaded Wasm plugins and their tools.",
                )
                .handle(move |_, _| {
                    let loader = scan_loader.clone();
                    Box::pin(async move {
                        let report = loader.scan_once().await?;
                        let plugins = loader.list_plugins().await;
                        wh_debug!("scan_wasm_plugins: {report:?}");
                        Ok(serde_json::json!({ "scan": report, "plugins": plugins }))
                    })
                }),
            mcp::tool("list_wasm_plugins")
                .input::<EmptyInput>()
                .description(
                    "List loaded Wasm plugins and the tools each exposes (call them via invoke_wasm_tool).",
                )
                .handle(move |_, _| {
                    let loader = list_loader.clone();
                    Box::pin(async move {
                        let plugins = loader.list_plugins().await;
                        Ok(serde_json::json!({ "plugins": plugins }))
                    })
                }),
        ],
    };

    wh_debug!("connecting to mesh-llm");
    let res = PluginRuntime::run(plugin).await;
    match &res {
        Ok(()) => wh_info!("plugin runtime exited"),
        Err(e) => wh_info!("plugin runtime failed: {e:#}"),
    }
    res
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let mut dedicated_plugin: Option<PathBuf> = None;
    let mut print_package_manifest = false;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "plugin" => {}
            "--plugin" => {
                let path = args
                    .next()
                    .context("expected path after --plugin")?;
                dedicated_plugin = Some(PathBuf::from(path));
            }
            "--print-package-manifest" => {
                print_package_manifest = true;
            }
            other => anyhow::bail!(
                "unknown argument `{other}` (expected: [plugin] | --plugin <path.wasm> [--print-package-manifest])"
            ),
        }
    }

    if let Some(wasm_path) = dedicated_plugin {
        run_dedicated(wasm_path, print_package_manifest).await
    } else if print_package_manifest {
        anyhow::bail!("--print-package-manifest requires --plugin <path.wasm>");
    } else {
        run_hot_loader().await
    }
}
