//! Long-lived, stateful Wasm plugin actor.
//!
//! Owns one `Store<PluginState>` + instantiated `MeshPlugin` inside a dedicated
//! Tokio task backed by a shared `WasmEngine` (with a live 50ms epoch ticker).
//! Long-running host operations (`process::spawn`, `mesh-streams::start-fetch-file`,
//! `timers`) execute in Tokio outside this task and deliver completions back via
//! the `HostEvent` channel, keeping the guest responsive to tool calls, health
//! checks, and cancellation.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use wasmtime::component::Component;
use wasmtime::Store;

use crate::config::WasiSpec;
use crate::engine::WasmEngine;
use crate::host::{
    build_linker,
    exports::mesh_llm::plugin::{
        event_handler::HostEvent, lifecycle::Manifest, mcp_provider::ExposedTool,
    },
    mesh_llm::plugin::{
        mesh_streams::{IncomingStreamRequest, StreamAction},
        types::{MeshEventKind, PluginError},
    },
    HostBackend, MeshPluginPre, PluginResourceLimiter, PluginState,
};
use crate::policy::{verify_required_permissions, PolicyEngine};
use crate::runtime::{configure_store_epochs, run_with_deadline};

enum ActorCommand {
    InvokeTool {
        tool_name: String,
        arguments_json: String,
        deadline_unix_ms: Option<u64>,
        reply: oneshot::Sender<Result<String, PluginError>>,
    },
    Health {
        reply: oneshot::Sender<Result<String, PluginError>>,
    },
    OpenStream {
        req: IncomingStreamRequest,
        reply: oneshot::Sender<Result<StreamAction, PluginError>>,
    },
    Shutdown {
        reply: oneshot::Sender<()>,
    },
}

pub struct PreparedPlugin {
    pub plugin_id: String,
    pub wasm_path: PathBuf,
    pub manifest: Manifest,
    pub tools: Vec<ExposedTool>,
    pub policy: PolicyEngine,
    wasm_engine: Arc<WasmEngine>,
    instance_pre: MeshPluginPre<PluginState>,
    wasi: WasiSpec,
    backend: Arc<dyn HostBackend>,
    default_config_json: String,
    max_memory_bytes: usize,
    max_execution_ms: u64,
}

impl PreparedPlugin {
    #[allow(clippy::too_many_arguments)]
    pub async fn prepare(
        wasm_engine: Arc<WasmEngine>,
        wasm_path: &Path,
        pinned_id: Option<&str>,
        policy: PolicyEngine,
        wasi: WasiSpec,
        backend: Arc<dyn HostBackend>,
        default_config_json: String,
        max_memory_bytes: usize,
        max_execution_ms: u64,
    ) -> anyhow::Result<Self> {
        let component = Component::from_file(&wasm_engine.engine, wasm_path)
            .map_err(|e| anyhow::anyhow!("compile failed for {}: {e:#}", wasm_path.display()))?;
        let linker = build_linker(&wasm_engine.engine)?;
        let instance_pre = MeshPluginPre::new(linker.instantiate_pre(&component)?)?;

        let fallback_id = wasm_path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("unknown")
            .to_string();

        // Short-lived inspection store to discover manifest + tools without starting
        // long-lived timers/processes yet.
        let state = PluginState::new(
            fallback_id,
            policy.clone(),
            Arc::clone(&backend),
            wasi.build(true)?,
            PluginResourceLimiter {
                max_memory_bytes,
                max_table_elements: 65536,
            },
        );
        let mut store = Store::new(&wasm_engine.engine, state);
        store.limiter(|s| &mut s.limiter);
        configure_store_epochs(&mut store);

        let bindings = instance_pre
            .instantiate_async(&mut store)
            .await
            .map_err(|e| anyhow::anyhow!("instantiate failed for {}: {e:#}", wasm_path.display()))?;

        let manifest: Manifest = {
            let b = &bindings;
            run_with_deadline(&mut store, None, max_execution_ms, |s| async move {
                Ok(Ok(b
                    .mesh_llm_plugin_lifecycle()
                    .call_get_manifest(s)
                    .await?))
            })
            .await
            .map_err(|e| anyhow::anyhow!("get_manifest failed for {}: {e:?}", wasm_path.display()))?
        };

        if let Some(pinned) = pinned_id {
            if pinned != manifest.id {
                anyhow::bail!(
                    "manifest pins id '{pinned}' but component reports '{}'",
                    manifest.id
                );
            }
        }

        verify_required_permissions(&policy, &manifest.required_permissions)
            .map_err(|e| anyhow::anyhow!("permission check failed for {}: {e:#}", manifest.id))?;

        let tools: Vec<ExposedTool> = {
            let b = &bindings;
            run_with_deadline(&mut store, None, max_execution_ms, |s| async move {
                Ok(Ok(b
                    .mesh_llm_plugin_mcp_provider()
                    .call_list_tools(s)
                    .await?))
            })
            .await
            .map_err(|e| anyhow::anyhow!("list_tools failed for {}: {e:?}", manifest.id))?
        };

        let plugin_id = manifest.id.clone();
        Ok(Self {
            plugin_id,
            wasm_path: wasm_path.to_path_buf(),
            manifest,
            tools,
            policy,
            wasm_engine,
            instance_pre,
            wasi,
            backend,
            default_config_json,
            max_memory_bytes,
            max_execution_ms,
        })
    }

    pub async fn start(&self, settings_json: Option<&str>) -> anyhow::Result<PluginActor> {
        let config_json = merge_config_json(&self.default_config_json, settings_json);
        PluginActor::spawn_pre(
            Arc::clone(&self.wasm_engine),
            self.instance_pre.clone(),
            self.wasm_path.clone(),
            self.manifest.clone(),
            self.tools.clone(),
            self.policy.clone(),
            self.wasi.clone(),
            Arc::clone(&self.backend),
            config_json,
            self.max_memory_bytes,
            self.max_execution_ms,
        )
        .await
    }
}

fn merge_config_json(base: &str, overrides: Option<&str>) -> String {
    let Some(over) = overrides.map(str::trim).filter(|s| !s.is_empty() && *s != "{}") else {
        return base.to_string();
    };
    match (
        serde_json::from_str::<serde_json::Value>(base),
        serde_json::from_str::<serde_json::Value>(over),
    ) {
        (Ok(serde_json::Value::Object(mut a)), Ok(serde_json::Value::Object(b))) => {
            for (k, v) in b {
                a.insert(k, v);
            }
            serde_json::Value::Object(a).to_string()
        }
        (_, Ok(v)) => v.to_string(),
        _ => over.to_string(),
    }
}

pub struct PluginActor {
    pub plugin_id: String,
    pub wasm_path: PathBuf,
    pub manifest: Manifest,
    pub tools: Vec<ExposedTool>,
    pub policy: PolicyEngine,
    cmd_tx: mpsc::UnboundedSender<ActorCommand>,
    event_tx: mpsc::UnboundedSender<HostEvent>,
    task: JoinHandle<()>,
}

impl PluginActor {
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn(
        wasm_engine: Arc<WasmEngine>,
        wasm_path: &Path,
        pinned_id: Option<&str>,
        policy: PolicyEngine,
        wasi: WasiSpec,
        backend: Arc<dyn HostBackend>,
        config_json: String,
        max_memory_bytes: usize,
        max_execution_ms: u64,
    ) -> anyhow::Result<Self> {
        let prepared = PreparedPlugin::prepare(
            wasm_engine,
            wasm_path,
            pinned_id,
            policy,
            wasi,
            backend,
            config_json,
            max_memory_bytes,
            max_execution_ms,
        )
        .await?;
        prepared.start(None).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn spawn_pre(
        wasm_engine: Arc<WasmEngine>,
        instance_pre: MeshPluginPre<PluginState>,
        wasm_path: PathBuf,
        manifest: Manifest,
        tools: Vec<ExposedTool>,
        policy: PolicyEngine,
        wasi: WasiSpec,
        backend: Arc<dyn HostBackend>,
        config_json: String,
        max_memory_bytes: usize,
        max_execution_ms: u64,
    ) -> anyhow::Result<Self> {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let (event_tx, mut event_rx) = mpsc::unbounded_channel();

        let state = PluginState::with_runtime(
            manifest.id.clone(),
            policy.clone(),
            backend,
            wasi.build(true)?,
            PluginResourceLimiter {
                max_memory_bytes,
                max_table_elements: 65536,
            },
            wasi.env.clone(),
            Some(event_tx.clone()),
        );

        let mut store = Store::new(&wasm_engine.engine, state);
        store.limiter(|s| &mut s.limiter);
        configure_store_epochs(&mut store);

        let bindings = instance_pre
            .instantiate_async(&mut store)
            .await
            .map_err(|e| anyhow::anyhow!("instantiate failed for {}: {e:#}", wasm_path.display()))?;

        {
            let b = &bindings;
            let cfg = config_json.clone();
            run_with_deadline(&mut store, None, max_execution_ms, |s| async move {
                b.mesh_llm_plugin_lifecycle().call_init(s, &cfg).await
            })
            .await
            .map_err(|e| anyhow::anyhow!("lifecycle::init failed for {}: {e:?}", manifest.id))?;
        }

        let plugin_id = manifest.id.clone();
        let actor_id = plugin_id.clone();
        let actor_policy = policy.clone();

        let task = tokio::spawn(async move {
            let _keep_engine = wasm_engine;
            loop {
                tokio::select! {
                    biased;
                    cmd = cmd_rx.recv() => {
                        let Some(cmd) = cmd else { break };
                        match cmd {
                            ActorCommand::InvokeTool { tool_name, arguments_json, deadline_unix_ms, reply } => {
                                let b = &bindings;
                                let res = run_with_deadline(
                                    &mut store,
                                    deadline_unix_ms,
                                    max_execution_ms,
                                    |s| async move {
                                        b.mesh_llm_plugin_mcp_provider()
                                            .call_invoke_tool(s, &tool_name, &arguments_json)
                                            .await
                                    },
                                ).await;
                                let _ = reply.send(res);
                            }
                            ActorCommand::Health { reply } => {
                                let b = &bindings;
                                let res = run_with_deadline(
                                    &mut store,
                                    None,
                                    max_execution_ms.min(5_000),
                                    |s| async move {
                                        b.mesh_llm_plugin_lifecycle().call_health(s).await
                                    },
                                ).await;
                                let _ = reply.send(res);
                            }
                            ActorCommand::OpenStream { req, reply } => {
                                if !actor_policy.mesh.allow || !actor_policy.mesh.allow_streams {
                                    let _ = reply.send(Err(PluginError::PermissionDenied(
                                        "mesh:streams is not allowed".into(),
                                    )));
                                    continue;
                                }
                                let b = &bindings;
                                let res = run_with_deadline(
                                    &mut store,
                                    None,
                                    max_execution_ms,
                                    |s| async move {
                                        b.mesh_llm_plugin_event_handler()
                                            .call_on_open_stream(s, &req)
                                            .await
                                    },
                                ).await;
                                let _ = reply.send(res);
                            }
                            ActorCommand::Shutdown { reply } => {
                                let b = &bindings;
                                let _ = run_with_deadline(
                                    &mut store,
                                    None,
                                    max_execution_ms.min(5_000),
                                    |s| async move {
                                        Ok(Ok(b.mesh_llm_plugin_lifecycle().call_shutdown(s).await?))
                                    },
                                ).await;
                                let _ = reply.send(());
                                break;
                            }
                        }
                    }
                    ev = event_rx.recv() => {
                        let Some(ev) = ev else { continue };
                        if !event_allowed(&actor_policy, &ev) {
                            continue;
                        }
                        store.data_mut().reap_event(&ev);
                        let b = &bindings;
                        let res = run_with_deadline(
                            &mut store,
                            None,
                            max_execution_ms,
                            |s| async move {
                                Ok(Ok(b
                                    .mesh_llm_plugin_event_handler()
                                    .call_on_event(s, &ev)
                                    .await?))
                            },
                        ).await;
                        if let Err(err) = res {
                            crate::wh_info!("{actor_id}: on_event failed: {err:?}");
                        }
                    }
                }
            }
            drop(store);
        });

        Ok(Self {
            plugin_id,
            wasm_path: wasm_path.to_path_buf(),
            manifest,
            tools,
            policy,
            cmd_tx,
            event_tx,
            task,
        })
    }

    pub async fn invoke_tool(
        &self,
        tool_name: String,
        arguments_json: String,
        deadline_unix_ms: Option<u64>,
    ) -> Result<String, PluginError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(ActorCommand::InvokeTool {
                tool_name,
                arguments_json,
                deadline_unix_ms,
                reply,
            })
            .map_err(|_| PluginError::Internal("plugin actor stopped".into()))?;
        rx.await
            .map_err(|_| PluginError::Internal("plugin actor dropped reply".into()))?
    }

    pub async fn health(&self) -> Result<String, PluginError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(ActorCommand::Health { reply })
            .map_err(|_| PluginError::Internal("plugin actor stopped".into()))?;
        rx.await
            .map_err(|_| PluginError::Internal("plugin actor dropped reply".into()))?
    }

    pub async fn on_open_stream(
        &self,
        req: IncomingStreamRequest,
    ) -> Result<StreamAction, PluginError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(ActorCommand::OpenStream { req, reply })
            .map_err(|_| PluginError::Internal("plugin actor stopped".into()))?;
        rx.await
            .map_err(|_| PluginError::Internal("plugin actor dropped reply".into()))?
    }

    pub fn push_event(&self, event: HostEvent) -> Result<(), PluginError> {
        self.event_tx
            .send(event)
            .map_err(|_| PluginError::Internal("plugin actor stopped".into()))
    }

    pub async fn shutdown(&self) {
        let (reply, rx) = oneshot::channel();
        if self.cmd_tx.send(ActorCommand::Shutdown { reply }).is_ok() {
            let _ = rx.await;
        }
    }
}

impl Drop for PluginActor {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn event_allowed(policy: &PolicyEngine, event: &HostEvent) -> bool {
    match event {
        HostEvent::MeshEvent(ev) => {
            if !policy.mesh.allow {
                return false;
            }
            match ev.kind {
                MeshEventKind::PeerUp => policy.mesh.allow_peer_up,
                MeshEventKind::PeerDown => policy.mesh.allow_peer_down,
            }
        }
        HostEvent::ChannelMessage(msg) => {
            policy.mesh.allow && policy.mesh.channels.contains(&msg.channel)
        }
        HostEvent::ProcessExited(_)
        | HostEvent::TransferCompleted(_)
        | HostEvent::TimerFired(_) => true,
    }
}
