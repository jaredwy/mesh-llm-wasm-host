use std::sync::Arc;
use tokio::sync::Mutex;
use wasmtime::component::{Component, Linker};
use wasmtime::{Engine, Store};

use crate::host::{mesh_llm::plugin::types::PluginError, MeshPlugin, MeshPluginPre, PluginState};
use crate::runtime::{configure_store_epochs, run_with_deadline};

pub trait StateFactory: Send + Sync {
    fn create_state(&self) -> anyhow::Result<PluginState>;
}

struct ActiveInstance {
    store: Store<PluginState>,
    bindings: MeshPlugin,
}

pub struct ManagedPlugin {
    engine: Engine,
    instance_pre: MeshPluginPre<PluginState>,
    state_factory: Arc<dyn StateFactory>,
    plugin_config_json: String,
    max_execution_ms: u64,
    active: Mutex<Option<ActiveInstance>>,
}

impl ManagedPlugin {
    pub fn new(
        engine: Engine,
        linker: &Linker<PluginState>,
        wasm_path: &std::path::Path,
        state_factory: Arc<dyn StateFactory>,
        plugin_config_json: String,
        max_execution_ms: u64,
    ) -> anyhow::Result<Self> {
        let component = Component::from_file(&engine, wasm_path)?;
        let instance_pre = MeshPluginPre::new(linker.instantiate_pre(&component)?)?;

        Ok(Self {
            engine,
            instance_pre,
            state_factory,
            plugin_config_json,
            max_execution_ms,
            active: Mutex::new(None),
        })
    }

    async fn spawn_fresh(&self) -> Result<ActiveInstance, PluginError> {
        let state = self
            .state_factory
            .create_state()
            .map_err(|e| PluginError::Internal(format!("state init failed: {e}")))?;

        let mut store = Store::new(&self.engine, state);
        store.limiter(|s| &mut s.limiter);
        configure_store_epochs(&mut store);

        let bindings = self
            .instance_pre
            .instantiate_async(&mut store)
            .await
            .map_err(|e| PluginError::Internal(format!("instantiate failed: {e}")))?;

        let cfg = self.plugin_config_json.clone();
        let bindings_for_init = &bindings;

        run_with_deadline(&mut store, None, self.max_execution_ms, |s| async move {
            bindings_for_init
                .mesh_llm_plugin_lifecycle()
                .call_init(s, &cfg)
                .await
        })
        .await?;

        Ok(ActiveInstance { store, bindings })
    }

    pub async fn invoke_mcp_tool(
        &self,
        tool_name: String,
        arguments_json: String,
        deadline_unix_ms: Option<u64>,
    ) -> Result<String, PluginError> {
        let mut guard = self.active.lock().await;

        if guard.is_none() {
            *guard = Some(self.spawn_fresh().await?);
        }

        let mut instance = guard.take().expect("just initialized");

        let call_result = {
            let bindings = &instance.bindings;
            run_with_deadline(
                &mut instance.store,
                deadline_unix_ms,
                self.max_execution_ms,
                |s| async move {
                    bindings
                        .mesh_llm_plugin_mcp_provider()
                        .call_invoke_tool(s, &tool_name, &arguments_json)
                        .await
                },
            )
            .await
        };

        match call_result {
            Ok(output) => {
                *guard = Some(instance);
                Ok(output)
            }
            Err(
                err @ (PluginError::InvalidArgument(_)
                | PluginError::NotFound(_)
                | PluginError::PermissionDenied(_)
                | PluginError::RateLimited(_)),
            ) => {
                *guard = Some(instance);
                Err(err)
            }
            Err(fatal @ (PluginError::Timeout | PluginError::Internal(_))) => {
                drop(instance);
                Err(fatal)
            }
        }
    }
}
