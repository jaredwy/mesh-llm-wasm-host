pub mod actor;
pub mod config;
pub mod engine;
pub mod host;
pub mod managed;
pub mod mesh_streams;
pub mod network;
pub mod policy;
pub mod process;
pub mod runtime;
pub mod timers;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::RwLock;
use wasmtime::component::{Component, Linker};
use wasmtime::Store;

use crate::config::WasmPluginConfig;
use crate::engine::WasmEngine;
use crate::host::{build_linker, MeshPlugin, PluginState};
use crate::managed::{ManagedPlugin, StateFactory};
use crate::policy::verify_required_permissions;
use crate::runtime::{configure_store_epochs, run_with_deadline};

pub mod hot_reload;

pub struct WasmHostManager {
    wasm_engine: WasmEngine,
    linker: Linker<PluginState>,
    plugins: RwLock<HashMap<String, Arc<ManagedPlugin>>>,
}

impl WasmHostManager {
    pub fn new() -> anyhow::Result<Self> {
        let wasm_engine = WasmEngine::new(Duration::from_millis(50))?;
        let linker = build_linker(&wasm_engine.engine)?;

        Ok(Self {
            wasm_engine,
            linker,
            plugins: RwLock::new(HashMap::new()),
        })
    }

    pub async fn register_plugin(
        &self,
        cfg: WasmPluginConfig,
        state_factory: Arc<dyn StateFactory>,
    ) -> anyhow::Result<()> {
        let wasm_path = PathBuf::from(&cfg.path);
        let component = Component::from_file(&self.wasm_engine.engine, &wasm_path)?;

        let manifest = {
            let state = state_factory.create_state()?;
            let mut store = Store::new(&self.wasm_engine.engine, state);
            store.limiter(|s| &mut s.limiter);
            configure_store_epochs(&mut store);

            let instance =
                MeshPlugin::instantiate_async(&mut store, &component, &self.linker).await?;
            let inst_ref = &instance;
            run_with_deadline(&mut store, None, 2_000, |s| async move {
                Ok(Ok(inst_ref
                    .mesh_llm_plugin_lifecycle()
                    .call_get_manifest(s)
                    .await?))
            })
            .await
            .map_err(|e| anyhow::anyhow!("manifest inspection failed for '{}': {e:?}", cfg.id))?
        };

        let policy = cfg.build_policy()?;
        verify_required_permissions(&policy, &manifest.required_permissions)?;

        let managed = ManagedPlugin::new(
            self.wasm_engine.engine.clone(),
            &self.linker,
            &wasm_path,
            state_factory,
            cfg.plugin_config_json(),
            cfg.permissions.limits.max_execution_ms,
        )?;

        self.plugins
            .write()
            .await
            .insert(cfg.id.clone(), Arc::new(managed));

        Ok(())
    }

    pub async fn invoke_plugin_tool(
        &self,
        plugin_id: &str,
        tool_name: String,
        arguments_json: String,
        deadline_unix_ms: Option<u64>,
    ) -> Result<String, host::mesh_llm::plugin::types::PluginError> {
        let plugin = {
            let guard = self.plugins.read().await;
            guard.get(plugin_id).cloned()
        }
        .ok_or_else(|| {
            host::mesh_llm::plugin::types::PluginError::NotFound(format!(
                "wasm plugin '{plugin_id}' not loaded"
            ))
        })?;

        plugin
            .invoke_mcp_tool(tool_name, arguments_json, deadline_unix_ms)
            .await
    }
}
