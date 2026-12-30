use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::Mutex;

use crate::actor::PluginActor;
use crate::config::{PluginManifestFile, WasiSpec};
use crate::engine::WasmEngine;
use crate::host::{
    exports::mesh_llm::plugin::{lifecycle::Manifest, mcp_provider::ExposedTool},
    mesh_llm::plugin::types::PluginError,
    HostBackend,
};
use crate::policy::PolicyEngine;

/// Verbose logging is enabled with `WASM_HOST_DEBUG=1`. Logs go to stderr,
/// which mesh-llm passes through to its own console (plugin stdout is discarded).
pub fn debug_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var("WASM_HOST_DEBUG")
            .map(|v| !v.is_empty() && v != "0" && !v.eq_ignore_ascii_case("false"))
            .unwrap_or(false)
    })
}

#[macro_export]
macro_rules! wh_debug {
    ($($arg:tt)*) => {
        if $crate::hot_reload::debug_enabled() {
            eprintln!("[wasm-host][debug] {}", format_args!($($arg)*));
        }
    };
}

#[macro_export]
macro_rules! wh_info {
    ($($arg:tt)*) => {
        eprintln!("[wasm-host] {}", format_args!($($arg)*))
    };
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct ToolSummary {
    pub name: String,
    pub description: String,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct PluginSummary {
    pub id: String,
    pub version: String,
    pub path: String,
    pub required_permissions: Vec<String>,
    pub tools: Vec<ToolSummary>,
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ScanReport {
    /// Plugins loaded or reloaded by this scan.
    pub loaded: Vec<String>,
    /// Plugins unloaded by this scan (file removed).
    pub unloaded: Vec<String>,
    /// Files that failed to load, with the error (retried on every scan).
    pub failed: Vec<(String, String)>,
}

/// Component + its `plugin.toml`; a change to either triggers a reload.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PluginFingerprint {
    wasm: FileFingerprint,
    manifest: Option<FileFingerprint>,
}

impl PluginFingerprint {
    fn from_wasm_path(path: &Path) -> std::io::Result<Self> {
        Ok(Self {
            wasm: FileFingerprint::from_path(path)?,
            manifest: FileFingerprint::from_path(&PluginManifestFile::path_for(path)).ok(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FileFingerprint {
    len: u64,
    modified_ns: u128,
}

impl FileFingerprint {
    fn from_path(path: &Path) -> std::io::Result<Self> {
        let meta = fs::metadata(path)?;
        let modified_ns = meta
            .modified()
            .unwrap_or(SystemTime::UNIX_EPOCH)
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        Ok(Self {
            len: meta.len(),
            modified_ns,
        })
    }
}

pub struct LivePluginHandle {
    pub plugin_id: String,
    pub wasm_path: PathBuf,
    pub manifest: Manifest,
    pub tools: Vec<ExposedTool>,
    pub actor: PluginActor,
}

impl LivePluginHandle {
    pub async fn invoke_tool(
        &self,
        tool_name: &str,
        arguments_json: String,
        deadline_unix_ms: Option<u64>,
    ) -> Result<String, PluginError> {
        let started = std::time::Instant::now();
        wh_debug!(
            "invoke {}::{} args={} deadline={:?}",
            self.plugin_id,
            tool_name,
            arguments_json,
            deadline_unix_ms
        );
        let result = self
            .actor
            .invoke_tool(tool_name.to_string(), arguments_json, deadline_unix_ms)
            .await;
        match &result {
            Ok(out) => wh_debug!(
                "invoke {}::{} ok in {:?} ({} bytes)",
                self.plugin_id,
                tool_name,
                started.elapsed(),
                out.len()
            ),
            Err(e) => wh_info!(
                "invoke {}::{} failed in {:?}: {e:?}",
                self.plugin_id,
                tool_name,
                started.elapsed()
            ),
        }
        result
    }

    pub fn summary(&self) -> PluginSummary {
        PluginSummary {
            id: self.plugin_id.clone(),
            version: self.manifest.version.clone(),
            path: self.wasm_path.display().to_string(),
            required_permissions: self.manifest.required_permissions.clone(),
            tools: self
                .tools
                .iter()
                .map(|t| ToolSummary {
                    name: t.name.clone(),
                    description: t.description.clone(),
                })
                .collect(),
        }
    }

    pub async fn shutdown(&self) {
        wh_debug!("shutting down {} ({})", self.plugin_id, self.wasm_path.display());
        self.actor.shutdown().await;
    }
}

/// Turns a plugin's `plugin.toml` into its effective policy.
/// `None` means the plugin shipped no manifest file.
pub type PolicyResolver = Arc<
    dyn Fn(&Path, Option<&PluginManifestFile>) -> anyhow::Result<PolicyEngine> + Send + Sync,
>;

pub struct PluginHotLoader {
    watch_dir: PathBuf,
    wasm_engine: Arc<WasmEngine>,
    backend: Arc<dyn HostBackend>,
    policy_resolver: PolicyResolver,
    max_memory_bytes: usize,
    max_execution_ms: u64,
    known_fingerprints: Mutex<HashMap<PathBuf, PluginFingerprint>>,
    active_plugins: Mutex<HashMap<String, Arc<LivePluginHandle>>>,
    /// Last error per path, so a persistent failure is logged once rather than every poll.
    last_errors: Mutex<HashMap<PathBuf, String>>,
}

impl PluginHotLoader {
    pub fn new(
        watch_dir: impl Into<PathBuf>,
        backend: Arc<dyn HostBackend>,
        policy_resolver: PolicyResolver,
        max_memory_bytes: usize,
        max_execution_ms: u64,
    ) -> Self {
        let wasm_engine = Arc::new(
            WasmEngine::new(Duration::from_millis(50)).expect("init wasmtime engine"),
        );
        Self {
            watch_dir: watch_dir.into(),
            wasm_engine,
            backend,
            policy_resolver,
            max_memory_bytes,
            max_execution_ms,
            known_fingerprints: Mutex::new(HashMap::new()),
            active_plugins: Mutex::new(HashMap::new()),
            last_errors: Mutex::new(HashMap::new()),
        }
    }

    fn discover_wasm_files(&self) -> anyhow::Result<Vec<PathBuf>> {
        if !self.watch_dir.exists() {
            wh_info!("plugins_dir {} does not exist; creating it", self.watch_dir.display());
            fs::create_dir_all(&self.watch_dir)?;
            return Ok(Vec::new());
        }

        let mut found = Vec::new();
        for entry in fs::read_dir(&self.watch_dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("wasm") {
                found.push(path);
            } else if path.is_dir() {
                let candidate = path.join("plugin.wasm");
                if candidate.is_file() {
                    found.push(candidate);
                } else {
                    wh_debug!("skipping {}: no plugin.wasm inside", path.display());
                }
            } else {
                wh_debug!("skipping {}: not a .wasm file", path.display());
            }
        }
        found.sort();
        wh_debug!("discovered {} wasm file(s) in {}: {:?}", found.len(), self.watch_dir.display(), found);
        Ok(found)
    }

    async fn load_and_init_plugin(&self, wasm_path: &Path) -> anyhow::Result<LivePluginHandle> {
        let file = PluginManifestFile::load_for(wasm_path)?;
        match &file {
            None => wh_info!(
                "{}: no {} found; plugin runs with all capabilities denied",
                wasm_path.display(),
                PluginManifestFile::path_for(wasm_path).display()
            ),
            Some(f) => {
                let ignored = f.ignored_keys();
                if !ignored.is_empty() {
                    wh_info!(
                        "{}: ignoring host-level key(s) {ignored:?}; set them in wasm-host.toml",
                        PluginManifestFile::path_for(wasm_path).display()
                    );
                }
                for w in f.unenforced_warnings() {
                    wh_info!("{}: {w}", PluginManifestFile::path_for(wasm_path).display());
                }
            }
        }
        let policy = (self.policy_resolver)(wasm_path, file.as_ref())?;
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
            .unwrap_or(self.max_memory_bytes);
        let max_execution_ms = file
            .as_ref()
            .and_then(|f| f.max_execution_ms)
            .unwrap_or(self.max_execution_ms);

        let actor = PluginActor::spawn(
            Arc::clone(&self.wasm_engine),
            wasm_path,
            file.as_ref().and_then(|f| f.id.as_deref()),
            policy,
            wasi,
            Arc::clone(&self.backend),
            config_json,
            max_memory_bytes,
            max_execution_ms,
        )
        .await?;

        Ok(LivePluginHandle {
            plugin_id: actor.plugin_id.clone(),
            wasm_path: actor.wasm_path.clone(),
            manifest: actor.manifest.clone(),
            tools: actor.tools.clone(),
            actor,
        })
    }

    /// Scan the plugins dir: load new files, reload changed ones, unload removed ones.
    /// Files that fail to load are not recorded, so they are retried on every scan.
    pub async fn scan_once(&self) -> anyhow::Result<ScanReport> {
        let paths = self.discover_wasm_files()?;
        let current_set: HashSet<PathBuf> = paths.iter().cloned().collect();

        let mut report = ScanReport::default();
        let mut fingerprints = self.known_fingerprints.lock().await;
        let mut active = self.active_plugins.lock().await;
        let mut last_errors = self.last_errors.lock().await;

        last_errors.retain(|p, _| current_set.contains(p));

        let removed_paths: Vec<PathBuf> = fingerprints
            .keys()
            .filter(|p| !current_set.contains(*p))
            .cloned()
            .collect();

        for path in removed_paths {
            fingerprints.remove(&path);
            if let Some((id, handle)) = active.drain_filter_by_path(&path) {
                wh_info!("unloading {id}: {} was removed", path.display());
                handle.shutdown().await;
                report.unloaded.push(id);
            }
        }

        for path in paths {
            let fp = match PluginFingerprint::from_wasm_path(&path) {
                Ok(fp) => fp,
                Err(e) => {
                    wh_debug!("cannot stat {}: {e}", path.display());
                    continue;
                }
            };
            let reloading = match fingerprints.get(&path) {
                Some(known) if *known == fp => continue,
                Some(known) => {
                    wh_info!(
                        "{} changed ({}); reloading",
                        path.display(),
                        match (known.wasm != fp.wasm, known.manifest != fp.manifest) {
                            (true, true) => "component and plugin.toml",
                            (true, false) => "component",
                            _ => "plugin.toml",
                        }
                    );
                    true
                }
                None => {
                    wh_debug!("loading new file {}", path.display());
                    false
                }
            };

            let started = std::time::Instant::now();
            match self.load_and_init_plugin(&path).await {
                Ok(handle) => {
                    let id = handle.plugin_id.clone();
                    // Drop any previous instance from this path (its id may have changed).
                    if let Some((old_id, old)) = active.drain_filter_by_path(&path) {
                        old.shutdown().await;
                        if old_id != id {
                            wh_info!("{} changed plugin id {old_id} -> {id}", path.display());
                        }
                    }
                    if let Some(prev) = active.get(&id) {
                        wh_info!(
                            "plugin id {id} from {} replaces the one loaded from {}",
                            path.display(),
                            prev.wasm_path.display()
                        );
                    }
                    wh_info!(
                        "{} {id} v{} from {} in {:?} ({} tool(s))",
                        if reloading { "reloaded" } else { "loaded" },
                        handle.manifest.version,
                        path.display(),
                        started.elapsed(),
                        handle.tools.len()
                    );
                    active.insert(id.clone(), Arc::new(handle));
                    fingerprints.insert(path.clone(), fp);
                    last_errors.remove(&path);
                    report.loaded.push(id);
                }
                Err(err) => {
                    let msg = format!("{err:#}");
                    if last_errors.get(&path) != Some(&msg) {
                        wh_info!(
                            "failed loading {} (will retry each scan): {msg}",
                            path.display()
                        );
                    } else {
                        wh_debug!("still failing {}: {msg}", path.display());
                    }
                    last_errors.insert(path.clone(), msg.clone());
                    report.failed.push((path.display().to_string(), msg));
                }
            }
        }

        if !report.loaded.is_empty() || !report.unloaded.is_empty() {
            wh_debug!("scan result: {report:?}; active = {:?}", active.keys().collect::<Vec<_>>());
        }
        Ok(report)
    }

    /// All currently loaded plugins, sorted by id.
    pub async fn list_plugins(&self) -> Vec<PluginSummary> {
        let active = self.active_plugins.lock().await;
        let mut out: Vec<_> = active.values().map(|h| h.summary()).collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    pub async fn watch_loop(self: Arc<Self>, poll_interval: Duration) {
        let mut ticker = tokio::time::interval(poll_interval);
        loop {
            ticker.tick().await;
            if let Err(err) = self.scan_once().await {
                wh_info!("scan error: {err:#}");
            }
        }
    }

    pub async fn invoke_tool(
        &self,
        plugin_id: &str,
        tool_name: String,
        arguments_json: String,
        deadline_unix_ms: Option<u64>,
    ) -> Result<String, PluginError> {
        let handle = {
            let active = self.active_plugins.lock().await;
            active
                .get(plugin_id)
                .cloned()
                .ok_or_else(|| {
                    let loaded: Vec<_> = active.keys().cloned().collect();
                    wh_info!("invoke for unknown plugin '{plugin_id}'; loaded: {loaded:?}");
                    PluginError::NotFound(format!(
                        "plugin '{plugin_id}' not loaded (loaded: {loaded:?})"
                    ))
                })?
        };
        handle
            .invoke_tool(&tool_name, arguments_json, deadline_unix_ms)
            .await
    }
}

trait ActiveMapExt {
    fn drain_filter_by_path(&mut self, path: &Path) -> Option<(String, Arc<LivePluginHandle>)>;
}

impl ActiveMapExt for HashMap<String, Arc<LivePluginHandle>> {
    fn drain_filter_by_path(&mut self, path: &Path) -> Option<(String, Arc<LivePluginHandle>)> {
        let key = self
            .iter()
            .find(|(_, h)| h.wasm_path == path)
            .map(|(k, _)| k.clone())?;
        self.remove(&key).map(|h| (key, h))
    }
}
