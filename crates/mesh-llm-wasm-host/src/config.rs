use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use globset::{Glob, GlobSet, GlobSetBuilder};
use serde::Deserialize;

use crate::network::{HostAllowlist, HttpPolicy, WebSocketPolicy};
use crate::policy::{
    FsPolicy, MeshPolicy, PolicyEngine, ProcessExecutablePolicy, ProcessPolicy, TimerPolicy,
};

#[derive(Clone, Debug, Deserialize)]
pub struct WasmPluginConfig {
    pub id: String,
    pub path: String,
    pub sha256: Option<String>,
    #[serde(default)]
    pub config: serde_json::Value,
    #[serde(default)]
    pub permissions: PluginPermissionsConfig,
}

/// Per-plugin manifest, shipped next to the component:
/// `<dir>/plugin.wasm` -> `<dir>/plugin.toml`, `<name>.wasm` -> `<name>.toml`.
///
/// Declares everything this plugin is granted. A plugin without one runs with
/// every capability denied. Editing it hot-reloads the plugin.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PluginManifestFile {
    /// Optional pin: if set, must equal the id the component reports.
    pub id: Option<String>,
    /// Per-plugin Wasm linear-memory cap; defaults to the host's value.
    pub max_memory_bytes: Option<usize>,
    /// Per-invocation execution budget; defaults to the host's value.
    pub max_execution_ms: Option<u64>,

    #[serde(default)]
    pub config: serde_json::Value,
    #[serde(default)]
    pub http: HttpPermissionsConfig,
    #[serde(default)]
    pub websocket: WebSocketPermissionsConfig,
    #[serde(default)]
    pub fs: FsPermissionsConfig,
    #[serde(default)]
    pub env: EnvPermissionsConfig,
    #[serde(default)]
    pub runtime: RuntimeConfig,
    #[serde(default)]
    pub mcp: McpPermissionsConfig,
    #[serde(default)]
    pub inference: InferencePermissionsConfig,
    #[serde(default)]
    pub status: StatusPermissionsConfig,
    #[serde(default)]
    pub process: ProcessPermissionsConfig,
    #[serde(default)]
    pub timers: TimerPermissionsConfig,
    #[serde(default)]
    pub mesh: MeshPermissionsConfig,

    // Host-level keys. Accepted so a combined config can be dropped in as-is,
    // but they have no per-plugin meaning and are ignored (see `ignored_keys`).
    plugins_dir: Option<toml::Value>,
    poll_interval_secs: Option<toml::Value>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FsPermissionsConfig {
    /// Host directories exposed read-only, at the same path inside the guest.
    pub read_paths: Vec<String>,
    /// Host directories exposed read-write, at the same path inside the guest.
    pub write_paths: Vec<String>,
    /// Create missing `write_paths` directories at load time before canonicalising.
    pub create_if_missing: bool,
    /// WASI cannot separate delete from write: `write_paths` always allow
    /// deletion. `false` here is logged as unenforceable, not silently ignored.
    pub allow_delete: bool,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EnvPermissionsConfig {
    /// Host env vars copied into the guest environment (if set on the host).
    pub allowed_vars: Vec<String>,
}

/// WASI clocks and random are always linked; these are declarations only.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RuntimeConfig {
    pub clock: bool,
    pub random: bool,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            clock: true,
            random: true,
        }
    }
}

/// Permissioned host binaries exposed through `mesh-llm:plugin/process`.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ProcessPermissionsConfig {
    pub enabled: bool,
    pub max_concurrent_total: usize,
    pub executables: HashMap<String, ProcessExecutableConfig>,
}

impl Default for ProcessPermissionsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_concurrent_total: 4,
            executables: HashMap::new(),
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessExecutableConfig {
    /// Absolute path or bare binary name resolved via host `PATH` at load time.
    pub path: String,
    #[serde(default = "default_proc_concurrency")]
    pub max_concurrency: usize,
    #[serde(default = "default_proc_timeout_ms")]
    pub max_timeout_ms: u64,
    #[serde(default = "default_proc_output_bytes")]
    pub max_output_bytes: usize,
    #[serde(default = "default_proc_stdin_bytes")]
    pub max_stdin_bytes: usize,
    #[serde(default)]
    pub allowed_env: Vec<String>,
}

fn default_proc_concurrency() -> usize {
    1
}
fn default_proc_timeout_ms() -> u64 {
    3_600_000
}
fn default_proc_output_bytes() -> usize {
    1_048_576
}
fn default_proc_stdin_bytes() -> usize {
    262_144
}

fn resolve_executable(raw: &str) -> anyhow::Result<PathBuf> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        anyhow::bail!("process executable path must not be empty");
    }
    let path = Path::new(trimmed);
    if path.is_absolute() {
        let canon = std::fs::canonicalize(path)
            .map_err(|e| anyhow::anyhow!("executable '{trimmed}' not accessible: {e}"))?;
        if !canon.is_file() {
            anyhow::bail!("executable '{trimmed}' is not a regular file");
        }
        return Ok(canon);
    }
    if trimmed.contains(std::path::MAIN_SEPARATOR) || trimmed.contains('/') {
        anyhow::bail!("executable '{trimmed}' must be an absolute path or a bare command name");
    }
    let path_var = std::env::var_os("PATH")
        .ok_or_else(|| anyhow::anyhow!("cannot resolve '{trimmed}': PATH is not set"))?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(trimmed);
        if candidate.is_file() {
            return std::fs::canonicalize(&candidate).map_err(|e| {
                anyhow::anyhow!("executable '{}' not accessible: {e}", candidate.display())
            });
        }
    }
    anyhow::bail!("executable '{trimmed}' not found on PATH")
}

impl ProcessPermissionsConfig {
    pub fn to_policy(&self) -> anyhow::Result<ProcessPolicy> {
        if !self.enabled || self.executables.is_empty() || self.max_concurrent_total == 0 {
            return Ok(ProcessPolicy::deny());
        }
        let mut executables = HashMap::with_capacity(self.executables.len());
        for (name, cfg) in &self.executables {
            if name.is_empty()
                || !name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
            {
                anyhow::bail!("invalid logical executable name '{name}'");
            }
            if cfg.max_concurrency == 0 {
                anyhow::bail!("[process.executables.{name}] max_concurrency must be >= 1");
            }
            let path = resolve_executable(&cfg.path)?;
            executables.insert(
                name.clone(),
                ProcessExecutablePolicy {
                    path,
                    max_concurrency: cfg.max_concurrency,
                    max_timeout_ms: cfg.max_timeout_ms,
                    max_output_bytes: cfg.max_output_bytes,
                    max_stdin_bytes: cfg.max_stdin_bytes,
                    allowed_env: cfg.allowed_env.iter().cloned().collect(),
                },
            );
        }
        Ok(ProcessPolicy {
            allow: true,
            executables,
            max_concurrent_total: self.max_concurrent_total,
        })
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TimerPermissionsConfig {
    pub enabled: bool,
    pub max_timers: usize,
    pub min_interval_ms: u64,
}

impl Default for TimerPermissionsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_timers: 16,
            min_interval_ms: 100,
        }
    }
}

impl TimerPermissionsConfig {
    pub fn to_policy(&self) -> TimerPolicy {
        if !self.enabled || self.max_timers == 0 {
            return TimerPolicy::deny();
        }
        TimerPolicy {
            allow: true,
            max_timers: self.max_timers,
            min_interval_ms: self.min_interval_ms.max(10),
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MeshPermissionsConfig {
    pub enabled: bool,
    pub channels: Vec<String>,
    /// Allowed events: `"peer_up"`, `"peer_down"`.
    pub events: Vec<String>,
    pub allow_streams: bool,
    pub max_stream_bytes: u64,
    pub max_concurrent_transfers: usize,
}

impl Default for MeshPermissionsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            channels: Vec::new(),
            events: Vec::new(),
            allow_streams: false,
            max_stream_bytes: 4 * 1024 * 1024 * 1024,
            max_concurrent_transfers: 8,
        }
    }
}

impl MeshPermissionsConfig {
    pub fn to_policy(&self) -> anyhow::Result<MeshPolicy> {
        if !self.enabled {
            return Ok(MeshPolicy::deny());
        }
        let mut channels = HashSet::with_capacity(self.channels.len());
        for ch in &self.channels {
            let trimmed = ch.trim();
            if trimmed.is_empty() {
                anyhow::bail!("[mesh] channel name must not be empty");
            }
            channels.insert(trimmed.to_string());
        }
        let mut allow_peer_up = false;
        let mut allow_peer_down = false;
        for ev in &self.events {
            match ev.as_str() {
                "peer_up" => allow_peer_up = true,
                "peer_down" => allow_peer_down = true,
                other => anyhow::bail!("[mesh] unknown event '{other}' (expected peer_up or peer_down)"),
            }
        }
        Ok(MeshPolicy {
            allow: true,
            channels,
            allow_peer_up,
            allow_peer_down,
            allow_streams: self.allow_streams && self.max_concurrent_transfers > 0,
            max_stream_bytes: self.max_stream_bytes,
            max_concurrent_transfers: self.max_concurrent_transfers,
        })
    }
}

/// Filesystem/env grants resolved at load time; turned into a fresh `WasiCtx`
/// for every store.
#[derive(Clone, Debug, Default)]
pub struct WasiSpec {
    pub read_paths: Vec<PathBuf>,
    pub write_paths: Vec<PathBuf>,
    /// Additional guest alias paths (e.g. `/tmp/...` when canonical host path is `/private/tmp/...`).
    pub read_aliases: Vec<(PathBuf, String)>,
    pub write_aliases: Vec<(PathBuf, String)>,
    pub env: Vec<(String, String)>,
}

impl WasiSpec {
    pub fn fs_policy(&self) -> FsPolicy {
        FsPolicy {
            read_paths: self.read_paths.clone(),
            write_paths: self.write_paths.clone(),
        }
    }

    pub fn build(&self, inherit_stdio: bool) -> anyhow::Result<wasmtime_wasi::WasiCtx> {
        use wasmtime_wasi::{FsPerms, WasiCtxBuilder};
        let mut b = WasiCtxBuilder::new();
        if inherit_stdio {
            b.inherit_stdio();
        }
        for p in &self.read_paths {
            b.preopened_dir(p, p.to_string_lossy(), FsPerms::ReadOnly)
                .map_err(|e| anyhow::anyhow!("cannot expose {} read-only: {e}", p.display()))?;
        }
        for (host, guest) in &self.read_aliases {
            b.preopened_dir(host, guest, FsPerms::ReadOnly)
                .map_err(|e| anyhow::anyhow!("cannot expose {guest} read-only: {e}"))?;
        }
        for p in &self.write_paths {
            b.preopened_dir(p, p.to_string_lossy(), FsPerms::ReadWrite)
                .map_err(|e| anyhow::anyhow!("cannot expose {} read-write: {e}", p.display()))?;
        }
        for (host, guest) in &self.write_aliases {
            b.preopened_dir(host, guest, FsPerms::ReadWrite)
                .map_err(|e| anyhow::anyhow!("cannot expose {guest} read-write: {e}"))?;
        }
        for (k, v) in &self.env {
            b.env(k, v);
        }
        Ok(b.build())
    }
}

impl PluginManifestFile {
    pub fn path_for(wasm_path: &Path) -> PathBuf {
        wasm_path.with_extension("toml")
    }

    /// `Ok(None)` if there is no manifest file for this component.
    pub fn load_for(wasm_path: &Path) -> anyhow::Result<Option<Self>> {
        let path = Self::path_for(wasm_path);
        let raw = match std::fs::read_to_string(&path) {
            Ok(raw) => raw,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(anyhow::anyhow!("failed to read {}: {e}", path.display())),
        };
        let cfg: Self = toml::from_str(&raw)
            .map_err(|e| anyhow::anyhow!("failed to parse {}: {e}", path.display()))?;
        Ok(Some(cfg))
    }

    pub fn config_json(&self) -> String {
        if self.config.is_null() {
            "{}".to_string()
        } else {
            self.config.to_string()
        }
    }

    /// Host-level keys present in this file (ignored).
    pub fn ignored_keys(&self) -> Vec<&'static str> {
        [
            ("plugins_dir", self.plugins_dir.is_some()),
            ("poll_interval_secs", self.poll_interval_secs.is_some()),
        ]
        .into_iter()
        .filter_map(|(k, present)| present.then_some(k))
        .collect()
    }

    /// Declarations that cannot be enforced by the runtime, for logging.
    pub fn unenforced_warnings(&self) -> Vec<String> {
        let mut w = Vec::new();
        if !self.fs.write_paths.is_empty() && !self.fs.allow_delete {
            w.push("[fs] allow_delete = false cannot be enforced: write_paths permit deletion".into());
        }
        if !self.runtime.clock || !self.runtime.random {
            w.push("[runtime] clock/random cannot be disabled; they are always available".into());
        }
        w
    }

    pub fn build_policy(&self) -> anyhow::Result<PolicyEngine> {
        let wasi = self.wasi_spec()?;
        let mut policy = PluginPermissionsConfig {
            mcp: self.mcp.clone(),
            inference: self.inference.clone(),
            status: self.status.clone(),
            http: self.http.clone(),
            websocket: self.websocket.clone(),
            process: self.process.clone(),
            timers: self.timers.clone(),
            mesh: self.mesh.clone(),
            wasi: WasiPermissionsConfig::default(),
            limits: LimitsConfig::default(),
        }
        .build_policy()?;
        policy.fs = wasi.fs_policy();
        Ok(policy)
    }

    /// Resolve `[fs]` and `[env]`. Paths must be absolute (and exist, unless
    /// `create_if_missing = true` for `write_paths`).
    pub fn wasi_spec(&self) -> anyhow::Result<WasiSpec> {
        let canon = |p: &String, create: bool| -> anyhow::Result<PathBuf> {
            let path = Path::new(p);
            if !path.is_absolute() {
                anyhow::bail!("[fs] path '{p}' must be absolute");
            }
            if create && !path.exists() {
                std::fs::create_dir_all(path)
                    .map_err(|e| anyhow::anyhow!("[fs] failed to create '{p}': {e}"))?;
            }
            std::fs::canonicalize(path)
                .map_err(|e| anyhow::anyhow!("[fs] path '{p}' is not accessible: {e}"))
        };
        let env = self
            .env
            .allowed_vars
            .iter()
            .filter_map(|k| std::env::var(k).ok().map(|v| (k.clone(), v)))
            .collect();
        let mut read_paths = Vec::with_capacity(self.fs.read_paths.len());
        let mut read_aliases = Vec::new();
        for p in &self.fs.read_paths {
            let c = canon(p, false)?;
            if c.to_string_lossy() != p.as_str() {
                read_aliases.push((c.clone(), p.clone()));
            }
            read_paths.push(c);
        }
        let mut write_paths = Vec::with_capacity(self.fs.write_paths.len());
        let mut write_aliases = Vec::new();
        for p in &self.fs.write_paths {
            let c = canon(p, self.fs.create_if_missing)?;
            if c.to_string_lossy() != p.as_str() {
                write_aliases.push((c.clone(), p.clone()));
            }
            write_paths.push(c);
        }
        Ok(WasiSpec {
            read_paths,
            write_paths,
            read_aliases,
            write_aliases,
            env,
        })
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PluginPermissionsConfig {
    #[serde(default)]
    pub mcp: McpPermissionsConfig,
    #[serde(default)]
    pub inference: InferencePermissionsConfig,
    #[serde(default)]
    pub status: StatusPermissionsConfig,
    #[serde(default)]
    pub http: HttpPermissionsConfig,
    #[serde(default)]
    pub websocket: WebSocketPermissionsConfig,
    #[serde(default)]
    pub process: ProcessPermissionsConfig,
    #[serde(default)]
    pub timers: TimerPermissionsConfig,
    #[serde(default)]
    pub mesh: MeshPermissionsConfig,
    #[serde(default)]
    pub wasi: WasiPermissionsConfig,
    #[serde(default)]
    pub limits: LimitsConfig,
}

/// Outbound HTTP via `wasi:http`. Only granted to plugins whose manifest declares
/// `net:http`, and only to the listed hosts.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HttpPermissionsConfig {
    pub enabled: bool,
    /// `host`, `*.domain`, `host:port`, `host:*`. Empty = nothing allowed.
    pub allowed_hosts: Vec<String>,
    /// e.g. `["GET", "POST"]`. Empty = any method.
    pub allowed_methods: Vec<String>,
    pub allow_insecure_http: bool,
    /// Permit hosts that resolve to loopback/private/link-local addresses.
    pub allow_private_ips: bool,
    pub max_response_bytes: usize,
    pub connect_timeout_ms: u64,
}

impl Default for HttpPermissionsConfig {
    fn default() -> Self {
        let d = HttpPolicy::deny();
        Self {
            enabled: false,
            allowed_hosts: Vec::new(),
            allowed_methods: Vec::new(),
            allow_insecure_http: false,
            allow_private_ips: false,
            max_response_bytes: d.max_response_bytes,
            connect_timeout_ms: d.connect_timeout_ms,
        }
    }
}

impl HttpPermissionsConfig {
    /// Fails closed: `enabled` with an empty allowlist grants nothing.
    pub fn to_policy(&self) -> anyhow::Result<HttpPolicy> {
        let allowed_hosts = HostAllowlist::parse(&self.allowed_hosts)?;
        Ok(HttpPolicy {
            allow: self.enabled && !allowed_hosts.is_empty(),
            allowed_hosts,
            allowed_methods: self
                .allowed_methods
                .iter()
                .map(|m| m.trim().to_ascii_uppercase())
                .collect(),
            allow_insecure_http: self.allow_insecure_http,
            allow_private_ips: self.allow_private_ips,
            max_response_bytes: self.max_response_bytes,
            connect_timeout_ms: self.connect_timeout_ms,
        })
    }
}

/// Outbound WebSockets via `mesh-llm:plugin/websocket`. Only granted to plugins
/// whose manifest declares `net:websocket`, and only to the listed hosts.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WebSocketPermissionsConfig {
    pub enabled: bool,
    pub allowed_hosts: Vec<String>,
    pub allow_insecure_ws: bool,
    pub allow_private_ips: bool,
    pub max_connections_per_plugin: usize,
    pub max_frame_bytes: usize,
    pub connect_timeout_ms: u64,
}

impl Default for WebSocketPermissionsConfig {
    fn default() -> Self {
        let d = WebSocketPolicy::deny();
        Self {
            enabled: false,
            allowed_hosts: Vec::new(),
            allow_insecure_ws: false,
            allow_private_ips: false,
            max_connections_per_plugin: 4,
            max_frame_bytes: d.max_frame_bytes,
            connect_timeout_ms: d.connect_timeout_ms,
        }
    }
}

impl WebSocketPermissionsConfig {
    /// Fails closed: `enabled` with an empty allowlist grants nothing.
    pub fn to_policy(&self) -> anyhow::Result<WebSocketPolicy> {
        let allowed_hosts = HostAllowlist::parse(&self.allowed_hosts)?;
        Ok(WebSocketPolicy {
            allow: self.enabled && !allowed_hosts.is_empty() && self.max_connections_per_plugin > 0,
            allowed_hosts,
            allow_insecure_ws: self.allow_insecure_ws,
            allow_private_ips: self.allow_private_ips,
            max_connections: self.max_connections_per_plugin,
            max_frame_bytes: self.max_frame_bytes,
            connect_timeout_ms: self.connect_timeout_ms,
        })
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct McpPermissionsConfig {
    #[serde(default)]
    pub allow_call: Vec<String>,
    #[serde(default)]
    pub allow_resources: Vec<String>,
    #[serde(default)]
    pub allow_expose: bool,
    pub expose_prefix: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct InferencePermissionsConfig {
    #[serde(default)]
    pub allow: bool,
    #[serde(default)]
    pub models: Vec<String>,
    pub max_tokens_per_call: Option<u32>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct StatusPermissionsConfig {
    #[serde(default)]
    pub allow_publish: bool,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct WasiPermissionsConfig {
    #[serde(default)]
    pub readonly_dirs: Vec<String>,
    #[serde(default)]
    pub readwrite_dirs: Vec<String>,
    #[serde(default)]
    pub env_vars: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct LimitsConfig {
    #[serde(default = "default_wasm_mem_mb")]
    pub max_memory_mb: usize,
    #[serde(default = "default_exec_ms")]
    pub max_execution_ms: u64,
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            max_memory_mb: default_wasm_mem_mb(),
            max_execution_ms: default_exec_ms(),
        }
    }
}

fn default_wasm_mem_mb() -> usize {
    64
}
fn default_exec_ms() -> u64 {
    10_000
}

fn build_globset(patterns: &[String]) -> anyhow::Result<GlobSet> {
    let mut builder = GlobSetBuilder::new();
    for pat in patterns {
        builder.add(Glob::new(pat)?);
    }
    Ok(builder.build()?)
}

impl WasmPluginConfig {
    pub fn plugin_config_json(&self) -> String {
        if self.config.is_null() {
            "{}".to_string()
        } else {
            self.config.to_string()
        }
    }

    pub fn build_policy(&self) -> anyhow::Result<PolicyEngine> {
        self.permissions.build_policy()
    }
}

impl PluginPermissionsConfig {
    pub fn build_policy(&self) -> anyhow::Result<PolicyEngine> {
        Ok(PolicyEngine {
            mcp_allow_call: build_globset(&self.mcp.allow_call)?,
            mcp_allow_resources: build_globset(&self.mcp.allow_resources)?,
            mcp_allow_expose: self.mcp.allow_expose,
            mcp_expose_prefix: self.mcp.expose_prefix.clone(),
            inference_allow: self.inference.allow,
            inference_models: build_globset(&self.inference.models)?,
            inference_max_tokens: self.inference.max_tokens_per_call,
            status_allow_publish: self.status.allow_publish,
            http: self.http.to_policy()?,
            websocket: self.websocket.to_policy()?,
            fs: FsPolicy::default(),
            process: self.process.to_policy()?,
            timers: self.timers.to_policy(),
            mesh: self.mesh.to_policy()?,
        })
    }
}
