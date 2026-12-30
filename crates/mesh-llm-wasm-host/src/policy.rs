use std::collections::{HashMap, HashSet};
use std::path::{Component, Path, PathBuf};

use globset::GlobSet;

use crate::host::mesh_llm::plugin::{inference::CompletionRequest, types::PluginError};
use crate::network::{HttpPolicy, WebSocketPolicy, PERM_HTTP, PERM_WEBSOCKET};

pub const PERM_TIMERS: &str = "timers";
pub const PERM_MESH_STREAMS: &str = "mesh:streams";
pub const PERM_PROCESS_PREFIX: &str = "process:";
pub const PERM_MESH_CHANNEL_PREFIX: &str = "mesh:channel:";

/// Canonical host filesystem boundaries shared by WASI preopens, `process::cwd`,
/// and `mesh-streams` file transfers.
#[derive(Clone, Debug, Default)]
pub struct FsPolicy {
    pub read_paths: Vec<PathBuf>,
    pub write_paths: Vec<PathBuf>,
}

impl FsPolicy {
    /// Verify `path` points to an existing file or directory inside `read_paths` or `write_paths`.
    pub fn check_read_path(&self, path: &Path) -> Result<PathBuf, PluginError> {
        if !path.is_absolute() {
            return Err(PluginError::InvalidArgument(format!(
                "path '{}' must be absolute",
                path.display()
            )));
        }
        let canon = std::fs::canonicalize(path)
            .map_err(|e| PluginError::NotFound(format!("path '{}': {e}", path.display())))?;
        if self.is_readable(&canon) {
            Ok(canon)
        } else {
            Err(PluginError::PermissionDenied(format!(
                "read access denied for '{}'",
                path.display()
            )))
        }
    }

    /// Verify `path` (which may not exist yet) resolves inside `write_paths`
    /// without parent-dir traversal or symlink escapes.
    pub fn check_write_path(&self, path: &Path) -> Result<PathBuf, PluginError> {
        if !path.is_absolute() {
            return Err(PluginError::InvalidArgument(format!(
                "path '{}' must be absolute",
                path.display()
            )));
        }
        for comp in path.components() {
            if matches!(comp, Component::ParentDir) {
                return Err(PluginError::InvalidArgument(format!(
                    "path '{}' must not contain '..'",
                    path.display()
                )));
            }
        }
        // Walk up to the deepest existing ancestor and canonicalise it, then re-join the tail.
        let mut tail = Vec::new();
        let mut cur = path;
        let resolved = loop {
            match std::fs::canonicalize(cur) {
                Ok(mut base) => {
                    for seg in tail.into_iter().rev() {
                        base.push(seg);
                    }
                    break base;
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    let name = cur.file_name().ok_or_else(|| {
                        PluginError::InvalidArgument(format!("invalid path '{}'", path.display()))
                    })?;
                    tail.push(name.to_os_string());
                    cur = cur.parent().ok_or_else(|| {
                        PluginError::InvalidArgument(format!("invalid path '{}'", path.display()))
                    })?;
                }
                Err(e) => {
                    return Err(PluginError::PermissionDenied(format!(
                        "write path '{}': {e}",
                        path.display()
                    )));
                }
            }
        };
        if self.write_paths.iter().any(|root| resolved.starts_with(root)) {
            Ok(resolved)
        } else {
            Err(PluginError::PermissionDenied(format!(
                "write access denied for '{}'",
                path.display()
            )))
        }
    }

    /// Verify `path` is an existing directory inside `read_paths` or `write_paths`.
    pub fn check_dir_path(&self, path: &Path) -> Result<PathBuf, PluginError> {
        let canon = self.check_read_path(path)?;
        if !canon.is_dir() {
            return Err(PluginError::InvalidArgument(format!(
                "cwd '{}' is not a directory",
                path.display()
            )));
        }
        Ok(canon)
    }

    fn is_readable(&self, canon: &Path) -> bool {
        self.read_paths.iter().any(|root| canon.starts_with(root))
            || self.write_paths.iter().any(|root| canon.starts_with(root))
    }
}

#[derive(Clone, Debug)]
pub struct ProcessExecutablePolicy {
    pub path: PathBuf,
    pub max_concurrency: usize,
    pub max_timeout_ms: u64,
    pub max_output_bytes: usize,
    pub max_stdin_bytes: usize,
    pub allowed_env: HashSet<String>,
}

#[derive(Clone, Debug)]
pub struct ProcessPolicy {
    pub allow: bool,
    pub executables: HashMap<String, ProcessExecutablePolicy>,
    pub max_concurrent_total: usize,
}

impl ProcessPolicy {
    pub fn deny() -> Self {
        Self {
            allow: false,
            executables: HashMap::new(),
            max_concurrent_total: 0,
        }
    }

    pub fn resolve(&self, name: &str) -> Result<&ProcessExecutablePolicy, PluginError> {
        if !self.allow {
            return Err(PluginError::PermissionDenied(
                "process execution is not granted to this plugin".into(),
            ));
        }
        self.executables.get(name).ok_or_else(|| {
            PluginError::PermissionDenied(format!("executable '{name}' is not in [process] allowlist"))
        })
    }
}

#[derive(Clone, Debug)]
pub struct TimerPolicy {
    pub allow: bool,
    pub max_timers: usize,
    pub min_interval_ms: u64,
}

impl TimerPolicy {
    pub fn deny() -> Self {
        Self {
            allow: false,
            max_timers: 0,
            min_interval_ms: 100,
        }
    }
}

#[derive(Clone, Debug)]
pub struct MeshPolicy {
    pub allow: bool,
    pub channels: HashSet<String>,
    pub allow_peer_up: bool,
    pub allow_peer_down: bool,
    pub allow_streams: bool,
    pub max_stream_bytes: u64,
    pub max_concurrent_transfers: usize,
}

impl MeshPolicy {
    pub fn deny() -> Self {
        Self {
            allow: false,
            channels: HashSet::new(),
            allow_peer_up: false,
            allow_peer_down: false,
            allow_streams: false,
            max_stream_bytes: 0,
            max_concurrent_transfers: 0,
        }
    }

    pub fn check_channel(&self, channel: &str) -> Result<(), PluginError> {
        if !self.allow || !self.channels.contains(channel) {
            return Err(PluginError::PermissionDenied(format!(
                "mesh channel '{channel}' is not granted to this plugin"
            )));
        }
        Ok(())
    }

    pub fn check_stream(&self, channel: &str, requested_max: u64) -> Result<u64, PluginError> {
        let cap = self.check_inbound_stream(requested_max)?;
        self.check_channel(channel)?;
        Ok(cap)
    }

    pub fn check_inbound_stream(&self, requested_max: u64) -> Result<u64, PluginError> {
        if !self.allow || !self.allow_streams {
            return Err(PluginError::PermissionDenied(
                "mesh:streams is not granted to this plugin".into(),
            ));
        }
        Ok(requested_max.min(self.max_stream_bytes))
    }
}

#[derive(Clone)]
pub struct PolicyEngine {
    pub mcp_allow_call: GlobSet,
    pub mcp_allow_resources: GlobSet,
    pub mcp_allow_expose: bool,
    pub mcp_expose_prefix: Option<String>,
    pub inference_allow: bool,
    pub inference_models: GlobSet,
    pub inference_max_tokens: Option<u32>,
    pub status_allow_publish: bool,
    pub http: HttpPolicy,
    pub websocket: WebSocketPolicy,
    pub fs: FsPolicy,
    pub process: ProcessPolicy,
    pub timers: TimerPolicy,
    pub mesh: MeshPolicy,
}

impl PolicyEngine {
    pub fn default_deny() -> Self {
        Self {
            mcp_allow_call: GlobSet::empty(),
            mcp_allow_resources: GlobSet::empty(),
            mcp_allow_expose: false,
            mcp_expose_prefix: None,
            inference_allow: false,
            inference_models: GlobSet::empty(),
            inference_max_tokens: None,
            status_allow_publish: false,
            http: HttpPolicy::deny(),
            websocket: WebSocketPolicy::deny(),
            fs: FsPolicy::default(),
            process: ProcessPolicy::deny(),
            timers: TimerPolicy::deny(),
            mesh: MeshPolicy::deny(),
        }
    }

    pub fn check_mcp_call(&self, server: &str, tool: &str) -> Result<(), PluginError> {
        let target = format!("{server}/{tool}");
        if !self.mcp_allow_call.is_match(&target) {
            return Err(PluginError::PermissionDenied(format!(
                "mcp:call not allowed for '{target}'"
            )));
        }
        Ok(())
    }

    pub fn check_mcp_resource(&self, uri: &str) -> Result<(), PluginError> {
        if !self.mcp_allow_resources.is_match(uri) {
            return Err(PluginError::PermissionDenied(format!(
                "mcp:resource not allowed for '{uri}'"
            )));
        }
        Ok(())
    }

    pub fn check_inference(&self, req: &CompletionRequest) -> Result<(), PluginError> {
        if !self.inference_allow || !self.inference_models.is_match(&req.model) {
            return Err(PluginError::PermissionDenied(format!(
                "inference not allowed for model '{}'",
                req.model
            )));
        }
        if let (Some(max_allowed), Some(requested)) = (self.inference_max_tokens, req.max_tokens) {
            if requested > max_allowed {
                return Err(PluginError::PermissionDenied(format!(
                    "requested max_tokens ({requested}) exceeds limit ({max_allowed})"
                )));
            }
        }
        Ok(())
    }

    pub fn check_status_publish(&self) -> Result<(), PluginError> {
        if !self.status_allow_publish {
            return Err(PluginError::PermissionDenied(
                "status:publish not allowed".into(),
            ));
        }
        Ok(())
    }
}

/// Fail closed: a plugin that *requires* `net:http` / `net:websocket` is refused
/// unless the operator granted it with at least one allowed host.
pub fn verify_network_permissions(
    policy: &PolicyEngine,
    manifest_required_perms: &[String],
) -> anyhow::Result<()> {
    let requires = |perm: &str| manifest_required_perms.iter().any(|p| p == perm);

    if requires(PERM_HTTP) && (!policy.http.allow || policy.http.allowed_hosts.is_empty()) {
        anyhow::bail!(
            "plugin requires {PERM_HTTP}, but outbound HTTP is not enabled for it \
             (set [http] enabled = true with a non-empty allowed_hosts in its plugin.toml)"
        );
    }
    if requires(PERM_WEBSOCKET)
        && (!policy.websocket.allow
            || policy.websocket.allowed_hosts.is_empty()
            || policy.websocket.max_connections == 0)
    {
        anyhow::bail!(
            "plugin requires {PERM_WEBSOCKET}, but WebSockets are not enabled for it \
             (set [websocket] enabled = true with a non-empty allowed_hosts in its plugin.toml)"
        );
    }
    Ok(())
}

/// Fail closed on all capability requirements declared in `manifest.required_permissions`.
pub fn verify_required_permissions(
    policy: &PolicyEngine,
    manifest_required_perms: &[String],
) -> anyhow::Result<()> {
    verify_network_permissions(policy, manifest_required_perms)?;

    for perm in manifest_required_perms {
        if perm == PERM_TIMERS && (!policy.timers.allow || policy.timers.max_timers == 0) {
            anyhow::bail!(
                "plugin requires {PERM_TIMERS}, but [timers] is not enabled in its plugin.toml"
            );
        } else if perm == PERM_MESH_STREAMS && (!policy.mesh.allow || !policy.mesh.allow_streams) {
            anyhow::bail!(
                "plugin requires {PERM_MESH_STREAMS}, but [mesh] allow_streams = true is not set in its plugin.toml"
            );
        } else if let Some(exe) = perm.strip_prefix(PERM_PROCESS_PREFIX) {
            if !policy.process.allow || !policy.process.executables.contains_key(exe) {
                anyhow::bail!(
                    "plugin requires {perm}, but [process.executables.{exe}] is not granted in its plugin.toml"
                );
            }
        } else if let Some(channel) = perm.strip_prefix(PERM_MESH_CHANNEL_PREFIX) {
            if !policy.mesh.allow || !policy.mesh.channels.contains(channel) {
                anyhow::bail!(
                    "plugin requires {perm}, but channel '{channel}' is not granted in [mesh] in its plugin.toml"
                );
            }
        }
    }
    Ok(())
}
