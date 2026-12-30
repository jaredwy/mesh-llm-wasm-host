use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const MAX_TIMEOUT_MS: u64 = 300_000;
pub const DEFAULT_EXEC_TIMEOUT_MS: u64 = 30_000;
pub const DEFAULT_CTRL_TIMEOUT_MS: u64 = 15_000;
pub const MAX_CODE_BYTES: usize = 512 * 1024;
pub const MAX_STREAM_CHARS: usize = 256 * 1024;
pub const MAX_OUTPUTS: usize = 64;

/// Validated Jupyter kernel identifier (no path traversal or query characters).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct KernelId(String);

impl KernelId {
    pub fn parse(raw: &str) -> Result<Self, String> {
        let s = raw.trim();
        if s.is_empty() || s.len() > 128 {
            return Err("kernel_id must be 1..=128 characters".into());
        }
        if !s
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err("kernel_id may only contain ASCII letters, digits, '-' and '_'".into());
        }
        Ok(Self(s.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Validated Jupyter kernelspec name (e.g. `python3`, `ir`, `julia-1.10`).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct KernelName(String);

impl KernelName {
    pub fn parse(raw: &str) -> Result<Self, String> {
        let s = raw.trim();
        if s.is_empty() || s.len() > 64 {
            return Err("kernel_name must be 1..=64 characters".into());
        }
        if s.starts_with('.') || s.contains("..") {
            return Err("kernel_name must not contain '..' or start with '.'".into());
        }
        if !s
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return Err("kernel_name may only contain ASCII letters, digits, '-', '_', '.'".into());
        }
        Ok(Self(s.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Bounded timeout in milliseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeoutMs(u64);

impl TimeoutMs {
    pub fn parse(ms: u64) -> Result<Self, String> {
        if ms == 0 || ms > MAX_TIMEOUT_MS {
            return Err(format!("timeout_ms must be between 1 and {MAX_TIMEOUT_MS}"));
        }
        Ok(Self(ms))
    }

    pub fn as_u64(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndpointScheme {
    Http,
    Https,
}

/// Parsed, validated base URL for a local Jupyter Server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JupyterEndpoint {
    pub scheme: EndpointScheme,
    pub authority: String,
    /// Normalized prefix with no trailing slash (either empty or `/prefix`).
    pub base_path: String,
}

impl JupyterEndpoint {
    pub fn parse(raw: &str) -> Result<Self, String> {
        let trimmed = raw.trim();
        let (scheme, rest) = if let Some(r) = trimmed.strip_prefix("http://") {
            (EndpointScheme::Http, r)
        } else if let Some(r) = trimmed.strip_prefix("https://") {
            (EndpointScheme::Https, r)
        } else {
            return Err("jupyter_url must start with http:// or https://".into());
        };

        if rest.contains('?') || rest.contains('#') || rest.contains('@') {
            return Err("jupyter_url must not contain credentials, query, or fragment".into());
        }

        let (authority, path_raw) = match rest.find('/') {
            Some(idx) => (&rest[..idx], &rest[idx..]),
            None => (rest, ""),
        };

        if authority.is_empty()
            || authority
                .bytes()
                .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
        {
            return Err("jupyter_url has an invalid host/port authority".into());
        }

        let base_path = path_raw.trim_end_matches('/').to_string();
        if base_path.contains("..") {
            return Err("jupyter_url path must not contain '..'".into());
        }

        Ok(Self {
            scheme,
            authority: authority.to_string(),
            base_path,
        })
    }

    pub fn api_path(&self, suffix: &str) -> String {
        format!("{}{suffix}", self.base_path)
    }

    pub fn ws_channels_url(
        &self,
        kernel_id: &KernelId,
        session_id: &str,
        token: Option<&str>,
    ) -> String {
        let ws_scheme = match self.scheme {
            EndpointScheme::Http => "ws",
            EndpointScheme::Https => "wss",
        };
        let mut url = format!(
            "{ws_scheme}://{}{}/api/kernels/{}/channels?session_id={}",
            self.authority,
            self.base_path,
            kernel_id.as_str(),
            percent_encode(session_id)
        );
        if let Some(tok) = token.filter(|t| !t.is_empty()) {
            url.push_str("&token=");
            url.push_str(&percent_encode(tok));
        }
        url
    }
}

/// RFC 3986 unreserved-set percent encoding for query parameter values.
pub fn percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            const HEX: &[u8; 16] = b"0123456789ABCDEF";
            out.push('%');
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 0x0f) as usize] as char);
        }
    }
    out
}

pub fn random_hex(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    let _ = getrandom::fill(&mut buf);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes * 2);
    for b in buf {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Replace any occurrence of the configured auth token before surfacing error strings.
pub fn redact_secret(text: &str, secret: Option<&str>) -> String {
    match secret.filter(|s| !s.is_empty()) {
        Some(tok) => {
            let encoded = percent_encode(tok);
            text.replace(tok, "<redacted>")
                .replace(&encoded, "<redacted>")
        }
        None => text.to_string(),
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct KernelSummary {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub execution_state: String,
    #[serde(default)]
    pub connections: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeSummary {
    pub peer_id: String,
    pub os: String,
    pub arch: String,
    pub worker: bool,
    pub jupyter_reachable: bool,
    pub kernelspecs: Vec<String>,
    pub kernels: Vec<KernelSummary>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CellOutput {
    #[serde(rename = "type")]
    pub kind: String,
    pub data: Value,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CellError {
    pub ename: String,
    pub evalue: String,
    pub traceback: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExecutionResult {
    pub status: String,
    pub peer_id: String,
    pub kernel_id: String,
    pub execution_count: Option<u64>,
    pub stdout: String,
    pub stderr: String,
    pub outputs: Vec<CellOutput>,
    pub error: Option<CellError>,
}

/// Wire payloads exchanged on mesh channel `"jupyter"`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MeshPayload {
    Ping {
        sender: NodeSummary,
    },
    Pong {
        sender: NodeSummary,
    },
    NodeUpdate {
        sender: NodeSummary,
    },
    StartKernel {
        kernel_name: String,
    },
    StartKernelReply {
        ok: bool,
        kernel: Option<KernelSummary>,
        kernels: Vec<KernelSummary>,
        error: Option<String>,
    },
    ExecuteCell {
        kernel_id: String,
        code: String,
        timeout_ms: u64,
    },
    ExecuteCellReply {
        ok: bool,
        result: Option<ExecutionResult>,
        error: Option<String>,
    },
    InterruptKernel {
        kernel_id: String,
    },
    InterruptKernelReply {
        ok: bool,
        error: Option<String>,
    },
    StopKernel {
        kernel_id: String,
    },
    StopKernelReply {
        ok: bool,
        kernels: Vec<KernelSummary>,
        error: Option<String>,
    },
}

impl MeshPayload {
    pub fn message_kind(&self) -> &'static str {
        match self {
            Self::Ping { .. } => "ping",
            Self::Pong { .. } => "pong",
            Self::NodeUpdate { .. } => "node_update",
            Self::StartKernel { .. } => "start_kernel",
            Self::StartKernelReply { .. } => "start_kernel_reply",
            Self::ExecuteCell { .. } => "execute_cell",
            Self::ExecuteCellReply { .. } => "execute_cell_reply",
            Self::InterruptKernel { .. } => "interrupt_kernel",
            Self::InterruptKernelReply { .. } => "interrupt_kernel_reply",
            Self::StopKernel { .. } => "stop_kernel",
            Self::StopKernelReply { .. } => "stop_kernel_reply",
        }
    }
}
