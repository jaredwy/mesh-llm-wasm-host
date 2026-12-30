//! Host-mediated bulk byte streams (`mesh-llm:plugin/mesh-streams`).
//!
//! Streams files directly between disk (within the plugin's `[fs]` allowlist)
//! and the mesh transport, keeping multi-gigabyte payloads out of Wasm linear
//! memory while computing SHA-256 on the fly.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, Semaphore};
use tokio::task::JoinHandle;

use crate::host::exports::mesh_llm::plugin::event_handler::HostEvent;
use crate::host::mesh_llm::plugin::{
    mesh_streams::{
        FetchFileRequest, ServeFileSpec, StreamFraming, TransferCompleteEvent, TransferHandle,
        TransferResult,
    },
    types::PluginError,
};
use crate::host::HostBackend;
use crate::policy::{FsPolicy, MeshPolicy};

const PIECE_BYTES: usize = 256 * 1024;
const DEFAULT_IDLE_TIMEOUT_MS: u64 = 60_000;

/// Receive bytes from `reader` into `dest`, checking `max_bytes` and computing SHA-256.
pub async fn stream_reader_to_file<R: AsyncRead + Unpin>(
    mut reader: R,
    dest: &Path,
    framing: StreamFraming,
    max_bytes: u64,
    idle_timeout: Duration,
) -> Result<TransferResult, PluginError> {
    if let Some(parent) = dest.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| PluginError::Internal(format!("create {}: {e}", parent.display())))?;
    }

    let expected_len = match framing {
        StreamFraming::LengthPrefixedU64Be => {
            let mut len_buf = [0u8; 8];
            tokio::time::timeout(idle_timeout, reader.read_exact(&mut len_buf))
                .await
                .map_err(|_| PluginError::Timeout)?
                .map_err(|e| PluginError::Internal(format!("read stream length: {e}")))?;
            let len = u64::from_be_bytes(len_buf);
            if len > max_bytes {
                return Err(PluginError::InvalidArgument(format!(
                    "peer announced {len} bytes, limit is {max_bytes}"
                )));
            }
            Some(len)
        }
        StreamFraming::Raw => None,
    };

    let mut file = tokio::fs::File::create(dest)
        .await
        .map_err(|e| PluginError::Internal(format!("create {}: {e}", dest.display())))?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; PIECE_BYTES];
    let mut total: u64 = 0;

    loop {
        let to_read = match expected_len {
            Some(len) => {
                let left = len - total;
                if left == 0 {
                    break;
                }
                left.min(PIECE_BYTES as u64) as usize
            }
            None => PIECE_BYTES,
        };
        let n = tokio::time::timeout(idle_timeout, reader.read(&mut buf[..to_read]))
            .await
            .map_err(|_| PluginError::Timeout)?
            .map_err(|e| PluginError::Internal(format!("read stream bytes: {e}")))?;
        if n == 0 {
            if let Some(len) = expected_len {
                return Err(PluginError::Internal(format!(
                    "stream ended {} bytes early",
                    len - total
                )));
            }
            break;
        }
        total = total.saturating_add(n as u64);
        if total > max_bytes {
            return Err(PluginError::InvalidArgument(format!(
                "stream exceeded {max_bytes} byte limit"
            )));
        }
        hasher.update(&buf[..n]);
        file.write_all(&buf[..n])
            .await
            .map_err(|e| PluginError::Internal(format!("write {}: {e}", dest.display())))?;
    }

    file.flush()
        .await
        .map_err(|e| PluginError::Internal(format!("flush {}: {e}", dest.display())))?;

    Ok(TransferResult {
        bytes: total,
        sha256: hex::encode(hasher.finalize()),
    })
}

/// Validate `spec` against `[fs]` and `[mesh]` policy before binding a side stream.
pub async fn validate_serve_spec(
    spec: &ServeFileSpec,
    fs: &FsPolicy,
    mesh: &MeshPolicy,
) -> Result<(std::path::PathBuf, u64), PluginError> {
    let max_bytes = mesh.check_inbound_stream(spec.max_bytes)?;
    let canon = fs.check_read_path(Path::new(&spec.path))?;
    let meta = tokio::fs::metadata(&canon)
        .await
        .map_err(|e| PluginError::NotFound(format!("stat '{}': {e}", spec.path)))?;
    if !meta.is_file() {
        return Err(PluginError::InvalidArgument("path is not a regular file".into()));
    }
    if meta.len() > max_bytes {
        return Err(PluginError::InvalidArgument(format!(
            "file ({} bytes) exceeds limit ({max_bytes} bytes)",
            meta.len()
        )));
    }
    if let Some(expected) = &spec.expected_sha256 {
        let got = hash_file(&canon).await?;
        if got != *expected {
            return Err(PluginError::InvalidArgument(
                "file changed since it was offered (sha256 mismatch)".into(),
            ));
        }
    }
    Ok((canon, meta.len()))
}

/// Stream a validated local file to `writer` using `framing`.
pub async fn stream_file_to_writer<W: AsyncWrite + Unpin>(
    path: &Path,
    framing: StreamFraming,
    mut writer: W,
) -> anyhow::Result<u64> {
    let mut file = tokio::fs::File::open(path).await?;
    let len = file.metadata().await?.len();
    if matches!(framing, StreamFraming::LengthPrefixedU64Be) {
        writer.write_all(&len.to_be_bytes()).await?;
    }
    let mut buf = vec![0u8; PIECE_BYTES];
    let mut left = len;
    while left > 0 {
        let want = left.min(PIECE_BYTES as u64) as usize;
        let n = file.read(&mut buf[..want]).await?;
        if n == 0 {
            anyhow::bail!("file shrank while sending");
        }
        writer.write_all(&buf[..n]).await?;
        left -= n as u64;
    }
    writer.shutdown().await?;
    Ok(len)
}

async fn hash_file(path: &Path) -> Result<String, PluginError> {
    let mut file = tokio::fs::File::open(path)
        .await
        .map_err(|e| PluginError::Internal(format!("open {}: {e}", path.display())))?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; PIECE_BYTES];
    loop {
        let n = file
            .read(&mut buf)
            .await
            .map_err(|e| PluginError::Internal(format!("read {}: {e}", path.display())))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

pub struct StreamTransferManager {
    plugin_id: String,
    mesh: MeshPolicy,
    fs: FsPolicy,
    backend: Arc<dyn HostBackend>,
    event_tx: Option<mpsc::UnboundedSender<HostEvent>>,
    sem: Arc<Semaphore>,
    next_id: u32,
    tasks: HashMap<u32, JoinHandle<()>>,
}

impl StreamTransferManager {
    pub fn new(
        plugin_id: impl Into<String>,
        mesh: MeshPolicy,
        fs: FsPolicy,
        backend: Arc<dyn HostBackend>,
        event_tx: Option<mpsc::UnboundedSender<HostEvent>>,
    ) -> Self {
        let sem = Arc::new(Semaphore::new(mesh.max_concurrent_transfers));
        Self {
            plugin_id: plugin_id.into(),
            mesh,
            fs,
            backend,
            event_tx,
            sem,
            next_id: 0,
            tasks: HashMap::new(),
        }
    }

    fn alloc_id(&mut self) -> u32 {
        loop {
            self.next_id = self.next_id.wrapping_add(1);
            if self.next_id != 0 && !self.tasks.contains_key(&self.next_id) {
                return self.next_id;
            }
        }
    }

    pub fn start_fetch_file(
        &mut self,
        req: FetchFileRequest,
    ) -> Result<TransferHandle, PluginError> {
        let max_bytes = self.mesh.check_stream(&req.channel, req.max_bytes)?;
        let dest = self.fs.check_write_path(Path::new(&req.dest_path))?;
        let idle_timeout = Duration::from_millis(
            req.idle_timeout_ms.unwrap_or(DEFAULT_IDLE_TIMEOUT_MS),
        );
        let handle = self.alloc_id();
        let sem = Arc::clone(&self.sem);
        let backend = Arc::clone(&self.backend);
        let event_tx = self.event_tx.clone();
        let plugin_id = self.plugin_id.clone();

        let task = tokio::spawn(async move {
            let outcome = async {
                let _permit = sem
                    .acquire_owned()
                    .await
                    .map_err(|_| PluginError::Internal("transfer semaphore closed".into()))?;
                let reader = backend
                    .open_mesh_stream(
                        &plugin_id,
                        &req.target_peer_id,
                        &req.channel,
                        req.metadata_json.as_deref(),
                        idle_timeout,
                    )
                    .await?;
                stream_reader_to_file(reader, &dest, req.framing, max_bytes, idle_timeout).await
            }
            .await;

            if let Some(tx) = event_tx {
                let _ = tx.send(HostEvent::TransferCompleted(TransferCompleteEvent {
                    handle,
                    outcome,
                }));
            }
        });

        self.tasks.insert(handle, task);
        Ok(handle)
    }

    pub fn cancel_transfer(&mut self, handle: TransferHandle) -> Result<(), PluginError> {
        let task = self
            .tasks
            .remove(&handle)
            .ok_or_else(|| PluginError::NotFound(format!("transfer handle {handle}")))?;
        task.abort();
        Ok(())
    }

    pub fn reap(&mut self, handle: TransferHandle) {
        self.tasks.remove(&handle);
    }
}

impl Drop for StreamTransferManager {
    fn drop(&mut self) {
        for (_, task) in self.tasks.drain() {
            task.abort();
        }
    }
}
