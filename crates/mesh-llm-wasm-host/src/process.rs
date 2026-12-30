//! Host-mediated, allowlisted subprocess execution (`mesh-llm:plugin/process`).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::sync::{mpsc, oneshot, Notify, Semaphore};
use tokio::task::JoinHandle;

use crate::host::exports::mesh_llm::plugin::event_handler::HostEvent;
use crate::host::mesh_llm::plugin::{
    process::{ExitStatus, ProcessExitEvent, ProcessHandle, SpawnRequest},
    types::PluginError,
};
use crate::policy::{FsPolicy, ProcessExecutablePolicy, ProcessPolicy};

struct ProcessEntry {
    kill_tx: Option<oneshot::Sender<()>>,
    done: Arc<Mutex<Option<ExitStatus>>>,
    done_notify: Arc<Notify>,
    task: JoinHandle<()>,
}

pub struct ProcessManager {
    plugin_id: String,
    policy: ProcessPolicy,
    fs: FsPolicy,
    base_env: Vec<(String, String)>,
    event_tx: Option<mpsc::UnboundedSender<HostEvent>>,
    total_sem: Arc<Semaphore>,
    exe_sems: HashMap<String, Arc<Semaphore>>,
    next_id: u32,
    entries: HashMap<u32, ProcessEntry>,
}

impl ProcessManager {
    pub fn new(
        plugin_id: impl Into<String>,
        policy: ProcessPolicy,
        fs: FsPolicy,
        base_env: Vec<(String, String)>,
        event_tx: Option<mpsc::UnboundedSender<HostEvent>>,
    ) -> Self {
        let total_sem = Arc::new(Semaphore::new(policy.max_concurrent_total));
        let exe_sems = policy
            .executables
            .iter()
            .map(|(k, v)| (k.clone(), Arc::new(Semaphore::new(v.max_concurrency))))
            .collect();
        Self {
            plugin_id: plugin_id.into(),
            policy,
            fs,
            base_env,
            event_tx,
            total_sem,
            exe_sems,
            next_id: 0,
            entries: HashMap::new(),
        }
    }

    fn alloc_id(&mut self) -> u32 {
        loop {
            self.next_id = self.next_id.wrapping_add(1);
            if self.next_id != 0 && !self.entries.contains_key(&self.next_id) {
                return self.next_id;
            }
        }
    }

    fn validate_request(
        &self,
        req: &SpawnRequest,
    ) -> Result<(ProcessExecutablePolicy, Option<PathBuf>, u64), PluginError> {
        let exe = self.policy.resolve(&req.executable)?.clone();
        if let Some(stdin) = &req.stdin {
            if stdin.len() > exe.max_stdin_bytes {
                return Err(PluginError::InvalidArgument(format!(
                    "stdin ({} bytes) exceeds limit ({} bytes)",
                    stdin.len(),
                    exe.max_stdin_bytes
                )));
            }
        }
        for (k, _) in &req.env {
            if !exe.allowed_env.contains(k) {
                return Err(PluginError::PermissionDenied(format!(
                    "env var '{k}' is not allowed for executable '{}'",
                    req.executable
                )));
            }
        }
        let cwd = match &req.cwd {
            Some(dir) => Some(self.fs.check_dir_path(Path::new(dir))?),
            None => None,
        };
        let timeout_ms = req
            .timeout_ms
            .map_or(exe.max_timeout_ms, |t| t.min(exe.max_timeout_ms));
        Ok((exe, cwd, timeout_ms))
    }

    pub fn spawn(&mut self, req: SpawnRequest) -> Result<ProcessHandle, PluginError> {
        let (exe, cwd, timeout_ms) = self.validate_request(&req)?;
        let exe_sem = self
            .exe_sems
            .get(&req.executable)
            .cloned()
            .ok_or_else(|| PluginError::Internal("missing executable semaphore".into()))?;
        let total_sem = Arc::clone(&self.total_sem);
        let handle = self.alloc_id();
        let (kill_tx, kill_rx) = oneshot::channel();
        let done = Arc::new(Mutex::new(None));
        let done_notify = Arc::new(Notify::new());
        let done_slot = Arc::clone(&done);
        let notify_slot = Arc::clone(&done_notify);
        let event_tx = self.event_tx.clone();
        let base_env = self.base_env.clone();
        let plugin_id = self.plugin_id.clone();

        crate::wh_debug!(
            "{plugin_id}: process #{handle} spawn {} ({} args, timeout={}ms)",
            req.executable,
            req.args.len(),
            timeout_ms
        );

        let task = tokio::spawn(async move {
            let status = run_with_permits(
                total_sem,
                exe_sem,
                &exe,
                cwd.as_deref(),
                &base_env,
                req,
                timeout_ms,
                Some(kill_rx),
            )
            .await;

            match status {
                RunOutcome::Completed(status) => {
                    *done_slot.lock().unwrap() = Some(status.clone());
                    notify_slot.notify_waiters();
                    if let Some(tx) = event_tx {
                        let _ = tx.send(HostEvent::ProcessExited(ProcessExitEvent {
                            handle,
                            status,
                        }));
                    }
                }
                RunOutcome::Killed => {
                    notify_slot.notify_waiters();
                }
                RunOutcome::SpawnFailed(msg) => {
                    let status = ExitStatus {
                        exit_code: None,
                        stdout: Vec::new(),
                        stderr: msg.into_bytes(),
                        stdout_truncated: false,
                        stderr_truncated: false,
                        timed_out: false,
                    };
                    *done_slot.lock().unwrap() = Some(status.clone());
                    notify_slot.notify_waiters();
                    if let Some(tx) = event_tx {
                        let _ = tx.send(HostEvent::ProcessExited(ProcessExitEvent {
                            handle,
                            status,
                        }));
                    }
                }
            }
        });

        self.entries.insert(
            handle,
            ProcessEntry {
                kill_tx: Some(kill_tx),
                done,
                done_notify,
                task,
            },
        );
        Ok(handle)
    }

    pub async fn run(
        &mut self,
        req: SpawnRequest,
        deadline_budget: Option<Duration>,
    ) -> Result<ExitStatus, PluginError> {
        let (exe, cwd, mut timeout_ms) = self.validate_request(&req)?;
        if let Some(budget) = deadline_budget {
            let budget_ms = budget.as_millis().min(u64::MAX as u128) as u64;
            if budget_ms == 0 {
                return Err(PluginError::Timeout);
            }
            timeout_ms = timeout_ms.min(budget_ms);
        }
        let exe_sem = self
            .exe_sems
            .get(&req.executable)
            .cloned()
            .ok_or_else(|| PluginError::Internal("missing executable semaphore".into()))?;
        let total_sem = Arc::clone(&self.total_sem);

        match run_with_permits(
            total_sem,
            exe_sem,
            &exe,
            cwd.as_deref(),
            &self.base_env,
            req,
            timeout_ms,
            None,
        )
        .await
        {
            RunOutcome::Completed(status) => Ok(status),
            RunOutcome::Killed => Err(PluginError::Internal("process killed".into())),
            RunOutcome::SpawnFailed(msg) => Err(PluginError::Internal(msg)),
        }
    }

    pub fn poll(&mut self, handle: ProcessHandle) -> Result<Option<ExitStatus>, PluginError> {
        let entry = self
            .entries
            .get(&handle)
            .ok_or_else(|| PluginError::NotFound(format!("process handle {handle}")))?;
        let finished = entry.done.lock().unwrap().take();
        if let Some(status) = finished {
            self.entries.remove(&handle);
            return Ok(Some(status));
        }
        Ok(None)
    }

    pub async fn wait(
        &mut self,
        handle: ProcessHandle,
        timeout: Option<Duration>,
    ) -> Result<Option<ExitStatus>, PluginError> {
        let (done, notify) = {
            let entry = self
                .entries
                .get(&handle)
                .ok_or_else(|| PluginError::NotFound(format!("process handle {handle}")))?;
            let finished = entry.done.lock().unwrap().take();
            if let Some(status) = finished {
                self.entries.remove(&handle);
                return Ok(Some(status));
            }
            (Arc::clone(&entry.done), Arc::clone(&entry.done_notify))
        };

        let notified = notify.notified();
        match timeout {
            Some(dur) => {
                if tokio::time::timeout(dur, notified).await.is_err() {
                    return Ok(None);
                }
            }
            None => notified.await,
        }

        let status = done.lock().unwrap().take();
        if status.is_some() {
            self.entries.remove(&handle);
        }
        Ok(status)
    }

    pub fn kill(&mut self, handle: ProcessHandle) -> Result<(), PluginError> {
        let mut entry = self
            .entries
            .remove(&handle)
            .ok_or_else(|| PluginError::NotFound(format!("process handle {handle}")))?;
        if let Some(tx) = entry.kill_tx.take() {
            let _ = tx.send(());
        }
        entry.task.abort();
        Ok(())
    }

    /// Release the entry after an `on-event(ProcessExited)` has been delivered.
    pub fn reap(&mut self, handle: ProcessHandle) {
        self.entries.remove(&handle);
    }
}

impl Drop for ProcessManager {
    fn drop(&mut self) {
        for (_, mut entry) in self.entries.drain() {
            if let Some(tx) = entry.kill_tx.take() {
                let _ = tx.send(());
            }
            entry.task.abort();
        }
    }
}

enum RunOutcome {
    Completed(ExitStatus),
    Killed,
    SpawnFailed(String),
}

#[allow(clippy::too_many_arguments)]
async fn run_with_permits(
    total_sem: Arc<Semaphore>,
    exe_sem: Arc<Semaphore>,
    exe: &ProcessExecutablePolicy,
    cwd: Option<&Path>,
    base_env: &[(String, String)],
    req: SpawnRequest,
    timeout_ms: u64,
    mut kill_rx: Option<oneshot::Receiver<()>>,
) -> RunOutcome {
    let acquire = async {
        let _total = total_sem.acquire_owned().await.ok()?;
        let _exe = exe_sem.acquire_owned().await.ok()?;
        Some((_total, _exe))
    };

    let permits = match &mut kill_rx {
        Some(rx) => tokio::select! {
            p = acquire => p,
            _ = rx => return RunOutcome::Killed,
        },
        None => acquire.await,
    };
    let Some(_permits) = permits else {
        return RunOutcome::Killed;
    };

    let mut cmd = Command::new(&exe.path);
    cmd.args(&req.args)
        .env_clear()
        .stdin(if req.stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    for (k, v) in base_env {
        cmd.env(k, v);
    }
    for (k, v) in &req.env {
        cmd.env(k, v);
    }
    if let Some(dir) = cwd {
        cmd.current_dir(dir);
    }

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            return RunOutcome::SpawnFailed(format!("failed to spawn {}: {e}", exe.path.display()));
        }
    };

    if let (Some(mut stdin_pipe), Some(input)) = (child.stdin.take(), req.stdin) {
        tokio::spawn(async move {
            let _ = stdin_pipe.write_all(&input).await;
            let _ = stdin_pipe.shutdown().await;
        });
    }

    let max_out = exe.max_output_bytes;
    let stdout_task = child
        .stdout
        .take()
        .map(|s| tokio::spawn(read_bounded(s, max_out)));
    let stderr_task = child
        .stderr
        .take()
        .map(|s| tokio::spawn(read_bounded(s, max_out)));

    let sleep = tokio::time::sleep(Duration::from_millis(timeout_ms));
    tokio::pin!(sleep);

    let (exit_code, timed_out) = match kill_rx {
        Some(rx) => tokio::select! {
            status = child.wait() => (status.ok().and_then(|s| s.code()), false),
            _ = &mut sleep => {
                let _ = child.kill().await;
                let _ = child.wait().await;
                (None, true)
            }
            _ = rx => {
                let _ = child.kill().await;
                let _ = child.wait().await;
                return RunOutcome::Killed;
            }
        },
        None => tokio::select! {
            status = child.wait() => (status.ok().and_then(|s| s.code()), false),
            _ = &mut sleep => {
                let _ = child.kill().await;
                let _ = child.wait().await;
                (None, true)
            }
        },
    };

    let (stdout, stdout_truncated) = match stdout_task {
        Some(h) => h.await.unwrap_or_default(),
        None => (Vec::new(), false),
    };
    let (stderr, stderr_truncated) = match stderr_task {
        Some(h) => h.await.unwrap_or_default(),
        None => (Vec::new(), false),
    };

    RunOutcome::Completed(ExitStatus {
        exit_code,
        stdout,
        stderr,
        stdout_truncated,
        stderr_truncated,
        timed_out,
    })
}

async fn read_bounded<R: AsyncRead + Unpin>(mut reader: R, max_bytes: usize) -> (Vec<u8>, bool) {
    let mut out = Vec::with_capacity(max_bytes.min(16 * 1024));
    let mut chunk = [0u8; 8192];
    let mut truncated = false;
    loop {
        match reader.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if out.len() < max_bytes {
                    let take = n.min(max_bytes - out.len());
                    out.extend_from_slice(&chunk[..take]);
                    if take < n {
                        truncated = true;
                    }
                } else {
                    truncated = true;
                }
            }
        }
    }
    (out, truncated)
}
