use std::future::Future;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use wasmtime::Store;

use crate::host::{mesh_llm::plugin::types::PluginError, PluginState};

pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub fn configure_store_epochs(store: &mut Store<PluginState>) {
    store.set_epoch_deadline(1);
    store.epoch_deadline_async_yield_and_update(1);
}

pub async fn run_with_deadline<'a, F, Fut, T>(
    store: &'a mut Store<PluginState>,
    requested_deadline_unix_ms: Option<u64>,
    max_execution_ms: u64,
    f: F,
) -> Result<T, PluginError>
where
    F: FnOnce(&'a mut Store<PluginState>) -> Fut,
    Fut: Future<Output = wasmtime::Result<Result<T, PluginError>>> + 'a,
{
    let now = now_unix_ms();
    let max_deadline = now.saturating_add(max_execution_ms);
    let effective_deadline =
        requested_deadline_unix_ms.map_or(max_deadline, |d| d.min(max_deadline));

    if effective_deadline <= now {
        return Err(PluginError::Timeout);
    }

    let remaining = Duration::from_millis(effective_deadline - now);
    let deadline_slot = store.data().active_deadline_unix_ms.clone();
    deadline_slot.store(effective_deadline, Ordering::Relaxed);

    let result = tokio::time::timeout(remaining, f(store)).await;

    deadline_slot.store(0, Ordering::Relaxed);

    match result {
        Ok(Ok(guest_res)) => guest_res,
        Ok(Err(trap)) => Err(PluginError::Internal(format!("wasm trap: {trap}"))),
        Err(_elapsed) => Err(PluginError::Timeout),
    }
}
