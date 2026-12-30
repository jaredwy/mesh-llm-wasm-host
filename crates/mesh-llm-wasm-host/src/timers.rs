//! Host-driven one-shot and repeating timers (`mesh-llm:plugin/timers`).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior};

use crate::host::exports::mesh_llm::plugin::event_handler::HostEvent;
use crate::host::mesh_llm::plugin::{timers::TimerHandle, types::PluginError};
use crate::policy::TimerPolicy;

pub struct TimerManager {
    policy: TimerPolicy,
    event_tx: Option<mpsc::UnboundedSender<HostEvent>>,
    next_id: u32,
    active: Arc<Mutex<HashSet<u32>>>,
    tasks: HashMap<u32, JoinHandle<()>>,
}

impl TimerManager {
    pub fn new(
        policy: TimerPolicy,
        event_tx: Option<mpsc::UnboundedSender<HostEvent>>,
    ) -> Self {
        Self {
            policy,
            event_tx,
            next_id: 0,
            active: Arc::new(Mutex::new(HashSet::new())),
            tasks: HashMap::new(),
        }
    }

    fn prune_finished(&mut self) {
        let active = self.active.lock().unwrap();
        self.tasks.retain(|id, _| active.contains(id));
    }

    fn alloc_id(&mut self) -> Result<u32, PluginError> {
        if !self.policy.allow {
            return Err(PluginError::PermissionDenied(
                "timers are not granted to this plugin".into(),
            ));
        }
        self.prune_finished();
        if self.active.lock().unwrap().len() >= self.policy.max_timers {
            return Err(PluginError::RateLimited(format!(
                "timer limit ({}) reached",
                self.policy.max_timers
            )));
        }
        loop {
            self.next_id = self.next_id.wrapping_add(1);
            if self.next_id != 0 && !self.tasks.contains_key(&self.next_id) {
                self.active.lock().unwrap().insert(self.next_id);
                return Ok(self.next_id);
            }
        }
    }

    pub fn set_timeout(&mut self, delay_ms: u64) -> Result<TimerHandle, PluginError> {
        let handle = self.alloc_id()?;
        let delay = Duration::from_millis(delay_ms.max(self.policy.min_interval_ms));
        let tx = self.event_tx.clone();
        let active = Arc::clone(&self.active);
        let task = tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            active.lock().unwrap().remove(&handle);
            if let Some(tx) = tx {
                let _ = tx.send(HostEvent::TimerFired(handle));
            }
        });
        self.tasks.insert(handle, task);
        Ok(handle)
    }

    pub fn set_interval(&mut self, interval_ms: u64) -> Result<TimerHandle, PluginError> {
        let handle = self.alloc_id()?;
        let period = Duration::from_millis(interval_ms.max(self.policy.min_interval_ms));
        let tx = self.event_tx.clone();
        let task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval_at(Instant::now() + period, period);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                let Some(tx) = &tx else {
                    break;
                };
                if tx.send(HostEvent::TimerFired(handle)).is_err() {
                    break;
                }
            }
        });
        self.tasks.insert(handle, task);
        Ok(handle)
    }

    pub fn cancel(&mut self, handle: TimerHandle) -> Result<(), PluginError> {
        self.active.lock().unwrap().remove(&handle);
        let task = self
            .tasks
            .remove(&handle)
            .ok_or_else(|| PluginError::NotFound(format!("timer handle {handle}")))?;
        task.abort();
        Ok(())
    }
}

impl Drop for TimerManager {
    fn drop(&mut self) {
        self.active.lock().unwrap().clear();
        for (_, task) in self.tasks.drain() {
            task.abort();
        }
    }
}
