use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::thread::{self, JoinHandle};
use std::time::Duration;
use wasmtime::{Config, Engine};

pub struct WasmEngine {
    pub engine: Engine,
    stop_ticker: Arc<AtomicBool>,
    ticker_handle: Option<JoinHandle<()>>,
}

impl WasmEngine {
    pub fn new(epoch_tick_interval: Duration) -> anyhow::Result<Self> {
        let mut config = Config::new();
        config.epoch_interruption(true);

        let engine = Engine::new(&config)?;
        let stop_ticker = Arc::new(AtomicBool::new(false));

        let ticker_engine = engine.clone();
        let ticker_stop = Arc::clone(&stop_ticker);

        let ticker_handle = thread::Builder::new()
            .name("wasm-epoch-ticker".into())
            .spawn(move || {
                while !ticker_stop.load(Ordering::Relaxed) {
                    thread::sleep(epoch_tick_interval);
                    ticker_engine.increment_epoch();
                }
            })?;

        Ok(Self {
            engine,
            stop_ticker,
            ticker_handle: Some(ticker_handle),
        })
    }
}

impl Drop for WasmEngine {
    fn drop(&mut self) {
        self.stop_ticker.store(true, Ordering::Relaxed);
        if let Some(handle) = self.ticker_handle.take() {
            let _ = handle.join();
        }
    }
}
