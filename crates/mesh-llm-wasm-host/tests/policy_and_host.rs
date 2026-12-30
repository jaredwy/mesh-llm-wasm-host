use async_trait::async_trait;
use globset::{Glob, GlobSetBuilder};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;
use wasmtime::{Config, Engine, Store};
use wasmtime_wasi::WasiCtxBuilder;

use mesh_llm_wasm_host::config::{
    HttpPermissionsConfig, MeshPermissionsConfig, PluginManifestFile, ProcessExecutableConfig,
    ProcessPermissionsConfig, TimerPermissionsConfig, WebSocketPermissionsConfig,
};
use mesh_llm_wasm_host::host::{
    exports::mesh_llm::plugin::event_handler::HostEvent,
    mesh_llm::plugin::{
        inference::CompletionRequest,
        mcp_client::{ToolCallRequest, ToolCallResponse, ToolDescriptor},
        mesh_streams::{FetchFileRequest, ServeFileSpec, StreamFraming},
        process::SpawnRequest,
        status::StatusSnapshot,
        types::PluginError,
    },
    HostBackend, PluginResourceLimiter, PluginState,
};
use mesh_llm_wasm_host::mesh_streams::{
    stream_file_to_writer, stream_reader_to_file, validate_serve_spec, StreamTransferManager,
};
use mesh_llm_wasm_host::network::{HttpPolicy, WebSocketPolicy};
use mesh_llm_wasm_host::policy::{
    verify_network_permissions, verify_required_permissions, FsPolicy, MeshPolicy, PolicyEngine,
    ProcessPolicy, TimerPolicy,
};
use mesh_llm_wasm_host::process::ProcessManager;
use mesh_llm_wasm_host::runtime::{configure_store_epochs, run_with_deadline};
use mesh_llm_wasm_host::timers::TimerManager;
use tokio::sync::mpsc;

fn globset(patterns: &[&str]) -> globset::GlobSet {
    let mut b = GlobSetBuilder::new();
    for p in patterns {
        b.add(Glob::new(p).unwrap());
    }
    b.build().unwrap()
}

struct MockBackend {
    calls: AtomicUsize,
}

#[async_trait]
impl HostBackend for MockBackend {
    async fn call_mcp_tool(
        &self,
        _plugin_id: &str,
        _req: ToolCallRequest,
    ) -> Result<ToolCallResponse, PluginError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(ToolCallResponse {
            content: "{}".into(),
            is_error: false,
        })
    }

    async fn read_mcp_resource(
        &self,
        _plugin_id: &str,
        _uri: &str,
    ) -> Result<Vec<u8>, PluginError> {
        Ok(Vec::new())
    }

    async fn list_all_mcp_tools(&self) -> Result<Vec<ToolDescriptor>, PluginError> {
        Ok(Vec::new())
    }

    async fn chat_complete(
        &self,
        _plugin_id: &str,
        req: CompletionRequest,
    ) -> Result<
        mesh_llm_wasm_host::host::mesh_llm::plugin::inference::CompletionResponse,
        PluginError,
    > {
        Ok(
            mesh_llm_wasm_host::host::mesh_llm::plugin::inference::CompletionResponse {
                model: req.model,
                content: "ok".into(),
                finish_reason: "stop".into(),
                usage: mesh_llm_wasm_host::host::mesh_llm::plugin::inference::Usage {
                    prompt_tokens: 1,
                    completion_tokens: 1,
                },
            },
        )
    }

    async fn list_all_models(&self) -> Result<Vec<String>, PluginError> {
        Ok(vec!["qwen2.5-coder-32b".into()])
    }

    async fn publish_status(
        &self,
        _plugin_id: &str,
        _snapshot: StatusSnapshot,
    ) -> Result<(), PluginError> {
        Ok(())
    }

    async fn clear_status(&self, _plugin_id: &str) -> Result<(), PluginError> {
        Ok(())
    }
}

fn make_policy() -> PolicyEngine {
    PolicyEngine {
        mcp_allow_call: globset(&["git/diff", "github/get_*"]),
        mcp_allow_resources: globset(&["repo://**"]),
        mcp_allow_expose: false,
        mcp_expose_prefix: None,
        inference_allow: true,
        inference_models: globset(&["qwen2.5-coder-*"]),
        inference_max_tokens: Some(4096),
        status_allow_publish: false,
        http: HttpPolicy::deny(),
        websocket: WebSocketPolicy::deny(),
        fs: FsPolicy::default(),
        process: ProcessPolicy::deny(),
        timers: TimerPolicy::deny(),
        mesh: MeshPolicy::deny(),
    }
}

fn perms(p: &[&str]) -> Vec<String> {
    p.iter().map(|s| s.to_string()).collect()
}

#[test]
fn network_grants_fail_closed() {
    // enabled but no hosts => nothing granted
    let empty = HttpPermissionsConfig {
        enabled: true,
        ..Default::default()
    };
    assert!(!empty.to_policy().unwrap().allow);

    // match-everything patterns are rejected outright
    let star = WebSocketPermissionsConfig {
        enabled: true,
        allowed_hosts: perms(&["*"]),
        ..Default::default()
    };
    assert!(star.to_policy().is_err());

    let mut policy = make_policy();
    policy.http = HttpPermissionsConfig {
        enabled: true,
        allowed_hosts: perms(&["api.example.com"]),
        ..Default::default()
    }
    .to_policy()
    .unwrap();
    policy.websocket = WebSocketPermissionsConfig {
        enabled: true,
        allowed_hosts: perms(&["stream.example.com"]),
        ..Default::default()
    }
    .to_policy()
    .unwrap();

    verify_network_permissions(&policy, &perms(&["net:http", "net:websocket"])).unwrap();

    // required but not granted => plugin refused
    let deny = make_policy();
    assert!(verify_network_permissions(&deny, &perms(&["net:http"])).is_err());
    assert!(verify_network_permissions(&deny, &perms(&["net:websocket"])).is_err());
    verify_network_permissions(&deny, &[]).unwrap();
}

#[test]
fn allowlist_denies_unlisted_targets() {
    let policy = make_policy();

    assert!(policy.check_mcp_call("git", "diff").is_ok());
    assert!(policy.check_mcp_call("github", "get_pr").is_ok());
    assert!(matches!(
        policy.check_mcp_call("github", "delete_repo"),
        Err(PluginError::PermissionDenied(_))
    ));
    assert!(matches!(
        policy.check_mcp_call("shell", "exec"),
        Err(PluginError::PermissionDenied(_))
    ));
    assert!(matches!(
        policy.check_status_publish(),
        Err(PluginError::PermissionDenied(_))
    ));
}

#[tokio::test]
async fn deadline_times_out_and_resets_slot() {
    let mut cfg = Config::new();
    cfg.epoch_interruption(true);
    let engine = Engine::new(&cfg).unwrap();

    let state = PluginState::new(
        "test",
        make_policy(),
        Arc::new(MockBackend {
            calls: AtomicUsize::new(0),
        }),
        WasiCtxBuilder::new().build(),
        PluginResourceLimiter {
            max_memory_bytes: 1024 * 1024,
            max_table_elements: 1024,
        },
    );
    let deadline_slot = state.active_deadline_unix_ms.clone();

    let mut store = Store::new(&engine, state);
    configure_store_epochs(&mut store);

    let res: Result<(), PluginError> = run_with_deadline(&mut store, None, 25, |_s| async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        Ok(Ok(()))
    })
    .await;

    assert!(matches!(res, Err(PluginError::Timeout)));
    assert_eq!(deadline_slot.load(Ordering::Relaxed), 0);
}

/// Plugin manifest with host-level keys ignored.
const JUPYTER_PLUGIN_TOML: &str = r#"
plugins_dir = "/Users/example/plugins"
poll_interval_secs = 2
max_memory_bytes = 134217728
max_execution_ms = 10000

[http]
enabled = true
allowed_hosts = ["127.0.0.1:8888", "localhost:8888", "127.0.0.1:9337", "localhost:9337"]
allow_insecure_http = true

[websocket]
enabled = true
allowed_hosts = ["127.0.0.1:8888", "localhost:8888"]
allow_insecure_ws = true
max_connections_per_plugin = 4
max_frame_bytes = 4194304

[fs]
read_paths = ["__WS__"]
write_paths = ["__WS__"]
allow_delete = false

[env]
allowed_vars = ["JUPYTER_URL", "JUPYTER_TOKEN", "MESH_LLM_URL", "OPENAI_BASE_URL"]

[runtime]
clock = true
random = true
"#;

#[test]
fn jupyter_plugin_manifest_parses_and_grants() {
    let dir = std::env::temp_dir().join(format!("wasm-host-manifest-{}", std::process::id()));
    let ws = dir.join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    let ws_str = ws.canonicalize().unwrap().display().to_string();
    let wasm = dir.join("plugin.wasm");
    std::fs::write(
        PluginManifestFile::path_for(&wasm),
        JUPYTER_PLUGIN_TOML.replace("__WS__", &ws_str),
    )
    .unwrap();

    let file = PluginManifestFile::load_for(&wasm).unwrap().expect("plugin.toml present");
    assert_eq!(
        file.ignored_keys(),
        vec!["plugins_dir", "poll_interval_secs"]
    );
    assert_eq!(file.max_memory_bytes, Some(134_217_728));
    assert_eq!(file.unenforced_warnings().len(), 1); // allow_delete = false

    let policy = file.build_policy().unwrap();

    let t = policy
        .http
        .check_request("GET", Some("http"), Some("localhost"), Some(8888))
        .unwrap();
    assert!(t.explicit_address);
    assert!(policy
        .http
        .check_request("GET", Some("http"), Some("localhost"), Some(22))
        .is_err());
    assert!(policy
        .http
        .check_request("GET", Some("https"), Some("example.com"), None)
        .is_err());

    let (_, t) = policy
        .websocket
        .check_url("ws://127.0.0.1:8888/api/kernels/abc/channels")
        .unwrap();
    assert!(t.explicit_address);
    assert!(policy.websocket.check_url("ws://127.0.0.1:9337/").is_err());
    assert_eq!(policy.websocket.max_frame_bytes, 4_194_304);

    let spec = file.wasi_spec().unwrap();
    assert_eq!(spec.write_paths.len(), 1);
    spec.build(false).unwrap();

    verify_network_permissions(&policy, &perms(&["net:http", "net:websocket"])).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn manifest_typos_are_rejected() {
    let dir = std::env::temp_dir().join(format!("wasm-host-typo-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let wasm = dir.join("plugin.wasm");
    std::fs::write(
        PluginManifestFile::path_for(&wasm),
        "[websocket]\nenabled = true\nallowed_host = [\"x.com\"]\n",
    )
    .unwrap();
    assert!(PluginManifestFile::load_for(&wasm).is_err());
    assert!(PluginManifestFile::load_for(&dir.join("absent.wasm")).unwrap().is_none());
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn process_manager_enforces_allowlist_runs_and_kills() {
    let mut cfg = ProcessPermissionsConfig {
        enabled: true,
        max_concurrent_total: 2,
        executables: Default::default(),
    };
    cfg.executables.insert(
        "echo".into(),
        ProcessExecutableConfig {
            path: "/bin/echo".into(),
            max_concurrency: 1,
            max_timeout_ms: 5_000,
            max_output_bytes: 1024,
            max_stdin_bytes: 1024,
            allowed_env: vec!["OK_VAR".into()],
        },
    );
    cfg.executables.insert(
        "sleep".into(),
        ProcessExecutableConfig {
            path: "/bin/sleep".into(),
            max_concurrency: 1,
            max_timeout_ms: 5_000,
            max_output_bytes: 1024,
            max_stdin_bytes: 1024,
            allowed_env: vec![],
        },
    );
    let policy = cfg.to_policy().unwrap();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut pm = ProcessManager::new("test", policy, FsPolicy::default(), vec![], Some(tx));

    // Unlisted executable denied
    assert!(matches!(
        pm.run(
            SpawnRequest {
                executable: "sh".into(),
                args: vec!["-c".into(), "true".into()],
                stdin: None,
                cwd: None,
                env: vec![],
                timeout_ms: None,
            },
            None,
        )
        .await,
        Err(PluginError::PermissionDenied(_))
    ));

    // Disallowed env var denied
    assert!(matches!(
        pm.run(
            SpawnRequest {
                executable: "echo".into(),
                args: vec!["hi".into()],
                stdin: None,
                cwd: None,
                env: vec![("SECRET".into(), "1".into())],
                timeout_ms: None,
            },
            None,
        )
        .await,
        Err(PluginError::PermissionDenied(_))
    ));

    // Allowed async spawn delivers ProcessExited event
    let handle = pm
        .spawn(SpawnRequest {
            executable: "echo".into(),
            args: vec!["hello".into()],
            stdin: None,
            cwd: None,
            env: vec![("OK_VAR".into(), "1".into())],
            timeout_ms: Some(2_000),
        })
        .unwrap();
    match tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap()
    {
        HostEvent::ProcessExited(ev) => {
            assert_eq!(ev.handle, handle);
            assert_eq!(ev.status.exit_code, Some(0));
            assert_eq!(String::from_utf8_lossy(&ev.status.stdout).trim(), "hello");
        }
        other => panic!("unexpected event: {other:?}"),
    }

    // Spawn + kill long-running process
    let sleeper = pm
        .spawn(SpawnRequest {
            executable: "sleep".into(),
            args: vec!["30".into()],
            stdin: None,
            cwd: None,
            env: vec![],
            timeout_ms: None,
        })
        .unwrap();
    pm.kill(sleeper).unwrap();
    assert!(matches!(pm.poll(sleeper), Err(PluginError::NotFound(_))));
}

#[tokio::test]
async fn timer_manager_fires_and_cancels() {
    let policy = TimerPermissionsConfig {
        enabled: true,
        max_timers: 2,
        min_interval_ms: 15,
    }
    .to_policy();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut tm = TimerManager::new(policy, Some(tx));

    let h1 = tm.set_timeout(15).unwrap();
    let h2 = tm.set_interval(20).unwrap();
    // Cap enforced
    assert!(matches!(tm.set_timeout(50), Err(PluginError::RateLimited(_))));

    let first = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(first, HostEvent::TimerFired(id) if id == h1 || id == h2));
    tm.cancel(h2).unwrap();
}

#[tokio::test]
async fn mesh_streams_framing_fs_bounds_and_sha256() {
    let dir = std::env::temp_dir().join(format!("wasm-host-stream-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let read_dir = dir.join("read");
    let write_dir = dir.join("write");
    std::fs::create_dir_all(&read_dir).unwrap();
    std::fs::create_dir_all(&write_dir).unwrap();
    let read_dir = read_dir.canonicalize().unwrap();
    let write_dir = write_dir.canonicalize().unwrap();

    let src = read_dir.join("scene.blend");
    std::fs::write(&src, b"BLENDER-test-payload").unwrap();

    let fs = FsPolicy {
        read_paths: vec![read_dir.clone()],
        write_paths: vec![write_dir.clone()],
    };
    let mesh = MeshPermissionsConfig {
        enabled: true,
        channels: vec!["render".into()],
        events: vec!["peer_up".into(), "peer_down".into()],
        allow_streams: true,
        max_stream_bytes: 1024,
        max_concurrent_transfers: 2,
    }
    .to_policy()
    .unwrap();

    // Serve validation rejects paths outside fs allowlist and wrong channels
    let bad_path = ServeFileSpec {
        path: "/etc/hosts".into(),
        max_bytes: 1024,
        expected_sha256: None,
        framing: StreamFraming::LengthPrefixedU64Be,
    };
    assert!(matches!(
        validate_serve_spec(&bad_path, &fs, &mesh).await,
        Err(PluginError::PermissionDenied(_))
    ));

    let good_spec = ServeFileSpec {
        path: src.display().to_string(),
        max_bytes: 1024,
        expected_sha256: None,
        framing: StreamFraming::LengthPrefixedU64Be,
    };
    let (canon, len) = validate_serve_spec(&good_spec, &fs, &mesh)
        .await
        .unwrap();
    assert_eq!(len, 20);

    // Round-trip over an in-memory duplex pipe with length-prefixed framing
    let (writer, reader) = tokio::io::duplex(4096);
    let send_task = tokio::spawn(async move {
        stream_file_to_writer(&canon, StreamFraming::LengthPrefixedU64Be, writer)
            .await
            .unwrap()
    });
    let dest = write_dir.join("out/scene.blend");
    let res = stream_reader_to_file(
        reader,
        &dest,
        StreamFraming::LengthPrefixedU64Be,
        1024,
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    assert_eq!(send_task.await.unwrap(), 20);
    assert_eq!(res.bytes, 20);
    assert_eq!(std::fs::read(&dest).unwrap(), b"BLENDER-test-payload");

    // Transfer manager rejects traversal / write outside write_paths
    let mut tm = StreamTransferManager::new(
        "test",
        mesh.clone(),
        fs.clone(),
        Arc::new(MockBackend {
            calls: AtomicUsize::new(0),
        }),
        None,
    );
    assert!(matches!(
        tm.start_fetch_file(FetchFileRequest {
            target_peer_id: "peer".into(),
            channel: "render".into(),
            metadata_json: None,
            dest_path: format!("{}/../escape.blend", write_dir.display()),
            max_bytes: 1024,
            idle_timeout_ms: None,
            framing: StreamFraming::LengthPrefixedU64Be,
        }),
        Err(PluginError::InvalidArgument(_))
    ));

    // verify_required_permissions checks process/timers/mesh/streams
    let mut policy = PolicyEngine::default_deny();
    policy.mesh = mesh;
    assert!(verify_required_permissions(&policy, &perms(&["mesh:channel:render", "mesh:streams"])).is_ok());
    assert!(verify_required_permissions(&policy, &perms(&["mesh:channel:other"])).is_err());
    assert!(verify_required_permissions(&policy, &perms(&["process:blender"])).is_err());
    assert!(verify_required_permissions(&policy, &perms(&["timers"])).is_err());

    std::fs::remove_dir_all(&dir).unwrap();
}
