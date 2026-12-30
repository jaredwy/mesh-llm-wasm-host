//! End-to-end test loading the real compiled `blender-mesh` Wasm component
//! (`plugins/blender-mesh/plugin.wasm`) inside `PluginActor`, backed by fake
//! `blender` and `ffmpeg` scripts and a recording mesh `HostBackend`.

use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::io::AsyncRead;
use tokio::sync::RwLock;

use mesh_llm_wasm_host::actor::{PluginActor, PreparedPlugin};
use mesh_llm_wasm_host::config::{
    FsPermissionsConfig, MeshPermissionsConfig, PluginManifestFile, ProcessExecutableConfig,
    ProcessPermissionsConfig, TimerPermissionsConfig,
};
use mesh_llm_wasm_host::engine::WasmEngine;
use mesh_llm_wasm_host::host::{
    exports::mesh_llm::plugin::event_handler::HostEvent,
    mesh_llm::plugin::{
        inference::{CompletionRequest, CompletionResponse},
        mcp_client::{ToolCallRequest, ToolCallResponse, ToolDescriptor},
        mesh::{IncomingChannelMessage, MeshEvent, OutgoingChannelMessage, PeerInfo},
        mesh_streams::{IncomingStreamRequest, StreamAction},
        status::StatusSnapshot,
        types::{MeshEventKind, PluginError},
    },
    HostBackend,
};
use mesh_llm_wasm_host::mesh_streams::{stream_file_to_writer, validate_serve_spec};

struct RecordingMeshBackend {
    sent: Mutex<Vec<OutgoingChannelMessage>>,
}

impl RecordingMeshBackend {
    fn new() -> Self {
        Self {
            sent: Mutex::new(Vec::new()),
        }
    }

    fn take_sent(&self) -> Vec<OutgoingChannelMessage> {
        std::mem::take(&mut *self.sent.lock().unwrap())
    }
}

fn unused<T>() -> Result<T, PluginError> {
    Err(PluginError::Internal("unused".into()))
}

#[async_trait]
impl HostBackend for RecordingMeshBackend {
    async fn call_mcp_tool(&self, _: &str, _: ToolCallRequest) -> Result<ToolCallResponse, PluginError> { unused() }
    async fn read_mcp_resource(&self, _: &str, _: &str) -> Result<Vec<u8>, PluginError> { unused() }
    async fn list_all_mcp_tools(&self) -> Result<Vec<ToolDescriptor>, PluginError> { unused() }
    async fn chat_complete(&self, _: &str, _: CompletionRequest) -> Result<CompletionResponse, PluginError> { unused() }
    async fn list_all_models(&self) -> Result<Vec<String>, PluginError> { unused() }
    async fn publish_status(&self, _: &str, _: StatusSnapshot) -> Result<(), PluginError> { unused() }
    async fn clear_status(&self, _: &str) -> Result<(), PluginError> { unused() }

    fn local_peer_id(&self) -> String {
        "local-peer-1".into()
    }

    async fn send_channel_message(
        &self,
        _plugin_id: &str,
        msg: OutgoingChannelMessage,
    ) -> Result<(), PluginError> {
        self.sent.lock().unwrap().push(msg);
        Ok(())
    }
}

fn write_script(path: &std::path::Path, body: &str) {
    std::fs::write(path, body).unwrap();
    let mut perms = std::fs::metadata(path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(path, perms).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn blender_mesh_wasm_component_e2e_render_and_peer_ping() {
    let wasm = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../plugins/blender-mesh/plugin.wasm");
    if !wasm.is_file() {
        eprintln!("skipping: plugins/blender-mesh/plugin.wasm not built");
        return;
    }

    let root = std::env::temp_dir().join(format!("blender-wasm-e2e-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let bin_dir = root.join("bin");
    let scenes_dir = root.join("scenes");
    let work_dir = root.join("work");
    let out_dir = root.join("output");
    std::fs::create_dir_all(&bin_dir).unwrap();
    std::fs::create_dir_all(&scenes_dir).unwrap();

    // Fake blender: answers --factory-startup probe with BM_INFO, or writes PNGs for -s/-e/-o
    let fake_blender = bin_dir.join("fake-blender.sh");
    write_script(
        &fake_blender,
        r#"#!/bin/sh
set -eu
out=""
start=""
end=""
probe=0
while [ "$#" -gt 0 ]; do
  case "$1" in
    --factory-startup) probe=1; shift ;;
    -o) out="$2"; shift 2 ;;
    -s) start="$2"; shift 2 ;;
    -e) end="$2"; shift 2 ;;
    *) shift ;;
  esac
done
if [ "$probe" -eq 1 ]; then
  echo 'BM_INFO {"version": "5.3.1", "gpus": ["Fake GPU"]}'
  exit 0
fi
dir=$(dirname "$out")
mkdir -p "$dir"
i="$start"
while [ "$i" -le "$end" ]; do
  printf "PNG-%04d" "$i" > "$(printf "%s/frame_%04d.png" "$dir" "$i")"
  i=$((i + 1))
done
"#,
    );

    // Fake ffmpeg: creates the final video.mp4 argument
    let fake_ffmpeg = bin_dir.join("fake-ffmpeg.sh");
    write_script(
        &fake_ffmpeg,
        r#"#!/bin/sh
set -eu
last=""
for arg in "$@"; do last="$arg"; done
printf "FAKE-MP4" > "$last"
"#,
    );

    let scene = scenes_dir.join("cube.blend");
    std::fs::write(&scene, b"BLENDER-v503-cube").unwrap();

    let mut manifest_file = PluginManifestFile::default();
    manifest_file.id = Some("blender-mesh".into());
    manifest_file.max_memory_bytes = Some(128 << 20);
    manifest_file.max_execution_ms = Some(15_000);
    manifest_file.fs = FsPermissionsConfig {
        read_paths: vec![scenes_dir.display().to_string()],
        write_paths: vec![work_dir.display().to_string(), out_dir.display().to_string()],
        create_if_missing: true,
        allow_delete: true,
    };
    manifest_file.process = ProcessPermissionsConfig {
        enabled: true,
        max_concurrent_total: 2,
        executables: Default::default(),
    };
    manifest_file.timers = TimerPermissionsConfig {
        enabled: true,
        max_timers: 8,
        min_interval_ms: 50,
    };
    manifest_file.mesh = MeshPermissionsConfig {
        enabled: true,
        channels: vec!["render".into()],
        events: vec!["peer_up".into(), "peer_down".into()],
        allow_streams: true,
        max_stream_bytes: 10 * 1024 * 1024,
        max_concurrent_transfers: 4,
    };
    manifest_file.process.executables.insert(
        "blender".into(),
        ProcessExecutableConfig {
            path: fake_blender.display().to_string(),
            max_concurrency: 1,
            max_timeout_ms: 10_000,
            max_output_bytes: 65_536,
            max_stdin_bytes: 4096,
            allowed_env: vec![],
        },
    );
    manifest_file.process.executables.insert(
        "ffmpeg".into(),
        ProcessExecutableConfig {
            path: fake_ffmpeg.display().to_string(),
            max_concurrency: 1,
            max_timeout_ms: 10_000,
            max_output_bytes: 65_536,
            max_stdin_bytes: 4096,
            allowed_env: vec![],
        },
    );

    let policy = manifest_file.build_policy().unwrap();
    let mut wasi = manifest_file.wasi_spec().unwrap();
    let canon_work = work_dir.canonicalize().unwrap();
    let canon_out = out_dir.canonicalize().unwrap();
    let canon_scene = scene.canonicalize().unwrap();
    wasi.env.push(("BLENDER_MESH_WORK".into(), canon_work.display().to_string()));
    wasi.env.push(("BLENDER_MESH_OUTPUT".into(), canon_out.display().to_string()));

    let engine = Arc::new(WasmEngine::new(Duration::from_millis(50)).unwrap());
    let backend = Arc::new(RecordingMeshBackend::new());
    let prepared = PreparedPlugin::prepare(
        engine,
        &wasm,
        Some("blender-mesh"),
        policy,
        wasi,
        backend.clone(),
        "{}".into(),
        128 << 20,
        15_000,
    )
    .await
    .unwrap();

    // Verify manifest & tool metadata
    assert_eq!(prepared.manifest.id, "blender-mesh");
    assert_eq!(prepared.manifest.channels, vec!["render"]);
    assert_eq!(prepared.manifest.settings.len(), 3);
    assert_eq!(prepared.manifest.web_ui.as_ref().unwrap().pages[0].route, "jobs");
    let tool_names: Vec<&str> = prepared.tools.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(tool_names, ["render", "cancel_render", "workers", "render_status"]);

    // Start stateful actor with `[plugin.settings] worker = true`
    let actor = prepared.start(Some(r#"{"worker":true}"#)).await.unwrap();
    assert!(actor.health().await.unwrap().contains("worker=true"));

    // Wait for async Blender probe to complete via ProcessExited event
    let mut probed = false;
    for _ in 0..40 {
        let out = actor
            .invoke_tool("workers".into(), "{}".into(), None)
            .await
            .unwrap();
        let v: Value = serde_json::from_str(&out).unwrap();
        if v["this_node"]["blender_version"] == "5.3.1" {
            assert_eq!(v["this_node"]["gpus"], json!(["Fake GPU"]));
            assert_ne!(v["this_node"]["os"], "wasi");
            probed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(probed, "Blender probe did not finish");

    // PeerUp triggers a ping containing probed WorkerInfo
    actor
        .push_event(HostEvent::MeshEvent(MeshEvent {
            kind: MeshEventKind::PeerUp,
            local_peer_id: "local-peer-1".into(),
            peer: PeerInfo {
                peer_id: "remote-peer-2".into(),
                vram_bytes: 16 << 30,
                role: "Worker".into(),
                version: "0.81.0".into(),
            },
        }))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let sent = backend.take_sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].channel, "render");
    assert_eq!(sent[0].target_peer_id, "remote-peer-2");
    assert_eq!(sent[0].message_kind, "ping");
    let ping_body: Value = serde_json::from_slice(&sent[0].body).unwrap();
    assert_eq!(ping_body["info"]["blender_version"], "5.3.1");

    // Start a 4-frame local render split into 2 chunks of 2 frames
    let start_reply: Value = serde_json::from_str(
        &actor
            .invoke_tool(
                "render".into(),
                json!({
                    "scene": canon_scene.display().to_string(),
                    "start": 1,
                    "end": 4,
                    "chunk_size": 2,
                    "use_local": true,
                    "workers": [],
                })
                .to_string(),
                None,
            )
            .await
            .unwrap(),
    )
    .unwrap();
    let job_id = start_reply["job_id"].as_str().unwrap().to_string();
    assert_eq!(start_reply["chunks"], 2);
    assert_eq!(start_reply["workers"], json!(["local"]));

    // Wait for both Blender chunks + ffmpeg join to finish
    let mut final_status = Value::Null;
    for _ in 0..80 {
        let s: Value = serde_json::from_str(
            &actor
                .invoke_tool(
                    "render_status".into(),
                    json!({ "job_id": job_id }).to_string(),
                    None,
                )
                .await
                .unwrap(),
        )
        .unwrap();
        if s["state"] == "done" {
            final_status = s;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(final_status["state"], "done", "{final_status}");
    assert_eq!(final_status["frames_done"], 4);
    assert_eq!(final_status["frames_total"], 4);
    let video_path = PathBuf::from(final_status["video"].as_str().unwrap());
    assert_eq!(std::fs::read(&video_path).unwrap(), b"FAKE-MP4");

    // Inbound stream rejects bogus token
    let rej = actor
        .on_open_stream(IncomingStreamRequest {
            stream_id: "s1".into(),
            content_type: None,
            correlation_id: None,
            metadata_json: Some(
                json!({"kind": "scene", "sha256": start_reply["scene_sha256"], "token": "0".repeat(64)})
                    .to_string(),
            ),
        })
        .await
        .unwrap();
    assert!(matches!(rej, StreamAction::Reject(_)));

    actor.shutdown().await;
    std::fs::remove_dir_all(&root).unwrap();
}

/// In-memory mesh router connecting multiple real `PluginActor` nodes for
/// channel messaging and duplex bulk byte streams (`on_open_stream` -> `serve_file`).
#[derive(Default)]
struct MeshSwitch {
    nodes: RwLock<HashMap<String, Arc<PluginActor>>>,
    scene_fetches: Mutex<usize>,
}

struct NodeBackend {
    peer_id: String,
    switch: Arc<MeshSwitch>,
}

#[async_trait]
impl HostBackend for NodeBackend {
    async fn call_mcp_tool(&self, _: &str, _: ToolCallRequest) -> Result<ToolCallResponse, PluginError> { unused() }
    async fn read_mcp_resource(&self, _: &str, _: &str) -> Result<Vec<u8>, PluginError> { unused() }
    async fn list_all_mcp_tools(&self) -> Result<Vec<ToolDescriptor>, PluginError> { unused() }
    async fn chat_complete(&self, _: &str, _: CompletionRequest) -> Result<CompletionResponse, PluginError> { unused() }
    async fn list_all_models(&self) -> Result<Vec<String>, PluginError> { unused() }
    async fn publish_status(&self, _: &str, _: StatusSnapshot) -> Result<(), PluginError> { unused() }
    async fn clear_status(&self, _: &str) -> Result<(), PluginError> { unused() }

    fn local_peer_id(&self) -> String {
        self.peer_id.clone()
    }

    async fn send_channel_message(
        &self,
        _plugin_id: &str,
        msg: OutgoingChannelMessage,
    ) -> Result<(), PluginError> {
        let target = self
            .switch
            .nodes
            .read()
            .await
            .get(&msg.target_peer_id)
            .cloned()
            .ok_or_else(|| PluginError::NotFound(format!("peer {}", msg.target_peer_id)))?;
        target.push_event(HostEvent::ChannelMessage(IncomingChannelMessage {
            channel: msg.channel,
            source_peer_id: self.peer_id.clone(),
            message_kind: msg.message_kind,
            correlation_id: msg.correlation_id,
            body: msg.body,
        }))
    }

    async fn open_mesh_stream(
        &self,
        _plugin_id: &str,
        target_peer_id: &str,
        _channel: &str,
        metadata_json: Option<&str>,
        _idle_timeout: Duration,
    ) -> Result<Box<dyn AsyncRead + Send + Unpin>, PluginError> {
        if metadata_json.is_some_and(|m| m.contains(r#""kind":"scene""#)) {
            *self.switch.scene_fetches.lock().unwrap() += 1;
        }
        let target = self
            .switch
            .nodes
            .read()
            .await
            .get(target_peer_id)
            .cloned()
            .ok_or_else(|| PluginError::NotFound(format!("peer {target_peer_id}")))?;
        let action = target
            .on_open_stream(IncomingStreamRequest {
                stream_id: "test-stream".into(),
                content_type: Some("application/octet-stream".into()),
                correlation_id: None,
                metadata_json: metadata_json.map(str::to_string),
            })
            .await?;
        let StreamAction::ServeFile(spec) = action else {
            return Err(PluginError::PermissionDenied("stream rejected".into()));
        };
        let (canon, _) = validate_serve_spec(&spec, &target.policy.fs, &target.policy.mesh).await?;
        let (writer, reader) = tokio::io::duplex(64 * 1024);
        let framing = spec.framing;
        tokio::spawn(async move {
            let _ = stream_file_to_writer(&canon, framing, writer).await;
        });
        Ok(Box::new(reader))
    }
}

#[allow(clippy::too_many_arguments)]
async fn spawn_node(
    engine: Arc<WasmEngine>,
    wasm: &std::path::Path,
    switch: Arc<MeshSwitch>,
    peer_id: &str,
    worker_setting: bool,
    blender_script: &std::path::Path,
    ffmpeg_script: &std::path::Path,
    read_dirs: Vec<PathBuf>,
    work_dir: PathBuf,
    out_dir: PathBuf,
) -> Arc<PluginActor> {
    let mut mf = PluginManifestFile::default();
    mf.id = Some("blender-mesh".into());
    mf.max_memory_bytes = Some(128 << 20);
    mf.max_execution_ms = Some(15_000);
    mf.fs = FsPermissionsConfig {
        read_paths: read_dirs.iter().map(|p| p.display().to_string()).collect(),
        write_paths: vec![work_dir.display().to_string(), out_dir.display().to_string()],
        create_if_missing: true,
        allow_delete: true,
    };
    mf.process = ProcessPermissionsConfig {
        enabled: true,
        max_concurrent_total: 2,
        executables: Default::default(),
    };
    mf.process.executables.insert(
        "blender".into(),
        ProcessExecutableConfig {
            path: blender_script.display().to_string(),
            max_concurrency: 1,
            max_timeout_ms: 15_000,
            max_output_bytes: 65_536,
            max_stdin_bytes: 4096,
            allowed_env: vec![],
        },
    );
    mf.process.executables.insert(
        "ffmpeg".into(),
        ProcessExecutableConfig {
            path: ffmpeg_script.display().to_string(),
            max_concurrency: 1,
            max_timeout_ms: 10_000,
            max_output_bytes: 65_536,
            max_stdin_bytes: 4096,
            allowed_env: vec![],
        },
    );
    mf.timers = TimerPermissionsConfig {
        enabled: true,
        max_timers: 8,
        min_interval_ms: 50,
    };
    mf.mesh = MeshPermissionsConfig {
        enabled: true,
        channels: vec!["render".into()],
        events: vec!["peer_up".into(), "peer_down".into()],
        allow_streams: true,
        max_stream_bytes: 10 * 1024 * 1024,
        max_concurrent_transfers: 4,
    };

    let policy = mf.build_policy().unwrap();
    let mut wasi = mf.wasi_spec().unwrap();
    wasi.env.push((
        "BLENDER_MESH_WORK".into(),
        work_dir.canonicalize().unwrap().display().to_string(),
    ));
    wasi.env.push((
        "BLENDER_MESH_OUTPUT".into(),
        out_dir.canonicalize().unwrap().display().to_string(),
    ));

    let backend = Arc::new(NodeBackend {
        peer_id: peer_id.into(),
        switch: Arc::clone(&switch),
    });
    let prepared = PreparedPlugin::prepare(
        engine,
        wasm,
        Some("blender-mesh"),
        policy,
        wasi,
        backend,
        "{}".into(),
        128 << 20,
        15_000,
    )
    .await
    .unwrap();
    let actor = Arc::new(
        prepared
            .start(Some(&json!({ "worker": worker_setting }).to_string()))
            .await
            .unwrap(),
    );
    switch
        .nodes
        .write()
        .await
        .insert(peer_id.into(), Arc::clone(&actor));
    actor
}

#[tokio::test(flavor = "multi_thread")]
async fn two_node_p2p_remote_render_caches_scene_and_cancels() {
    let wasm = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../plugins/blender-mesh/plugin.wasm");
    if !wasm.is_file() {
        return;
    }

    let root = std::env::temp_dir().join(format!("blender-wasm-p2p-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let bin_dir = root.join("bin");
    let scenes_dir = root.join("scenes");
    std::fs::create_dir_all(&bin_dir).unwrap();
    std::fs::create_dir_all(&scenes_dir).unwrap();

    let fake_blender = bin_dir.join("fake-blender.sh");
    write_script(
        &fake_blender,
        r#"#!/bin/sh
set -eu
out=""; start=""; end=""; probe=0; scene=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --factory-startup) probe=1; shift ;;
    --disable-autoexec) scene="$2"; shift 2 ;;
    -o) out="$2"; shift 2 ;;
    -s) start="$2"; shift 2 ;;
    -e) end="$2"; shift 2 ;;
    *) shift ;;
  esac
done
if [ "$probe" -eq 1 ]; then
  echo 'BM_INFO {"version": "5.3.1", "gpus": ["Remote GPU"]}'
  exit 0
fi
if [ "$(cat "$scene")" = "SLOW-SCENE" ]; then
  sleep 30
  exit 0
fi
dir=$(dirname "$out")
mkdir -p "$dir"
i="$start"
while [ "$i" -le "$end" ]; do
  printf "REMOTE-PNG-%04d" "$i" > "$(printf "%s/frame_%04d.png" "$dir" "$i")"
  i=$((i + 1))
done
"#,
    );
    let fake_ffmpeg = bin_dir.join("fake-ffmpeg.sh");
    write_script(
        &fake_ffmpeg,
        r#"#!/bin/sh
set -eu
last=""
for arg in "$@"; do last="$arg"; done
printf "P2P-MP4" > "$last"
"#,
    );

    let scene = scenes_dir.join("anim.blend");
    std::fs::write(&scene, b"BLENDER-P2P-SCENE").unwrap();
    let slow_scene = scenes_dir.join("slow.blend");
    std::fs::write(&slow_scene, b"SLOW-SCENE").unwrap();
    let canon_scene = scene.canonicalize().unwrap();
    let canon_slow = slow_scene.canonicalize().unwrap();

    let engine = Arc::new(WasmEngine::new(Duration::from_millis(50)).unwrap());
    let switch = Arc::new(MeshSwitch::default());

    let coord = spawn_node(
        Arc::clone(&engine),
        &wasm,
        Arc::clone(&switch),
        "coord-peer",
        false,
        &fake_blender,
        &fake_ffmpeg,
        vec![scenes_dir.clone()],
        root.join("coord-work"),
        root.join("coord-out"),
    )
    .await;
    let worker = spawn_node(
        Arc::clone(&engine),
        &wasm,
        Arc::clone(&switch),
        "worker-peer",
        true,
        &fake_blender,
        &fake_ffmpeg,
        vec![],
        root.join("worker-work"),
        root.join("worker-out"),
    )
    .await;

    // Connect the two nodes with PeerUp -> triggers ping/pong with probed WorkerInfo
    coord
        .push_event(HostEvent::MeshEvent(MeshEvent {
            kind: MeshEventKind::PeerUp,
            local_peer_id: "coord-peer".into(),
            peer: PeerInfo {
                peer_id: "worker-peer".into(),
                vram_bytes: 24 << 30,
                role: "Worker".into(),
                version: "0.81.0".into(),
            },
        }))
        .unwrap();

    let mut discovered = false;
    for _ in 0..60 {
        let w: Value = serde_json::from_str(
            &coord
                .invoke_tool("workers".into(), "{}".into(), None)
                .await
                .unwrap(),
        )
        .unwrap();
        if w["peers"]["worker-peer"]["usable"] == true
            && w["this_node"]["blender_version"] == "5.3.1"
        {
            discovered = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(discovered, "coord did not discover usable remote worker");

    // 1. Remote render: 4 frames in 2 chunks of 2 -> scene fetched ONCE, frames pulled via mesh-streams
    let start_reply: Value = serde_json::from_str(
        &coord
            .invoke_tool(
                "render".into(),
                json!({
                    "scene": canon_scene.display().to_string(),
                    "start": 1,
                    "end": 4,
                    "chunk_size": 2,
                    "use_local": false,
                })
                .to_string(),
                None,
            )
            .await
            .unwrap(),
    )
    .unwrap();
    let job_id = start_reply["job_id"].as_str().unwrap().to_string();
    assert_eq!(start_reply["workers"], json!(["worker-peer"]));

    let mut final_status = Value::Null;
    for _ in 0..100 {
        let s: Value = serde_json::from_str(
            &coord
                .invoke_tool(
                    "render_status".into(),
                    json!({ "job_id": job_id }).to_string(),
                    None,
                )
                .await
                .unwrap(),
        )
        .unwrap();
        if s["state"] == "done" {
            final_status = s;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(final_status["state"], "done", "{final_status}");
    assert_eq!(final_status["frames_done"], 4);
    assert_eq!(final_status["workers"]["worker-peer"]["chunks"], 2);
    assert_eq!(*switch.scene_fetches.lock().unwrap(), 1, "scene must be cached after chunk 1");
    let out_dir = PathBuf::from(final_status["output"].as_str().unwrap());
    assert_eq!(std::fs::read(out_dir.join("frame_0004.png")).unwrap(), b"REMOTE-PNG-0004");
    assert_eq!(std::fs::read(out_dir.join("video.mp4")).unwrap(), b"P2P-MP4");

    // 2. Remote mid-render cancel: starts slow scene, cancels, kills remote Blender cleanly
    let slow_reply: Value = serde_json::from_str(
        &coord
            .invoke_tool(
                "render".into(),
                json!({
                    "scene": canon_slow.display().to_string(),
                    "start": 1,
                    "end": 2,
                    "use_local": false,
                })
                .to_string(),
                None,
            )
            .await
            .unwrap(),
    )
    .unwrap();
    let slow_id = slow_reply["job_id"].as_str().unwrap().to_string();
    tokio::time::sleep(Duration::from_millis(250)).await;

    let cancel_reply: Value = serde_json::from_str(
        &coord
            .invoke_tool(
                "cancel_render".into(),
                json!({ "job_id": slow_id }).to_string(),
                None,
            )
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(cancel_reply["state"], "cancelled");
    assert_eq!(cancel_reply["chunks_stopped"], 1);

    coord.shutdown().await;
    worker.shutdown().await;
    std::fs::remove_dir_all(&root).unwrap();
}
