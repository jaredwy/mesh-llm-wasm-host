#![allow(clippy::result_large_err)] // tungstenite handshake callback signature

//! Loads the real mesh-jupyter component and runs `execute_cell` against a fake
//! Jupyter kernel-channels WebSocket.
//!
//! Skipped unless the component exists. Build it first:
//!   cmake --build ~/src/mesh-llm-jupyter-bundle/wasm-plugin/build
//! or point MESH_JUPYTER_WASM at a plugin.wasm.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::Message;

use mesh_llm_wasm_host::hot_reload::{PluginHotLoader, PolicyResolver};
use mesh_llm_wasm_host::policy::PolicyEngine;

mod backend {
    include!("support/null_backend.rs");
}

fn component_path() -> Option<PathBuf> {
    let p = std::env::var_os("MESH_JUPYTER_WASM").map(PathBuf::from).unwrap_or_else(|| {
        PathBuf::from(std::env::var("HOME").unwrap())
            .join("src/mesh-llm-jupyter-bundle/wasm-plugin/build/plugin.wasm")
    });
    p.is_file().then_some(p)
}

fn reply(channel: &str, msg_type: &str, parent: &Value, content: Value) -> Message {
    Message::text(
        json!({
            "channel": channel,
            "header": {"msg_id": format!("srv-{msg_type}"), "msg_type": msg_type,
                       "session": "srv", "username": "kernel", "date": "", "version": "5.3"},
            "parent_header": parent,
            "metadata": {},
            "content": content,
        })
        .to_string(),
    )
}

/// Minimal kernel: answers each execute_request like ipykernel would, plus
/// noise from other requests that the plugin must ignore.
async fn fake_kernel() -> (u16, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let paths = Arc::new(Mutex::new(Vec::new()));
    let seen = paths.clone();
    tokio::spawn(async move {
        loop {
            let (sock, _) = listener.accept().await.unwrap();
            let seen = seen.clone();
            tokio::spawn(async move {
                let cb = |req: &Request, resp: Response| {
                    seen.lock().unwrap().push(req.uri().to_string());
                    Ok(resp)
                };
                let mut ws = tokio_tungstenite::accept_hdr_async(sock, cb).await.unwrap();
                while let Some(Ok(Message::Text(t))) = ws.next().await {
                    let req: Value = serde_json::from_str(&t).unwrap();
                    assert_eq!(req["channel"], "shell");
                    assert_eq!(req["header"]["msg_type"], "execute_request");
                    let parent = req["header"].clone();
                    let code = req["content"]["code"].as_str().unwrap().to_string();
                    let other = json!({"msg_id": "someone-else"});

                    let mut out = vec![
                        reply("iopub", "status", &parent, json!({"execution_state": "busy"})),
                        reply("iopub", "stream", &other, json!({"name": "stdout", "text": "NOT MINE"})),
                    ];
                    if code.contains("raise") {
                        out.push(reply("iopub", "error", &parent, json!({
                            "ename": "ValueError", "evalue": "boom", "traceback": ["tb1", "tb2"]})));
                        out.push(reply("shell", "execute_reply", &parent,
                            json!({"status": "error", "execution_count": 2})));
                    } else {
                        out.push(reply("iopub", "stream", &parent, json!({"name": "stdout", "text": "hello\n"})));
                        out.push(reply("iopub", "stream", &parent, json!({"name": "stderr", "text": "warn\n"})));
                        out.push(reply("iopub", "execute_result", &parent,
                            json!({"data": {"text/plain": "42"}, "execution_count": 1})));
                        out.push(reply("shell", "execute_reply", &parent,
                            json!({"status": "ok", "execution_count": 1})));
                    }
                    out.push(reply("iopub", "status", &parent, json!({"execution_state": "idle"})));
                    for m in out {
                        ws.send(m).await.unwrap();
                    }
                }
            });
        }
    });
    (port, paths)
}

fn resolver() -> PolicyResolver {
    Arc::new(|_, file| match file {
        Some(f) => f.build_policy(),
        None => Ok(PolicyEngine::default_deny()),
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn mesh_jupyter_component_executes_cells() {
    let Some(wasm) = component_path() else {
        eprintln!("skipping: mesh-jupyter plugin.wasm not built");
        return;
    };
    let (port, paths) = fake_kernel().await;

    let dir = tempfile_dir("mesh-jupyter-e2e");
    let plugin_dir = dir.join("mesh-jupyter");
    std::fs::create_dir_all(&plugin_dir).unwrap();
    std::fs::copy(&wasm, plugin_dir.join("plugin.wasm")).unwrap();
    std::fs::write(
        plugin_dir.join("plugin.toml"),
        format!(
            r#"
id = "mesh-jupyter"
max_execution_ms = 20000
[config]
jupyter_url = "http://127.0.0.1:{port}"
token = "s3cret/+"
[http]
enabled = true
allowed_hosts = ["127.0.0.1:{port}"]
allow_insecure_http = true
[websocket]
enabled = true
allowed_hosts = ["127.0.0.1:{port}"]
allow_insecure_ws = true
max_connections_per_plugin = 4
max_frame_bytes = 4194304
"#
        ),
    )
    .unwrap();

    let loader = PluginHotLoader::new(
        &dir,
        Arc::new(backend::NullBackend),
        resolver(),
        64 << 20,
        10_000,
    );
    let report = loader.scan_once().await.unwrap();
    assert_eq!(report.loaded, vec!["mesh-jupyter".to_string()], "{report:?}");
    let plugins = loader.list_plugins().await;
    assert!(plugins[0].tools.iter().any(|t| t.name == "execute_cell"));
    assert_eq!(
        plugins[0].required_permissions,
        vec!["net:websocket".to_string(), "net:http".to_string()]
    );

    let kernel = "0b8a7a52-7d3a-4f63-9b39-1c2d3e4f5a6b";
    let out = loader
        .invoke_tool(
            "mesh-jupyter",
            "execute_cell".into(),
            json!({"kernel_id": kernel, "code": "print('hello'); 42"}).to_string(),
            None,
        )
        .await
        .expect("execute_cell");
    let v: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["status"], "ok");
    assert_eq!(v["stdout"], "hello\n");
    assert_eq!(v["stderr"], "warn\n");
    assert_eq!(v["execution_count"], 1);
    assert_eq!(v["outputs"][0]["data"]["text/plain"], "42");
    assert!(v["error"].is_null());

    let err_out = loader
        .invoke_tool(
            "mesh-jupyter",
            "execute_cell".into(),
            json!({"kernel_id": kernel, "code": "raise ValueError('boom')"}).to_string(),
            None,
        )
        .await
        .unwrap();
    let e: Value = serde_json::from_str(&err_out).unwrap();
    assert_eq!(e["status"], "error");
    assert_eq!(e["error"]["ename"], "ValueError");
    assert_eq!(e["error"]["traceback"], json!(["tb1", "tb2"]));

    // URL shape the component built (and the token is percent-encoded)
    let first = paths.lock().unwrap()[0].clone();
    assert!(
        first.starts_with(&format!("/api/kernels/{kernel}/channels?session_id=")),
        "{first}"
    );
    assert!(first.ends_with("&token=s3cret%2F%2B"), "{first}");

    // argument validation inside the component
    for bad in [
        json!({"kernel_id": "../../api/contents", "code": "x"}),
        json!({"kernel_id": kernel}),
        json!({"kernel_id": kernel, "code": "x", "timeout_ms": 0}),
    ] {
        let r = loader
            .invoke_tool("mesh-jupyter", "execute_cell".into(), bad.to_string(), None)
            .await;
        assert!(
            matches!(r, Err(mesh_llm_wasm_host::host::mesh_llm::plugin::types::PluginError::InvalidArgument(_))),
            "{bad}: {r:?}"
        );
    }

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn mesh_jupyter_refused_without_websocket_grant() {
    let Some(wasm) = component_path() else {
        eprintln!("skipping: mesh-jupyter plugin.wasm not built");
        return;
    };
    let dir = tempfile_dir("mesh-jupyter-nogrant");
    let plugin_dir = dir.join("mesh-jupyter");
    std::fs::create_dir_all(&plugin_dir).unwrap();
    std::fs::copy(&wasm, plugin_dir.join("plugin.wasm")).unwrap();
    std::fs::write(plugin_dir.join("plugin.toml"), "[config]\njupyter_url = \"http://127.0.0.1:1\"\n").unwrap();

    let loader = PluginHotLoader::new(&dir, Arc::new(backend::NullBackend), resolver(), 64 << 20, 10_000);
    let report = loader.scan_once().await.unwrap();
    assert!(report.loaded.is_empty());
    let why = &report.failed[0].1;
    assert!(why.contains("net:http") || why.contains("net:websocket"), "{report:?}");
    std::fs::remove_dir_all(&dir).unwrap();
}

fn tempfile_dir(prefix: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("{prefix}-{}-{:?}", std::process::id(), std::thread::current().id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// Against a real Jupyter server. Opt-in:
///   docker run -d --rm -p 127.0.0.1:8899:8888 -e JUPYTER_TOKEN=$T mesh-jupyter-base:latest
///   MESH_JUPYTER_LIVE_URL=http://127.0.0.1:8899 MESH_JUPYTER_LIVE_TOKEN=$T \
///     cargo test --test jupyter_plugin_e2e live -- --nocapture
#[tokio::test(flavor = "multi_thread")]
async fn live_jupyter_kernel_lifecycle() {
    let (Some(wasm), Ok(url)) = (component_path(), std::env::var("MESH_JUPYTER_LIVE_URL")) else {
        eprintln!("skipping: set MESH_JUPYTER_LIVE_URL (and build plugin.wasm)");
        return;
    };
    let token = std::env::var("MESH_JUPYTER_LIVE_TOKEN").unwrap_or_default();
    let authority = url.trim_start_matches("http://").trim_end_matches('/').to_string();

    let dir = tempfile_dir("mesh-jupyter-live");
    let plugin_dir = dir.join("mesh-jupyter");
    std::fs::create_dir_all(&plugin_dir).unwrap();
    std::fs::copy(&wasm, plugin_dir.join("plugin.wasm")).unwrap();
    std::fs::write(
        plugin_dir.join("plugin.toml"),
        format!(
            r#"
id = "mesh-jupyter"
max_execution_ms = 60000
[config]
jupyter_url = "{url}"
token = "{token}"
[http]
enabled = true
allowed_hosts = ["{authority}"]
allowed_methods = ["GET", "POST", "DELETE"]
allow_insecure_http = true
[websocket]
enabled = true
allowed_hosts = ["{authority}"]
allow_insecure_ws = true
max_connections_per_plugin = 4
max_frame_bytes = 4194304
"#
        ),
    )
    .unwrap();

    let loader = PluginHotLoader::new(&dir, Arc::new(backend::NullBackend), resolver(), 64 << 20, 60_000);
    let report = loader.scan_once().await.unwrap();
    assert_eq!(report.loaded, vec!["mesh-jupyter".to_string()], "{report:?}");
    let tools: Vec<_> = loader.list_plugins().await[0].tools.iter().map(|t| t.name.clone()).collect();
    assert_eq!(
        tools,
        ["list_kernels", "start_kernel", "execute_cell", "interrupt_kernel", "shutdown_kernel"]
    );

    let call = |tool: &str, args: Value| {
        let loader = &loader;
        let tool = tool.to_string();
        async move {
            loader
                .invoke_tool("mesh-jupyter", tool.clone(), args.to_string(), None)
                .await
                .map(|s| serde_json::from_str::<Value>(&s).unwrap())
        }
    };

    let started = call("start_kernel", json!({})).await.expect("start_kernel");
    let id = started["id"].as_str().unwrap().to_string();
    eprintln!("started kernel {id}");

    let listed = call("list_kernels", json!({})).await.unwrap();
    assert!(listed["kernels"].as_array().unwrap().iter().any(|k| k["id"] == id), "{listed}");

    // state persists across cells (fresh Wasm instance per call; kernel holds state)
    let a = call("execute_cell", json!({"kernel_id": id, "code": "x = 21"})).await.unwrap();
    assert_eq!(a["status"], "ok", "{a}");
    let b = call("execute_cell", json!({"kernel_id": id, "code": "print(x * 2)\nx * 3"})).await.unwrap();
    assert_eq!(b["stdout"], "42\n", "{b}");
    assert_eq!(b["outputs"][0]["data"]["text/plain"], "63", "{b}");

    let e = call("execute_cell", json!({"kernel_id": id, "code": "1/0"})).await.unwrap();
    assert_eq!(e["status"], "error");
    assert_eq!(e["error"]["ename"], "ZeroDivisionError", "{e}");

    // a long cell: our timeout fires, interrupt stops it, kernel stays usable
    let slow = call("execute_cell", json!({"kernel_id": id, "code": "import time; time.sleep(30)", "timeout_ms": 1500})).await;
    assert!(matches!(slow, Err(mesh_llm_wasm_host::host::mesh_llm::plugin::types::PluginError::Timeout)), "{slow:?}");
    call("interrupt_kernel", json!({"kernel_id": id})).await.expect("interrupt");
    let after = call("execute_cell", json!({"kernel_id": id, "code": "print('alive')", "timeout_ms": 20000})).await.unwrap();
    assert_eq!(after["stdout"], "alive\n", "{after}");

    call("shutdown_kernel", json!({"kernel_id": id})).await.expect("shutdown");
    let gone = call("execute_cell", json!({"kernel_id": id, "code": "1"})).await;
    assert!(matches!(gone, Err(mesh_llm_wasm_host::host::mesh_llm::plugin::types::PluginError::NotFound(_))), "{gone:?}");
    let missing = call("shutdown_kernel", json!({"kernel_id": id})).await;
    assert!(matches!(missing, Err(mesh_llm_wasm_host::host::mesh_llm::plugin::types::PluginError::NotFound(_))), "{missing:?}");

    std::fs::remove_dir_all(&dir).unwrap();
}
