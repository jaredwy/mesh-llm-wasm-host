//! Loopback end-to-end checks for the HTTP hook and the WebSocket host interface.

use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Empty};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use wasmtime_wasi::WasiCtxBuilder;
use wasmtime_wasi_http::WasiHttpHooks;

use mesh_llm_wasm_host::config::{HttpPermissionsConfig, WebSocketPermissionsConfig};
use mesh_llm_wasm_host::host::mesh_llm::plugin::types::PluginError;
use mesh_llm_wasm_host::host::mesh_llm::plugin::websocket::{Host as _, WsEvent, WsMessage};
use mesh_llm_wasm_host::host::{PluginResourceLimiter, PluginState};
use mesh_llm_wasm_host::network::PolicyHttpHooks;
use mesh_llm_wasm_host::policy::PolicyEngine;

mod backend {
    include!("support/null_backend.rs");
}

fn http_request(url: &str) -> http::Request<wasmtime_wasi_http::WasiBody> {
    http::Request::get(url)
        .body(Empty::new().map_err(|_| unreachable!()).boxed_unsync())
        .unwrap()
}

#[tokio::test]
async fn http_hook_allows_listed_and_denies_others() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (mut sock, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let _ = sock.read(&mut buf).await;
                let _ = sock
                    .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\nconnection: close\r\n\r\nhello")
                    .await;
            });
        }
    });

    let policy = HttpPermissionsConfig {
        enabled: true,
        allowed_hosts: vec![format!("127.0.0.1:{port}")],
        allow_insecure_http: true,
        ..Default::default()
    }
    .to_policy()
    .unwrap();
    let mut hooks = PolicyHttpHooks::new("test", &policy);

    let fut = hooks.send_request(
        http_request(&format!("http://127.0.0.1:{port}/api/kernels")),
        None,
        Box::new(async { Ok(()) }),
    );
    let (resp, _io) = Box::into_pin(fut).await.expect("allowed request succeeds");
    assert_eq!(resp.status(), 200);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"hello");

    // wrong port, wrong host, https-only host over http
    for url in [
        format!("http://127.0.0.1:{}/", port.wrapping_add(1)),
        "http://example.com/".to_string(),
        format!("http://localhost:{port}/"),
    ] {
        let fut = hooks.send_request(http_request(&url), None, Box::new(async { Ok(()) }));
        let err = Box::into_pin(fut).await.err().expect("denied");
        assert!(
            matches!(err, wasmtime_wasi_http::Error::HttpRequestDenied),
            "{url}: {err:?}"
        );
    }
}

#[tokio::test]
async fn http_hook_caps_response_size() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 2048];
        let _ = sock.read(&mut buf).await;
        let body = vec![b'x'; 4096];
        let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n", body.len());
        let _ = sock.write_all(head.as_bytes()).await;
        let _ = sock.write_all(&body).await;
    });

    let mut policy = HttpPermissionsConfig {
        enabled: true,
        allowed_hosts: vec![format!("127.0.0.1:{port}")],
        allow_insecure_http: true,
        ..Default::default()
    }
    .to_policy()
    .unwrap();
    policy.max_response_bytes = 1024;
    let mut hooks = PolicyHttpHooks::new("test", &policy);
    let fut = hooks.send_request(
        http_request(&format!("http://127.0.0.1:{port}/")),
        None,
        Box::new(async { Ok(()) }),
    );
    let (resp, _io) = Box::into_pin(fut).await.unwrap();
    assert!(resp.into_body().collect().await.is_err());
}

fn ws_state(port: u16, max_connections: usize) -> PluginState {
    let mut policy = PolicyEngine::default_deny();
    policy.websocket = WebSocketPermissionsConfig {
        enabled: true,
        allowed_hosts: vec![format!("127.0.0.1:{port}")],
        allow_insecure_ws: true,
        max_connections_per_plugin: max_connections,
        max_frame_bytes: 1024,
        ..Default::default()
    }
    .to_policy()
    .unwrap();
    PluginState::new(
        "ws-test",
        policy,
        Arc::new(backend::NullBackend),
        WasiCtxBuilder::new().build(),
        PluginResourceLimiter {
            max_memory_bytes: 1 << 20,
            max_table_elements: 1024,
        },
    )
}

#[tokio::test]
async fn websocket_round_trip_and_limits() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (sock, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
                while let Some(Ok(msg)) = ws.next().await {
                    if msg.is_text() || msg.is_binary() {
                        ws.send(msg).await.unwrap();
                    } else if msg.is_close() {
                        break;
                    }
                }
            });
        }
    });

    let mut state = ws_state(port, 1);

    // denied before any socket is opened
    assert!(matches!(
        state.connect("ws://127.0.0.1:1/".into(), vec![]).await,
        Err(PluginError::PermissionDenied(_))
    ));
    assert!(matches!(
        state.connect("ws://example.com/".into(), vec![]).await,
        Err(PluginError::PermissionDenied(_))
    ));

    let url = format!("ws://127.0.0.1:{port}/api/kernels/k1/channels");
    let conn = state.connect(url.clone(), vec![]).await.unwrap();

    // connection cap
    assert!(matches!(
        state.connect(url, vec![]).await,
        Err(PluginError::RateLimited(_))
    ));

    state.send(conn, WsMessage::Text("ping".into())).await.unwrap();
    match state.receive(conn, Some(2_000)).await.unwrap() {
        Some(WsEvent::Message(WsMessage::Text(t))) => assert_eq!(t, "ping"),
        other => panic!("unexpected {other:?}"),
    }

    // nothing queued -> timeout yields None
    assert!(state.receive(conn, Some(50)).await.unwrap().is_none());

    // oversize outbound frame rejected locally
    assert!(matches!(
        state.send(conn, WsMessage::Binary(vec![0; 4096])).await,
        Err(PluginError::InvalidArgument(_))
    ));

    state.close(conn, Some(1000), Some("bye".into())).await.unwrap();
    assert!(matches!(
        state.send(conn, WsMessage::Text("x".into())).await,
        Err(PluginError::NotFound(_))
    ));
}

#[tokio::test]
async fn websocket_denied_without_grant() {
    let mut state = PluginState::new(
        "no-grant",
        PolicyEngine::default_deny(),
        Arc::new(backend::NullBackend),
        WasiCtxBuilder::new().build(),
        PluginResourceLimiter {
            max_memory_bytes: 1 << 20,
            max_table_elements: 1024,
        },
    );
    assert!(matches!(
        state.connect("wss://example.com/".into(), vec![]).await,
        Err(PluginError::PermissionDenied(_))
    ));
}
