//! Jupyter Kernel Wire Protocol v5.3 cell executor over `mesh-llm:plugin/websocket`.

use serde_json::{json, Value};

use crate::mesh_llm::plugin::types::PluginError;
use crate::mesh_llm::plugin::websocket::{self, WsEvent, WsMessage};
use crate::types::{
    random_hex, redact_secret, CellError, CellOutput, ExecutionResult, JupyterEndpoint, KernelId,
    TimeoutMs, MAX_OUTPUTS, MAX_STREAM_CHARS,
};

const POLL_SLICE_MS: u64 = 1_000;

/// Execute `code` on a local Jupyter kernel over its `/api/kernels/{id}/channels` WebSocket.
pub fn execute_cell_local(
    endpoint: &JupyterEndpoint,
    token: Option<&str>,
    local_peer_id: &str,
    kernel_id: &KernelId,
    code: &str,
    timeout: TimeoutMs,
) -> Result<ExecutionResult, PluginError> {
    let session_id = random_hex(16);
    let msg_id = random_hex(16);
    let ws_url = endpoint.ws_channels_url(kernel_id, &session_id, token);

    let conn = websocket::connect(&ws_url, &[]).map_err(|e| sanitize_error(e, token))?;

    let result = run_protocol(
        conn,
        local_peer_id,
        kernel_id,
        &session_id,
        &msg_id,
        code,
        timeout.as_u64(),
        token,
    );

    let _ = websocket::close(conn, Some(1000), Some("done"));
    result
}

#[allow(clippy::too_many_arguments)]
fn run_protocol(
    conn: websocket::Connection,
    local_peer_id: &str,
    kernel_id: &KernelId,
    session_id: &str,
    msg_id: &str,
    code: &str,
    timeout_ms: u64,
    token: Option<&str>,
) -> Result<ExecutionResult, PluginError> {
    let frame = json!({
        "channel": "shell",
        "header": {
            "msg_id": msg_id,
            "username": "jupyter-mesh",
            "session": session_id,
            "date": "",
            "msg_type": "execute_request",
            "version": "5.3",
        },
        "parent_header": {},
        "metadata": {},
        "content": {
            "code": code,
            "silent": false,
            "store_history": true,
            "user_expressions": {},
            "allow_stdin": false,
            "stop_on_error": true,
        },
        "buffers": [],
    });

    websocket::send(conn, &WsMessage::Text(frame.to_string()))
        .map_err(|e| sanitize_error(e, token))?;

    let start_ns = wasip2::clocks::monotonic_clock::now();
    let deadline_ns = start_ns.saturating_add(timeout_ms.saturating_mul(1_000_000));

    let mut stdout = String::new();
    let mut stderr = String::new();
    let mut outputs: Vec<CellOutput> = Vec::new();
    let mut error: Option<CellError> = None;
    let mut status = String::from("ok");
    let mut execution_count: Option<u64> = None;
    let mut got_reply = false;
    let mut got_idle = false;

    while !(got_reply && got_idle) {
        let now_ns = wasip2::clocks::monotonic_clock::now();
        if now_ns >= deadline_ns {
            return Err(PluginError::Timeout);
        }
        let remaining_ms = (deadline_ns - now_ns) / 1_000_000;
        let wait_ms = remaining_ms.clamp(1, POLL_SLICE_MS);

        let Some(event) = websocket::receive(conn, Some(wait_ms))
            .map_err(|e| sanitize_error(e, token))?
        else {
            continue;
        };

        let text = match event {
            WsEvent::Message(WsMessage::Text(t)) => t,
            WsEvent::Message(WsMessage::Binary(_)) => continue,
            WsEvent::Closed(info) => {
                if got_reply {
                    break;
                }
                let detail = info
                    .map(|c| format!("code={} reason={}", c.code, c.reason))
                    .unwrap_or_else(|| "no close frame".into());
                return Err(PluginError::Internal(format!(
                    "kernel websocket closed before execute_reply ({detail})"
                )));
            }
        };

        let Ok(msg) = serde_json::from_str::<Value>(&text) else {
            continue;
        };

        let parent_id = msg
            .get("parent_header")
            .and_then(|h| h.get("msg_id"))
            .and_then(Value::as_str);
        if parent_id != Some(msg_id) {
            continue;
        }

        let channel = msg.get("channel").and_then(Value::as_str).unwrap_or("");
        let msg_type = msg
            .get("header")
            .and_then(|h| h.get("msg_type"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let content = msg.get("content").unwrap_or(&Value::Null);

        match (channel, msg_type) {
            ("iopub", "stream") => {
                let text = content.get("text").and_then(Value::as_str).unwrap_or("");
                match content.get("name").and_then(Value::as_str) {
                    Some("stderr") => push_capped(&mut stderr, text, MAX_STREAM_CHARS),
                    _ => push_capped(&mut stdout, text, MAX_STREAM_CHARS),
                }
            }
            ("iopub", "execute_result") | ("iopub", "display_data") => {
                if outputs.len() < MAX_OUTPUTS {
                    if let Some(ec) = content.get("execution_count").and_then(Value::as_u64) {
                        execution_count = Some(ec);
                    }
                    outputs.push(CellOutput {
                        kind: msg_type.to_string(),
                        data: content.get("data").cloned().unwrap_or(Value::Null),
                        metadata: content
                            .get("metadata")
                            .cloned()
                            .unwrap_or_else(|| json!({})),
                    });
                }
            }
            ("iopub", "error") => {
                status = "error".into();
                let traceback = content
                    .get("traceback")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(ToOwned::to_owned)
                            .collect()
                    })
                    .unwrap_or_default();
                error = Some(CellError {
                    ename: content
                        .get("ename")
                        .and_then(Value::as_str)
                        .unwrap_or("Error")
                        .to_string(),
                    evalue: content
                        .get("evalue")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    traceback,
                });
            }
            ("iopub", "status") => {
                if content.get("execution_state").and_then(Value::as_str) == Some("idle") {
                    got_idle = true;
                }
            }
            ("shell", "execute_reply") => {
                got_reply = true;
                if let Some(st) = content.get("status").and_then(Value::as_str) {
                    status = st.to_string();
                }
                if let Some(ec) = content.get("execution_count").and_then(Value::as_u64) {
                    execution_count = Some(ec);
                }
                if status == "error" && error.is_none() {
                    let traceback = content
                        .get("traceback")
                        .and_then(Value::as_array)
                        .map(|arr| {
                            arr.iter()
                                .filter_map(Value::as_str)
                                .map(ToOwned::to_owned)
                                .collect()
                        })
                        .unwrap_or_default();
                    error = Some(CellError {
                        ename: content
                            .get("ename")
                            .and_then(Value::as_str)
                            .unwrap_or("Error")
                            .to_string(),
                        evalue: content
                            .get("evalue")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                        traceback,
                    });
                }
            }
            _ => {}
        }
    }

    Ok(ExecutionResult {
        status,
        peer_id: local_peer_id.to_string(),
        kernel_id: kernel_id.as_str().to_string(),
        execution_count,
        stdout,
        stderr,
        outputs,
        error,
    })
}

fn push_capped(dst: &mut String, chunk: &str, max_bytes: usize) {
    if dst.len() >= max_bytes {
        return;
    }
    let avail = max_bytes - dst.len();
    if chunk.len() <= avail {
        dst.push_str(chunk);
    } else {
        let mut end = avail;
        while end > 0 && !chunk.is_char_boundary(end) {
            end -= 1;
        }
        dst.push_str(&chunk[..end]);
    }
}

fn sanitize_error(err: PluginError, token: Option<&str>) -> PluginError {
    match err {
        PluginError::PermissionDenied(s) => PluginError::PermissionDenied(redact_secret(&s, token)),
        PluginError::RateLimited(s) => PluginError::RateLimited(redact_secret(&s, token)),
        PluginError::InvalidArgument(s) => PluginError::InvalidArgument(redact_secret(&s, token)),
        PluginError::NotFound(s) => PluginError::NotFound(redact_secret(&s, token)),
        PluginError::Internal(s) => PluginError::Internal(redact_secret(&s, token)),
        PluginError::Timeout => PluginError::Timeout,
    }
}
