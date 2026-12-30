//! Minimal Jupyter Server REST client over `wasi:http/outgoing-handler`.
//!
//! Every request is intercepted and policy-checked by the host's
//! `PolicyHttpHooks` (allowlisted host/port, DNS pinning, no auto-redirects,
//! bounded response size).

use serde_json::{json, Value};
use wasip2::http::outgoing_handler;
use wasip2::http::types::{
    ErrorCode, Fields, Method, OutgoingBody, OutgoingRequest, RequestOptions, Scheme,
};
use wasip2::io::streams::StreamError;

use crate::types::{redact_secret, EndpointScheme, JupyterEndpoint, KernelId, KernelName, KernelSummary};

const MAX_READ_CHUNK: u64 = 64 * 1024;
const MAX_REST_BODY_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug)]
pub struct HttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

#[derive(Debug)]
pub enum HttpError {
    PermissionDenied(String),
    Timeout,
    NotFound(String),
    Transport(String),
    UnexpectedStatus { status: u16, body: String },
}

pub fn list_kernelspecs(
    endpoint: &JupyterEndpoint,
    token: Option<&str>,
    timeout_ms: u64,
) -> Result<Vec<String>, HttpError> {
    let resp = send_json(
        endpoint,
        Method::Get,
        &endpoint.api_path("/api/kernelspecs"),
        token,
        None,
        timeout_ms,
    )?;
    ensure_success(&resp, token)?;
    let val: Value = serde_json::from_slice(&resp.body)
        .map_err(|e| HttpError::Transport(format!("invalid kernelspecs JSON: {e}")))?;
    let mut names: Vec<String> = val
        .get("kernelspecs")
        .and_then(Value::as_object)
        .map(|obj| obj.keys().cloned().collect())
        .unwrap_or_default();
    names.sort();
    Ok(names)
}

pub fn list_kernels(
    endpoint: &JupyterEndpoint,
    token: Option<&str>,
    timeout_ms: u64,
) -> Result<Vec<KernelSummary>, HttpError> {
    let resp = send_json(
        endpoint,
        Method::Get,
        &endpoint.api_path("/api/kernels"),
        token,
        None,
        timeout_ms,
    )?;
    ensure_success(&resp, token)?;
    serde_json::from_slice(&resp.body)
        .map_err(|e| HttpError::Transport(format!("invalid kernels JSON: {e}")))
}

pub fn start_kernel(
    endpoint: &JupyterEndpoint,
    token: Option<&str>,
    kernel_name: &KernelName,
    timeout_ms: u64,
) -> Result<KernelSummary, HttpError> {
    let payload = json!({ "name": kernel_name.as_str() }).to_string();
    let resp = send_json(
        endpoint,
        Method::Post,
        &endpoint.api_path("/api/kernels"),
        token,
        Some(payload.as_bytes()),
        timeout_ms,
    )?;
    ensure_success(&resp, token)?;
    serde_json::from_slice(&resp.body)
        .map_err(|e| HttpError::Transport(format!("invalid start_kernel JSON: {e}")))
}

pub fn interrupt_kernel(
    endpoint: &JupyterEndpoint,
    token: Option<&str>,
    kernel_id: &KernelId,
    timeout_ms: u64,
) -> Result<(), HttpError> {
    let path = endpoint.api_path(&format!("/api/kernels/{}/interrupt", kernel_id.as_str()));
    let resp = send_json(endpoint, Method::Post, &path, token, None, timeout_ms)?;
    ensure_success(&resp, token)
}

pub fn stop_kernel(
    endpoint: &JupyterEndpoint,
    token: Option<&str>,
    kernel_id: &KernelId,
    timeout_ms: u64,
) -> Result<(), HttpError> {
    let path = endpoint.api_path(&format!("/api/kernels/{}", kernel_id.as_str()));
    let resp = send_json(endpoint, Method::Delete, &path, token, None, timeout_ms)?;
    ensure_success(&resp, token)
}

fn ensure_success(resp: &HttpResponse, token: Option<&str>) -> Result<(), HttpError> {
    if (200..300).contains(&resp.status) {
        return Ok(());
    }
    let body = redact_secret(&String::from_utf8_lossy(&resp.body), token);
    let snippet: String = body.chars().take(512).collect();
    if resp.status == 404 {
        return Err(HttpError::NotFound(format!(
            "Jupyter returned 404: {snippet}"
        )));
    }
    Err(HttpError::UnexpectedStatus {
        status: resp.status,
        body: snippet,
    })
}

fn send_json(
    endpoint: &JupyterEndpoint,
    method: Method,
    path_with_query: &str,
    token: Option<&str>,
    body: Option<&[u8]>,
    timeout_ms: u64,
) -> Result<HttpResponse, HttpError> {
    let headers = Fields::new();
    let _ = headers.set("accept", &[b"application/json".to_vec()]);
    if body.is_some() {
        let _ = headers.set("content-type", &[b"application/json".to_vec()]);
    }
    if let Some(tok) = token.filter(|t| !t.is_empty()) {
        let value = format!("token {tok}");
        headers
            .set("authorization", &[value.into_bytes()])
            .map_err(|e| HttpError::Transport(format!("invalid auth header: {e:?}")))?;
    }

    let req = OutgoingRequest::new(headers);
    req.set_method(&method)
        .map_err(|()| HttpError::Transport("failed to set HTTP method".into()))?;
    let scheme = match endpoint.scheme {
        EndpointScheme::Http => Scheme::Http,
        EndpointScheme::Https => Scheme::Https,
    };
    req.set_scheme(Some(&scheme))
        .map_err(|()| HttpError::Transport("failed to set HTTP scheme".into()))?;
    req.set_authority(Some(&endpoint.authority))
        .map_err(|()| HttpError::Transport("failed to set HTTP authority".into()))?;
    req.set_path_with_query(Some(path_with_query))
        .map_err(|()| HttpError::Transport("failed to set HTTP path".into()))?;

    let outgoing_body = req
        .body()
        .map_err(|()| HttpError::Transport("failed to open request body".into()))?;
    if let Some(bytes) = body {
        {
            let stream = outgoing_body
                .write()
                .map_err(|()| HttpError::Transport("failed to open body stream".into()))?;
            let mut offset = 0;
            while offset < bytes.len() {
                let end = (offset + 4096).min(bytes.len());
                stream
                    .blocking_write_and_flush(&bytes[offset..end])
                    .map_err(|e| HttpError::Transport(format!("body write failed: {e:?}")))?;
                offset = end;
            }
        }
    }
    OutgoingBody::finish(outgoing_body, None).map_err(|e| map_http_error(e, token))?;

    let options = RequestOptions::new();
    let timeout_ns = timeout_ms.saturating_mul(1_000_000);
    let _ = options.set_connect_timeout(Some(timeout_ns));
    let _ = options.set_first_byte_timeout(Some(timeout_ns));
    let _ = options.set_between_bytes_timeout(Some(timeout_ns));

    let future = outgoing_handler::handle(req, Some(options))
        .map_err(|e| map_http_error(e, token))?;

    let incoming = loop {
        if let Some(ready) = future.get() {
            let inner = ready.map_err(|()| {
                HttpError::Transport("HTTP response future consumed twice".into())
            })?;
            break inner.map_err(|e| map_http_error(e, token))?;
        }
        let pollable = future.subscribe();
        pollable.block();
    };

    let status = incoming.status();
    let incoming_body = incoming
        .consume()
        .map_err(|()| HttpError::Transport("failed to consume response body".into()))?;
    let mut out = Vec::new();
    {
        let stream = incoming_body
            .stream()
            .map_err(|()| HttpError::Transport("failed to open response stream".into()))?;
        loop {
            match stream.blocking_read(MAX_READ_CHUNK) {
                Ok(chunk) if chunk.is_empty() => continue,
                Ok(chunk) => {
                    if out.len().saturating_add(chunk.len()) > MAX_REST_BODY_BYTES {
                        return Err(HttpError::Transport(
                            "Jupyter HTTP response exceeded guest cap".into(),
                        ));
                    }
                    out.extend_from_slice(&chunk);
                }
                Err(StreamError::Closed) => break,
                Err(StreamError::LastOperationFailed(err)) => {
                    let msg = redact_secret(&err.to_debug_string(), token);
                    return Err(HttpError::Transport(format!("HTTP read failed: {msg}")));
                }
            }
        }
    }
    let _trailers = wasip2::http::types::IncomingBody::finish(incoming_body);

    Ok(HttpResponse { status, body: out })
}

fn map_http_error(err: ErrorCode, token: Option<&str>) -> HttpError {
    match err {
        ErrorCode::HttpRequestDenied | ErrorCode::DestinationIpProhibited => {
            HttpError::PermissionDenied(
                "HTTP request denied by wasm-host policy (check [http] allowed_hosts in plugin.toml)"
                    .into(),
            )
        }
        ErrorCode::ConnectionTimeout
        | ErrorCode::ConnectionReadTimeout
        | ErrorCode::ConnectionWriteTimeout
        | ErrorCode::HttpResponseTimeout
        | ErrorCode::DnsTimeout => HttpError::Timeout,
        other => HttpError::Transport(redact_secret(&format!("{other:?}"), token)),
    }
}
