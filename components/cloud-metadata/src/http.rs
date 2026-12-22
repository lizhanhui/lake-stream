//! Lightweight, proxy-free HTTP/1.1 client tailored for link-local cloud IMDS
//! endpoints (e.g., `169.254.169.254`, `169.254.0.23`, `100.100.100.200`).
//!
//! Connecting directly over `tokio::net::TcpStream` avoids proxy environment
//! variables (`HTTP_PROXY`/`ALL_PROXY`) interfering with link-local IMDS calls
//! and keeps the crate free of heavy TLS/HTTP client dependencies.

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::{HttpSnafu, MetadataError, TimeoutSnafu};

/// Hard cap on IMDS response size (1 MiB) to protect against malformed replies.
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;

/// Raw HTTP/1.1 response returned by [`ImdsHttpClient`].
#[derive(Clone, Debug)]
pub struct HttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

impl HttpResponse {
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).trim().to_owned()
    }
}

/// Minimal HTTP/1.1 client bound to a base endpoint (`http://host[:port]`).
#[derive(Clone, Debug)]
pub struct ImdsHttpClient {
    host_header: String,
    connect_addr: String,
    connect_timeout: Duration,
    request_timeout: Duration,
}

impl ImdsHttpClient {
    /// Construct a client targeting `base_url` (accepts `http://host[:port]` or
    /// bare `host[:port]`).
    pub fn new(base_url: &str, connect_timeout: Duration, request_timeout: Duration) -> Self {
        let stripped = base_url
            .trim()
            .trim_end_matches('/')
            .strip_prefix("http://")
            .unwrap_or_else(|| base_url.trim().trim_end_matches('/'));
        let (host_header, connect_addr) = if has_port(stripped) {
            (stripped.to_owned(), stripped.to_owned())
        } else {
            (stripped.to_owned(), format!("{stripped}:80"))
        };
        Self {
            host_header,
            connect_addr,
            connect_timeout,
            request_timeout,
        }
    }

    pub async fn get(
        &self,
        path: &str,
        headers: &[(&str, &str)],
    ) -> Result<HttpResponse, MetadataError> {
        self.request("GET", path, headers).await
    }

    pub async fn put(
        &self,
        path: &str,
        headers: &[(&str, &str)],
    ) -> Result<HttpResponse, MetadataError> {
        self.request("PUT", path, headers).await
    }

    /// Fetch a UTF-8 text endpoint, returning `Ok(None)` on 404/403/405.
    pub async fn get_optional_text(
        &self,
        path: &str,
        headers: &[(&str, &str)],
    ) -> Result<Option<String>, MetadataError> {
        let resp = self.get(path, headers).await?;
        match resp.status {
            200 => {
                let text = resp.text();
                Ok((!text.is_empty()).then_some(text))
            }
            403..=405 => Ok(None),
            status => HttpSnafu {
                message: format!("GET {path} returned unexpected HTTP {status}"),
            }
            .fail(),
        }
    }

    async fn request(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
    ) -> Result<HttpResponse, MetadataError> {
        let mut stream =
            tokio::time::timeout(self.connect_timeout, TcpStream::connect(&self.connect_addr))
                .await
                .map_err(|_| {
                    TimeoutSnafu {
                        message: format!("connect to {}", self.connect_addr),
                    }
                    .build()
                })?
                .map_err(|e| {
                    HttpSnafu {
                        message: format!("connect to {}: {e}", self.connect_addr),
                    }
                    .build()
                })?;

        let mut req = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n",
            self.host_header
        );
        if method == "PUT" {
            req.push_str("Content-Length: 0\r\n");
        }
        for (k, v) in headers {
            req.push_str(k);
            req.push_str(": ");
            req.push_str(v);
            req.push_str("\r\n");
        }
        req.push_str("\r\n");

        tokio::time::timeout(self.request_timeout, async {
            stream.write_all(req.as_bytes()).await.map_err(|e| {
                HttpSnafu {
                    message: format!("write request {method} {path}: {e}"),
                }
                .build()
            })?;
            let mut buf = Vec::with_capacity(1024);
            let mut chunk = [0u8; 4096];
            loop {
                let n = stream.read(&mut chunk).await.map_err(|e| {
                    HttpSnafu {
                        message: format!("read response {method} {path}: {e}"),
                    }
                    .build()
                })?;
                if n == 0 {
                    break;
                }
                if buf.len() + n > MAX_RESPONSE_BYTES {
                    return HttpSnafu {
                        message: format!("response for {path} exceeded {MAX_RESPONSE_BYTES} bytes"),
                    }
                    .fail();
                }
                buf.extend_from_slice(&chunk[..n]);
            }
            parse_http_response(&buf)
        })
        .await
        .map_err(|_| {
            TimeoutSnafu {
                message: format!("{method} {path} on {}", self.connect_addr),
            }
            .build()
        })?
    }
}

fn has_port(host_port: &str) -> bool {
    if let Some(rest) = host_port.strip_prefix('[') {
        rest.find(']')
            .is_some_and(|idx| rest[idx + 1..].starts_with(':'))
    } else {
        host_port.contains(':')
    }
}

fn parse_http_response(raw: &[u8]) -> Result<HttpResponse, MetadataError> {
    let header_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| {
            HttpSnafu {
                message: "malformed HTTP response: missing header terminator".to_owned(),
            }
            .build()
        })?;
    let header_str = std::str::from_utf8(&raw[..header_end]).map_err(|e| {
        HttpSnafu {
            message: format!("non-UTF8 HTTP response headers: {e}"),
        }
        .build()
    })?;
    let mut lines = header_str.split("\r\n");
    let status_line = lines.next().ok_or_else(|| {
        HttpSnafu {
            message: "empty HTTP response".to_owned(),
        }
        .build()
    })?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| {
            HttpSnafu {
                message: format!("invalid HTTP status line: {status_line}"),
            }
            .build()
        })?;

    let mut is_chunked = false;
    let mut content_length: Option<usize> = None;
    for line in lines {
        if let Some((name, val)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("transfer-encoding")
                && val.to_ascii_lowercase().contains("chunked")
            {
                is_chunked = true;
            } else if name.eq_ignore_ascii_case("content-length") {
                content_length = val.trim().parse().ok();
            }
        }
    }

    let raw_body = &raw[header_end + 4..];
    let body = if is_chunked {
        decode_chunked(raw_body)?
    } else if let Some(len) = content_length {
        raw_body[..raw_body.len().min(len)].to_vec()
    } else {
        raw_body.to_vec()
    };
    Ok(HttpResponse { status, body })
}

fn decode_chunked(mut input: &[u8]) -> Result<Vec<u8>, MetadataError> {
    let mut out = Vec::new();
    while let Some(crlf) = input.windows(2).position(|w| w == b"\r\n") {
        let size_hex = std::str::from_utf8(&input[..crlf])
            .ok()
            .and_then(|s| s.split(';').next())
            .map(str::trim)
            .ok_or_else(|| {
                HttpSnafu {
                    message: "invalid chunked encoding header".to_owned(),
                }
                .build()
            })?;
        let chunk_len = usize::from_str_radix(size_hex, 16).map_err(|e| {
            HttpSnafu {
                message: format!("invalid chunk size '{size_hex}': {e}"),
            }
            .build()
        })?;
        input = &input[crlf + 2..];
        if chunk_len == 0 {
            break;
        }
        if input.len() < chunk_len {
            return HttpSnafu {
                message: "truncated chunked HTTP body".to_owned(),
            }
            .fail();
        }
        out.extend_from_slice(&input[..chunk_len]);
        input = &input[chunk_len..];
        if let Some(rest) = input.strip_prefix(b"\r\n") {
            input = rest;
        }
    }
    Ok(out)
}
