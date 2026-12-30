//! TLS / mTLS (`tokio-rustls`) and RFC 6455 WebSocket (`ws://` / `wss://`, OASIS §6) transport
//! adapters for `MqttServer`.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use base64::Engine;
use broker_core::errors::{BrokerError, InvalidConfigSnafu};
use bytes::{BufMut, BytesMut};
use rustls::ServerConfig;
use rustls::crypto::aws_lc_rs;
use rustls::server::WebPkiClientVerifier;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use sha1::{Digest, Sha1};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::server::TlsStream;

const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_WS_HTTP_HEADER_BYTES: usize = 8192;
const MAX_WS_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Build a `tokio-rustls` [`TlsAcceptor`] from PEM certificate/key files (and optional CA bundle
/// for mTLS client authentication).
pub fn build_tls_acceptor(
    cert_path: &str,
    key_path: &str,
    ca_path: Option<&str>,
    require_client_cert: bool,
) -> Result<TlsAcceptor, BrokerError> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert_path)
        .map_err(|e| {
            InvalidConfigSnafu {
                message: format!("failed to open MQTT TLS cert '{cert_path}': {e}"),
            }
            .build()
        })?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| {
            InvalidConfigSnafu {
                message: format!("failed to parse MQTT TLS cert '{cert_path}': {e}"),
            }
            .build()
        })?;
    if certs.is_empty() {
        return InvalidConfigSnafu {
            message: format!("MQTT TLS cert file '{cert_path}' contains no certificates"),
        }
        .fail();
    }

    let key = PrivateKeyDer::from_pem_file(key_path).map_err(|e| {
        InvalidConfigSnafu {
            message: format!("failed to load MQTT TLS private key: {e}"),
        }
        .build()
    })?;

    let provider = Arc::new(aws_lc_rs::default_provider());
    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| {
            InvalidConfigSnafu {
                message: format!("TLS protocol version config failed: {e}"),
            }
            .build()
        })?;

    let server_cfg = if let Some(ca) = ca_path.filter(|p| !p.is_empty()) {
        let mut roots = rustls::RootCertStore::empty();
        for cert_res in CertificateDer::pem_file_iter(ca).map_err(|e| {
            InvalidConfigSnafu {
                message: format!("failed to open MQTT TLS CA '{ca}': {e}"),
            }
            .build()
        })? {
            let cert = cert_res.map_err(|e| {
                InvalidConfigSnafu {
                    message: format!("failed to parse MQTT TLS CA '{ca}': {e}"),
                }
                .build()
            })?;
            roots.add(cert).map_err(|e| {
                InvalidConfigSnafu {
                    message: format!("failed to add MQTT TLS CA cert: {e}"),
                }
                .build()
            })?;
        }
        let verifier_builder =
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider);
        let verifier = if require_client_cert {
            verifier_builder.build()
        } else {
            verifier_builder.allow_unauthenticated().build()
        }
        .map_err(|e| {
            InvalidConfigSnafu {
                message: format!("failed to build mTLS client verifier: {e}"),
            }
            .build()
        })?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
    } else {
        builder.with_no_client_auth().with_single_cert(certs, key)
    }
    .map_err(|e| {
        InvalidConfigSnafu {
            message: format!("failed to construct MQTT TLS ServerConfig: {e}"),
        }
        .build()
    })?;

    Ok(TlsAcceptor::from(Arc::new(server_cfg)))
}

/// Extract a client certificate identity (DER Common Name OID `2.5.4.3`, falling back to hex
/// fingerprint prefix) when a client authenticated via mTLS.
pub fn extract_tls_peer_cn<S>(stream: &TlsStream<S>) -> Option<String> {
    let certs = stream.get_ref().1.peer_certificates()?;
    let leaf = certs.first()?;
    extract_der_common_name(leaf.as_ref())
}

/// Minimal DER TLV scan for X.509 `id-at-commonName` (`06 03 55 04 03`) followed by UTF8String /
/// PrintableString / IA5String (`0C`, `13`, `16`).
fn extract_der_common_name(der: &[u8]) -> Option<String> {
    const OID_CN: [u8; 5] = [0x06, 0x03, 0x55, 0x04, 0x03];
    // Scan from the end so Subject CN is preferred over Issuer CN when both appear.
    let mut found: Option<String> = None;
    for i in 0..der.len().saturating_sub(OID_CN.len() + 2) {
        if der[i..i + OID_CN.len()] == OID_CN {
            let tag_pos = i + OID_CN.len();
            let tag = der[tag_pos];
            if matches!(tag, 0x0C | 0x13 | 0x16) {
                let len = der[tag_pos + 1] as usize;
                let start = tag_pos + 2;
                if len < 0x80
                    && start + len <= der.len()
                    && let Ok(s) = std::str::from_utf8(&der[start..start + len])
                {
                    found = Some(s.to_string());
                }
            }
        }
    }
    found
}

/// RFC 6455 WebSocket stream adapter enforcing OASIS MQTT §6 (`[MQTT-6.0.0-1..4]`):
/// - Negotiates `Sec-WebSocket-Protocol: mqtt` exclusively (`[MQTT-6.0.0-3]`, `[MQTT-6.0.0-4]`).
/// - Streams binary data frames (`0x02` / `0x00`) into `AsyncRead` regardless of MQTT packet
///   boundaries (`[MQTT-6.0.0-2]`), and immediately closes on non-binary data frames (`[MQTT-6.0.0-1]`).
/// - Wraps `AsyncWrite` payloads into unmasked RFC 6455 server binary frames (`0x82`).
pub struct WsMqttStream<S> {
    inner: S,
    raw_in: BytesMut,
    decoded_in: BytesMut,
    pending_out: BytesMut,
    eof: bool,
    in_fragmented_binary: bool,
}

impl<S: AsyncRead + AsyncWrite + Unpin> WsMqttStream<S> {
    /// Perform the HTTP/1.1 -> WebSocket upgrade handshake, enforcing `Sec-WebSocket-Protocol: mqtt`.
    pub async fn accept(mut inner: S) -> io::Result<Self> {
        let mut hdr_buf = BytesMut::with_capacity(1024);
        let header_end = loop {
            if let Some(pos) = find_header_end(&hdr_buf) {
                break pos;
            }
            if hdr_buf.len() >= MAX_WS_HTTP_HEADER_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "WebSocket HTTP upgrade header exceeds 8 KiB",
                ));
            }
            let n = inner.read_buf(&mut hdr_buf).await?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "EOF during WebSocket handshake",
                ));
            }
        };

        let header_bytes = hdr_buf.split_to(header_end);
        let header_str = std::str::from_utf8(&header_bytes)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF-8 HTTP headers"))?;

        let mut lines = header_str.split("\r\n");
        let req_line = lines.next().unwrap_or("");
        if !req_line.starts_with("GET ") {
            let _ = inner
                .write_all(b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\n\r\n")
                .await;
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "WebSocket upgrade requires HTTP GET",
            ));
        }

        let mut ws_key: Option<String> = None;
        let mut has_upgrade_ws = false;
        let mut offers_mqtt_subproto = false;

        for line in lines {
            let Some((name, value)) = line.split_once(':') else {
                continue;
            };
            let key = name.trim();
            let val = value.trim();
            if key.eq_ignore_ascii_case("Upgrade") && val.eq_ignore_ascii_case("websocket") {
                has_upgrade_ws = true;
            } else if key.eq_ignore_ascii_case("Sec-WebSocket-Key") {
                ws_key = Some(val.to_string());
            } else if key.eq_ignore_ascii_case("Sec-WebSocket-Protocol") {
                for proto in val.split(',') {
                    if proto.trim() == "mqtt" {
                        offers_mqtt_subproto = true;
                    }
                }
            }
        }

        let Some(ws_key) = ws_key.filter(|_| has_upgrade_ws) else {
            let _ = inner
                .write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
                .await;
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "missing WebSocket upgrade headers",
            ));
        };

        if !offers_mqtt_subproto {
            let _ = inner
                .write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
                .await;
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "WebSocket client did not offer 'mqtt' subprotocol ([MQTT-6.0.0-3])",
            ));
        }

        let mut hasher = Sha1::new();
        hasher.update(ws_key.as_bytes());
        hasher.update(WS_GUID.as_bytes());
        let accept = base64::engine::general_purpose::STANDARD.encode(hasher.finalize());

        let resp = format!(
            "HTTP/1.1 101 Switching Protocols\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Accept: {accept}\r\n\
             Sec-WebSocket-Protocol: mqtt\r\n\r\n"
        );
        inner.write_all(resp.as_bytes()).await?;
        inner.flush().await?;

        if hdr_buf.is_empty() && hdr_buf.capacity() > 4096 {
            hdr_buf = BytesMut::with_capacity(256);
        }
        Ok(Self {
            inner,
            raw_in: hdr_buf,
            decoded_in: BytesMut::with_capacity(256),
            pending_out: BytesMut::new(),
            eof: false,
            in_fragmented_binary: false,
        })
    }

    /// Parse as many complete RFC 6455 frames from `raw_in` as available.
    fn decode_incoming_frames(&mut self) -> io::Result<()> {
        loop {
            if self.raw_in.len() < 2 {
                if self.raw_in.is_empty() && self.raw_in.capacity() > 4096 {
                    self.raw_in = BytesMut::with_capacity(256);
                }
                return Ok(());
            }
            let b0 = self.raw_in[0];
            let b1 = self.raw_in[1];
            let fin = (b0 & 0x80) != 0;
            let rsv = b0 & 0x70;
            if rsv != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "WebSocket RSV bits non-zero",
                ));
            }
            let opcode = b0 & 0x0F;
            let masked = (b1 & 0x80) != 0;
            let len_code = (b1 & 0x7F) as usize;

            let mut offset = 2usize;
            let payload_len = match len_code {
                0..=125 => len_code,
                126 => {
                    if self.raw_in.len() < offset + 2 {
                        return Ok(());
                    }
                    let v =
                        u16::from_be_bytes([self.raw_in[offset], self.raw_in[offset + 1]]) as usize;
                    offset += 2;
                    v
                }
                127 => {
                    if self.raw_in.len() < offset + 8 {
                        return Ok(());
                    }
                    let v = u64::from_be_bytes(self.raw_in[offset..offset + 8].try_into().unwrap())
                        as usize;
                    offset += 8;
                    v
                }
                _ => unreachable!(),
            };
            if payload_len > MAX_WS_FRAME_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "WebSocket frame exceeds max size",
                ));
            }
            let mask_len = if masked { 4 } else { 0 };
            let total_len = offset + mask_len + payload_len;
            if self.raw_in.len() < total_len {
                return Ok(());
            }

            let mut frame = self.raw_in.split_to(total_len);
            let mask = if masked {
                Some([
                    frame[offset],
                    frame[offset + 1],
                    frame[offset + 2],
                    frame[offset + 3],
                ])
            } else {
                None
            };
            let payload = &mut frame[offset + mask_len..total_len];
            if let Some(m) = mask {
                for (i, byte) in payload.iter_mut().enumerate() {
                    *byte ^= m[i & 3];
                }
            }

            match opcode {
                0x02 => {
                    // Binary data frame ([MQTT-6.0.0-1]).
                    self.decoded_in.extend_from_slice(payload);
                    self.in_fragmented_binary = !fin;
                }
                0x00 => {
                    // Continuation frame of a fragmented binary frame.
                    if !self.in_fragmented_binary {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "unexpected WebSocket continuation frame",
                        ));
                    }
                    self.decoded_in.extend_from_slice(payload);
                    if fin {
                        self.in_fragmented_binary = false;
                    }
                }
                0x08 => {
                    // Close frame.
                    encode_ws_frame(0x88, &[], &mut self.pending_out);
                    self.eof = true;
                    return Ok(());
                }
                0x09 => {
                    // Ping -> queue Pong with identical payload.
                    encode_ws_frame(0x8A, payload, &mut self.pending_out);
                }
                0x0A => {
                    // Pong -> ignore.
                }
                _ => {
                    // [MQTT-6.0.0-1]: Text (0x01) or any other data frame MUST close connection!
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "non-binary WebSocket data frame rejected per [MQTT-6.0.0-1]",
                    ));
                }
            }
        }
    }

    fn poll_flush_pending_out(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while !self.pending_out.is_empty() {
            match Pin::new(&mut self.inner).poll_write(cx, &self.pending_out) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "WebSocket underlying write returned 0",
                    )));
                }
                Poll::Ready(Ok(n)) => {
                    let _ = self.pending_out.split_to(n);
                }
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
        if self.pending_out.capacity() > 4096 {
            self.pending_out = BytesMut::new();
        }
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for WsMqttStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        loop {
            // Opportunistically flush any queued Pong / Close control responses.
            if !self.pending_out.is_empty() {
                let _ = self.poll_flush_pending_out(cx)?;
            }
            if !self.decoded_in.is_empty() {
                let to_copy = buf.remaining().min(self.decoded_in.len());
                let slice = self.decoded_in.split_to(to_copy);
                buf.put_slice(&slice);
                if self.decoded_in.is_empty() && self.decoded_in.capacity() > 4096 {
                    self.decoded_in = BytesMut::with_capacity(256);
                }
                return Poll::Ready(Ok(()));
            }
            if self.eof {
                return Poll::Ready(Ok(()));
            }
            let mut tmp = [0u8; 4096];
            let mut rbuf = ReadBuf::new(&mut tmp);
            match Pin::new(&mut self.inner).poll_read(cx, &mut rbuf) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Ready(Ok(())) => {
                    let filled = rbuf.filled();
                    if filled.is_empty() {
                        self.eof = true;
                        return Poll::Ready(Ok(()));
                    }
                    self.raw_in.extend_from_slice(filled);
                    self.decode_incoming_frames()?;
                }
            }
        }
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for WsMqttStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if !self.pending_out.is_empty() {
            match self.poll_flush_pending_out(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Ready(Ok(())) => {}
            }
        }
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        encode_ws_frame(0x82, buf, &mut self.pending_out);
        let _ = self.poll_flush_pending_out(cx)?;
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.poll_flush_pending_out(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let _ = self.poll_flush_pending_out(cx);
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|pos| pos + 4)
}

fn encode_ws_frame(first_byte: u8, payload: &[u8], dst: &mut BytesMut) {
    dst.put_u8(first_byte);
    let len = payload.len();
    if len <= 125 {
        dst.put_u8(len as u8);
    } else if len <= u16::MAX as usize {
        dst.put_u8(126);
        dst.put_u16(len as u16);
    } else {
        dst.put_u8(127);
        dst.put_u64(len as u64);
    }
    dst.extend_from_slice(payload);
}
