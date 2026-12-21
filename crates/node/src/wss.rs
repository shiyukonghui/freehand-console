use crate::trust::validate_scheduler_url;
use fh_protocol::frame::{
    Frame, FrameKind, MAX_FRAME_BYTES, VERSION, fresh_mid, parse_frame, validate_freshness,
};
use fh_protocol::messages::{Hello, HelloAck};
use fh_protocol::secret::SecretString;
use fh_protocol::sign::parse_public_key;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use rustls::pki_types::CertificateDer;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::{Connector, MaybeTlsStream, WebSocketStream};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);

pub struct WsConnection {
    stream: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

pub enum Received {
    Frame(Frame),
    Ping(Vec<u8>),
    Closed,
}

impl WsConnection {
    pub async fn connect(url: &str, api_key: &SecretString) -> Result<Self, String> {
        Self::connect_with_root(url, api_key, None).await
    }

    /// Connect with the normal verified trust store plus one optional DER root.
    /// This never disables certificate or hostname verification.
    pub async fn connect_with_root(
        url: &str,
        api_key: &SecretString,
        extra_root_der: Option<&[u8]>,
    ) -> Result<Self, String> {
        crate::install_crypto_provider();
        let normalized = validate_scheduler_url(url)?;
        let mut request = normalized
            .as_str()
            .into_client_request()
            .map_err(|_| "could not build WebSocket request".to_owned())?;
        let header = format!("Bearer {}", api_key.expose());
        let value = HeaderValue::from_str(&header)
            .map_err(|_| "connection apikey is not a valid HTTP header value".to_owned())?;
        request.headers_mut().insert("authorization", value);
        let connector = Some(Connector::Rustls(Arc::new(build_rustls_config(
            extra_root_der,
        )?)));
        let (stream, _response) = tokio::time::timeout(
            CONNECT_TIMEOUT,
            tokio_tungstenite::connect_async_tls_with_config(request, None, false, connector),
        )
        .await
        .map_err(|_| "scheduler connection timed out".to_owned())?
        .map_err(|error| {
            format!(
                "scheduler connection failed: {}",
                scrub(error.to_string(), api_key)
            )
        })?;
        Ok(Self { stream })
    }

    pub async fn send(&mut self, frame: &Frame) -> Result<(), String> {
        let bytes = frame.encode().map_err(|error| error.to_string())?;
        let text = String::from_utf8(bytes).map_err(|_| "frame was not UTF-8".to_owned())?;
        self.stream
            .send(Message::Text(text.into()))
            .await
            .map_err(|error| format!("websocket send failed: {error}"))
    }

    pub async fn send_ping(&mut self) -> Result<(), String> {
        self.stream
            .send(Message::Ping(Vec::new().into()))
            .await
            .map_err(|error| format!("websocket ping failed: {error}"))
    }

    /// Read one protocol frame. Control pings are answered transparently.
    pub async fn recv(&mut self) -> Result<Received, String> {
        loop {
            let Some(message) = self.stream.next().await else {
                return Ok(Received::Closed);
            };
            let message = message.map_err(|error| format!("websocket receive failed: {error}"))?;
            match message {
                Message::Text(text) => {
                    let bytes = text.as_bytes();
                    if bytes.len() > MAX_FRAME_BYTES {
                        return Err("frame exceeds size limit".to_owned());
                    }
                    let frame = parse_frame(bytes).map_err(|error| error.to_string())?;
                    return Ok(Received::Frame(frame));
                }
                Message::Binary(_) => {
                    return Err("binary websocket frames are not accepted".to_owned());
                }
                Message::Ping(payload) => {
                    self.stream
                        .send(Message::Pong(payload))
                        .await
                        .map_err(|error| format!("websocket pong failed: {error}"))?;
                }
                Message::Pong(_) => continue,
                Message::Close(_) => return Ok(Received::Closed),
                Message::Frame(_) => continue,
            }
        }
    }

    pub async fn close(&mut self) {
        let _ = tokio::time::timeout(Duration::from_secs(2), self.stream.close(None)).await;
    }

    pub fn into_split(self) -> (WsSender, WsReceiver) {
        let (sink, stream) = self.stream.split();
        (WsSender { sink }, WsReceiver { stream })
    }
}

pub struct WsSender {
    sink: SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>,
}

impl WsSender {
    pub async fn send(&mut self, frame: &Frame) -> Result<(), String> {
        let bytes = frame.encode().map_err(|error| error.to_string())?;
        let text = String::from_utf8(bytes).map_err(|_| "frame was not UTF-8".to_owned())?;
        self.sink
            .send(Message::Text(text.into()))
            .await
            .map_err(|error| format!("websocket send failed: {error}"))
    }

    pub async fn send_pong(&mut self, payload: Vec<u8>) -> Result<(), String> {
        self.sink
            .send(Message::Pong(payload.into()))
            .await
            .map_err(|error| format!("websocket pong failed: {error}"))
    }

    pub async fn ping(&mut self) -> Result<(), String> {
        self.sink
            .send(Message::Ping(Vec::new().into()))
            .await
            .map_err(|error| format!("websocket ping failed: {error}"))
    }

    pub async fn close(&mut self) {
        let _ = tokio::time::timeout(Duration::from_secs(2), self.sink.close()).await;
    }
}

pub struct WsReceiver {
    stream: SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>,
}

impl WsReceiver {
    pub async fn recv(&mut self) -> Result<Received, String> {
        loop {
            let Some(message) = self.stream.next().await else {
                return Ok(Received::Closed);
            };
            let message = message.map_err(|error| format!("websocket receive failed: {error}"))?;
            match message {
                Message::Text(text) => {
                    let bytes = text.as_bytes();
                    if bytes.len() > MAX_FRAME_BYTES {
                        return Err("frame exceeds size limit".to_owned());
                    }
                    let frame = parse_frame(bytes).map_err(|error| error.to_string())?;
                    return Ok(Received::Frame(frame));
                }
                Message::Binary(_) => {
                    return Err("binary websocket frames are not accepted".to_owned());
                }
                Message::Ping(payload) => return Ok(Received::Ping(payload.to_vec())),
                Message::Pong(_) => continue,
                Message::Close(_) => return Ok(Received::Closed),
                Message::Frame(_) => continue,
            }
        }
    }
}

pub struct Handshake {
    pub connection: WsConnection,
    pub ack: HelloAck,
    pub ack_mid: String,
}

/// Hello with the default self-update policy enabled. `caps` carries
/// "update" only when the node explicitly allows automatic updates.
pub fn hello_for(node_id: &str) -> Hello {
    hello_for_with_update(node_id, true)
}

pub fn hello_for_with_update(node_id: &str, self_update: bool) -> Hello {
    let mut nonce = [0u8; 16];
    getrandom::fill(&mut nonce).expect("operating system CSPRNG");
    let mut caps = vec![
        "gvx".to_owned(),
        "sha256".into(),
        "chunked".into(),
        "load".into(),
        "scale".into(),
    ];
    if self_update {
        caps.push("update".into());
    }
    Hello {
        v: VERSION,
        node_id: node_id.to_owned(),
        caps,
        client_nonce: hex::encode(nonce),
        version: fh_protocol::version::build_version().to_owned(),
        target: fh_protocol::version::build_target().to_owned(),
    }
}

/// Connect, send hello, and wait for hello_ack. No operational frame is sent
/// and no backend state is touched by this function.
pub async fn handshake(
    url: &str,
    api_key: &SecretString,
    node_id: &str,
    now_ms: i64,
) -> Result<Handshake, String> {
    handshake_with_root(url, api_key, node_id, now_ms, None).await
}

pub async fn handshake_with_root(
    url: &str,
    api_key: &SecretString,
    node_id: &str,
    now_ms: i64,
    extra_root_der: Option<&[u8]>,
) -> Result<Handshake, String> {
    handshake_with_root_and_update(url, api_key, node_id, now_ms, extra_root_der, true).await
}

pub async fn handshake_with_root_and_update(
    url: &str,
    api_key: &SecretString,
    node_id: &str,
    now_ms: i64,
    extra_root_der: Option<&[u8]>,
    self_update: bool,
) -> Result<Handshake, String> {
    let mut connection = WsConnection::connect_with_root(url, api_key, extra_root_der).await?;
    let hello = hello_for_with_update(node_id, self_update);
    let hello_frame = Frame::new(
        FrameKind::Hello,
        fresh_mid(),
        now_ms,
        None,
        serde_json::to_value(&hello).map_err(|e| e.to_string())?,
    );
    connection.send(&hello_frame).await?;
    let deadline = tokio::time::Instant::now() + HANDSHAKE_TIMEOUT;
    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err("handshake timed out waiting for hello_ack".to_owned());
        }
        let received = tokio::time::timeout(deadline - now, connection.recv())
            .await
            .map_err(|_| "handshake timed out waiting for hello_ack".to_owned())??;
        let Received::Frame(frame) = received else {
            return Err("scheduler closed the connection during handshake".to_owned());
        };
        if frame.frame_kind() != Some(FrameKind::HelloAck) {
            return Err("scheduler sent a non-handshake frame before hello_ack".to_owned());
        }
        validate_freshness(&frame, now_ms).map_err(|error| error.to_string())?;
        let ack: HelloAck = serde_json::from_value(frame.body.clone())
            .map_err(|_| "hello_ack body is invalid".to_owned())?;
        parse_public_key(&ack.scheduler_pub)
            .map_err(|error| format!("invalid scheduler_pub: {error}"))?;
        parse_public_key(&ack.task_pub).map_err(|error| format!("invalid task_pub: {error}"))?;
        if ack.session_id.is_empty() || ack.conn_id.is_empty() {
            return Err("hello_ack is missing session_id or conn_id".to_owned());
        }
        return Ok(Handshake {
            connection,
            ack,
            ack_mid: frame.mid,
        });
    }
}

#[allow(deprecated)] // ring provider is explicitly pinned for this client
fn build_rustls_config(
    extra_root_der: Option<&[u8]>,
) -> Result<rustls::ClientConfig, String> {
    let mut roots = rustls::RootCertStore::empty();
    let native = rustls_native_certs::load_native_certs();
    for certificate in native.certs {
        let _ = roots.add(certificate);
    }
    if let Some(der) = extra_root_der {
        roots
            .add(CertificateDer::from(der.to_vec()))
            .map_err(|error| format!("invalid extra TLS root: {error}"))?;
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|error| format!("TLS configuration: {error}"))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(config)
}

fn scrub(mut message: String, secret: &SecretString) -> String {
    if !secret.is_empty() {
        message = message.replace(secret.expose(), "<redacted>");
    }
    message
}

pub fn encode_frame(kind: FrameKind, now_ms: i64, body: Value) -> Result<Frame, String> {
    let frame = Frame::new(kind, fresh_mid(), now_ms, None, body);
    frame.encode().map_err(|e| e.to_string())?;
    Ok(frame)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hello_contains_required_caps_and_random_nonce() {
        let a = hello_for("node");
        let b = hello_for("node");
        assert_eq!(a.v, 1);
        assert_eq!(a.node_id, "node");
        assert_eq!(
            a.caps,
            vec!["gvx", "sha256", "chunked", "load", "scale", "update"]
        );
        assert_eq!(a.version, env!("CARGO_PKG_VERSION"));
        assert_eq!(a.target, fh_protocol::version::build_target());
        let without = hello_for_with_update("node", false);
        assert!(!without.caps.iter().any(|c| c == "update"));
        assert_eq!(without.version, a.version);
        assert!(!a.client_nonce.is_empty());
        assert_ne!(a.client_nonce, b.client_nonce);
    }

    #[test]
    fn rustls_config_builds_without_extra_root_and_with_extra_root() {
        crate::install_crypto_provider();
        assert!(build_rustls_config(None).is_ok());
        assert!(build_rustls_config(Some(b"not-a-cert")).is_err());
    }

    #[test]
    fn connection_errors_scrub_the_api_key() {
        let secret = SecretString::new("s3cret-token");
        let text = scrub("connection failed for s3cret-token".to_owned(), &secret);
        assert!(!text.contains("s3cret-token"));
        assert!(text.contains("<redacted>"));
    }
}
