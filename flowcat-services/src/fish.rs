// SPDX-License-Identifier: Apache-2.0
//! Server-side Fish v1 WebSocket handshake and named MessagePack maps.
use flowcat_core::{FlowcatError, Result};
use serde::{de::DeserializeOwned, Serialize};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{
        client::IntoClientRequest,
        http::{HeaderValue, Request},
        protocol::WebSocketConfig,
        Error, Message,
    },
    MaybeTlsStream, WebSocketStream,
};

const LIMIT: usize = 1024 * 1024;

fn invalid() -> FlowcatError {
    FlowcatError::Protocol("invalid Fish MessagePack event".into())
}

fn request(path: &str, key: &str, model: &str) -> Result<Request<()>> {
    let bad = || FlowcatError::Session("invalid Fish credentials or model".into());
    if key.is_empty() || model.is_empty() || !key.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(bad());
    }
    let mut r = format!("wss://api.fish.audio{path}")
        .into_client_request()
        .map_err(|_| bad())?;
    let mut auth = HeaderValue::from_str(&format!("Bearer {key}")).map_err(|_| bad())?;
    auth.set_sensitive(true);
    r.headers_mut().insert("authorization", auth);
    r.headers_mut()
        .insert("model", HeaderValue::from_str(model).map_err(|_| bad())?);
    Ok(r)
}

fn handshake_error(e: Error) -> FlowcatError {
    match e {
        Error::Http(r) => {
            let status = r.status().as_u16();
            let retry = r
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<u64>().ok());
            let reason = match status {
                401 | 403 => "authentication failed",
                429 => "rate or concurrency limit",
                402 => "insufficient credit",
                _ => "connection refused",
            };
            FlowcatError::Network(format!(
                "Fish HTTP {status} {reason}, retry seconds {retry:?}"
            ))
        }
        _ => FlowcatError::Network("Fish WebSocket connection failed".into()),
    }
}

pub(crate) async fn connect(
    path: &str,
    key: &str,
    model: &str,
) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>> {
    let cfg = WebSocketConfig::default()
        .max_message_size(Some(LIMIT))
        .max_frame_size(Some(LIMIT));
    let open = connect_async_with_config(request(path, key, model)?, Some(cfg), true);
    tokio::time::timeout(std::time::Duration::from_secs(10), open)
        .await
        .map_err(|_| FlowcatError::Network("Fish connection timeout".into()))?
        .map(|(socket, _)| socket)
        .map_err(handshake_error)
}

pub(crate) fn encode<T: Serialize>(value: &T) -> Result<Message> {
    let bytes = rmp_serde::to_vec_named(value).map_err(|_| invalid())?;
    if bytes.len() > LIMIT {
        return Err(invalid());
    }
    Ok(Message::binary(bytes))
}

pub(crate) fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    if bytes.len() > LIMIT || !matches!(bytes.first(), Some(0x80..=0x8f | 0xde | 0xdf)) {
        return Err(invalid());
    }
    let mut d = rmp_serde::Deserializer::new(std::io::Cursor::new(bytes));
    d.set_max_depth(32);
    let event = T::deserialize(&mut d).map_err(|_| invalid())?;
    if d.position() != bytes.len() as u64 {
        return Err(invalid());
    }
    Ok(event)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejected_upgrade() {
        for status in [401, 403, 429] {
            let response = tokio_tungstenite::tungstenite::http::Response::builder()
                .status(status)
                .header("retry-after", "5")
                .body(Some(b"secret".to_vec()))
                .unwrap();
            let msg = handshake_error(Error::Http(Box::new(response))).to_string();
            assert!(msg.contains(&status.to_string()) && !msg.contains("secret"));
        }
    }
    #[test]
    fn wire() {
        let req = request("/v1/asr/realtime", "secret", "transcribe-stream-2").unwrap();
        assert!(req.headers()["authorization"].is_sensitive());
        assert_eq!(req.headers()["model"], "transcribe-stream-2");
        let data = encode(&serde_json::json!({"type":"audio_done"}))
            .unwrap()
            .into_data();
        assert_eq!(data[0], 0x81);
        assert!(decode::<serde_json::Value>(&[0x80, 0x00]).is_err());
    }
}
