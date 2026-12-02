use crate::{common, proto::Packet};
use anyhow::{bail, Result};
use futures_util::{SinkExt, StreamExt};
use prost::Message as _;
use tokio_tungstenite::{connect_async, tungstenite::Message};
pub async fn exchange(p: Packet) -> Result<Packet> {
    let (mut ws, _) = connect_async(common::env("WS_URL", "ws://127.0.0.1:8081/exchange")).await?;
    ws.send(Message::Binary(p.encode_to_vec().into())).await?;
    let reply = tokio::time::timeout(common::TIMEOUT, async {
        while let Some(msg) = ws.next().await {
            match msg? {
                Message::Binary(b) => return Ok(Packet::decode(b)?),
                Message::Ping(b) => ws.send(Message::Pong(b)).await?,
                Message::Close(_) => break,
                _ => {}
            }
        }
        bail!("WebSocket closed before response")
    }).await??;
    let _ = ws.close(None).await;
    Ok(reply)
}
// Lisp initiates an application request on the established connection.
pub async fn reverse() -> Result<()> {
    let (mut ws, _) = connect_async(common::env("WS_REVERSE_URL", "ws://127.0.0.1:8081/reverse")).await?;
    for _ in 0..2 {
        let p = loop {
            match tokio::time::timeout(common::TIMEOUT, ws.next()).await?.ok_or_else(|| anyhow::anyhow!("closed"))?? {
                Message::Binary(b) => break Packet::decode(b)?,
                Message::Ping(b) => ws.send(Message::Pong(b)).await?,
                Message::Close(_) => bail!("closed"),
                _ => {}
            }
        };
        let reply = common::process(p, "ws-reverse").await?;
        ws.send(Message::Binary(reply.encode_to_vec().into())).await?;
    }
    // Wait for Lisp to validate both replies and acknowledge the session.
    loop {
        match tokio::time::timeout(common::TIMEOUT, ws.next()).await?.ok_or_else(|| anyhow::anyhow!("closed"))?? {
            Message::Text(t) if t.as_str() == "DONE" => break,
            Message::Text(t) => bail!("reverse verification: {t}"),
            Message::Ping(b) => ws.send(Message::Pong(b)).await?,
            Message::Close(_) => bail!("closed before DONE"),
            _ => {}
        }
    }
    let _ = ws.close(None).await;
    Ok(())
}
