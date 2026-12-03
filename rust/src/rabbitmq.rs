use crate::{common, proto::Packet};
use anyhow::{ensure, Context, Result};
use futures_util::StreamExt;
use lapin::{options::*, types::FieldTable, BasicProperties, Channel, Connection, ConnectionProperties};
use prost::Message;
use std::{collections::HashMap, path::Path, time::Duration};
use uuid::Uuid;

const LISP_QUEUE: &str = "demo.lisp.inbox";
const RUST_QUEUE: &str = "demo.rust.inbox";
// Set actual credentials locally; percent-encode special characters in the URL password.
const AMQP_URL: &str = "amqps://exchange_demo:YOUR_PASSWORD@romach.space:5671/exchange_demo";
// Entire AMQP body <= 4 MiB, including the 12-byte chunk header.
const CHUNK: usize = 4 * 1024 * 1024 - 12;
const MAX_WIRE: usize = common::MAX + 1024 * 1024;
const RABBITMQ_TIMEOUT: Duration = Duration::from_secs(1800);
// Only one inbox dispatcher per Rust process, including legacy exchange() calls.
static SESSION_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn connect() -> Result<Connection> {
    Ok(Connection::connect(AMQP_URL, ConnectionProperties::default()).await?)
}

async fn declare_queues(ch: &Channel) -> Result<()> {
    for name in [LISP_QUEUE, RUST_QUEUE] {
        ch.queue_declare(name, QueueDeclareOptions {
            durable: true, exclusive: false, auto_delete: false, ..Default::default()
        }, FieldTable::default()).await?;
    }
    Ok(())
}

// A request has reply_to = sender's fixed inbox; a response has no reply_to.
// Packet.status must be empty for requests, nonempty for responses.
async fn publish(ch: &Channel, p: &Packet, request: bool) -> Result<()> {
    ensure!(request == p.status.is_empty(), "invalid packet kind");
    let mut props = BasicProperties::default()
        .with_content_type("application/protobuf".into())
        .with_delivery_mode(2)
        .with_correlation_id(p.id.clone().into());
    if request { props = props.with_reply_to(RUST_QUEUE.into()); }
    println!("[RABBIT] PUBLISH {} {} {} bytes", if request { "REQUEST" } else { "RESPONSE" }, p.id, p.data.len());
    let wire = p.encode_to_vec();
    let total = wire.chunks(CHUNK).len();
    for (i, chunk) in wire.chunks(CHUNK).enumerate() {
        let mut body = Vec::with_capacity(12 + chunk.len());
        body.extend_from_slice(b"RCH1");
        body.extend_from_slice(&(i as u32).to_be_bytes());
        body.extend_from_slice(&(total as u32).to_be_bytes());
        body.extend_from_slice(chunk);
        let confirmation = tokio::time::timeout(RABBITMQ_TIMEOUT, async {
            ch.basic_publish("", LISP_QUEUE, BasicPublishOptions { mandatory: true, ..Default::default() }, &body, props.clone()).await?.await
        }).await.context("RabbitMQ publish/confirm timeout")??;
        ensure!(matches!(confirmation, lapin::publisher_confirm::Confirmation::Ack(None)), "publish not confirmed: {:?}", confirmation);
        println!("[RABBIT] STORED {} {}/{} ({} bytes)", p.id, i+1, total, chunk.len());
    }
    println!("[RABBIT] CONFIRMED {}", p.id);
    Ok(())
}

// Save each chunk before ACK. Keep incomplete transfers on disk across restarts.
async fn stage(id: &str, request: bool, body: &[u8]) -> Result<(std::path::PathBuf, Option<Vec<u8>>)> {
    ensure!(common::safe(id), "invalid correlation ID");
    ensure!(body.len() > 12 && body.len() <= CHUNK+12 && &body[..4] == b"RCH1", "invalid chunk header (old unchunked message?)");
    let i = u32::from_be_bytes(body[4..8].try_into()?) as usize;
    let total = u32::from_be_bytes(body[8..12].try_into()?) as usize;
    ensure!(total > 0 && total <= (MAX_WIRE+CHUNK-1)/CHUNK && i < total, "invalid chunk index/count");
    let data = &body[12..];
    ensure!(i+1 == total || data.len() == CHUNK, "short non-final chunk");
    let dir = Path::new("received").join("rabbitmq-spool").join(if request {"request"} else {"response"}).join(id).join(total.to_string());
    tokio::fs::create_dir_all(&dir).await?;
    let path = dir.join(format!("{i}.part"));
    if path.exists() {
        ensure!(tokio::fs::read(&path).await? == data, "conflicting chunk");
    } else {
        use tokio::io::AsyncWriteExt;
        let tmp = dir.join(format!("{i}.tmp"));
        let mut f = tokio::fs::File::create(&tmp).await?;
        f.write_all(data).await?;
        f.sync_all().await?;
        drop(f);
        tokio::fs::rename(tmp, &path).await?;
    }
    println!("[RABBIT] RECEIVED {id} {}/{}", i+1, total);
    if (0..total).any(|n| !dir.join(format!("{n}.part")).exists()) { return Ok((dir, None)); }
    let mut wire = Vec::with_capacity(total * CHUNK);
    for n in 0..total {
        let part = tokio::fs::read(dir.join(format!("{n}.part"))).await?;
        ensure!(wire.len()+part.len() <= MAX_WIRE, "packet too large");
        wire.extend_from_slice(&part);
    }
    Ok((dir, Some(wire)))
}

// A late/duplicate response must not be mistaken for an incoming job or lost.
// Archive its original wire bytes before acknowledging. Recovery is manual.
async fn archive_response(id: &str, bytes: &[u8]) -> Result<()> {
    let dir = Path::new("received").join("rabbitmq-unmatched");
    tokio::fs::create_dir_all(&dir).await?;
    let path = dir.join(format!("{}-{}.protobuf", id, Uuid::new_v4()));
    tokio::fs::write(&path, bytes).await?;
    println!("[RABBIT] UNMATCHED RESPONSE {} -> {}", id, path.display());
    Ok(())
}

async fn session_inner(conn: &Connection, requests: Vec<Packet>, expected_incoming: usize) -> Result<Vec<Packet>> {
    let ch = conn.create_channel().await?;
    ch.confirm_select(ConfirmSelectOptions::default()).await?;
    declare_queues(&ch).await?;
    ch.basic_qos(1, BasicQosOptions::default()).await?;
    // Exclusive CONSUMER (not exclusive queue): another Rust instance cannot steal replies.
    let mut consumer = ch.basic_consume(RUST_QUEUE, &Uuid::new_v4().to_string(),
        BasicConsumeOptions { exclusive: true, ..Default::default() }, FieldTable::default()).await?;
    let mut pending = HashMap::new();
    let mut replies: Vec<Option<Packet>> = (0..requests.len()).map(|_| None).collect();
    for (i, p) in requests.iter().enumerate() {
        ensure!(common::safe(&p.id) && p.status.is_empty(), "invalid outgoing request");
        ensure!(pending.insert(p.id.clone(), i).is_none(), "duplicate outgoing ID");
    }
    println!("[RABBIT] READY; inbox={RUST_QUEUE}");
    // Publish in order, then receive in any order. Lisp workers can overlap processing.
    for p in &requests { publish(&ch, p, true).await?; }
    drop(requests);
    let mut incoming = 0;
    let deadline = tokio::time::Instant::now() + RABBITMQ_TIMEOUT;
    while !pending.is_empty() || incoming < expected_incoming {
        let d = tokio::time::timeout_at(deadline, consumer.next()).await
            .with_context(|| format!("RabbitMQ reply timeout: {} pending, {incoming}/{expected_incoming} incoming", pending.len()))?
            .context("reply consumer closed")??;
        let reply_to = d.properties.reply_to().as_ref().map(|s| s.as_str()).filter(|s| !s.is_empty());
        let request = reply_to.is_some();
        let id = d.properties.correlation_id().as_ref().context("missing correlation ID")?.as_str();
        ensure!(!request || reply_to == Some(LISP_QUEUE), "invalid reply queue");
        let (dir, wire) = stage(id, request, &d.data).await?;
        let Some(wire) = wire else { d.ack(BasicAckOptions::default()).await?; continue; };
        let p = Packet::decode(wire.as_slice())?;
        ensure!(p.id == id && request == p.status.is_empty(), "invalid packet envelope");
        if request {
            let id = p.id.clone();
            println!("[RABBIT] INCOMING REQUEST {id}");
            let response = match common::process(p, "rabbit-reverse").await {
                Ok(response) => response,
                Err(e) => Packet { id, status: "ERROR".into(), text: e.to_string(), ..Default::default() },
            };
            // ACK only after broker confirms response publication.
            publish(&ch, &response, false).await?;
            d.ack(BasicAckOptions::default()).await?;
            incoming += 1;
        } else if let Some(&i) = pending.get(&p.id) {
            println!("[RABBIT] RESPONSE {} {} {} bytes", p.id, p.status, p.data.len());
            // Save raw response before ACK so a process crash after ACK is recoverable manually.
            let dir = Path::new("received").join("rabbitmq-responses");
            tokio::fs::create_dir_all(&dir).await?;
            tokio::fs::write(dir.join(format!("{}.protobuf", p.id)), &wire).await?;
            d.ack(BasicAckOptions::default()).await?;
            pending.remove(&p.id);
            replies[i] = Some(p);
        } else {
            archive_response(&p.id, &wire).await?;
            d.ack(BasicAckOptions::default()).await?;
        }
        if let Err(e) = tokio::fs::remove_dir_all(&dir).await { eprintln!("[RABBIT] spool cleanup: {e}"); }
    }
    replies.into_iter().map(|p| p.context("missing reply")).collect()
}

async fn session(requests: Vec<Packet>, expected_incoming: usize) -> Result<Vec<Packet>> {
    let _guard = SESSION_LOCK.lock().await;
    let conn = connect().await?;
    let result = session_inner(&conn, requests, expected_incoming).await;
    let close = conn.close(200, "done").await;
    match result { Ok(replies) => { close?; Ok(replies) }, Err(e) => Err(e) }
}

// Keep the old public entry point; parallel callers should use exchange_many.
pub async fn exchange(p: Packet) -> Result<Packet> {
    exchange_many(vec![p]).await?.pop().context("missing reply")
}
pub async fn exchange_many(requests: Vec<Packet>) -> Result<Vec<Packet>> {
    session(requests, 0).await
}
pub async fn reverse() -> Result<()> {
    println!("[RABBIT REVERSE] Start Lisp rabbit-reverse after READY");
    session(Vec::new(), 2).await?;
    Ok(())
}
// Two outgoing requests and two incoming requests within the same session.
pub async fn duplex(requests: Vec<Packet>) -> Result<Vec<Packet>> {
    session(requests, 2).await
}
