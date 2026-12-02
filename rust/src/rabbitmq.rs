use crate::{common, proto::Packet};
use anyhow::{anyhow, ensure, Context, Result};
use futures_util::StreamExt;
use lapin::{options::*, types::FieldTable, BasicProperties, Channel, Connection, ConnectionProperties};
use prost::Message;
use std::{collections::HashMap, path::Path, time::Duration};
use uuid::Uuid;

const LISP_QUEUE: &str = "demo.lisp.inbox";
const RUST_QUEUE: &str = "demo.rust.inbox";
const RABBITMQ_TIMEOUT: Duration = Duration::from_secs(600);
// Only one inbox dispatcher per Rust process, including legacy exchange() calls.
static SESSION_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn connect() -> Result<Connection> {
    let url = std::env::var("AMQP_URL").context("Set AMQP_URL to amqps://user:password@example.space:5671/exchange_demo")?;
    ensure!(url.starts_with("amqps://"), "AMQPS (TLS) is required");
    Ok(Connection::connect(&url, ConnectionProperties::default()).await?)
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
    let confirmation = tokio::time::timeout(RABBITMQ_TIMEOUT, async {
        ch.basic_publish("", LISP_QUEUE, BasicPublishOptions { mandatory: true, ..Default::default() }, &wire, props).await?.await
    }).await.context("RabbitMQ publish/confirm timeout")??;
    ensure!(matches!(confirmation, lapin::publisher_confirm::Confirmation::Ack(None)), "publish not confirmed: {:?}", confirmation);
    println!("[RABBIT] CONFIRMED {}", p.id);
    Ok(())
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
        let p = match Packet::decode(d.data.as_slice()) {
            Ok(p) => p,
            Err(e) => { d.reject(BasicRejectOptions { requeue: false }).await?; return Err(e.into()); }
        };
        let reply_to = d.properties.reply_to().as_ref().map(|s| s.as_str()).filter(|s| !s.is_empty());
        let request = reply_to.is_some();
        if !common::safe(&p.id)
            || d.properties.correlation_id().as_ref().map(|s| s.as_str()) != Some(p.id.as_str())
            || request != p.status.is_empty()
            || (request && reply_to != Some(LISP_QUEUE)) {
            d.reject(BasicRejectOptions { requeue: false }).await?;
            return Err(anyhow!("invalid AMQP envelope or correlation ID"));
        }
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
            tokio::fs::write(dir.join(format!("{}.protobuf", p.id)), &d.data).await?;
            d.ack(BasicAckOptions::default()).await?;
            pending.remove(&p.id);
            replies[i] = Some(p);
        } else {
            archive_response(&p.id, &d.data).await?;
            d.ack(BasicAckOptions::default()).await?;
        }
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
