//! Separate JetStream test; requires async-nats 0.39 (already in Cargo.toml).
use anyhow::{ensure, Context, Result};
use async_nats::jetstream::{self as js, consumer::{pull, AckPolicy}, stream::{Config, DiscardPolicy, RetentionPolicy, StorageType}};
use exchange_demo::{common, proto::Packet};
use futures_util::StreamExt;
use prost::Message;
use std::{path::{Path, PathBuf}, time::{Duration, Instant}};

const NATS_URL: &str = "tls://romach.space:4222";
const NATS_USER: &str = "exchange_demo";
const NATS_PASSWORD: &str = "YOUR_NATS_PASSWORD";
const LISP: &str = "demo.js.lisp";
const RUST: &str = "demo.js.rust";
const LISP_STREAM: &str = "LISP_INBOX";
const RUST_STREAM: &str = "RUST_INBOX";
const LISP_CONSUMER: &str = "lisp_worker";
const RUST_CONSUMER: &str = "rust_worker";
const CHUNK: usize = 4 * 1024 * 1024;
const MAX_WIRE: usize = common::MAX + 1024 * 1024;
const MAX_PARTS: usize = (MAX_WIRE + CHUNK - 1) / CHUNK;
const MAX_STREAM_BYTES: i64 = 1024 * 1024 * 1024;
const ACK_WAIT: Duration = Duration::from_secs(600);
const IO_TIMEOUT: Duration = Duration::from_secs(120);
const TEST_TIMEOUT: Duration = Duration::from_secs(1800);
const SPOOL: &str = "received/jetstream-spool";

async fn benchmark_file() -> Result<Packet> {
    let path = Path::new(common::BENCH_FILE);
    let file = common::file(path).await?;
    anyhow::ensure!(file.data.len() as u64 == tokio::fs::metadata(path).await?.len(), "input file size mismatch");
    println!("[BENCH] FILE: {} | SIZE: {} bytes", path.display(), file.data.len());
    Ok(file)
}

async fn connect() -> Result<js::Context> {
   // ensure!(NATS_PASSWORD != "YOUR_NATS_PASSWORD", "Set NATS_PASSWORD in this file");
    let c = async_nats::ConnectOptions::with_user_and_password(NATS_USER.into(), NATS_PASSWORD.into())
        .require_tls(true).request_timeout(Some(IO_TIMEOUT)).connect(NATS_URL).await?;
    let mut ctx = js::new(c);
    ctx.set_timeout(IO_TIMEOUT);
    Ok(ctx)
}

async fn init(ctx: &js::Context) -> Result<()> {
    for (name, base, durable) in [(LISP_STREAM,LISP,LISP_CONSUMER),(RUST_STREAM,RUST,RUST_CONSUMER)] {
        let filter = format!("{base}.>");
        let stream = ctx.get_or_create_stream(Config {
            name: name.into(), subjects: vec![filter.clone()],
            retention: RetentionPolicy::WorkQueue, storage: StorageType::File,
            discard: DiscardPolicy::New, max_bytes: MAX_STREAM_BYTES,
            max_message_size: CHUNK as i32, ..Default::default()
        }).await?;
        let _: js::consumer::PullConsumer = stream.get_or_create_consumer(durable, pull::Config {
            durable_name: Some(durable.into()), filter_subject: filter,
            ack_policy: AckPolicy::Explicit, ack_wait: ACK_WAIT, max_ack_pending: 64,
            ..Default::default()
        }).await?;
        println!("[JS] READY {name} / {durable}");
    }
    Ok(())
}

async fn publish(ctx: &js::Context, base: &str, packet: &Packet) -> Result<()> {
    let wire = packet.encode_to_vec();
    ensure!(!wire.is_empty(), "empty packet");
    ensure!(wire.len() <= MAX_WIRE, "packet too large: {} > {} bytes", wire.len(), MAX_WIRE);
    ensure!(common::safe(&packet.id), "invalid packet ID: {}", packet.id);
    let transfer = uuid::Uuid::new_v4().simple().to_string();
    let total = wire.chunks(CHUNK).len();
    for (i, chunk) in wire.chunks(CHUNK).enumerate() {
        let subject = format!("{base}.{transfer}.{i}.{total}");
        let ack = ctx.publish(subject, chunk.to_vec().into()).await?.await?;
        println!("[JS] STORED {} {}/{} ({} bytes), seq={}", packet.id, i+1, total, chunk.len(), ack.sequence);
    }
    Ok(())
}

// Persist each chunk before ACK. Keep the spool for restart and diagnostics.
async fn stage(subject: &str, data: &[u8]) -> Result<Option<Packet>> {
    let tail = subject.strip_prefix("demo.js.rust.").context("wrong subject")?;
    let parts: Vec<_> = tail.split('.').collect();
    ensure!(parts.len()==3 && parts[0].len()<=100 && !parts[0].is_empty() && parts[0].bytes().all(|b| b.is_ascii_alphanumeric() || b==b'-'), "invalid transfer ID");
    let i: usize = parts[1].parse()?;
    let total: usize = parts[2].parse()?;
    ensure!(total > 0 && total <= MAX_PARTS,
        "invalid chunk count: subject={subject}, total={total}, max={MAX_PARTS}, max_wire={MAX_WIRE}");
    ensure!(i < total, "invalid chunk index: subject={subject}, index={i}, total={total}");
    ensure!(!data.is_empty() && data.len() <= CHUNK,
        "invalid chunk size: subject={subject}, bytes={}, max={CHUNK}", data.len());
    ensure!(i + 1 == total || data.len() == CHUNK,
        "short non-final chunk: subject={subject}, bytes={}, expected={CHUNK}", data.len());
    let dir = PathBuf::from(SPOOL).join(parts[0]).join(total.to_string());
    tokio::fs::create_dir_all(&dir).await?;
    let path = dir.join(format!("{i}.part"));
    if path.exists() { ensure!(tokio::fs::read(&path).await? == data, "conflicting duplicate"); }
    else {
        use tokio::io::AsyncWriteExt;
        let tmp = dir.join(format!("{i}.tmp"));
        let mut f = tokio::fs::File::create(&tmp).await?;
        f.write_all(data).await?; f.sync_all().await?; drop(f);
        tokio::fs::rename(tmp, &path).await?;
    }
    println!("[JS] RECEIVED {} {}/{}", parts[0], i+1, total);
    if (0..total).any(|n| !dir.join(format!("{n}.part")).exists()) { return Ok(None); }
    let mut wire = Vec::new();
    for n in 0..total {
        let part = tokio::fs::read(dir.join(format!("{n}.part"))).await?;
        ensure!(wire.len()+part.len()<=MAX_WIRE, "wire too large");
        wire.extend(part);
    }
    Ok(Some(Packet::decode(wire.as_slice())?))
}

async fn receive(ctx: &js::Context, expected: &[Packet], reverse: bool) -> Result<()> {
    let stream = ctx.get_stream(RUST_STREAM).await?;
    let consumer: js::consumer::PullConsumer = stream.get_consumer(RUST_CONSUMER).await
        .map_err(|e| anyhow::anyhow!("get consumer: {e}"))?;
    let start = Instant::now();
    let mut done = std::collections::HashSet::new();
    let target = if reverse { 2 } else { expected.len() };
    while done.len()<target {
        ensure!(start.elapsed()<TEST_TIMEOUT, "JetStream test timeout");
        let mut batch = consumer.batch().max_messages(1).expires(Duration::from_secs(5)).messages().await?;
        if let Some(msg) = batch.next().await {
            let msg = msg.map_err(|e| anyhow::anyhow!("receive message: {e}"))?;
            if let Some(p) = stage(msg.subject.as_str(), &msg.payload).await? {
                if reverse && p.status.is_empty() {
                    let id = p.id.clone();
                    let reply = common::process(p, "jetstream-reverse").await?;
                    publish(ctx, LISP, &reply).await?;
                    msg.double_ack().await.map_err(|e| anyhow::anyhow!("double ACK: {e}"))?;
                    done.insert(id);
                } else if !reverse && !p.status.is_empty() {
                    if let Some(req) = expected.iter().find(|x| x.id==p.id) {
                        common::verify(req, &p, "jetstream").await?;
                        msg.double_ack().await.map_err(|e| anyhow::anyhow!("double ACK: {e}"))?;
                        done.insert(p.id);
                    } else { eprintln!("[JS] unmatched reply {}; retained in local spool",p.id); msg.double_ack().await.map_err(|e| anyhow::anyhow!("double ACK: {e}"))?; }
                } else { anyhow::bail!("Unexpected packet {}; not ACKed. Do not mix test modes",p.id); }
            } else { msg.double_ack().await.map_err(|e| anyhow::anyhow!("double ACK: {e}"))?; }
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires configured JetStream server"]
async fn jetstream_init() -> Result<()> { init(&connect().await?).await }

#[tokio::test]
#[ignore = "requires configured JetStream; Lisp may start after publish"]
async fn jetstream_exchange() -> Result<()> {
    // Initialization is excluded from all measured round trips.
    let ctx = connect().await?;
    init(&ctx).await?;
    drop(ctx);
    println!("[JS] limits: file={} wire={} chunk={} max_parts={}", common::MAX, MAX_WIRE, CHUNK, MAX_PARTS);
    let total = Instant::now();
    for round in 1..=common::BENCH_ROUNDS {
        let text = common::text("Привет из Rust!");
        let file = benchmark_file().await?;
        for p in [text, file] {
            let start = Instant::now();
            let ctx = connect().await?;
            publish(&ctx, LISP, &p).await?;
            receive(&ctx, std::slice::from_ref(&p), false).await?;
            common::benchmark_report("jetstream", "rust_to_lisp", round, &p, start.elapsed());
        }
    }
    println!("[JS BENCH] total {:?}", total.elapsed());
    Ok(())
}

#[tokio::test]
#[ignore = "start Lisp jetstream-reverse after READY"]
async fn jetstream_reverse() -> Result<()> {
    let ctx=connect().await?; init(&ctx).await?;
    println!("[JS] READY; start Lisp jetstream-reverse");
    receive(&ctx,&[],true).await
}
