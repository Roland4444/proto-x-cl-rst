//! Core NATS TLS request/reply test; large Protobuf packets use bounded fragments.
use anyhow::{anyhow, bail, ensure, Context, Result};
use exchange_demo::{common, proto::Packet};
use futures_util::StreamExt;
use prost::Message;
use std::{path::Path, time::{Duration, Instant}};
use uuid::Uuid;

const LISP: &str = "demo.nats.lisp";
const RUST: &str = "demo.nats.rust";
const CHUNK: usize = 4 * 1024 * 1024;
const MAX_WIRE: usize = common::MAX + 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(600);

// Connection and test file settings. No environment variables required.
const NATS_URL: &str = "tls://romach.space:4222";
const NATS_USER: &str = "exchange_demo";
const NATS_PASSWORD: &str = "YOUR_NATS_PASSWORD";

async fn benchmark_file() -> Result<Packet> {
    let path = Path::new(common::BENCH_FILE);
    let file = common::file(path).await?;
    anyhow::ensure!(file.data.len() as u64 == tokio::fs::metadata(path).await?.len(), "input file size mismatch");
    println!("[BENCH] FILE: {} | SIZE: {} bytes", path.display(), file.data.len());
    Ok(file)
}

async fn connect() -> Result<async_nats::Client> {
    ensure!(NATS_URL.starts_with("tls://"), "TLS required");
 //   ensure!(NATS_PASSWORD != "YOUR_NATS_PASSWORD", "Set NATS_PASSWORD in nats_exchange.rs");
    Ok(async_nats::ConnectOptions::with_user_and_password(
        NATS_USER.to_owned(), NATS_PASSWORD.to_owned())
        .require_tls(true)
        .request_timeout(Some(TIMEOUT))
        .connect(NATS_URL).await?)
}

// A response frame begins with 0 (success) or 1 (UTF-8 error).
async fn rpc(c: &async_nats::Client, base: &str, id: &str, op: &str, data: &[u8]) -> Result<Vec<u8>> {
    let subject = format!("{base}.{id}.{op}");
    let response = c.request(subject, data.to_vec().into()).await
        .with_context(|| format!("NATS {op} failed for {id}"))?;
    match response.payload.split_first() {
        Some((0, data)) => Ok(data.to_vec()),
        Some((1, data)) => bail!("peer {op}: {}", String::from_utf8_lossy(data)),
        _ => bail!("bad response frame"),
    }
}

async fn exchange(c: &async_nats::Client, p: &Packet) -> Result<Packet> {
    let id = Uuid::new_v4().simple().to_string(); // transport ID; Packet.id is the RPC ID
    let wire = p.encode_to_vec();
    ensure!(wire.len() <= MAX_WIRE, "wire packet too large");
    let start = Instant::now();
    println!("[NATS] SEND {} {} wire bytes", p.id, wire.len());
    let result = if wire.len() <= CHUNK {
        rpc(c, LISP, &id, "single", &wire).await?
    } else {
        for (i, part) in wire.chunks(CHUNK).enumerate() {
            ensure!(rpc(c, LISP, &id, "put", part).await?.is_empty(), "bad put ACK");
            println!("[NATS] upload chunk {} ({} bytes)", i + 1, part.len());
        }
        ensure!(rpc(c, LISP, &id, "finish", &[]).await?.is_empty(), "bad finish ACK");
        let mut reply = Vec::new();
        loop {
            let part = rpc(c, LISP, &id, "get", &[]).await?;
            if part.is_empty() { break; }
            ensure!(part.len() <= CHUNK && reply.len() + part.len() <= MAX_WIRE, "oversize reply");
            reply.extend_from_slice(&part);
            println!("[NATS] download {} wire bytes", reply.len());
        }
        reply
    };
    let response = Packet::decode(result.as_slice())?;
    ensure!(response.id == p.id, "correlation mismatch");
    println!("[NATS] {} elapsed {:?}", response.id, start.elapsed());
    Ok(response)
}

// One test receiver, one fragmented transfer at a time. No automatic retry/resume.
struct Transfer { id: String, data: Vec<u8>, offset: usize, ready: bool, touched: Instant }

async fn handle(state: &mut Option<Transfer>, id: &str, op: &str, body: &[u8]) -> Result<(Vec<u8>, bool)> {
    if state.as_ref().is_some_and(|s| s.touched.elapsed() > TIMEOUT) { *state = None; }
    ensure!(body.len() <= CHUNK, "oversize chunk");
    match op {
        "single" => {
            let p = Packet::decode(body)?;
            let response = common::process(p, "nats-reverse").await?.encode_to_vec();
            ensure!(response.len() <= CHUNK + 4096, "single response too large");
            Ok((response, true))
        }
        "put" => {
            ensure!(!body.is_empty(), "empty upload chunk");
            if state.is_none() {
                *state = Some(Transfer { id: id.into(), data: Vec::new(), offset: 0, ready: false, touched: Instant::now() });
            }
            let s = state.as_mut().unwrap();
            ensure!(s.id == id && !s.ready, "another transfer is active or already finished");
            ensure!(s.data.len() + body.len() <= MAX_WIRE, "wire packet too large");
            s.data.extend_from_slice(body);
            s.touched = Instant::now();
            Ok((vec![], false))
        }
        "finish" => {
            ensure!(body.is_empty(), "finish payload must be empty");
            let s = state.as_ref().context("missing transfer")?;
            ensure!(s.id == id && !s.ready, "wrong transfer or phase");
            let s = state.take().unwrap();
            let p = Packet::decode(s.data.as_slice())?;
            drop(s);
            let response = common::process(p, "nats-reverse").await?.encode_to_vec();
            ensure!(response.len() <= MAX_WIRE, "oversize response");
            *state = Some(Transfer { id: id.into(), data: response, offset: 0, ready: true, touched: Instant::now() });
            Ok((vec![], false))
        }
        "get" => {
            ensure!(body.is_empty(), "get payload must be empty");
            let s = state.as_mut().context("missing transfer")?;
            ensure!(s.id == id && s.ready, "wrong transfer or phase");
            if s.offset == s.data.len() { *state = None; return Ok((vec![], true)); }
            let end = (s.offset + CHUNK).min(s.data.len());
            let part = s.data[s.offset..end].to_vec();
            s.offset = end;
            s.touched = Instant::now();
            Ok((part, false))
        }
        _ => bail!("unknown operation"),
    }
}

#[tokio::test]
#[ignore = "requires NATS TLS and Lisp nats-server"]
async fn nats_exchange() -> Result<()> {
    let total = Instant::now();
    for round in 1..=common::BENCH_ROUNDS {
        let text = common::text("Привет из Rust!");
        let file = benchmark_file().await?;
        for p in [text, file] {
            let start = Instant::now();
            let c = connect().await?;
            let r = exchange(&c, &p).await?;
            common::verify(&p, &r, "nats").await?;
            c.flush().await?;
            common::benchmark_report("nats", "rust_to_lisp", round, &p, start.elapsed());
        }
    }
    println!("[NATS BENCH] total {:?}", total.elapsed());
    Ok(())
}

#[tokio::test]
#[ignore = "start Lisp nats-reverse after READY"]
async fn nats_reverse() -> Result<()> {
    let c = connect().await?;
    let mut sub = c.subscribe(format!("{RUST}.>")).await?;
    c.flush().await?;
    println!("[NATS REVERSE] READY; start Lisp nats-reverse");
    let mut state = None;
    let mut complete = 0;
    while complete < 2 {
        let msg = tokio::time::timeout(TIMEOUT, sub.next()).await.context("NATS idle timeout")?
            .context("subscription closed")?;
        let Some(reply) = msg.reply.clone() else { continue };
        let parsed = msg.subject.as_str().strip_prefix("demo.nats.rust.")
            .and_then(|tail| tail.split_once('.'));
        let result = match parsed {
            Some((id, op)) if !id.is_empty() && id.len() <= 100 && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') =>
                handle(&mut state, id, op, &msg.payload).await,
            _ => Err(anyhow!("bad subject")),
        };
        let (frame, finished) = match result {
            Ok((data, finished)) => { let mut frame = vec![0]; frame.extend(data); (frame, finished) }
            Err(e) => { let mut frame = vec![1]; frame.extend(e.to_string().as_bytes()); (frame, false) }
        };
        c.publish(reply, frame.into()).await?;
        c.flush().await?;
        if finished { complete += 1; }
    }
    println!("[NATS REVERSE] DONE");
    Ok(())
}

#[tokio::test]
async fn nats_fragment_state_test() -> Result<()> {
    let mut state = None;
    assert!(handle(&mut state, "x", "put", &[1, 2]).await?.0.is_empty());
    assert!(handle(&mut state, "x", "put", &[3, 4]).await?.0.is_empty());
    assert_eq!(state.as_ref().unwrap().data, vec![1, 2, 3, 4]);
    assert!(handle(&mut state, "other", "put", &[5]).await.is_err());
    let s = state.as_mut().unwrap();
    s.ready = true;
    s.data = vec![7, 8, 9];
    assert_eq!(handle(&mut state, "x", "get", &[]).await?, (vec![7, 8, 9], false));
    assert_eq!(handle(&mut state, "x", "get", &[]).await?, (vec![], true));
    assert!(state.is_none());
    Ok(())
}
