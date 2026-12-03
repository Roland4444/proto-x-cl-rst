use crate::proto::Packet;
use anyhow::{ensure, Result};
use std::{path::Path, time::{Duration, Instant}};
use uuid::Uuid;
pub const MAX: usize = 300 * 1024 * 1024;
// One input file for all three broker benchmarks. Use the same file in WSL config.lisp.
pub const BENCH_FILE: &str = r"C:\Users\user\Documents\rust\protobuf_exchange\fixtures\videoplayback.mp4";
pub const BENCH_ROUNDS: usize = 1;

// Application-level RTT: original payload sent + echoed; excludes input file read.
// This is not the TCP link bitrate or a one-way throughput measurement.
pub fn benchmark_report(transport: &str, direction: &str, round: usize, p: &Packet, elapsed: Duration) {
    let secs = elapsed.as_secs_f64();
    let bytes = p.data.len();
    let kind = if p.filename.is_empty() { "text" } else { "file" };
    if bytes > 0 && secs > 0.0 {
        let mib_s = 2.0 * bytes as f64 / 1048576.0 / secs;
        println!("[BENCH] transport={transport} direction={direction} round={round} kind={kind} id={} bytes={bytes} elapsed_ms={:.3} roundtrip_mib_s={mib_s:.3} roundtrip_mbit_s={:.3}", p.id, secs * 1000.0, mib_s * 8.0 * 1048576.0 / 1e6);
    } else {
        println!("[BENCH] transport={transport} direction={direction} round={round} kind={kind} id={} bytes={bytes} elapsed_ms={:.3} roundtrip_mib_s=NA roundtrip_mbit_s=NA", p.id, secs * 1000.0);
    }
}

pub const TIMEOUT: Duration = Duration::from_secs(120);
pub fn env(name: &str, default: &str) -> String { std::env::var(name).unwrap_or_else(|_| default.into()) }
pub fn text(text: &str) -> Packet { Packet { id: Uuid::new_v4().to_string(), text: text.into(), ..Default::default() } }
pub async fn file(path: &Path) -> Result<Packet> {
    let filename = path.file_name().and_then(|n| n.to_str()).ok_or_else(|| anyhow::anyhow!("bad filename"))?;
    let data = tokio::fs::read(path).await?;
    ensure!(data.len() <= MAX, "file too large");
    Ok(Packet { filename: filename.into(), data, ..text("file") })
}
pub fn safe(s: &str) -> bool {
    !s.is_empty() && s != "." && s != ".." && !s.chars().any(|c| c.is_control() || "/\\:*?\"<>|".contains(c))
}
pub async fn process(mut p: Packet, transport: &str) -> Result<Packet> {
    ensure!(safe(&p.id) && p.status.is_empty(), "invalid request");
    ensure!(p.data.len() <= MAX, "file too large");
    if !p.filename.is_empty() { ensure!(safe(&p.filename), "unsafe filename"); }
    else { ensure!(p.data.is_empty(), "missing filename"); }
    println!("[RUST/{transport}] START {}", p.id);
    let started = Instant::now();
    if !p.filename.is_empty() {
        let dir = Path::new("received").join(transport).join(&p.id);
        tokio::fs::create_dir_all(&dir).await?;
        tokio::fs::write(dir.join(&p.filename), &p.data).await?;
        p.status = "WRITTEN".into();
    } else { p.status = "PROCESSED".into(); }
    p.text = format!("Rust: {}", p.text);
    println!("[RUST/{transport}] {} {}", p.status, p.id);
    println!("[PROCESS] transport={transport} side=rust id={} bytes={} elapsed_ms={:.3}",
        p.id, p.data.len(), started.elapsed().as_secs_f64() * 1000.0);
    Ok(p)
}
pub async fn verify(req: &Packet, reply: &Packet, transport: &str) -> Result<()> {
    ensure!(req.id == reply.id, "id mismatch");
    ensure!(reply.status == if req.filename.is_empty() { "PROCESSED" } else { "WRITTEN" }, "server status: {}", reply.status);
    ensure!(reply.text == format!("Lisp: {}", req.text), "text mismatch");
    ensure!(req.filename == reply.filename && req.data == reply.data, "file mismatch");
    if !reply.filename.is_empty() {
        let dir = Path::new("received").join(transport).join(&reply.id);
        tokio::fs::create_dir_all(&dir).await?;
        tokio::fs::write(dir.join(&reply.filename), &reply.data).await?;
    }
    println!("[{transport}] {} {} {} bytes", reply.status, reply.id, reply.data.len());
    Ok(())
}
