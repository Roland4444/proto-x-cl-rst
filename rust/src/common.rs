use crate::proto::Packet;
use anyhow::{ensure, Result};
use std::{path::Path, time::Duration};
use uuid::Uuid;
pub const MAX: usize = 500 * 1024 * 1024;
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
    tokio::time::sleep(Duration::from_secs(30)).await;
    if !p.filename.is_empty() {
        let dir = Path::new("received").join(transport).join(&p.id);
        tokio::fs::create_dir_all(&dir).await?;
        tokio::fs::write(dir.join(&p.filename), &p.data).await?;
        p.status = "WRITTEN".into();
    } else { p.status = "PROCESSED".into(); }
    p.text = format!("Rust: {}", p.text);
    println!("[RUST/{transport}] {} {}", p.status, p.id);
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
