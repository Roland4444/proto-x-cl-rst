use exchange_demo::{common, grpc, rabbitmq, websocket, proto::Packet};
use anyhow::Result;
use std::{future::Future, path::Path, time::{Duration, Instant}};
async fn benchmark_file() -> Result<Packet> {
    let path = Path::new(common::BENCH_FILE);
    let file = common::file(path).await?;
    anyhow::ensure!(file.data.len() as u64 == tokio::fs::metadata(path).await?.len(), "input file size mismatch");
    println!("[BENCH] FILE: {} | SIZE: {} bytes", path.display(), file.data.len());
    Ok(file)
}

async fn run<F, Fut>(name: &str, call: F) -> Result<()> where F: Fn(Packet) -> Fut, Fut: Future<Output=Result<Packet>> {
    let total = Instant::now();
    for round in 1..=common::BENCH_ROUNDS {
        let file = benchmark_file().await?;
        let text = common::text("Привет из Rust!");
        for p in [text, file] {
            let start = Instant::now();
            let reply = call(p.clone()).await?;
            common::verify(&p, &reply, name).await?;
            common::benchmark_report(name, "rust_to_lisp", round, &p, start.elapsed());
        }
    }
    println!("[{name} BENCH] total {:?}", total.elapsed());
    Ok(())
}
#[tokio::test]
#[ignore = "requires Lisp + RabbitMQ"]
async fn rabbitmq_exchange() -> Result<()> { run("rabbitmq", rabbitmq::exchange).await }

#[tokio::test]
#[ignore = "start Lisp rabbit-duplex after READY"]
async fn rabbitmq_duplex() -> Result<()> { run_rabbit(true).await }

async fn run_rabbit(duplex: bool) -> Result<()> {
    let text = common::text("Привет из Rust!");
    let file = benchmark_file().await?;
    let start = Instant::now();
    let requests = async {
        let sent = vec![text.clone(), file.clone()];
        let replies = if duplex { rabbitmq::duplex(sent).await? }
                      else { rabbitmq::exchange_many(sent).await? };
        common::verify(&text, &replies[0], "rabbitmq").await?;
        common::verify(&file, &replies[1], "rabbitmq").await?;
        Ok::<(), anyhow::Error>(())
    };
    tokio::pin!(requests);
    let mut ticks = tokio::time::interval(Duration::from_secs(5));
    loop { tokio::select! {
        result = &mut requests => { result?; break; },
        _ = ticks.tick() => println!("[rabbitmq] Rust is working: {} s", start.elapsed().as_secs()),
    }}
    println!("[rabbitmq] total: {:?}", start.elapsed());
    Ok(())
}
#[tokio::test]
#[ignore = "requires Lisp WebSocket server"]
async fn websocket_exchange() -> Result<()> { run("websocket", websocket::exchange).await }
#[tokio::test]
#[ignore = "requires Lisp clgrpc server"]
async fn grpc_exchange() -> Result<()> { run("grpc", grpc::exchange).await }

#[tokio::test]
#[ignore = "requires Lisp reverse endpoint"]
async fn websocket_reverse() -> Result<()> { websocket::reverse().await }
#[tokio::test]
#[ignore = "start Lisp rabbit-reverse after READY"]
async fn rabbitmq_reverse() -> Result<()> { rabbitmq::reverse().await }
#[tokio::test]
#[ignore = "start Lisp grpc-reverse in another terminal"]
async fn grpc_reverse() -> Result<()> {
    // Run server for the two reverse calls; shutdown on a sentinel from test harness
    // (manual reverse client runs independently). For a clean automatic exit, count calls.
    use exchange_demo::proto::exchange_server::{Exchange, ExchangeServer};
    use tonic::{Request, Response, Status};
    use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
    #[derive(Clone)]
    struct Counted { count: Arc<AtomicUsize>, done: Arc<tokio::sync::Notify> }
    #[tonic::async_trait]
    impl Exchange for Counted {
        async fn process(&self, req: Request<Packet>) -> Result<Response<Packet>, Status> {
            let response = common::process(req.into_inner(), "grpc-reverse").await.map_err(|e| Status::invalid_argument(e.to_string()))?;
            if self.count.fetch_add(1, Ordering::SeqCst) + 1 == 2 { self.done.notify_one(); }
            Ok(Response::new(response))
        }
    }
    let count = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(tokio::sync::Notify::new());
    let addr = common::env("RUST_GRPC_ADDR", "127.0.0.1:50052").parse()?;
    println!("[GRPC REVERSE] listening on {addr}; start Lisp grpc-reverse");
    tokio::time::timeout(Duration::from_secs(1800), tonic::transport::Server::builder()
        .add_service(ExchangeServer::new(Counted { count: count.clone(), done: done.clone() }).max_decoding_message_size(grpc::MAX_MESSAGE).max_encoding_message_size(grpc::MAX_MESSAGE))
        .serve_with_shutdown(addr, async move { done.notified().await; })).await??;
    assert_eq!(count.load(Ordering::SeqCst), 2);
    Ok(())
}
#[test]
fn protobuf_roundtrip() {
    use prost::Message;
    let mut p = common::text("Привет"); p.filename = "x.bin".into(); p.data = vec![0,255,1,128];
    assert_eq!(p, Packet::decode(p.encode_to_vec().as_slice()).unwrap());
    // Cross-language fixed wire fixture, independent of random IDs.
    let p = Packet { id: "x".into(), text: "hi".into(), filename: "a".into(), data: vec![0,255], status: String::new() };
    assert_eq!(p.encode_to_vec(), vec![10,1,120,18,2,104,105,26,1,97,34,2,0,255]);
}
