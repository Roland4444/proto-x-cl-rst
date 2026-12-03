use crate::{common, proto::{Packet, exchange_client::ExchangeClient, exchange_server::{Exchange, ExchangeServer}}};
use anyhow::Result;
use tonic::{Request, Response, Status, transport::Server};

pub const MAX_MESSAGE: usize = crate::common::MAX + 1024 * 1024;

pub async fn exchange(p: Packet) -> Result<Packet> {
    let mut client = ExchangeClient::connect(common::env("GRPC_URL", "http://127.0.0.1:50051")).await?;
    let mut req = Request::new(p);
    req.set_timeout(common::TIMEOUT);
    Ok(client.process(req).await?.into_inner())
}
#[derive(Default)]
pub struct RustService;
#[tonic::async_trait]
impl Exchange for RustService {
    async fn process(&self, req: Request<Packet>) -> Result<Response<Packet>, Status> {
        common::process(req.into_inner(), "grpc-reverse").await.map(Response::new).map_err(|e| Status::invalid_argument(e.to_string()))
    }
}
pub async fn serve_until<F: std::future::Future<Output=()>>(shutdown: F) -> Result<()> {
    Server::builder().add_service(ExchangeServer::new(RustService))
        .serve_with_shutdown(common::env("RUST_GRPC_ADDR", "127.0.0.1:50052").parse()?, shutdown).await?;
    Ok(())
}
