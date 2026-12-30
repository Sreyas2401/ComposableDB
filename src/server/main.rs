mod catalog;
mod service;

use std::future::Future;
use std::net::SocketAddr;

use anyhow::{Context, Result, ensure};
use arrow_flight::flight_service_server::FlightServiceServer;
use clap::Parser;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

use crate::catalog::demo_context;
use crate::service::SqlService;

#[derive(Parser)]
#[command(version, about = "Single-node ComposableDB Flight SQL server")]
struct Args {
    /// Loopback address for the local Flight SQL server.
    #[arg(long, default_value = "127.0.0.1:50051")]
    listen: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    ensure!(
        args.listen.ip().is_loopback(),
        "--listen must use a loopback address"
    );

    let service = SqlService::new(demo_context()?);
    let listener = TcpListener::bind(args.listen)
        .await
        .with_context(|| format!("binding Flight SQL server to {}", args.listen))?;
    eprintln!("Flight SQL listening on {}", listener.local_addr()?);
    serve(listener, service, async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            eprintln!("Could not listen for Ctrl+C: {error}");
        }
    })
    .await
    .context("serving Flight SQL")
}

async fn serve(
    listener: TcpListener,
    service: SqlService,
    shutdown: impl Future<Output = ()>,
) -> Result<(), tonic::transport::Error> {
    Server::builder()
        .add_service(FlightServiceServer::new(service))
        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown)
        .await
}
