use std::sync::Arc;
use tokio::sync::RwLock;

mod cluster;
mod rpc;
mod scheduler;
mod shuffle;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let state = cluster::ClusterState::new();
    let state = Arc::new(RwLock::new(state));

    let addr: std::net::SocketAddr = "127.0.0.1:50051".parse()?;

    println!("Driver starting on {}", addr);

    // Start background task for dead worker eviction
    let state_clone = state.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
            let mut state = state_clone.write().await;
            state.evict_dead_workers(std::time::Duration::from_secs(30));
        }
    });

    rpc::run_driver(state, addr).await?;
    Ok(())
}