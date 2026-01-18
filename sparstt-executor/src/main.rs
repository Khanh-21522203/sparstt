use tonic::transport::Channel;
use uuid::Uuid;
use sparstt_core::serialization::BincodeSerializer;

mod registry;
mod runner;

// Include generated protobuf code
pub mod proto {
    tonic::include_proto!("sparstt");
}

use proto::driver_service_client::DriverServiceClient;
use proto::{HeartbeatRequest, RegisterWorkerRequest};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let worker_id = Uuid::new_v4();
    let driver_addr = "http://127.0.0.1:50051";

    println!("Executor {} connecting to {}", worker_id, driver_addr);

    let mut client = DriverServiceClient::connect(driver_addr).await?;

    // Register with Driver
    let request = tonic::Request::new(RegisterWorkerRequest {
        worker_id: worker_id.to_string(),
        address: "127.0.0.1:0".to_string(),
        total_cores: 4,
    });

    let response = client.register_worker(request).await?;
    println!("Registration response: {:?}", response.into_inner());

    // Start heartbeat stream
    let heartbeat_stream = async_stream::stream! {
        loop {
            yield HeartbeatRequest {
                worker_id: worker_id.to_string(),
            };
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        }
    };

    let mut heartbeat_response = client.heartbeat(heartbeat_stream).await?.into_inner();

    // Process heartbeat responses in background
    tokio::spawn(async move {
        while let Ok(Some(_)) = heartbeat_response.message().await {
            // Heartbeat acknowledged
        }
    });

    // Keep executor running
    tokio::signal::ctrl_c().await?;
    println!("Executor shutting down");

    Ok(())
}