use std::sync::Arc;
use tokio::sync::RwLock;
use tonic::{transport::Server, Request, Response, Status};
use uuid::Uuid;

use crate::cluster::{ClusterState, SharedClusterState, WorkerNode};

// Include generated protobuf code
pub mod proto {
    tonic::include_proto!("sparstt");
}

use proto::driver_service_server::{DriverService, DriverServiceServer};
use proto::{
    HeartbeatRequest, HeartbeatResponse, RegisterWorkerRequest, RegisterWorkerResponse,
    SubmitTaskRequest, SubmitTaskResponse, TaskStatusUpdateRequest,
};

pub struct DriverServiceImpl {
    pub state: SharedClusterState,
}

#[tonic::async_trait]
impl DriverService for DriverServiceImpl {
    async fn register_worker(
        &self,
        request: Request<RegisterWorkerRequest>,
    ) -> Result<Response<RegisterWorkerResponse>, Status> {
        let req = request.into_inner();
        let worker_id = Uuid::parse_str(&req.worker_id).unwrap_or_else(|_| Uuid::new_v4());
        let address = req.address.parse().map_err(|_| Status::invalid_argument("address"))?;

        let node = WorkerNode {
            id: worker_id,
            address,
            last_heartbeat: std::time::Instant::now(),
            total_cores: req.total_cores as u16,
            free_cores: req.total_cores as u16,
            is_active: true,
        };

        let mut state = self.state.write().await;
        state.register_worker(node);

        Ok(Response::new(RegisterWorkerResponse { accepted: true }))
    }


    async fn submit_task(
        &self,
        request: Request<SubmitTaskRequest>,
    ) -> Result<Response<SubmitTaskResponse>, Status> {
        let req = request.into_inner();
        let task_id = Uuid::new_v4();

        // Deserialize task and process (implementation depends on task structure)
        let _task_bytes = req.task;

        Ok(Response::new(SubmitTaskResponse {
            task_id: task_id.to_string(),
        }))
    }

    async fn task_status_update(
        &self,
        request: Request<TaskStatusUpdateRequest>,
    ) -> Result<Response<()>, Status> {
        let _req = request.into_inner();
        // Update task status in ClusterState
        Ok(Response::new(()))
    }

    type HeartbeatStream = tokio_stream::wrappers::ReceiverStream<Result<HeartbeatResponse, Status>>;

    async fn heartbeat(
        &self,
        request: Request<tonic::Streaming<HeartbeatRequest>>,
    ) -> Result<Response<Self::HeartbeatStream>, Status> {
        let mut stream = request.into_inner();
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        let state = self.state.clone();

        tokio::spawn(async move {
            while let Some(msg) = stream.message().await.transpose() {
                let msg = match msg {
                    Ok(m) => m,
                    Err(_) => break,
                };

                if let Ok(worker_id) = Uuid::parse_str(&msg.worker_id) {
                    let mut state = state.write().await;
                    state.mark_heartbeat(worker_id);
                }

                if tx.send(Ok(HeartbeatResponse {})).await.is_err() {
                    break;
                }
            }
        });

        Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(rx)))
    }
}

pub async fn run_driver(
    state: SharedClusterState,
    addr: std::net::SocketAddr,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let svc = DriverServiceImpl { state };

    Server::builder()
        .add_service(DriverServiceServer::new(svc))
        .serve(addr)
        .await?;

    Ok(())
}