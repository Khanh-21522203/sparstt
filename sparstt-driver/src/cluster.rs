use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use uuid::Uuid;

#[derive(Clone, Debug)]
pub struct WorkerNode {
    pub id: Uuid,
    pub address: SocketAddr,
    pub last_heartbeat: Instant,
    pub total_cores: u16,
    pub free_cores: u16,
    pub is_active: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JobStatus {
    Pending,
    Running,
    Success,
    Failed,
}

#[derive(Clone, Debug)]
pub struct Stage {
    pub id: Uuid,
    pub job_id: Uuid,
    pub partitions: usize,
}

#[derive(Clone, Debug)]
pub struct Job {
    pub id: Uuid,
    pub submitted_at: Instant,
    pub status: JobStatus,
    pub stages: Vec<Stage>,
}

#[derive(Default)]
pub struct ClusterState {
    pub workers: HashMap<Uuid, WorkerNode>,
    pub jobs: HashMap<Uuid, Job>,
}

pub type SharedClusterState = Arc<RwLock<ClusterState>>;

impl ClusterState {
    pub fn new() -> Self {
        Self {
            workers: HashMap::new(),
            jobs: HashMap::new(),
        }
    }

    pub fn mark_heartbeat(&mut self, worker_id: Uuid) {
        if let Some(worker) = self.workers.get_mut(&worker_id) {
            worker.last_heartbeat = Instant::now();
            worker.is_active = true;
        }
    }

    pub fn register_worker(&mut self, node: WorkerNode) {
        self.workers.insert(node.id, node);
    }

    pub fn register_job(&mut self, job: Job) {
        self.jobs.insert(job.id, job);
    }

    pub fn evict_dead_workers(&mut self, max_age: Duration) {
        let now = Instant::now();
        for worker in self.workers.values_mut() {
            let age = now.saturating_duration_since(worker.last_heartbeat);
            if age > max_age {
                worker.is_active = false;
            }
        }
    }
}