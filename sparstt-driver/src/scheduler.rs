use serde::{Deserialize, Serialize};
use uuid::Uuid;
use sparstt_core::logical::LogicalOp;
use std::collections::{HashMap, VecDeque};
use crate::cluster::{SharedClusterState, Stage};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Task {
    pub id: Uuid,
    pub stage_id: Uuid,
    pub partition: usize,
    pub num_partitions: usize,
    pub logical_plan: Vec<LogicalOp>,
}

pub struct Scheduler {
    pub cluster: SharedClusterState,
    pub ready_stages: VecDeque<Stage>,
    pub running_tasks: HashMap<Uuid, Task>,
}

impl Scheduler {
    pub fn new(cluster: SharedClusterState) -> Self {
        Self {
            cluster,
            ready_stages: VecDeque::new(),
            running_tasks: HashMap::new(),
        }
    }

    pub async fn schedule_loop(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        loop {
            let next_stage = match self.ready_stages.pop_front() {
                Some(stage) => stage,
                None => break,
            };

            for partition in 0..next_stage.partitions {
                let task = Task {
                    id: Uuid::new_v4(),
                    stage_id: next_stage.id,
                    partition,
                    num_partitions: next_stage.partitions,
                    logical_plan: vec![], // Build from stage
                };

                let worker = self.select_worker_for_partition(partition).await?;
                // Submit task to worker via gRPC
                self.running_tasks.insert(task.id, task);
            }
        }
        Ok(())
    }

    async fn select_worker_for_partition(
        &self,
        _partition: usize,
    ) -> Result<uuid::Uuid, Box<dyn std::error::Error + Send + Sync>> {
        let state = self.cluster.read().await;
        state.workers.values()
            .find(|w| w.is_active && w.free_cores > 0)
            .map(|w| w.id)
            .ok_or_else(|| "No available workers".into())
    }
}