use std::collections::HashMap;
use uuid::Uuid;

pub struct ShuffleBlockLocation {
    pub worker_id: Uuid,
    pub path: String,
}

pub struct ShuffleState {
    pub blocks: HashMap<(u64, usize), Vec<ShuffleBlockLocation>>,
}

impl ShuffleState {
    pub fn new() -> Self {
        Self {
            blocks: HashMap::new(),
        }
    }

    pub fn register_shuffle_block(
        &mut self,
        shuffle_id: u64,
        partition: usize,
        worker_id: Uuid,
        path: String,
    ) {
        self.blocks
            .entry((shuffle_id, partition))
            .or_insert_with(Vec::new)
            .push(ShuffleBlockLocation { worker_id, path });
    }

    pub fn get_blocks_for_partition(
        &self,
        shuffle_id: u64,
        partition: usize,
    ) -> Option<&Vec<ShuffleBlockLocation>> {
        self.blocks.get(&(shuffle_id, partition))
    }
}