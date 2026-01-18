use sparstt_core::logical::LogicalOp;
use sparstt_core::serialization::{DataValue, Serializer};
use crate::registry::FuncRegistry;

pub struct Task {
    pub id: uuid::Uuid,
    pub stage_id: uuid::Uuid,
    pub partition: usize,
    pub num_partitions: usize,
    pub logical_plan: Vec<LogicalOp>,
}

pub struct TaskRunner<S: Serializer> {
    pub serializer: S,
}

impl<S: Serializer> TaskRunner<S> {
    pub fn new(serializer: S) -> Self {
        Self { serializer }
    }

    pub async fn run_task(
        &self,
        task: Task,
    ) -> Result<Box<dyn Iterator<Item = DataValue> + Send>, Box<dyn std::error::Error + Send + Sync>> {
        let mut iter: Box<dyn Iterator<Item = DataValue> + Send> =
            self.create_source_iterator(task.partition)?;

        for op in task.logical_plan {
            iter = self.apply_op(iter, op)?;
        }

        Ok(iter)
    }

    fn create_source_iterator(
        &self,
        partition: usize,
    ) -> Result<Box<dyn Iterator<Item = DataValue> + Send>, Box<dyn std::error::Error + Send + Sync>> {
        let file = format!("data/partition-{}.bin", partition);
        let reader = std::fs::File::open(file)?;
        let iter = self.serializer.deserialize_stream(reader)?;
        Ok(iter)
    }

    fn apply_op(
        &self,
        input: Box<dyn Iterator<Item = DataValue> + Send>,
        op: LogicalOp,
    ) -> Result<Box<dyn Iterator<Item = DataValue> + Send>, Box<dyn std::error::Error + Send + Sync>> {
        match op {
            LogicalOp::Map(func_id) => {
                let func = FuncRegistry::lookup(func_id)?;
                Ok(Box::new(input.map(move |v| func.apply(v).unwrap())))
            }
            LogicalOp::Filter(func_id) => {
                let func = FuncRegistry::lookup(func_id)?;
                Ok(Box::new(input.filter(move |v| func.apply_predicate(v))))
            }
            LogicalOp::Source(_) => Ok(input),
        }
    }
}