use tonic::transport::Channel;
use sparstt_core::rdd::RddId;
use sparstt_core::logical::LogicalOp;

pub mod proto {
    tonic::include_proto!("sparstt");
}

use proto::driver_service_client::DriverServiceClient;

#[derive(Clone)]
pub struct SparkContext {
    pub driver: DriverServiceClient<Channel>,
}

impl SparkContext {
    pub async fn connect(addr: &str) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let driver = DriverServiceClient::connect(addr.to_string()).await?;
        Ok(SparkContext { driver })
    }

    pub fn text_file(&self, path: &str) -> RddHandle<String> {
        let id = rand::random();
        RddHandle::new(self.clone(), id, path.to_string())
    }
}

pub struct RddHandle<T> {
    pub id: RddId,
    pub context: SparkContext,
    pub logical_ops: Vec<LogicalOp>,
    pub source_path: String,
    pub _marker: std::marker::PhantomData<T>,
}

impl<T> RddHandle<T> {
    pub fn new(context: SparkContext, id: RddId, source_path: String) -> Self {
        Self {
            id,
            context,
            logical_ops: Vec::new(),
            source_path,
            _marker: std::marker::PhantomData,
        }
    }
}

impl RddHandle<String> {
    pub fn map(mut self, func_name: &str) -> RddHandle<i64> {
        let func_id = sparstt_executor::registry::FuncRegistry::id_by_name(func_name).unwrap();
        self.logical_ops.push(LogicalOp::Map(func_id));

        RddHandle {
            id: self.id,
            context: self.context,
            logical_ops: self.logical_ops,
            source_path: self.source_path,
            _marker: std::marker::PhantomData,
        }
    }
}

impl RddHandle<i64> {
    pub fn filter(mut self, func_name: &str) -> Self {
        let func_id = sparstt_executor::registry::FuncRegistry::id_by_name(func_name).unwrap();
        self.logical_ops.push(LogicalOp::Filter(func_id));
        self
    }

    pub async fn count(self) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        // Build job request with RDD ID and logical plan
        // Submit to Driver via gRPC
        // For MVP, this can be a simplified implementation

        // Placeholder: In real implementation, this would:
        // 1. Serialize the logical plan
        // 2. Send CountJobRequest to Driver
        // 3. Wait for Driver to execute and return result

        Ok(0) // Placeholder
    }

    pub async fn collect(self) -> Result<Vec<i64>, Box<dyn std::error::Error + Send + Sync>> {
        // Similar to count, but returns all elements
        Ok(vec![]) // Placeholder
    }
}