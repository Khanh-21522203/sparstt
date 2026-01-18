pub type RddId = u64;

#[derive(Clone, Debug)]
pub enum Dependency {
    Narrow(RddId),
    Shuffle(RddId),
}

pub struct TaskContext {
    pub partition: usize,
}

pub type RddResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

// Typed RDD trait for user-facing API
pub trait Rdd<T: Send + 'static>: Send + Sync {
    fn id(&self) -> RddId;
    fn dependencies(&self) -> Vec<Dependency>;
    fn compute(&self, ctx: TaskContext) -> RddResult<Box<dyn Iterator<Item = T> + Send>>;
}

// Type-erased RDD trait for internal use
pub trait RddBase: Send + Sync {
    fn id(&self) -> RddId;
    fn dependencies(&self) -> Vec<Dependency>;
    fn compute(&self, ctx: TaskContext) -> RddResult<Box<dyn Iterator<Item = crate::serialization::DataValue> + Send>>;
}