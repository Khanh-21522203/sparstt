pub type FuncId = u32;
pub type SourceId = u32;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum LogicalOp {
    Source(SourceId),
    Map(FuncId),
    Filter(FuncId),
}