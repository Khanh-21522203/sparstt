use std::sync::Arc;
use sparstt_core::serialization::DataValue;
use sparstt_core::logical::FuncId;

pub trait Func: Send + Sync {
    fn apply(&self, v: DataValue) -> Result<DataValue, Box<dyn std::error::Error + Send + Sync>>;
    fn apply_predicate(&self, v: &DataValue) -> bool;
}

pub struct FuncRegistry;

impl FuncRegistry {
    pub fn lookup(id: FuncId) -> Result<Arc<dyn Func>, Box<dyn std::error::Error + Send + Sync>> {
        match id {
            1 => Ok(Arc::new(ToIntFunc)),
            2 => Ok(Arc::new(IsPositiveFunc)),
            _ => Err("Unknown function ID".into()),
        }
    }

    pub fn id_by_name(name: &str) -> Result<FuncId, Box<dyn std::error::Error + Send + Sync>> {
        match name {
            "to_int" => Ok(1),
            "is_positive" => Ok(2),
            _ => Err("Unknown function name".into()),
        }
    }
}

struct ToIntFunc;

impl Func for ToIntFunc {
    fn apply(&self, v: DataValue) -> Result<DataValue, Box<dyn std::error::Error + Send + Sync>> {
        match v {
            DataValue::Utf8(s) => Ok(DataValue::Int64(s.parse()?)),
            _ => Err("Expected Utf8".into()),
        }
    }

    fn apply_predicate(&self, _v: &DataValue) -> bool {
        true
    }
}

struct IsPositiveFunc;

impl Func for IsPositiveFunc {
    fn apply(&self, v: DataValue) -> Result<DataValue, Box<dyn std::error::Error + Send + Sync>> {
        Ok(v)
    }

    fn apply_predicate(&self, v: &DataValue) -> bool {
        match v {
            DataValue::Int64(i) => *i > 0,
            _ => false,
        }
    }
}