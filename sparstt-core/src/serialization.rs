#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum DataValue {
    Int64(i64),
    Float64(f64),
    Bool(bool),
    Utf8(String),
    Binary(Vec<u8>),
}

pub trait Serializer: Send + Sync + Clone + 'static {
    fn serialize_stream<I, W>(
        &self,
        iter: I,
        writer: W,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
    where
        I: IntoIterator<Item = DataValue>,
        I::IntoIter: Send + 'static,
        W: std::io::Write;

    fn deserialize_stream<R>(
        &self,
        reader: R,
    ) -> Result<Box<dyn Iterator<Item = DataValue> + Send>, Box<dyn std::error::Error + Send + Sync>>
    where
        R: std::io::Read;
}

#[derive(Clone)]
pub struct BincodeSerializer;

impl Serializer for BincodeSerializer {
    fn serialize_stream<I, W>(
        &self,
        iter: I,
        mut writer: W,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
    where
        I: IntoIterator<Item = DataValue>,
        I::IntoIter: Send + 'static,
        W: std::io::Write,
    {
        for value in iter {
            let bytes = bincode::serialize(&value)?;
            let len = bytes.len() as u32;
            writer.write_all(&len.to_le_bytes())?;
            writer.write_all(&bytes)?;
        }
        Ok(())
    }

    fn deserialize_stream<R>(
        &self,
        mut reader: R,
    ) -> Result<Box<dyn Iterator<Item = DataValue> + Send>, Box<dyn std::error::Error + Send + Sync>>
    where
        R: std::io::Read,
    {
        let mut values = Vec::new();
        loop {
            let mut len_bytes = [0u8; 4];
            if reader.read_exact(&mut len_bytes).is_err() {
                break;
            }
            let len = u32::from_le_bytes(len_bytes) as usize;
            let mut buf = vec![0u8; len];
            reader.read_exact(&mut buf)?;
            let value: DataValue = bincode::deserialize(&buf)?;
            values.push(value);
        }
        Ok(Box::new(values.into_iter()))
    }
}