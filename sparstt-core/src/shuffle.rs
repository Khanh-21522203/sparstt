use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::collections::HashMap;
use crate::serialization::{DataValue, Serializer};

pub fn partition_for_key<K: Hash>(key: &K, num_partitions: usize) -> usize {
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    (hasher.finish() as usize) % num_partitions
}

// MVP: Collect to Driver strategy
pub fn reduce_by_key_mvp(
    input: impl Iterator<Item = (DataValue, DataValue)>,
) -> HashMap<DataValue, DataValue> {
    let mut map = HashMap::new();

    for (k, v) in input {
        map.entry(k)
            .and_modify(|acc| {
                if let (DataValue::Int64(a), DataValue::Int64(b)) = (acc, &v) {
                    *acc = DataValue::Int64(a + b);
                }
            })
            .or_insert(v);
    }

    map
}

pub fn write_map_side_shuffle<S: Serializer>(
    serializer: &S,
    num_partitions: usize,
    iter: impl Iterator<Item = (DataValue, DataValue)>,
    shuffle_id: u64,
    map_id: u64,
) -> Result<Vec<String>, Box<dyn std::error::Error + Send + Sync>> {
    let mut buckets: Vec<Vec<(DataValue, DataValue)>> = vec![Vec::new(); num_partitions];

    for (k, v) in iter {
        let partition = match &k {
            DataValue::Int64(i) => partition_for_key(i, num_partitions),
            DataValue::Utf8(s) => partition_for_key(s, num_partitions),
            _ => 0,
        };
        buckets[partition].push((k, v));
    }

    let mut paths = Vec::with_capacity(num_partitions);

    for (partition, bucket) in buckets.into_iter().enumerate() {
        let path = format!("shuffle/{}/{}/{}.bin", shuffle_id, map_id, partition);
        std::fs::create_dir_all(std::path::Path::new(&path).parent().unwrap())?;

        let file = std::fs::File::create(&path)?;
        let data_values = bucket.into_iter().map(|(k, v)| {
            DataValue::Binary(bincode::serialize(&(k, v)).unwrap())
        });

        serializer.serialize_stream(data_values, file)?;
        paths.push(path);
    }

    Ok(paths)
}