use crate::message::Message;
use crate::partition::Partition;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

pub struct Topic {
    partitions: Vec<Partition>,
}

static ROUND_ROBIN_COUNTER: AtomicUsize = AtomicUsize::new(0);

impl Topic {
    pub fn new(
        base_path: PathBuf,
        name: &str,
        partition_count: u32,
    ) -> Result<Self, std::io::Error> {
        let mut partitions = Vec::new();

        for i in 0..partition_count {
            let partition = Partition::new(base_path.clone(), name, i)?;
            partitions.push(partition);
        }

        Ok(Topic { partitions })
    }
    fn partition_index_for_key(&self, key: &[u8]) -> usize {
        if key.is_empty() {
            // No key: round-robin distribution
            let count = ROUND_ROBIN_COUNTER.fetch_add(1, Ordering::Relaxed);
            count % self.partitions.len()
        } else {
            // Has key: hash-based distribution
            let mut hasher = DefaultHasher::new();
            key.hash(&mut hasher);
            let hash = hasher.finish();
            (hash % self.partitions.len() as u64) as usize
        }
    }
    pub fn produce(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<Message, std::io::Error>  {
        let idx=self.partition_index_for_key(&key);
        self.partitions[idx].append(key, value)
    }

    pub fn consume(&mut self,partition_id:u32,offset:u64)-> Result<Option<Message>,std::io::Error>{
        let idx=partition_id as usize;
        if idx >= self.partitions.len(){
            return Ok(None);
        }
        self.partitions[idx].read(offset)
    }
}
