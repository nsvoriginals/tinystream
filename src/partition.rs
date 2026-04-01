use chrono::offset;
use std::path::PathBuf;

use crate::log::Log;
use crate::message::{self, Message};

pub struct Partition {
    pub log: Log,
}

impl Partition {
    pub fn new(base_path: PathBuf, topic: &str, partition_id: u32) -> Result<Self, std::io::Error> {
        let partition_dir = base_path
            .join(topic)
            .join(format!("partition_{}", partition_id));
        std::fs::create_dir_all(&partition_dir)?;

        let log_path = partition_dir.join("log");

        let log = Log::open(log_path)?;

        Ok(Partition { log })
    }

    pub fn append(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<Message, std::io::Error> {
        let offset = self.log.next_offset();
        let message = Message::new(offset, key, value);
        self.log.append(&message)?;
        Ok(message)
    }

    pub fn read(&mut self, offset: u64) -> Result<Option<Message>, std::io::Error> {
        self.log.read(offset)
    }
}
