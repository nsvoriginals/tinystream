use chrono::Utc;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Debug, PartialEq)]
pub struct Message {
    pub offset: u64,
    pub timestamp: i64,
    pub value: Vec<u8>,
    pub key: Vec<u8>,
}

impl Message {
    pub fn new(offset: u64, key: Vec<u8>, value: Vec<u8>) -> Self {
        Self {
            offset,
            timestamp: Utc::now().timestamp(),
            value,
            key,
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        Ok(bincode::serialize(self)?)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, Box<dyn std::error::Error>> {
        Ok(bincode::deserialize(bytes)?)
    }
}
