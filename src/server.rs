use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::net::TcpStream;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use serde::{Serialize, Deserialize};
use crate::topic::Topic;
use crate::message::Message;
use std::path::PathBuf;

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
pub enum Command {
    Produce(ProduceCommand),
    Consume(ConsumeCommand),
}

#[derive(Debug, Deserialize)]
pub struct ProduceCommand {
    pub topic: String,
    pub key: String,
    pub value: String,
}

#[derive(Debug, Deserialize)]
pub struct ConsumeCommand {
    pub topic: String,
    pub partition: u32,
    pub offset: u64,
}

#[derive(Debug, Serialize)]
pub struct ProduceResponse {
    pub success: bool,
    pub offset: u64,
    pub timestamp: i64,
    pub error: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ConsumeResponse {
    pub success: bool,
    pub message: Option<SerializedMessage>,
    pub error: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct SerializedMessage {
    pub offset: u64,
    pub timestamp: i64,
    pub key: String,
    pub value: String,
}

pub async fn handle_connection(
    mut stream: TcpStream,
    topics: Arc<Mutex<HashMap<String, Arc<Mutex<Topic>>>>>,
    base_path: PathBuf,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut buffer = [0u8; 4096];
    
    loop {
        let n = stream.read(&mut buffer).await?;
        if n == 0 {
            break;
        }
        
        let request_str = String::from_utf8_lossy(&buffer[..n]);
        
        let command: Command = match serde_json::from_str(&request_str) {
            Ok(cmd) => cmd,
            Err(e) => {
                let error_response = serde_json::to_string(&ProduceResponse {
                    success: false,
                    offset: 0,
                    timestamp: 0,
                    error: Some(format!("Invalid JSON: {}", e)),
                })?;
                stream.write_all(error_response.as_bytes()).await?;
                stream.write_all(b"\n").await?;
                continue;
            }
        };
        
        match command {
            Command::Produce(produce_cmd) => {
                let response = handle_produce(produce_cmd, topics.clone(), base_path.clone()).await;
                let response_json = serde_json::to_string(&response)?;
                stream.write_all(response_json.as_bytes()).await?;
                stream.write_all(b"\n").await?;
            }
            Command::Consume(consume_cmd) => {
                let response = handle_consume(consume_cmd, topics.clone(), base_path.clone()).await;
                let response_json = serde_json::to_string(&response)?;
                stream.write_all(response_json.as_bytes()).await?;
                stream.write_all(b"\n").await?;
            }
        }
    }
    
    Ok(())
}

async fn handle_produce(
    cmd: ProduceCommand,
    topics: Arc<Mutex<HashMap<String, Arc<Mutex<Topic>>>>>,
    base_path: PathBuf,
) -> ProduceResponse {
    let topic = get_or_create_topic(&cmd.topic, topics, base_path).await;
    
    let key_bytes = cmd.key.into_bytes();
    let value_bytes = cmd.value.into_bytes();
    
    let mut topic = topic.lock().await;
    match topic.produce(key_bytes, value_bytes) {
        Ok(message) => ProduceResponse {
            success: true,
            offset: message.offset,
            timestamp: message.timestamp,
            error: None,
        },
        Err(e) => ProduceResponse {
            success: false,
            offset: 0,
            timestamp: 0,
            error: Some(format!("Failed to produce: {}", e)),
        },
    }
}

async fn handle_consume(
    cmd: ConsumeCommand,
    topics: Arc<Mutex<HashMap<String, Arc<Mutex<Topic>>>>>,
    base_path: PathBuf,
) -> ConsumeResponse {
    let topic = get_or_create_topic(&cmd.topic, topics, base_path).await;
    let mut topic_guard = topic.lock().await;
    
    match topic_guard.consume(cmd.partition, cmd.offset) {
        Ok(Some(message)) => {
            let key_str = String::from_utf8_lossy(&message.key).to_string();
            let value_str = String::from_utf8_lossy(&message.value).to_string();
            
            ConsumeResponse {
                success: true,
                message: Some(SerializedMessage {
                    offset: message.offset,
                    timestamp: message.timestamp,
                    key: key_str,
                    value: value_str,
                }),
                error: None,
            }
        }
        Ok(None) => ConsumeResponse {
            success: true,
            message: None,
            error: None,
        },
        Err(e) => ConsumeResponse {
            success: false,
            message: None,
            error: Some(format!("Failed to consume: {}", e)),
        },
    }
}

async fn get_or_create_topic(
    topic_name: &str,
    topics: Arc<Mutex<HashMap<String, Arc<Mutex<Topic>>>>>,
    base_path: PathBuf,
) -> Arc<Mutex<Topic>> {
    let mut topics_lock = topics.lock().await;
    
    if let Some(topic) = topics_lock.get(topic_name) {
        return topic.clone();
    }
    
    match Topic::new(base_path, topic_name, 3) {
        Ok(new_topic) => {
            let wrapped = Arc::new(Mutex::new(new_topic));
            topics_lock.insert(topic_name.to_string(), wrapped.clone());
            wrapped
        }
        Err(e) => {
            panic!("Failed to create topic {}: {}", topic_name, e);
        }
    }
}