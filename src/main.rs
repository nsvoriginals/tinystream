mod message;
mod log;
mod partition;
mod topic;
mod server;

use tokio::net::TcpListener;
use std::sync::Arc;
use tokio::sync::Mutex;
use std::collections::HashMap;
use std::path::PathBuf;
use topic::Topic;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let base_path = PathBuf::from("data");
    std::fs::create_dir_all(&base_path)?;
    
    let topics: Arc<Mutex<HashMap<String, Arc<Mutex<Topic>>>>> = 
        Arc::new(Mutex::new(HashMap::new()));
    
    let listener = TcpListener::bind("127.0.0.1:9092").await?;
    println!("Tinystream listening on 127.0.0.1:9092");
    println!("Data directory: {:?}", base_path);
    
    loop {
        let (stream, addr) = listener.accept().await?;
        println!("New connection from: {}", addr);
        
        let topics = topics.clone();
        let base_path = base_path.clone();
        
        tokio::spawn(async move {
            if let Err(e) = server::handle_connection(stream, topics, base_path).await {
                eprintln!("Error handling connection from {}: {}", addr, e);
            }
        });
    }
}