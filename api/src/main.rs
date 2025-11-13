use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use futures_util::{StreamExt, SinkExt};
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::consumer::{StreamConsumer, Consumer};
use rdkafka::Message as KafkaMessage;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use std::collections::HashMap;
use std::env;

#[derive(Serialize, Deserialize, Clone)]
struct UserMessage {
    user_id: String,
    content: String,
}

#[derive(Serialize, Deserialize)]
struct ProcessedMessage {
    user_id: String,
    content: String,
    processed: bool,
}

type Clients = Arc<RwLock<HashMap<String, mpsc::UnboundedSender<String>>>>;

#[tokio::main]
async fn main() {
    let kafka_brokers = env::var("KAFKA_BROKERS").unwrap_or_else(|_| "localhost:9092,localhost:9093".to_string());
    
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &kafka_brokers)
        .set("message.timeout.ms", "5000")
        .create()
        .expect("Producer creation failed");

    let producer = Arc::new(producer);

    let clients: Clients = Arc::new(RwLock::new(HashMap::new()));

    let clients_clone = clients.clone();
    let kafka_brokers_clone = kafka_brokers.clone();
    tokio::spawn(async move {
        consume_from_queue2(kafka_brokers_clone, clients_clone).await;
    });

    let addr = "0.0.0.0:8080";
    let listener = TcpListener::bind(&addr).await.expect("Failed to bind");
    println!("WebSocket server listening on {}", addr);

    while let Ok((stream, _)) = listener.accept().await {
        let producer = producer.clone();
        let clients = clients.clone();
        tokio::spawn(handle_connection(stream, producer, clients));
    }
}

async fn handle_connection(
    stream: TcpStream,
    producer: Arc<FutureProducer>,
    clients: Clients,
) {
    let ws_stream = match accept_async(stream).await {
        Ok(ws) => ws,
        Err(e) => {
            eprintln!("WebSocket handshake failed: {}", e);
            return;
        }
    };

    let (mut write, mut read) = ws_stream.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    
    let mut current_user_id: Option<String> = None;

    let write_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if write.send(Message::Text(msg.into())).await.is_err() {
                break;
            }
        }
    });

    while let Some(msg) = read.next().await {
        match msg {
            Ok(Message::Text(text)) => {
                let user_id = uuid::Uuid::new_v4().to_string();
                current_user_id = Some(user_id.clone());
                
                clients.write().await.insert(user_id.clone(), tx.clone());

                let user_msg = UserMessage {
                    user_id: user_id.clone(),
                    content: text.to_string(),
                };

                let payload = serde_json::to_string(&user_msg).unwrap();
                let record = FutureRecord::to("incoming-messages")
                    .payload(&payload)
                    .key(&user_msg.user_id);

                let _ = producer.send(record, std::time::Duration::from_secs(0)).await;
            }
            Ok(Message::Close(_)) => break,
            Err(_) => break,
            _ => {}
        }
    }

    if let Some(user_id) = current_user_id {
        clients.write().await.remove(&user_id);
    }

    write_task.abort();
}

async fn consume_from_queue2(broker: String, clients: Clients) {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &broker)
        .set("group.id", "api-consumer-group")
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("Consumer creation failed");

    consumer.subscribe(&["processed-messages"]).expect("Subscription failed");

    loop {
        match consumer.recv().await {
            Ok(msg) => {
                if let Some(payload) = msg.payload() {
                    if let Ok(text) = std::str::from_utf8(payload) {
                        if let Ok(processed_msg) = serde_json::from_str::<ProcessedMessage>(text) {
                            let clients_map = clients.read().await;
                            if let Some(client_tx) = clients_map.get(&processed_msg.user_id) {
                                let _ = client_tx.send(processed_msg.content);
                            }
                        }
                    }
                }
            }
            Err(e) => eprintln!("Kafka error: {}", e),
        }
    }
}
