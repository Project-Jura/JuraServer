use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use futures_util::{StreamExt, SinkExt};
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::consumer::{StreamConsumer, Consumer};
use rdkafka::Message as KafkaMessage;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::broadcast;
use std::env;

#[derive(Serialize, Deserialize, Clone)]
struct UserMessage {
    user_id: String,
    content: String,
}

#[tokio::main]
async fn main() {
    let kafka_brokers = env::var("KAFKA_BROKERS").unwrap_or_else(|_| "localhost:9092,localhost:9093".to_string());
    
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &kafka_brokers)
        .set("message.timeout.ms", "5000")
        .create()
        .expect("Producer creation failed");

    let producer = Arc::new(producer);

    let (tx, _rx) = broadcast::channel::<String>(100);
    let tx = Arc::new(tx);

    let tx_clone = tx.clone();
    let kafka_brokers_clone = kafka_brokers.clone();
    tokio::spawn(async move {
        consume_from_queue2(kafka_brokers_clone, tx_clone).await;
    });

    let addr = "0.0.0.0:8080";
    let listener = TcpListener::bind(&addr).await.expect("Failed to bind");
    println!("WebSocket server listening on {}", addr);

    while let Ok((stream, _)) = listener.accept().await {
        let producer = producer.clone();
        let tx = tx.clone();
        tokio::spawn(handle_connection(stream, producer, tx));
    }
}

async fn handle_connection(
    stream: TcpStream,
    producer: Arc<FutureProducer>,
    tx: Arc<broadcast::Sender<String>>,
) {
    let ws_stream = match accept_async(stream).await {
        Ok(ws) => ws,
        Err(e) => {
            eprintln!("WebSocket handshake failed: {}", e);
            return;
        }
    };

    let (mut write, mut read) = ws_stream.split();
    let mut rx = tx.subscribe();

    let write_task = tokio::spawn(async move {
        while let Ok(msg) = rx.recv().await {
            if write.send(Message::Text(msg.into())).await.is_err() {
                break;
            }
        }
    });

    while let Some(msg) = read.next().await {
        match msg {
            Ok(Message::Text(text)) => {
                let user_msg = UserMessage {
                    user_id: uuid::Uuid::new_v4().to_string(),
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

    write_task.abort();
}

async fn consume_from_queue2(broker: String, tx: Arc<broadcast::Sender<String>>) {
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
                        let _ = tx.send(text.to_string());
                    }
                }
            }
            Err(e) => eprintln!("Kafka error: {}", e),
        }
    }
}
