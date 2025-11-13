use rdkafka::config::ClientConfig;
use rdkafka::consumer::{StreamConsumer, Consumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::Message;
use serde::{Deserialize, Serialize};
use std::env;

#[derive(Serialize, Deserialize)]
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

#[tokio::main]
async fn main() {
    let kafka_brokers = env::var("KAFKA_BROKERS").unwrap_or_else(|_| "localhost:9092,localhost:9093".to_string());

    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &kafka_brokers)
        .set("group.id", "worker-group")
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("Consumer creation failed");

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &kafka_brokers)
        .set("message.timeout.ms", "5000")
        .create()
        .expect("Producer creation failed");

    consumer.subscribe(&["incoming-messages"]).expect("Subscription failed");
    println!("Worker started, processing messages...");

    loop {
        match consumer.recv().await {
            Ok(msg) => {
                if let Some(payload) = msg.payload() {
                    if let Ok(text) = std::str::from_utf8(payload) {
                        if let Ok(user_msg) = serde_json::from_str::<UserMessage>(text) {
                            let processed = ProcessedMessage {
                                user_id: user_msg.user_id.clone(),
                                content: format!("Echo: {}", user_msg.content),
                                processed: true,
                            };

                            let payload = serde_json::to_string(&processed).unwrap();
                            let record = FutureRecord::to("processed-messages")
                                .payload(&payload)
                                .key(&processed.user_id);

                            match producer.send(record, std::time::Duration::from_secs(0)).await {
                                Ok(_) => println!("Processed message from user: {}", user_msg.user_id),
                                Err(e) => eprintln!("Failed to send to queue2: {:?}", e),
                            }
                        }
                    }
                }
            }
            Err(e) => eprintln!("Kafka error: {}", e),
        }
    }
}
