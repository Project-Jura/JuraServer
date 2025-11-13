use tokio_tungstenite::{connect_async, tungstenite::Message};
use futures_util::{StreamExt, SinkExt};
use std::io::{self, Write};

#[tokio::main]
async fn main() {
    let url = "ws://localhost:8080";
    
    let (ws_stream, _) = connect_async(url).await.expect("Failed to connect");
    println!("Connected to {}", url);
    
    let (mut write, mut read) = ws_stream.split();

    let read_task = tokio::spawn(async move {
        while let Some(msg) = read.next().await {
            match msg {
                Ok(Message::Text(text)) => {
                    println!("Received: {}", text);
                }
                Ok(Message::Close(_)) => {
                    println!("Connection closed");
                    break;
                }
                Err(e) => {
                    eprintln!("Error: {}", e);
                    break;
                }
                _ => {}
            }
        }
    });

    let write_task = tokio::spawn(async move {
        let stdin = io::stdin();
        loop {
            print!("> ");
            io::stdout().flush().unwrap();
            
            let mut input = String::new();
            stdin.read_line(&mut input).unwrap();
            let input = input.trim();
            
            if input.is_empty() {
                continue;
            }
            
            if input == "quit" {
                let _ = write.send(Message::Close(None)).await;
                break;
            }
            
            if write.send(Message::Text(input.to_string().into())).await.is_err() {
                eprintln!("Failed to send message");
                break;
            }
        }
    });

    tokio::select! {
        _ = read_task => {},
        _ = write_task => {},
    }
}
