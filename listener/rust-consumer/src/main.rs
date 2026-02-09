use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::Message;
use std::env;
use std::time::Duration;

#[tokio::main]
async fn main() {
    env_logger::init();
    let bootstrap_servers =
        env::var("KAFKA_BOOTSTRAP_SERVERS").unwrap_or_else(|_| "localhost:9092".to_string());
    let group_id = env::var("GROUP_ID").unwrap_or_else(|_| "rust-listener".to_string());

    println!(
        "Rust Consumer connecting to {} with group {}",
        bootstrap_servers, group_id
    );

    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap_servers)
        .set("group.id", &group_id)
        .set("enable.partition.eof", "false")
        .set("session.timeout.ms", "6000")
        .set("enable.auto.commit", "true")
        .set("auto.offset.reset", "earliest")
        .set("socket.keepalive.enable", "true")
        .create()
        .expect("Consumer creation failed");

    // Wait for Kafka to be ready
    println!("Waiting for Kafka to be ready...");
    loop {
        // We try to fetch metadata. If this works, the broker is reachable.
        match consumer.fetch_metadata(None, Duration::from_secs(5)) {
            Ok(_) => {
                println!("Kafka connection established!");
                break;
            }
            Err(e) => {
                eprintln!("Kafka not ready yet: {}. Retrying in 5 seconds...", e);
                sleep(Duration::from_secs(5)).await;
            }
        }
    }

    consumer
        .subscribe(&["^.*"])
        .expect("Can't subscribe to specified topic");

    println!("Rust Consumer started...");

    loop {
        match consumer.recv().await {
            Err(e) => eprintln!("Kafka error during consumption: {}", e),
            Ok(m) => {
                let payload = match m.payload_view::<str>() {
                    None => "",
                    Some(Ok(s)) => s,
                    Some(Err(e)) => {
                        eprintln!("Error deserializing payload (not UTF-8): {:?}", e);
                        "<Invalid UTF-8>" // Placeholder so we can still log the key
                    }
                };

                let key = match m.key_view::<str>() {
                    None => "None",
                    Some(Ok(s)) => s,
                    Some(Err(_)) => "<Invalid Key>",
                };

                println!(
                    "[Rust-Listener] Topic: {}, Key: {}, Payload: {:.100}",
                    m.topic(),
                    key,
                    payload
                );

                // FIX: Don't unwrap on commit. If commit fails (network blip), just log it.
                // The next auto-commit or message will likely fix it.
                if let Err(e) = consumer.commit_message(&m, CommitMode::Async) {
                    eprintln!("Failed to commit offset: {}", e);
                };
            }
        };
    }
}
