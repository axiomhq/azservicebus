//! The sender's link against an in-process broker
#![cfg(feature = "unsecured")]

mod broker;

use azservicebus::{
    core::BasicRetryPolicy, ServiceBusClient, ServiceBusClientOptions, ServiceBusSenderOptions,
};
use broker::{Broker, Received};

const QUEUE: &str = "queue";

/// A message the client sends is taken on the queue link its sender attached.
#[tokio::test]
async fn a_sent_message_arrives_on_the_senders_link() -> anyhow::Result<()> {
    let broker = Broker::start().await?;
    let mut client = ServiceBusClient::<BasicRetryPolicy>::unsecured()
        .new_from_connection_string(
            broker.connection_string(),
            ServiceBusClientOptions::default(),
        )
        .await?;
    let mut sender = client
        .create_sender(QUEUE, ServiceBusSenderOptions::default())
        .await?;

    sender.send_message("hello").await?;

    let links = broker.queue_links();
    assert_eq!(links.len(), 1, "one queue link: {links:?}");
    assert_eq!(
        broker.received(),
        [Received {
            link: links[0].clone(),
            body: "hello".to_string(),
        }]
    );
    Ok(())
}
