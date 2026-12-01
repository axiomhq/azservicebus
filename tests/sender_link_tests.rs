//! The sender's link against an in-process broker
#![cfg(feature = "unsecured")]

mod broker;

use std::time::Duration;

use azservicebus::{
    core::BasicRetryPolicy, CreateMessageBatchOptions, ServiceBusClient, ServiceBusClientOptions,
    ServiceBusRetryMode, ServiceBusRetryOptions, ServiceBusSenderOptions,
};
use broker::{Broker, Received};

const QUEUE: &str = "queue";

/// Up to `max_retries` retries in quick succession, so a send that cannot succeed fails fast.
fn quick_retries(max_retries: u32) -> ServiceBusClientOptions {
    ServiceBusClientOptions {
        retry_options: ServiceBusRetryOptions {
            mode: ServiceBusRetryMode::Fixed,
            max_retries,
            delay: Duration::from_millis(10),
            max_delay: Duration::from_millis(10),
            try_timeout: Duration::from_secs(2),
        },
        ..Default::default()
    }
}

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

/// Once the broker has closed the sender's link, a send attaches a new link and arrives on it.
#[tokio::test]
async fn a_send_after_the_broker_closes_the_link_arrives_on_a_new_link() -> anyhow::Result<()> {
    let broker = Broker::start().await?;
    let mut client = ServiceBusClient::<BasicRetryPolicy>::unsecured()
        .new_from_connection_string(broker.connection_string(), quick_retries(3))
        .await?;
    let mut sender = client
        .create_sender(QUEUE, ServiceBusSenderOptions::default())
        .await?;
    sender.send_message("before").await?;

    broker.close_queue_link().await;
    sender.send_message("after").await?;

    let links = broker.queue_links();
    assert_eq!(links.len(), 2, "a second queue link: {links:?}");
    assert_eq!(
        broker.received(),
        [
            Received {
                link: links[0].clone(),
                body: "before".to_string(),
            },
            Received {
                link: links[1].clone(),
                body: "after".to_string(),
            },
        ]
    );
    Ok(())
}

/// Once the connection is lost, a send opens a new connection and arrives on a link on it.
#[tokio::test]
async fn a_send_after_the_connection_is_lost_arrives_on_a_new_connection() -> anyhow::Result<()> {
    let broker = Broker::start().await?;
    let mut client = ServiceBusClient::<BasicRetryPolicy>::unsecured()
        .new_from_connection_string(broker.connection_string(), quick_retries(3))
        .await?;
    let mut sender = client
        .create_sender(QUEUE, ServiceBusSenderOptions::default())
        .await?;
    sender.send_message("before").await?;

    broker.cut_connections().await;
    sender.send_message("after").await?;

    assert_eq!(broker.connections(), 2, "a second connection");
    let links = broker.queue_links();
    assert_eq!(links.len(), 2, "a second queue link: {links:?}");
    assert_eq!(
        broker.received(),
        [
            Received {
                link: links[0].clone(),
                body: "before".to_string(),
            },
            Received {
                link: links[1].clone(),
                body: "after".to_string(),
            },
        ]
    );
    Ok(())
}

/// With no retries to spare, each send after the broker closes the link still arrives, on a link
/// attached for it.
#[tokio::test]
async fn a_send_after_the_broker_closes_the_link_needs_no_retry() -> anyhow::Result<()> {
    const ROUNDS: usize = 3;
    let broker = Broker::start().await?;
    let mut client = ServiceBusClient::<BasicRetryPolicy>::unsecured()
        .new_from_connection_string(broker.connection_string(), quick_retries(0))
        .await?;
    let mut sender = client
        .create_sender(QUEUE, ServiceBusSenderOptions::default())
        .await?;
    sender.send_message("0").await?;

    for round in 1..=ROUNDS {
        broker.close_queue_link().await;
        sender.send_message(round.to_string()).await?;
    }

    let links = broker.queue_links();
    assert_eq!(links.len(), ROUNDS + 1, "a link per round: {links:?}");
    let expected: Vec<Received> = links
        .iter()
        .enumerate()
        .map(|(round, link)| Received {
            link: link.clone(),
            body: round.to_string(),
        })
        .collect();
    assert_eq!(broker.received(), expected);
    Ok(())
}

/// With no retries to spare, a batch sent after the broker closes the link arrives whole, on a
/// link attached for it.
#[tokio::test]
async fn a_batch_after_the_broker_closes_the_link_needs_no_retry() -> anyhow::Result<()> {
    let broker = Broker::start().await?;
    let mut client = ServiceBusClient::<BasicRetryPolicy>::unsecured()
        .new_from_connection_string(broker.connection_string(), quick_retries(0))
        .await?;
    let mut sender = client
        .create_sender(QUEUE, ServiceBusSenderOptions::default())
        .await?;
    sender.send_message("0").await?;

    broker.close_queue_link().await;
    let mut batch = sender.create_message_batch(CreateMessageBatchOptions::default())?;
    batch.try_add_message("1")?;
    batch.try_add_message("2")?;
    sender.send_message_batch(batch).await?;

    let links = broker.queue_links();
    assert_eq!(links.len(), 2, "a second queue link: {links:?}");
    let expected: Vec<Received> = [(&links[0], "0"), (&links[1], "1"), (&links[1], "2")]
        .into_iter()
        .map(|(link, body)| Received {
            link: link.clone(),
            body: body.to_string(),
        })
        .collect();
    assert_eq!(broker.received(), expected);
    Ok(())
}
