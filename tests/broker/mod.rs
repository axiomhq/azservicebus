//! An in-process AMQP broker that serves a Service Bus sender: CBS, management and queue links

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use fe2o3_amqp::{
    acceptor::{
        ConnectionAcceptor, LinkAcceptor, LinkEndpoint, ListenerConnectionHandle,
        ListenerSessionHandle, SaslAnonymousMechanism, SessionAcceptor,
    },
    types::{
        messaging::{ApplicationProperties, Body, Message},
        primitives::Value,
    },
    Receiver, Sender,
};
use tokio::{net::TcpListener, task::JoinHandle};

/// The application property a CBS or management response carries its status in.
const STATUS_CODE: &str = "status-code";

/// The status of an accepted CBS or management request.
const ACCEPTED: i32 = 202;

/// The address of the CBS node.
const CBS_NODE: &str = "$cbs";

/// The suffix of an entity's management node address.
const MANAGEMENT_NODE: &str = "$management";

/// A message the broker took on a queue link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Received {
    /// The name of the queue link the message came on.
    pub link: String,
    /// The message body as text.
    pub body: String,
}

/// What the broker has seen, shared by its connections.
#[derive(Debug, Default)]
struct State {
    /// Queue links in the order they attached, by name.
    queue_links: Vec<String>,
    received: Vec<Received>,
}

type Shared = Arc<Mutex<State>>;

/// The broker, listening on a local port until dropped.
pub struct Broker {
    port: u16,
    state: Shared,
    listener: JoinHandle<()>,
}

impl Broker {
    /// Starts the broker on a free local port.
    pub async fn start() -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let state = Shared::default();
        let listener = tokio::spawn(listen(listener, Arc::clone(&state)));
        Ok(Self {
            port,
            state,
            listener,
        })
    }

    /// A connection string for the broker, which accepts any key.
    pub fn connection_string(&self) -> String {
        format!(
            "Endpoint=sb://127.0.0.1:{};SharedAccessKeyName=broker;SharedAccessKey=broker",
            self.port
        )
    }

    /// The names of the queue links attached so far, in order.
    pub fn queue_links(&self) -> Vec<String> {
        self.state.lock().expect("broker state").queue_links.clone()
    }

    /// The messages taken so far, in order.
    pub fn received(&self) -> Vec<Received> {
        self.state.lock().expect("broker state").received.clone()
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        self.listener.abort();
    }
}

async fn listen(listener: TcpListener, state: Shared) {
    let acceptor = ConnectionAcceptor::builder()
        .container_id("broker")
        .sasl_acceptor(SaslAnonymousMechanism::new())
        .build();
    while let Ok((stream, _)) = listener.accept().await {
        if let Ok(connection) = acceptor.accept(stream).await {
            tokio::spawn(serve_connection(connection, Arc::clone(&state)));
        }
    }
}

async fn serve_connection(mut connection: ListenerConnectionHandle, state: Shared) {
    let acceptor = SessionAcceptor::new();
    while let Ok(session) = acceptor.accept(&mut connection).await {
        tokio::spawn(serve_session(session, Arc::clone(&state)));
    }
}

/// Serves the links of one session; a request link and its reply link share the node's address.
async fn serve_session(mut session: ListenerSessionHandle, state: Shared) {
    let acceptor = LinkAcceptor::new();
    let mut requests: HashMap<String, Receiver> = HashMap::new();
    let mut replies: HashMap<String, Sender> = HashMap::new();
    while let Ok(link) = acceptor.accept(&mut session).await {
        match link {
            LinkEndpoint::Receiver(receiver) => {
                let address = receiver
                    .target()
                    .as_ref()
                    .and_then(|target| target.address.clone())
                    .unwrap_or_default();
                if !is_request_node(&address) {
                    tokio::spawn(take_messages(receiver, Arc::clone(&state)));
                } else if let Some(sender) = replies.remove(&address) {
                    tokio::spawn(answer(receiver, sender));
                } else {
                    requests.insert(address, receiver);
                }
            }
            LinkEndpoint::Sender(sender) => {
                let address = sender
                    .source()
                    .as_ref()
                    .and_then(|source| source.address.clone())
                    .unwrap_or_default();
                match requests.remove(&address) {
                    Some(receiver) => {
                        tokio::spawn(answer(receiver, sender));
                    }
                    None => {
                        replies.insert(address, sender);
                    }
                }
            }
        }
    }
}

fn is_request_node(address: &str) -> bool {
    address == CBS_NODE || address.ends_with(MANAGEMENT_NODE)
}

/// Accepts every request on a CBS or management node and answers it as accepted.
async fn answer(mut requests: Receiver, mut replies: Sender) {
    while let Ok(request) = requests.recv::<Body<Value>>().await {
        if requests.accept(&request).await.is_err() {
            break;
        }
        let reply = Message::builder()
            .application_properties(
                ApplicationProperties::builder()
                    .insert(STATUS_CODE, ACCEPTED)
                    .build(),
            )
            .value(Value::Null)
            .build();
        if replies.send(reply).await.is_err() {
            break;
        }
    }
    // Closed rather than dropped, so the client's Detach for either link still reaches it.
    let _ = requests.close().await;
    let _ = replies.close().await;
}

/// Takes every message on a queue link.
async fn take_messages(mut queue: Receiver, state: Shared) {
    let link = queue.name().to_string();
    state
        .lock()
        .expect("broker state")
        .queue_links
        .push(link.clone());
    while let Ok(delivery) = queue.recv::<Body<Value>>().await {
        // Recorded before the accept, so a send that has returned is recorded.
        state.lock().expect("broker state").received.push(Received {
            link: link.clone(),
            body: text(delivery.body()),
        });
        if queue.accept(&delivery).await.is_err() {
            return;
        }
    }
}

/// The body's data sections as text.
fn text(body: &Body<Value>) -> String {
    match body {
        Body::Data(sections) => {
            let bytes: Vec<u8> = sections
                .iter()
                .flat_map(|section| section.0.iter().copied())
                .collect();
            String::from_utf8_lossy(&bytes).into_owned()
        }
        other => format!("{other:?}"),
    }
}
