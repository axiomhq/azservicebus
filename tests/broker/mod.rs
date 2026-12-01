//! An in-process AMQP broker that serves a Service Bus sender: CBS, management and queue links

use std::{
    collections::HashMap,
    net::Shutdown,
    sync::{Arc, Mutex},
    time::Duration,
};

use fe2o3_amqp::{
    acceptor::{
        ConnectionAcceptor, LinkAcceptor, LinkEndpoint, ListenerConnectionHandle,
        ListenerSessionHandle, SaslAnonymousMechanism, SessionAcceptor,
    },
    link::delivery::Delivery,
    types::{
        definitions::{self, Fields, LinkError, MessageFormat},
        messaging::{message::__private::Deserializable, ApplicationProperties, Body, Message},
        primitives::Value,
    },
    Receiver, Sender,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::oneshot,
    task::JoinHandle,
};

/// The application property a CBS or management response carries its status in.
const STATUS_CODE: &str = "status-code";

/// The status of an accepted CBS or management request.
const ACCEPTED: i32 = 202;

/// The address of the CBS node.
const CBS_NODE: &str = "$cbs";

/// The suffix of an entity's management node address.
const MANAGEMENT_NODE: &str = "$management";

/// The message format of a Service Bus batch, whose data sections each hold an encoded message.
const BATCHED_FORMAT: MessageFormat = 0x8001_3700;

/// How long a test waits for a Detach or a cut connection to reach the client.
const IN_FLIGHT: Duration = Duration::from_millis(100);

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
    /// Closes each queue link the broker has not closed yet, by name.
    closers: HashMap<String, oneshot::Sender<()>>,
    received: Vec<Received>,
    /// How many connections the broker has accepted.
    connections: usize,
    /// A second handle on the socket of each connection not cut yet.
    sockets: Vec<std::net::TcpStream>,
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

    /// Closes the newest queue link as Service Bus closes an idle one, and waits for the Detach to
    /// reach the client.
    pub async fn close_queue_link(&self) {
        let closer = {
            let mut state = self.state.lock().expect("broker state");
            let newest = state.queue_links.last().cloned().expect("a queue link");
            state
                .closers
                .remove(&newest)
                .expect("the newest queue link is open")
        };
        closer.send(()).expect("the queue link is served");
        tokio::time::sleep(IN_FLIGHT).await;
    }

    /// How many connections the broker has accepted.
    pub fn connections(&self) -> usize {
        self.state.lock().expect("broker state").connections
    }

    /// Cuts every connection's socket, as a network failure does, and waits for the loss to reach
    /// the client.
    pub async fn cut_connections(&self) {
        let sockets = std::mem::take(&mut self.state.lock().expect("broker state").sockets);
        for socket in sockets {
            let _ = socket.shutdown(Shutdown::Both);
        }
        tokio::time::sleep(IN_FLIGHT).await;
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
        let Ok((stream, socket)) = with_socket(stream) else {
            continue;
        };
        if let Ok(connection) = acceptor.accept(stream).await {
            {
                let mut state = state.lock().expect("broker state");
                state.connections += 1;
                state.sockets.push(socket);
            }
            tokio::spawn(serve_connection(connection, Arc::clone(&state)));
        }
    }
}

/// The stream, with a second handle on its socket to cut it by.
fn with_socket(stream: TcpStream) -> std::io::Result<(TcpStream, std::net::TcpStream)> {
    let stream = stream.into_std()?;
    let socket = stream.try_clone()?;
    Ok((TcpStream::from_std(stream)?, socket))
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

/// Takes every message on a queue link until the broker closes it.
async fn take_messages(mut queue: Receiver, state: Shared) {
    let link = queue.name().to_string();
    let (closer, mut close) = oneshot::channel();
    {
        let mut state = state.lock().expect("broker state");
        state.queue_links.push(link.clone());
        state.closers.insert(link.clone(), closer);
    }
    loop {
        tokio::select! {
            delivery = queue.recv::<Body<Value>>() => {
                let Ok(delivery) = delivery else {
                    return;
                };
                // Recorded before the accept, so a send that has returned is recorded.
                state
                    .lock()
                    .expect("broker state")
                    .received
                    .extend(bodies(&delivery).into_iter().map(|body| Received {
                        link: link.clone(),
                        body,
                    }));
                if queue.accept(&delivery).await.is_err() {
                    return;
                }
            }
            Ok(()) = &mut close => {
                // fe2o3 takes the link's credit away before it sends the Detach.
                let _ = queue.close_with_error(idle_timeout()).await;
                return;
            }
        }
    }
}

/// The error Service Bus closes a link with once it has been idle for ten minutes.
fn idle_timeout() -> definitions::Error {
    definitions::Error::new(
        LinkError::DetachForced,
        "AmqpMessagePublisher.IdleTimerExpired: Idle timeout: 00:10:00".to_string(),
        None::<Fields>,
    )
}

/// The bodies a delivery carries: its own, or one per message of a Service Bus batch.
fn bodies(delivery: &Delivery<Body<Value>>) -> Vec<String> {
    match delivery.body() {
        Body::Data(sections) if *delivery.message_format() == Some(BATCHED_FORMAT) => sections
            .iter()
            .map(|section| {
                match serde_amqp::from_slice::<Deserializable<Message<Body<Value>>>>(&section.0) {
                    Ok(Deserializable(message)) => text(&message.body),
                    Err(error) => format!("undecodable batch message: {error}"),
                }
            })
            .collect(),
        body => vec![text(body)],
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
