//! A WebSocket client for the tests, and a bridge for it to talk to.

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use event_bridge::config::Config;
use event_bridge::{App, http};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async_with_config};

pub const PATIENCE: Duration = Duration::from_secs(5);

/// How long nothing has to arrive before a test believes that nothing will.
const SILENCE: Duration = Duration::from_millis(300);

/// Starts a bridge in this process, on a free port.
pub async fn start(config: Config) -> (SocketAddr, App) {
    let (address, app, _) = start_to_stop(config).await;
    (address, app)
}

/// The same, with the task that ends once the bridge has stopped.
pub async fn start_to_stop(config: Config) -> (SocketAddr, App, JoinHandle<io::Result<()>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = App::new(config);
    let serving = tokio::spawn(http::serve(listener, app.clone()));
    (address, app, serving)
}

pub fn websocket_url(address: SocketAddr) -> String {
    format!("ws://{address}/ws")
}

pub fn publish_frame(topic: &str, data: &str) -> String {
    format!(r#"{{"op":"publish","topic":"{topic}","data":{data}}}"#)
}

/// Publishes `data` as the topic's state.
pub fn state_frame(topic: &str, data: &str) -> String {
    format!(r#"{{"op":"publish","topic":"{topic}","data":{data},"state":true}}"#)
}

pub fn join_frame(topic: &str, id: &str, info: &str) -> String {
    format!(r#"{{"op":"join","topic":"{topic}","id":"{id}","info":{info}}}"#)
}

/// The news that a member joined or changed.
pub fn member_frame(topic: &str, id: &str, info: &str) -> String {
    format!(r#"{{"op":"member","topic":"{topic}","id":"{id}","info":{info}}}"#)
}

pub fn left_frame(topic: &str, id: &str) -> String {
    format!(r#"{{"op":"left","topic":"{topic}","id":"{id}"}}"#)
}

/// A topic no other test, and no earlier run, has used: a bridge numbers its messages for as long as it runs.
pub fn unique_topic(name: &str) -> String {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    format!("test/{name}/{now}-{n}")
}

pub struct Client(WebSocketStream<MaybeTlsStream<TcpStream>>);

impl Client {
    pub async fn connect(url: impl IntoClientRequest + Unpin) -> Self {
        // The last argument sends small frames at once, as browsers do.
        Self(connect_async_with_config(url, None, true).await.unwrap().0)
    }

    /// The connection under the WebSocket, for what the library wouldn't send.
    pub fn stream(&mut self) -> &mut MaybeTlsStream<TcpStream> {
        self.0.get_mut()
    }

    pub async fn send(&mut self, frame: impl Into<Message>) {
        self.0.send(frame.into()).await.unwrap();
    }

    pub async fn publish(&mut self, topic: &str, data: &str) {
        self.send(publish_frame(topic, data)).await;
    }

    /// Subscribes, and returns once the bridge has seen it.
    pub async fn subscribe(&mut self, topic: &str) {
        self.send(format!(r#"{{"op":"subscribe","topic":"{topic}"}}"#)).await;
        self.settle().await;
    }

    pub async fn unsubscribe(&mut self, topic: &str) {
        self.send(format!(r#"{{"op":"unsubscribe","topic":"{topic}"}}"#)).await;
    }

    /// Becomes a member of the topic's room, and returns once the bridge has said how it is. That comes first, and then
    /// the news to all members that we joined.
    pub async fn join(&mut self, topic: &str, id: &str, info: &str) -> String {
        self.send(join_frame(topic, id, info)).await;
        let room = self.receive().await;
        assert_eq!(self.receive().await, member_frame(topic, id, info));
        room
    }

    /// Waits until the bridge has handled everything sent so far: it answers a client's frames in order.
    pub async fn settle(&mut self) {
        self.send("?").await;
        assert_eq!(self.receive().await, r#"{"op":"error","message":"Malformed message"}"#);
    }

    /// Asks for the time, and waits for the answer. `regular` promises to go on with that.
    pub async fn ping(&mut self, regular: bool) {
        self.send(format!(r#"{{"op":"ping","regular":{regular}}}"#)).await;
        assert!(self.receive().await.starts_with(r#"{"op":"pong""#));
    }

    /// The next text frame.
    pub async fn receive(&mut self) -> String {
        self.next_text().await.expect("the bridge closed the connection")
    }

    pub async fn receive_json(&mut self) -> Value {
        serde_json::from_str(&self.receive().await).unwrap()
    }

    pub async fn receive_seq(&mut self) -> u64 {
        self.receive_json().await["seq"].as_u64().unwrap()
    }

    pub async fn receive_nothing(&mut self) {
        if let Ok(frame) = timeout(SILENCE, self.next_text()).await {
            panic!("received {frame:?}");
        }
    }

    /// Leaves the way browsers do. The code the bridge answers with, if it does.
    pub async fn close(mut self) -> Option<u16> {
        self.0.send(Message::Close(Some(CloseFrame { code: CloseCode::Normal, reason: "".into() }))).await.unwrap();
        self.closed().await
    }

    /// Reads until the connection ends. The close code, if one came.
    pub async fn closed(&mut self) -> Option<u16> {
        let last = async {
            loop {
                match self.0.next().await {
                    Some(Ok(Message::Close(frame))) => return frame.map(|frame| frame.code.into()),
                    Some(Ok(_)) => {}
                    Some(Err(_)) | None => return None,
                }
            }
        };
        timeout(PATIENCE, last).await.expect("the connection is still open")
    }

    /// Sends something the bridge hangs up on: it may never take all of it.
    pub async fn send_refused(&mut self, frame: String) {
        let _: Result<_, _> = self.0.send(Message::text(frame)).await;
        self.closed().await;
    }

    async fn next_text(&mut self) -> Option<String> {
        let next = async {
            loop {
                match self.0.next().await {
                    Some(Ok(Message::Text(text))) => return Some(text.to_string()),
                    Some(Ok(Message::Close(_)) | Err(_)) | None => return None,
                    Some(Ok(_)) => {}
                }
            }
        };
        timeout(PATIENCE, next).await.expect("no frame came")
    }
}
