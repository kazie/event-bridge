//! A WebSocket client for the tests, and a bridge for it to talk to.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use event_bridge::config::Config;
use event_bridge::{App, http};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::net::{TcpListener, TcpStream};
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
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = App::new(config);
    tokio::spawn(http::serve(listener, app.clone()));
    (address, app)
}

pub fn websocket_url(address: SocketAddr) -> String {
    format!("ws://{address}/ws")
}

pub fn publish_frame(topic: &str, data: &str) -> String {
    format!(r#"{{"op":"publish","topic":"{topic}","data":{data}}}"#)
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

    /// Waits until the bridge has handled everything sent so far: it answers a client's frames in order.
    pub async fn settle(&mut self) {
        self.send("?").await;
        assert_eq!(self.receive().await, r#"{"op":"error","message":"Malformed message"}"#);
    }

    /// The next text frame.
    pub async fn receive(&mut self) -> String {
        self.next_text().await.expect("the bridge closed the connection")
    }

    pub async fn receive_seq(&mut self) -> u64 {
        let frame: Value = serde_json::from_str(&self.receive().await).unwrap();
        frame["seq"].as_u64().unwrap()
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
