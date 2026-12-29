//! One WebSocket, from the upgrade to the close.

use std::error::Error;
use std::future::pending;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::ws::{CloseCode, CloseFrame, Message, WebSocket, close_code};
use tokio::task;
use tokio::time::{Instant, MissedTickBehavior, interval_at, sleep_until, timeout};
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tokio_stream::{StreamExt, StreamMap};

use crate::App;
use crate::broker::Delivery;
use crate::protocol::{self, ClientFrame, FrameError, Publish, ServerFrame, Topic};

/// How long a connection may take to close in order before it is cut.
const CLOSE_WAIT: Duration = Duration::from_secs(1);

/// The most topics one connection may subscribe to, so that one client can't use up what the broker has for everyone.
const MAX_TOPICS: usize = 100;

/// Why the bridge ends a connection.
#[derive(Debug, Clone, Copy, thiserror::Error)]
enum Ended {
    #[error("the server is shutting down")]
    Shutdown,
    #[error("too slow to receive messages")]
    TooSlow,
    #[error("no answer to pings")]
    NoPong,
    #[error("message too large")]
    TooLarge,
    /// The client closed it, vanished or broke the WebSocket protocol: there is nobody left to tell why.
    #[error("connection closed")]
    Gone,
}

impl Ended {
    const fn close_code(self) -> Option<CloseCode> {
        match self {
            Self::Shutdown => Some(close_code::AWAY),
            Self::TooSlow => Some(close_code::AGAIN),
            Self::NoPong => Some(close_code::ERROR),
            Self::TooLarge => Some(close_code::SIZE),
            Self::Gone => None,
        }
    }
}

type Subscriptions = StreamMap<Topic, BroadcastStream<Delivery>>;

pub async fn run(mut socket: WebSocket, app: App) {
    let ended = relay(&mut socket, &app).await;
    let goodbye = async {
        if let Some(code) = ended.close_code() {
            if !matches!(ended, Ended::Shutdown) {
                tracing::info!(code, "dropped a client: {ended}");
            }
            let close = Message::Close(Some(CloseFrame { code, reason: ended.to_string().into() }));
            if socket.send(close).await.is_err() {
                return;
            }
        }
        // To the end of the connection. This sends the answer to a client's close, or waits for the client's answer to
        // ours: hanging up on data it already sent would reset the connection, and it might never see the code.
        while let Some(Ok(_)) = socket.recv().await {}
        if matches!(ended, Ended::TooLarge) {
            // The library reads no further, so the rest of the message stays unread: only waiting is left.
            pending::<()>().await;
        }
    };
    let _: Result<_, _> = timeout(CLOSE_WAIT, goodbye).await;
}

/// Passes frames both ways until the connection ends. Dropping the subscriptions at the end unsubscribes.
async fn relay(socket: &mut WebSocket, app: &App) -> Ended {
    // axum runs every WebSocket in a task of its own.
    let client = task::id();
    let mut subscriptions = Subscriptions::new();

    let period = app.config.ping_period;
    let patience = app.config.response_timeout;
    let mut ping = interval_at(Instant::now() + period, period);
    ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let no_pong = sleep_until(Instant::now() + period + patience);
    let stop = app.stop.cancelled();
    tokio::pin!(no_pong, stop);

    loop {
        let outgoing = tokio::select! {
            () = &mut stop => return Ended::Shutdown,
            () = &mut no_pong => return Ended::NoPong,
            _ = ping.tick() => Message::Ping(Bytes::new()),
            Some((_, delivery)) = subscriptions.next() => match delivery {
                Ok(delivery) if delivery.skip == Some(client) => continue,
                Ok(delivery) => Message::Text(delivery.text),
                Err(BroadcastStreamRecvError::Lagged(_)) => return Ended::TooSlow,
            },
            incoming = socket.recv() => match incoming {
                Some(Ok(Message::Text(text))) => match apply(&text, client, app, &mut subscriptions) {
                    Ok(()) => continue,
                    Err(error) => Message::Text(ServerFrame::from(error).encode().into()),
                },
                Some(Ok(Message::Pong(_))) => {
                    no_pong.as_mut().reset(Instant::now() + period + patience);
                    continue;
                }
                Some(Err(error)) if is_too_large(&error) => return Ended::TooLarge,
                Some(Ok(Message::Close(_)) | Err(_)) | None => return Ended::Gone,
                // Binary frames mean nothing here, and axum answers pings.
                Some(Ok(_)) => continue,
            },
        };
        let started = Instant::now();
        match timeout(patience, socket.send(outgoing)).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => return Ended::Gone,
            Err(_) => return Ended::TooSlow,
        }
        // Pongs weren't read meanwhile, so the time a slow client took doesn't count.
        let deadline = no_pong.deadline() + started.elapsed();
        no_pong.as_mut().reset(deadline);
    }
}

/// Does what a client's frame asks for.
fn apply(text: &str, client: task::Id, app: &App, subscriptions: &mut Subscriptions) -> Result<(), FrameError> {
    match protocol::parse(text)? {
        // A second receiver in place of the first would lose what the first still holds.
        ClientFrame::Subscribe(topic) if subscriptions.contains_key(&topic) => {}
        ClientFrame::Subscribe(_) if subscriptions.len() >= MAX_TOPICS => return Err(FrameError::TooManyTopics),
        ClientFrame::Subscribe(topic) => {
            let receiver = app.broker.subscribe(&topic)?;
            subscriptions.insert(topic, receiver.into());
        }
        ClientFrame::Unsubscribe(topic) => {
            subscriptions.remove(&topic);
        }
        ClientFrame::Publish(Publish { topic, data, echo }) => {
            app.broker.publish(&topic, data, (!echo).then_some(client));
        }
    }
    Ok(())
}

fn is_too_large(error: &axum::Error) -> bool {
    let cause = error.source().and_then(|source| source.downcast_ref());
    matches!(cause, Some(tungstenite::Error::Capacity(_)))
}
