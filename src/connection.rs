//! One WebSocket, from the upgrade to the close.

use std::collections::HashMap;
use std::error::Error;
use std::future::{pending, ready};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::ws::{CloseCode, CloseFrame, Message, Utf8Bytes, WebSocket, close_code};
use tokio::task;
use tokio::time::{Instant, MissedTickBehavior, interval_at, sleep, sleep_until, timeout};
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tokio_stream::{StreamExt, StreamMap};

use crate::App;
use crate::broker::{BACKLOG, Delivery};
use crate::protocol::{self, ClientFrame, FrameError, Member, ServerFrame, Topic};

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
    #[error("the page has stopped sending pings")]
    Frozen,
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
            Self::NoPong | Self::Frozen => Some(close_code::ERROR),
            Self::TooLarge => Some(close_code::SIZE),
            Self::Gone => None,
        }
    }
}

/// What a connection subscribes to, and which of those topics' rooms it has joined. Dropping it leaves them.
struct Subscriptions<'a> {
    app: &'a App,
    /// axum runs every WebSocket in a task of its own, and this never outlives it: tokio may give the id to another
    /// task then.
    connection: task::Id,
    streams: StreamMap<Topic, BroadcastStream<Delivery>>,
    /// With whether we have passed on how the room was. What is still waiting before that is for those who were members
    /// then.
    joined: HashMap<Topic, bool>,
    /// When the client last sent one of the `ping`s that it has promised to go on with, if it has.
    last_ping: Option<Instant>,
}

impl<'a> Subscriptions<'a> {
    /// For the connection whose task this is called in.
    fn new(app: &'a App) -> Self {
        Self { app, connection: task::id(), streams: StreamMap::new(), joined: HashMap::new(), last_ping: None }
    }

    fn subscribe(&mut self, topic: Topic) -> Result<(), FrameError> {
        if self.is_new(&topic)? {
            let receiver = self.app.broker.subscribe(&topic)?;
            self.streams.insert(topic, receiver.into());
        }
        Ok(())
    }

    fn join(&mut self, topic: Topic, member: &Member) -> Result<(), FrameError> {
        let is_new = self.is_new(&topic)?;
        let receiver = self.app.broker.join(&topic, member, self.connection)?;
        if is_new {
            self.streams.insert(topic.clone(), receiver.into());
        }
        self.joined.entry(topic).or_default();
        Ok(())
    }

    fn unsubscribe(&mut self, topic: &Topic) {
        self.streams.remove(topic);
        if self.joined.remove(topic).is_some() {
            self.app.broker.leave(topic, self.connection);
        }
    }

    /// Whether a member's page no longer runs, although its connection is alive: browsers answer our pings even for a page
    /// that they have frozen. Those who only subscribe are in nobody's way, and find their messages when they are back.
    fn is_frozen(&self) -> bool {
        let is_silent = self.last_ping.is_some_and(|at| at.elapsed() > self.app.config.page_timeout);
        is_silent && !self.joined.is_empty()
    }

    /// Whether the topic needs a receiver. A second one in place of the first would lose what the first still holds.
    fn is_new(&self, topic: &Topic) -> Result<bool, FrameError> {
        let is_new = !self.streams.contains_key(topic);
        if is_new && self.streams.len() >= MAX_TOPICS { Err(FrameError::TooManyTopics) } else { Ok(is_new) }
    }

    /// The next frame, if one is waiting already.
    async fn next_waiting(&mut self) -> Option<Result<Utf8Bytes, BroadcastStreamRecvError>> {
        // Without tokio's budget, which would have it look empty when that is used up.
        tokio::select! {
            biased;
            frame = task::unconstrained(self.next()) => frame,
            () = ready(()) => None,
        }
    }

    /// The next frame that is for this connection. `None` without subscriptions.
    async fn next(&mut self) -> Option<Result<Utf8Bytes, BroadcastStreamRecvError>> {
        loop {
            let (topic, delivery) = self.streams.next().await?;
            let delivery = match delivery {
                Ok(delivery) => delivery,
                Err(error) => return Some(Err(error)),
            };
            let mut has_entered = self.joined.get_mut(&topic);
            if delivery.is_for(self.connection, has_entered.as_deref() == Some(&true)) {
                if delivery.is_room()
                    && let Some(has_entered) = &mut has_entered
                {
                    **has_entered = true;
                }
                return Some(Ok(delivery.into_text()));
            }
        }
    }
}

impl Drop for Subscriptions<'_> {
    fn drop(&mut self) {
        // At shutdown everyone goes, and is about to come back.
        if !self.app.stop.is_cancelled() {
            for topic in self.joined.keys() {
                self.app.broker.leave(topic, self.connection);
            }
        }
    }
}

pub async fn run(socket: WebSocket, app: App) {
    let mut subscriptions = Subscriptions::new(&app);
    app.connections.track_future(serve(socket, &app, &mut subscriptions)).await;
    // Someone who only reloads the page is back before the others are told, and keeps their place in the list.
    if !subscriptions.joined.is_empty() {
        let _: Option<()> = app.stop.run_until_cancelled(sleep(app.config.rejoin_time)).await;
    }
}

async fn serve(mut socket: WebSocket, app: &App, subscriptions: &mut Subscriptions<'_>) {
    let ended = relay(&mut socket, app, subscriptions).await;
    // Nobody reads them any more. The rooms aren't left yet.
    subscriptions.streams.clear();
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

/// Passes frames both ways until the connection ends.
async fn relay(socket: &mut WebSocket, app: &App, subscriptions: &mut Subscriptions<'_>) -> Ended {
    let period = app.config.ping_period;
    let patience = app.config.response_timeout;
    let mut ping = interval_at(Instant::now() + period, period);
    ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let no_pong = sleep_until(Instant::now() + period + patience);
    let stop = app.stop.cancelled();
    tokio::pin!(no_pong, stop);

    loop {
        let mut is_answer = false;
        let outgoing = tokio::select! {
            () = &mut stop => return Ended::Shutdown,
            () = &mut no_pong => return Ended::NoPong,
            _ = ping.tick() => {
                if subscriptions.is_frozen() {
                    return Ended::Frozen;
                }
                Message::Ping(Bytes::new())
            }
            Some(frame) = subscriptions.next() => match frame {
                Ok(text) => Message::Text(text),
                Err(BroadcastStreamRecvError::Lagged(_)) => return Ended::TooSlow,
            },
            incoming = socket.recv() => match incoming {
                Some(Ok(Message::Text(text))) => match apply(&text, app, subscriptions) {
                    Ok(None) => continue,
                    Ok(Some(answer)) => {
                        is_answer = true;
                        Message::Text(answer.encode().into())
                    }
                    Err(error) => {
                        is_answer = true;
                        Message::Text(ServerFrame::from(error).encode().into())
                    }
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
        if is_answer && let Err(ended) = send_waiting(socket, app, subscriptions).await {
            return ended;
        }
        if let Err(ended) = send(socket, outgoing, patience).await {
            return ended;
        }
        // Nothing was read meanwhile, so the time a slow client took doesn't count.
        let taken = started.elapsed();
        let deadline = no_pong.deadline() + taken;
        no_pong.as_mut().reset(deadline);
        if let Some(last_ping) = &mut subscriptions.last_ping {
            *last_ping += taken;
        }
    }
}

async fn send(socket: &mut WebSocket, message: Message, patience: Duration) -> Result<(), Ended> {
    match timeout(patience, socket.send(message)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) => Err(Ended::Gone),
        Err(_) => Err(Ended::TooSlow),
    }
}

/// Sends what is waiting for the client before it gets an answer. So a `pong` tells it that it knows everything up to its
/// `ping`, and an `error` comes after the messages that it published before the refused one.
async fn send_waiting(socket: &mut WebSocket, app: &App, subscriptions: &mut Subscriptions<'_>) -> Result<(), Ended> {
    // No more than can have been waiting, or others who publish all the time could hold up the answer for good.
    for _ in 0..BACKLOG * subscriptions.streams.len() {
        let Some(frame) = subscriptions.next_waiting().await else { break };
        let text = frame.map_err(|BroadcastStreamRecvError::Lagged(_)| Ended::TooSlow)?;
        send(socket, Message::Text(text), app.config.response_timeout).await?;
        if app.stop.is_cancelled() {
            break;
        }
    }
    Ok(())
}

/// Does what a client's frame asks for. The answer to it, if it has one of its own.
fn apply(text: &str, app: &App, subscriptions: &mut Subscriptions) -> Result<Option<ServerFrame<'static>>, FrameError> {
    match protocol::parse(text)? {
        ClientFrame::Subscribe(topic) => subscriptions.subscribe(topic)?,
        ClientFrame::Unsubscribe(topic) => subscriptions.unsubscribe(&topic),
        ClientFrame::Join(topic, member) => subscriptions.join(topic, &member)?,
        ClientFrame::Publish(message) => {
            app.broker.publish(&message, Some(subscriptions.connection))?;
        }
        ClientFrame::Ping { regular } => {
            if regular {
                subscriptions.last_ping = Some(Instant::now());
            }
            return Ok(Some(ServerFrame::Pong { time: app.clock.now() }));
        }
    }
    Ok(None)
}

fn is_too_large(error: &axum::Error) -> bool {
    let cause = error.source().and_then(|source| source.downcast_ref());
    matches!(cause, Some(tungstenite::Error::Capacity(_)))
}

#[cfg(test)]
mod tests {
    use serde_json::value::RawValue;

    use super::*;
    use crate::config::Config;

    #[tokio::test]
    async fn a_subscriber_who_joins_hears_nothing_about_members_from_before() {
        let topic = || Topic::new("t").unwrap();
        let member = |id: &str| Member { id: id.into(), info: RawValue::NULL.to_owned().into() };
        // In a task, as every connection is.
        let play = async move {
            let app = App::new(Config::default());
            let other = tokio::spawn(pending::<()>()).id();
            let mut subscriptions = Subscriptions::new(&app);
            subscriptions.subscribe(topic()).unwrap();
            app.broker.join(&topic(), &member("bob"), other).unwrap();
            app.broker.leave(&topic(), other);
            subscriptions.join(topic(), &member("ada")).unwrap();
            app.broker.join(&topic(), &member("eve"), other).unwrap();

            let mut received = Vec::new();
            for _ in 0..3 {
                received.push(subscriptions.next().await.unwrap().unwrap().to_string());
            }
            received
        };
        assert_eq!(
            tokio::spawn(play).await.unwrap(),
            [
                r#"{"op":"room","topic":"t","state":null,"members":[{"id":"ada","info":null}]}"#,
                r#"{"op":"member","topic":"t","id":"ada","info":null}"#,
                r#"{"op":"member","topic":"t","id":"eve","info":null}"#,
            ]
        );
    }
}
