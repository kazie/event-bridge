//! What clients rely on, checked over the wire only. It runs against a bridge in this process, or against the one at
//! `BRIDGE_URL` (`ws://localhost:8080/ws`), which must have the default settings.

use std::env;

use event_bridge::config::Config;
use reqwest::{StatusCode, Url};
use serde_json::Value;
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

use crate::client::{self, Client, publish_frame, unique_topic, websocket_url};

const DEFAULT_MAX_MESSAGE_BYTES: usize = 1024 * 1024;

struct Bridge {
    websocket: String,
}

impl Bridge {
    async fn get() -> Self {
        let websocket = match env::var("BRIDGE_URL") {
            Ok(url) => url,
            Err(_) => websocket_url(client::start(Config::default()).await.0),
        };
        Self { websocket }
    }

    async fn client(&self) -> Client {
        Client::connect(&self.websocket).await
    }

    async fn post(&self, body: impl Into<String>) -> (StatusCode, String) {
        let url = Url::parse(&self.websocket.replacen("ws", "http", 1)).unwrap().join("publish").unwrap();
        let answer = reqwest::Client::new().post(url).body(body.into()).send().await.unwrap();
        (answer.status(), answer.text().await.unwrap())
    }
}

fn message(topic: &str, seq: u64, data: &str) -> String {
    format!(r#"{{"op":"message","topic":"{topic}","seq":{seq},"data":{data}}}"#)
}

/// A publish frame of exactly `size` bytes.
fn publish_of_size(topic: &str, size: usize) -> String {
    let empty = publish_frame(topic, r#""""#).len();
    publish_frame(topic, &format!(r#""{}""#, "x".repeat(size - empty)))
}

#[tokio::test]
async fn delivers_messages_only_to_subscribers_of_the_topic() {
    let bridge = Bridge::get().await;
    let topic = unique_topic("control");
    let mut on_topic = bridge.client().await;
    let mut elsewhere = bridge.client().await;
    let mut publisher = bridge.client().await;
    on_topic.subscribe(&topic).await;
    elsewhere.subscribe(&unique_topic("other")).await;

    publisher.publish(&topic, r#"{"hello":1}"#).await;
    assert_eq!(on_topic.receive().await, message(&topic, 1, r#"{"hello":1}"#));
    publisher.receive_nothing().await;
    elsewhere.receive_nothing().await;
}

#[tokio::test]
async fn echoes_to_a_subscribed_publisher_unless_it_opts_out() {
    let bridge = Bridge::get().await;
    let topic = unique_topic("echo");
    let mut publisher = bridge.client().await;
    let mut peer = bridge.client().await;
    publisher.subscribe(&topic).await;
    peer.subscribe(&topic).await;

    publisher.publish(&topic, "1").await;
    publisher.send(format!(r#"{{"op":"publish","topic":"{topic}","data":2,"echo":false}}"#)).await;
    publisher.publish(&topic, "3").await;

    for (seq, data) in [(1, "1"), (2, "2"), (3, "3")] {
        assert_eq!(peer.receive().await, message(&topic, seq, data));
    }
    assert_eq!(publisher.receive().await, message(&topic, 1, "1"));
    assert_eq!(publisher.receive().await, message(&topic, 3, "3"));
}

#[tokio::test]
async fn stops_delivering_after_unsubscribe_and_keeps_counting() {
    let bridge = Bridge::get().await;
    let topic = unique_topic("unsubscribe");
    let mut client = bridge.client().await;
    client.subscribe(&topic).await;
    client.publish(&topic, "1").await;
    assert_eq!(client.receive().await, message(&topic, 1, "1"));

    client.send(format!(r#"{{"op":"unsubscribe","topic":"{topic}"}}"#)).await;
    client.publish(&topic, "2").await;
    client.receive_nothing().await;

    client.subscribe(&topic).await;
    client.publish(&topic, "3").await;
    assert_eq!(client.receive().await, message(&topic, 3, "3"));
}

#[tokio::test]
async fn subscribing_twice_delivers_once() {
    let bridge = Bridge::get().await;
    let topic = unique_topic("twice");
    let mut client = bridge.client().await;
    client.subscribe(&topic).await;
    client.publish(&topic, "1").await;
    client.send(format!(r#"{{"op":"subscribe","topic":"{topic}"}}"#)).await;
    client.publish(&topic, "2").await;
    assert_eq!(client.receive().await, message(&topic, 1, "1"));
    assert_eq!(client.receive().await, message(&topic, 2, "2"));
    client.receive_nothing().await;
}

#[tokio::test]
async fn one_connection_can_use_several_topics() {
    let bridge = Bridge::get().await;
    let topics = ["a", "b", "c"].map(unique_topic);
    let mut client = bridge.client().await;
    for topic in &topics {
        client.subscribe(topic).await;
    }
    for topic in &topics {
        client.publish(topic, "1").await;
        assert_eq!(client.receive().await, message(topic, 1, "1"));
    }
}

#[tokio::test]
async fn everyone_in_a_room_sees_one_order() {
    const CLIENTS: usize = 20;
    const EACH: usize = 20;

    let bridge = Bridge::get().await;
    let topic = unique_topic("room");
    let mut clients = Vec::new();
    for _ in 0..CLIENTS {
        let mut client = bridge.client().await;
        client.subscribe(&topic).await;
        clients.push(client);
    }

    let mut playing = JoinSet::new();
    for (n, mut client) in clients.into_iter().enumerate() {
        let topic = topic.clone();
        playing.spawn(async move {
            for i in 0..EACH {
                client.publish(&topic, &format!("[{n},{i}]")).await;
            }
            let mut seen = Vec::new();
            for _ in 0..CLIENTS * EACH {
                seen.push(client.receive().await);
            }
            seen
        });
    }
    let views = playing.join_all().await;

    for view in &views {
        assert_eq!(view, &views[0]);
    }
    let mut next_from = [0; CLIENTS];
    for (i, frame) in views[0].iter().enumerate() {
        let frame: Value = serde_json::from_str(frame).unwrap();
        assert_eq!(frame["seq"], i + 1);
        // A client's own messages stay in the order it sent them.
        let sender = usize::try_from(frame["data"][0].as_u64().unwrap()).unwrap();
        assert_eq!(frame["data"][1], next_from[sender]);
        next_from[sender] += 1;
    }
}

#[tokio::test]
async fn answers_bad_frames_with_an_error_and_carries_on() {
    let bridge = Bridge::get().await;
    let topic = unique_topic("errors");
    let mut client = bridge.client().await;
    client.subscribe(&topic).await;
    for frame in
        ["not json", "{}", r#"{"op":"publish","topic":"t"}"#, r#"{"op":"publish","topic":"t","data":{"a":NaN}}"#]
    {
        client.send(frame).await;
        assert_eq!(client.receive().await, r#"{"op":"error","message":"Malformed message"}"#, "{frame}");
    }
    for name in ["  ".to_owned(), "x".repeat(257)] {
        client.send(format!(r#"{{"op":"subscribe","topic":"{name}"}}"#)).await;
        assert_eq!(client.receive().await, r#"{"op":"error","message":"Invalid topic"}"#);
    }
    client.publish(&topic, "null").await;
    assert_eq!(client.receive().await, message(&topic, 1, "null"));
}

#[tokio::test]
async fn relays_data_unchanged() {
    let bridge = Bridge::get().await;
    let topic = unique_topic("data");
    let mut client = bridge.client().await;
    client.subscribe(&topic).await;
    let data = [r#"{"z":1,"a":[true,null,"🎉"]}"#, "12345678901234567890.5", r#""""#, "[]"];
    for (seq, data) in (1..).zip(data) {
        client.publish(&topic, data).await;
        assert_eq!(client.receive().await, message(&topic, seq, data));
    }
}

#[tokio::test]
async fn answers_a_close_even_while_messages_stream_in() {
    let bridge = Bridge::get().await;
    let topic = unique_topic("leaving");
    let mut subscribers = Vec::new();
    for _ in 0..30 {
        let mut client = bridge.client().await;
        client.subscribe(&topic).await;
        subscribers.push(client);
    }
    let mut publisher = bridge.client().await;
    let leaving: JoinSet<_> = subscribers.into_iter().map(Client::close).collect();
    // Fewer than a client may fall behind.
    for _ in 0..1000 {
        publisher.publish(&topic, "1").await;
    }
    assert_eq!(leaving.join_all().await, [Some(1000); 30]);
}

#[tokio::test]
async fn ignores_binary_frames() {
    let bridge = Bridge::get().await;
    let mut client = bridge.client().await;
    client.send(Message::binary("{}")).await;
    client.settle().await;
}

#[tokio::test]
async fn accepts_connections_from_any_site() {
    let bridge = Bridge::get().await;
    let mut request = bridge.websocket.as_str().into_client_request().unwrap();
    request.headers_mut().insert("Origin", "https://a-game.example".parse().unwrap());
    Client::connect(request).await.settle().await;
}

#[tokio::test]
async fn publishes_over_http() {
    let bridge = Bridge::get().await;
    let topic = unique_topic("deploy");
    let mut client = bridge.client().await;
    client.subscribe(&topic).await;

    let frame = publish_frame(&topic, r#"{"version":"1.2.3"}"#);
    let published = format!(r#"{{"op":"published","topic":"{topic}","seq":1}}"#);
    assert_eq!(bridge.post(frame).await, (StatusCode::ACCEPTED, published));
    assert_eq!(client.receive().await, message(&topic, 1, r#"{"version":"1.2.3"}"#));

    for frame in ["nope", r#"{"op":"subscribe","topic":"x"}"#] {
        let refused = (StatusCode::BAD_REQUEST, "Body must be a publish message".to_owned());
        assert_eq!(bridge.post(frame).await, refused);
    }
    let refused = (StatusCode::BAD_REQUEST, "Invalid topic".to_owned());
    assert_eq!(bridge.post(r#"{"op":"publish","topic":" ","data":1}"#).await, refused);
}

#[tokio::test]
async fn accepts_messages_up_to_a_mebibyte() {
    let bridge = Bridge::get().await;
    let topic = unique_topic("size");
    let mut subscriber = bridge.client().await;
    let mut publisher = bridge.client().await;
    subscriber.subscribe(&topic).await;

    let largest = publish_of_size(&topic, DEFAULT_MAX_MESSAGE_BYTES);
    let too_large = publish_of_size(&topic, DEFAULT_MAX_MESSAGE_BYTES + 1);
    publisher.send(largest.clone()).await;
    assert_eq!(subscriber.receive_seq().await, 1);
    assert_eq!(bridge.post(largest).await.0, StatusCode::ACCEPTED);
    assert_eq!(subscriber.receive_seq().await, 2);

    assert_eq!(bridge.post(too_large.clone()).await.0, StatusCode::PAYLOAD_TOO_LARGE);
    publisher.send_refused(too_large).await;
    subscriber.receive_nothing().await;
}
