//! What clients rely on, checked over the wire only. It runs against a bridge in this process, or against the one at
//! `BRIDGE_URL` (`ws://localhost:8080/ws`), which must have the default settings.

use std::cell::Cell;
use std::env;
use std::time::Duration;

use event_bridge::config::Config;
use reqwest::{StatusCode, Url};
use serde_json::Value;
use tokio::task::JoinSet;
use tokio::time::sleep;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

use crate::client::{
    self, Client, join_frame, left_frame, member_frame, publish_frame, state_frame, unique_topic, websocket_url,
};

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

fn state_message(topic: &str, seq: u64, data: &str) -> String {
    format!(r#"{{"op":"message","topic":"{topic}","seq":{seq},"data":{data},"state":true}}"#)
}

fn room(topic: &str, state: &str, members: &str) -> String {
    format!(r#"{{"op":"room","topic":"{topic}","state":{state},"members":[{members}]}}"#)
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

    client.unsubscribe(&topic).await;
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

#[tokio::test]
async fn a_late_joiner_gets_the_latest_state_and_who_is_there() {
    let bridge = Bridge::get().await;
    let topic = unique_topic("room");
    let mut host = bridge.client().await;
    let ada = r#"{"id":"host","info":{"name":"Ada"}}"#;
    assert_eq!(host.join(&topic, "host", r#"{"name":"Ada"}"#).await, room(&topic, "null", ada));
    for round in 1..=2 {
        let state = format!(r#"{{"round":{round}}}"#);
        host.send(state_frame(&topic, &state)).await;
        assert_eq!(host.receive().await, state_message(&topic, round, &state));
    }
    host.publish(&topic, "3").await;
    host.receive().await;

    let mut late = bridge.client().await;
    let members = format!(r#"{ada},{{"id":"late","info":null}}"#);
    assert_eq!(late.join(&topic, "late", "null").await, room(&topic, r#"{"round":2}"#, &members));
    assert_eq!(host.receive().await, member_frame(&topic, "late", "null"));

    // An ordinary message like any other for those who are there, and `null` clears the state.
    host.send(state_frame(&topic, "null")).await;
    assert_eq!(late.receive().await, state_message(&topic, 4, "null"));
    let mut later = bridge.client().await;
    assert!(later.join(&topic, "later", "null").await.contains(r#""state":null"#));
}

#[tokio::test]
async fn members_hear_who_joins_changes_and_leaves() {
    let bridge = Bridge::get().await;
    let topic = unique_topic("members");
    let mut one = bridge.client().await;
    let mut two = bridge.client().await;
    one.join(&topic, "one", "1").await;
    two.join(&topic, "two", "1").await;
    assert_eq!(one.receive().await, member_frame(&topic, "two", "1"));

    // Joining again changes the info, and changes nothing without a change.
    two.send(join_frame(&topic, "two", "1")).await;
    two.send(join_frame(&topic, "two", "2")).await;
    assert_eq!(one.receive().await, member_frame(&topic, "two", "2"));
    assert_eq!(two.receive().await, member_frame(&topic, "two", "2"));

    two.unsubscribe(&topic).await;
    two.settle().await;
    assert_eq!(one.receive().await, left_frame(&topic, "two"));
    one.publish(&topic, "1").await;
    // None of it has used up a number.
    assert_eq!(one.receive().await, message(&topic, 1, "1"));
    two.receive_nothing().await;
}

#[tokio::test]
async fn connections_with_the_same_id_are_one_member() {
    let bridge = Bridge::get().await;
    let topic = unique_topic("tabs");
    let mut other = bridge.client().await;
    other.join(&topic, "other", "1").await;
    let mut tabs = [bridge.client().await, bridge.client().await];
    tabs[0].join(&topic, "ada", "1").await;
    assert_eq!(other.receive().await, member_frame(&topic, "ada", "1"));
    tabs[1].send(join_frame(&topic, "ada", "1")).await;
    let members = r#"{"id":"other","info":1},{"id":"ada","info":1}"#;
    assert_eq!(tabs[1].receive().await, room(&topic, "null", members));

    for tab in &mut tabs {
        other.receive_nothing().await;
        tab.unsubscribe(&topic).await;
    }
    assert_eq!(other.receive().await, left_frame(&topic, "ada"));
}

#[tokio::test]
async fn those_who_only_subscribe_get_only_messages() {
    let bridge = Bridge::get().await;
    let topic = unique_topic("subscriber");
    let mut subscriber = bridge.client().await;
    subscriber.subscribe(&topic).await;
    let mut member = bridge.client().await;
    member.join(&topic, "ada", "1").await;
    member.publish(&topic, "1").await;
    member.send(state_frame(&topic, "2")).await;
    member.unsubscribe(&topic).await;
    member.publish(&topic, "3").await;
    assert_eq!(subscriber.receive().await, message(&topic, 1, "1"));
    assert_eq!(subscriber.receive().await, state_message(&topic, 2, "2"));
    assert_eq!(subscriber.receive().await, message(&topic, 3, "3"));

    // Not even the state, until it joins. That doesn't lose or repeat a message.
    let mut late = bridge.client().await;
    late.subscribe(&topic).await;
    late.publish(&topic, "4").await;
    late.send(join_frame(&topic, "late", "null")).await;
    late.publish(&topic, "5").await;
    assert_eq!(late.receive().await, message(&topic, 4, "4"));
    assert_eq!(late.receive().await, room(&topic, "2", r#"{"id":"late","info":null}"#));
    assert_eq!(late.receive().await, member_frame(&topic, "late", "null"));
    assert_eq!(late.receive().await, message(&topic, 5, "5"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_room_and_what_follows_fit_together_while_others_publish() {
    let bridge = Bridge::get().await;
    let topic = unique_topic("race");
    let mut publisher = bridge.client().await;
    publisher.send(state_frame(&topic, "0")).await;
    publisher.subscribe(&topic).await;
    let all_joined = Cell::new(false);
    let publishing = async {
        for n in 1.. {
            publisher.send(state_frame(&topic, &n.to_string())).await;
            // Not so many at a time that a client falls behind.
            if n > 100 {
                publisher.receive().await;
            }
            if all_joined.get() {
                break;
            }
        }
    };
    let joining = async {
        for _ in 0..100 {
            let mut client = bridge.client().await;
            client.send(join_frame(&topic, "ada", "1")).await;
            let room: Value = client.receive_json().await;
            let mut state = room["state"].as_u64().unwrap();
            // Every state after it, without a gap.
            for _ in 0..5 {
                let frame: Value = client.receive_json().await;
                if frame["op"] == "message" {
                    state += 1;
                    assert_eq!(frame["data"], state);
                }
            }
        }
        all_joined.set(true);
    };
    tokio::join!(publishing, joining);
}

#[tokio::test]
async fn refuses_members_without_an_id_or_with_too_much_info() {
    let bridge = Bridge::get().await;
    let mut client = bridge.client().await;
    let topic = unique_topic("invalid");
    let large = format!(r#""{}""#, "x".repeat(1024));
    let long = "x".repeat(257);
    for (id, info) in [(" ", "1"), (&long, "1"), ("ada", &large)] {
        client.send(join_frame(&topic, id, info)).await;
        assert_eq!(client.receive().await, r#"{"op":"error","message":"Invalid member"}"#);
    }
    client.send(join_frame(" ", "ada", "1")).await;
    assert_eq!(client.receive().await, r#"{"op":"error","message":"Invalid topic"}"#);
    client.publish(&topic, "1").await;
    client.receive_nothing().await;
}

#[tokio::test]
async fn answers_a_ping_with_its_clock() {
    let bridge = Bridge::get().await;
    let mut client = bridge.client().await;
    let mut times = Vec::new();
    for _ in 0..2 {
        client.send(r#"{"op":"ping"}"#).await;
        let pong = client.receive().await;
        let time = pong.strip_prefix(r#"{"op":"pong","time":"#).and_then(|rest| rest.strip_suffix('}'));
        times.push(time.expect("a pong").parse::<u64>().unwrap());
        sleep(Duration::from_millis(100)).await;
    }
    // Milliseconds since 1970: this test was written in 2026.
    assert!(times[0] > 1_767_225_600_000, "{times:?}");
    assert!((90..5000).contains(&(times[1] - times[0])), "{times:?}");
}

#[tokio::test]
async fn answers_after_everything_that_was_waiting() {
    let bridge = Bridge::get().await;
    let topics = ["one", "two", "three"].map(unique_topic);
    let mut client = bridge.client().await;
    let mut other = bridge.client().await;
    for topic in &topics {
        client.subscribe(topic).await;
    }
    for frame in [r#"{"op":"ping"}"#, "?"] {
        // Not read meanwhile, so that some of it is still waiting in the bridge.
        let data = format!(r#""{}""#, "x".repeat(16 * 1024));
        for _ in 0..200 {
            for topic in &topics {
                other.publish(topic, &data).await;
            }
        }
        other.settle().await;
        client.send(frame).await;
        for _ in 0..600 {
            assert!(client.receive().await.starts_with(r#"{"op":"message""#));
        }
        assert!(!client.receive().await.starts_with(r#"{"op":"message""#));
    }
}

#[tokio::test]
async fn sets_the_state_over_http() {
    let bridge = Bridge::get().await;
    let topic = unique_topic("http state");
    let (status, _) = bridge.post(state_frame(&topic, "[1]")).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let mut client = bridge.client().await;
    assert_eq!(client.join(&topic, "ada", "1").await, room(&topic, "[1]", r#"{"id":"ada","info":1}"#));
}
